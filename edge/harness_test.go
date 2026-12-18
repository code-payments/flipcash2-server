package edge

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/netip"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	testgrpc "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/metadata"

	ocp_client "github.com/code-payments/ocp-server/grpc/client"
	ocp_metrics "github.com/code-payments/ocp-server/metrics"
	ocp_metrics_noop "github.com/code-payments/ocp-server/metrics/noop"
)

const (
	testClientAddr = "203.0.113.7"
	testUserAgent  = "Flipcash/iOS/2.14.0"

	unaryMethod  = "/grpc.testing.TestService/UnaryCall"
	duplexMethod = "/grpc.testing.TestService/FullDuplexCall"
)

// testBackend is a real gRPC server for the edge to forward to. Each call
// goes to its function, or is echoed if there is none.
type testBackend struct {
	testgrpc.UnimplementedTestServiceServer
	*wireListener
	server *grpc.Server

	unary        func(context.Context, *testgrpc.SimpleRequest) (*testgrpc.SimpleResponse, error)
	clientStream func(grpc.ClientStreamingServer[testgrpc.StreamingInputCallRequest, testgrpc.StreamingInputCallResponse]) error
	serverStream func(*testgrpc.StreamingOutputCallRequest, grpc.ServerStreamingServer[testgrpc.StreamingOutputCallResponse]) error
	duplex       func(grpc.BidiStreamingServer[testgrpc.StreamingOutputCallRequest, testgrpc.StreamingOutputCallResponse]) error

	mu    sync.Mutex
	calls []metadata.MD // of every call that reached it
}

// startBackend starts a backend. change adjusts it before it takes calls.
func startBackend(t *testing.T, change func(*testBackend), opts ...grpc.ServerOption) *testBackend {
	b := &testBackend{wireListener: newWireListener(t)}
	if change != nil {
		change(b)
	}
	opts = append(opts, grpc.ChainStreamInterceptor(func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		b.note(stream.Context())
		return handler(srv, stream)
	}), grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		b.note(ctx)
		return handler(ctx, req)
	}), grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		b.note(stream.Context())
		return nil
	}))
	b.server = grpc.NewServer(opts...)
	testgrpc.RegisterTestServiceServer(b.server, b)
	go b.server.Serve(b.wireListener)
	t.Cleanup(b.server.Stop)
	return b
}

func (b *testBackend) note(ctx context.Context) {
	md, _ := metadata.FromIncomingContext(ctx)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls = append(b.calls, md)
}

// received returns the metadata of every call that reached the backend.
func (b *testBackend) received() []metadata.MD {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]metadata.MD(nil), b.calls...)
}

func (b *testBackend) UnaryCall(ctx context.Context, req *testgrpc.SimpleRequest) (*testgrpc.SimpleResponse, error) {
	if b.unary != nil {
		return b.unary(ctx, req)
	}
	return &testgrpc.SimpleResponse{Payload: req.Payload}, nil
}

func (b *testBackend) StreamingInputCall(stream grpc.ClientStreamingServer[testgrpc.StreamingInputCallRequest, testgrpc.StreamingInputCallResponse]) error {
	return b.clientStream(stream)
}

func (b *testBackend) StreamingOutputCall(req *testgrpc.StreamingOutputCallRequest, stream grpc.ServerStreamingServer[testgrpc.StreamingOutputCallResponse]) error {
	return b.serverStream(req, stream)
}

func (b *testBackend) FullDuplexCall(stream grpc.BidiStreamingServer[testgrpc.StreamingOutputCallRequest, testgrpc.StreamingOutputCallResponse]) error {
	if b.duplex != nil {
		return b.duplex(stream)
	}
	for {
		req, err := stream.Recv()
		if err != nil {
			return nil
		}
		if err := stream.Send(&testgrpc.StreamingOutputCallResponse{Payload: req.Payload}); err != nil {
			return err
		}
	}
}

// testMetrics keeps the counts a server records.
type testMetrics struct {
	ocp_metrics.Provider
	mu        sync.Mutex
	last      map[string]uint64
	ages      map[string]time.Duration
	counts    map[string]uint64
	durations map[string]int
}

func newTestMetrics() *testMetrics {
	return &testMetrics{last: map[string]uint64{}, ages: map[string]time.Duration{}, Provider: ocp_metrics_noop.NewProvider(), counts: map[string]uint64{}, durations: map[string]int{}}
}

func (m *testMetrics) RecordCount(name string, n uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.last[name] = n
	m.counts[name] += n
}

func (m *testMetrics) RecordDuration(name string, d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ages[name] = d
	m.durations[name]++
}

func (m *testMetrics) count(name string) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.counts[name]
}

// testEdge is an edge being served, and a client of it.
type testEdge struct {
	*Server
	address string
	metrics *testMetrics
	logs    *observer.ObservedLogs
	served  chan error // what Serve returned
	client  testgrpc.TestServiceClient
	conn    *grpc.ClientConn
}

// backendConfig sends the test service to one endpoint named "backend".
func backendConfig(address string) Config {
	return Config{
		Endpoints: []EndpointConfig{{Name: "backend", Address: address}},
		Routes:    []RouteConfig{{Match: `/grpc\.testing\..*`, Endpoint: "backend"}},
	}
}

func startEdge(t *testing.T, config Config, opts ...Option) *testEdge {
	resolver, err := ocp_client.ForwardedForResolver(1)
	require.NoError(t, err)
	return startEdgeWith(t, config, resolver, opts...)
}

func startEdgeWith(t *testing.T, config Config, resolver ocp_client.IPResolver, opts ...Option) *testEdge {
	core, logs := observer.New(zapcore.DebugLevel)
	e := &testEdge{metrics: newTestMetrics(), logs: logs, served: make(chan error, 1)}
	var err error
	// Options given by the test come after, and win.
	opts = append([]Option{WithShutdownSpread(0, 1)}, opts...)
	e.Server, err = NewServer(zap.New(core), e.metrics, resolver, config, opts...)
	require.NoError(t, err)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	e.address = lis.Addr().String()
	go func() { e.served <- e.Serve(lis) }()
	e.conn = dialTest(t, e.address)
	e.client = testgrpc.NewTestServiceClient(e.conn)
	t.Cleanup(func() {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		e.Shutdown(ctx)
	})
	return e
}

// dialTest connects a gRPC client the way an app is seen from behind a load
// balancer: its address is the last x-forwarded-for entry.
func dialTest(t *testing.T, address string, opts ...grpc.DialOption) *grpc.ClientConn {
	return dialTestAs(t, address, insecure.NewCredentials(), testClientAddr, opts...)
}

func dialTestAs(t *testing.T, address string, creds credentials.TransportCredentials, forwardedFor string, opts ...grpc.DialOption) *grpc.ClientConn {
	addressed := func(ctx context.Context) context.Context {
		if forwardedFor == "" {
			return ctx
		}
		return metadata.AppendToOutgoingContext(ctx, "x-forwarded-for", forwardedFor)
	}
	conn, err := grpc.NewClient(address, append([]grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		grpc.WithUserAgent(testUserAgent),
		grpc.WithDisableRetry(),
		grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			return invoker(addressed(ctx), method, req, reply, cc, opts...)
		}),
		grpc.WithChainStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			return streamer(addressed(ctx), desc, cc, method, opts...)
		}),
	}, opts...)...)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return conn
}

func payload(text string) *testgrpc.Payload { return &testgrpc.Payload{Body: []byte(text)} }

func echoRequest(text string) *testgrpc.SimpleRequest {
	return &testgrpc.SimpleRequest{Payload: payload(text)}
}

func duplexRequest(text string) *testgrpc.StreamingOutputCallRequest {
	return &testgrpc.StreamingOutputCallRequest{Payload: payload(text)}
}

type duplexStream = grpc.BidiStreamingClient[testgrpc.StreamingOutputCallRequest, testgrpc.StreamingOutputCallResponse]

// openStream opens a two-way stream and has it echo once, so that it is known
// to be open all the way to the backend.
func openStream(t *testing.T, ctx context.Context, client testgrpc.TestServiceClient) duplexStream {
	t.Helper()
	stream, err := client.FullDuplexCall(ctx)
	require.NoError(t, err)
	echo(t, stream, "open")
	return stream
}

func echo(t *testing.T, stream duplexStream, text string) {
	t.Helper()
	require.NoError(t, stream.Send(duplexRequest(text)))
	resp, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, text, string(resp.Payload.Body))
}

func testContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// requireNothingLeft waits until the edge holds no call, no place on a
// connection and no stream open at a backend.
func (e *testEdge) requireNothingLeft(t *testing.T, backends ...*wireListener) {
	t.Helper()
	require.Eventually(t, func() bool { return e.openCalls() == 0 }, waitFor, tick)
	for _, endpoint := range e.endpoints {
		requireNoCalls(t, endpoint.backend.(*pool))
	}
	for _, backend := range backends {
		require.Eventually(t, func() bool { return backend.openStreams() == 0 }, waitFor, tick)
	}
}

// edgeGoroutines returns the stacks of goroutines running this package's own
// code.
func edgeGoroutines() []string {
	buf := make([]byte, 8<<20)
	var stacks []string
	for stack := range strings.SplitSeq(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
		for _, own := range []string{"edge.(*Server)", "edge.(*pool)", "edge.(*settingsConn)", "edge.(*call)"} {
			if strings.Contains(stack, own) {
				stacks = append(stacks, stack)
				break
			}
		}
	}
	return stacks
}

func newObserver() (zapcore.Core, *observer.ObservedLogs) { return observer.New(zapcore.DebugLevel) }

// startHTTPBackend starts an HTTP/2 backend that isn't a gRPC server, for
// answers one never gives, and returns its address.
func startHTTPBackend(t *testing.T, handler http.HandlerFunc) string {
	lis := newWireListener(t)
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	server := &http.Server{Protocols: protocols, Handler: handler}
	go server.Serve(lis)
	t.Cleanup(func() { server.Close() })
	return lis.Addr().String()
}

// rawCall makes a call with Go's HTTP/2 client, for requests a gRPC client
// can't make. The path is sent as given.
func rawCall(t *testing.T, address, path string, body io.Reader, change func(*http.Request)) *http.Response {
	t.Helper()
	resp, err := rawCallContext(testContext(t), address, path, body, change)
	require.NoError(t, err)
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func rawCallContext(ctx context.Context, address, path string, body io.Reader, change func(*http.Request)) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+address, body)
	if err != nil {
		return nil, err
	}
	req.URL.Opaque = path
	if strings.HasPrefix(path, "//") {
		req.URL.Opaque = "//" + address + path
	}
	req.Header.Set("Content-Type", grpcContentType)
	req.Header.Set("Te", "trailers")
	req.Header.Set("X-Forwarded-For", testClientAddr)
	if change != nil {
		change(req)
	}
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	transport := &http.Transport{Protocols: protocols}
	context.AfterFunc(ctx, transport.CloseIdleConnections)
	return transport.RoundTrip(req)
}

func testLog() *zap.Logger { return zap.NewNop() }

// fixedAddr is a resolver for tests that make no calls.
func fixedAddr(context.Context) (netip.Addr, error) { return netip.MustParseAddr(testClientAddr), nil }
