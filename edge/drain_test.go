package edge

import (
	"context"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	testgrpc "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/status"
)

// requireStopped checks that a Shutdown left nothing: no call, connection or
// goroutine, and a Serve that returned.
func requireStopped(t *testing.T, edge *testEdge, backend *wireListener) {
	t.Helper()
	require.Zero(t, edge.openCalls())
	select {
	case err := <-edge.served:
		require.NoError(t, err)
	case <-time.After(waitFor):
		t.Fatal("Serve never returned")
	}
	_, err := net.Dial("tcp", edge.address)
	require.Error(t, err)
	require.Eventually(t, func() bool { return backend.openConns() == 0 }, waitFor, tick)
	var left []string
	require.Eventually(t, func() bool { left = edgeGoroutines(); return len(left) == 0 }, waitFor, tick, "%v", left)
}

// The whole of a drain, with its real age limit stood in for by a shorter
// one: long streams end in waves and young calls finish.
func TestShutdown_EndsCallsInWaves(t *testing.T) {
	const (
		streams = 40
		waves   = 8
		spread  = 4 * time.Second
	)
	proceed := make(chan struct{})
	backend := startBackend(t, func(b *testBackend) {
		b.unary = func(ctx context.Context, req *testgrpc.SimpleRequest) (*testgrpc.SimpleResponse, error) {
			if string(req.Payload.Body) == "slow" {
				select {
				case <-proceed:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return &testgrpc.SimpleResponse{Payload: req.Payload}, nil
		}
	})
	edge := startEdge(t, testBackendConfig(backend), WithShutdownSpread(spread, waves))
	edge.spareFor = 1500 * time.Millisecond
	health := grpc_health_v1.NewHealthClient(dialTestAs(t, edge.address, insecure.NewCredentials(), ""))
	_, err := health.Check(testContext(t), &grpc_health_v1.HealthCheckRequest{})
	require.NoError(t, err)

	ctx := testContext(t)
	ends := make(chan time.Time, streams)
	var early atomic.Int32
	for range streams {
		stream := openStream(t, ctx, edge.client)
		go func() {
			_, err := stream.Recv()
			if status.Code(err) != codes.Unavailable {
				t.Errorf("a stream ended with %v", err)
			}
			ends <- time.Now()
		}()
	}
	time.Sleep(edge.spareFor)

	// Opened just before the shutdown: ordinary requests still running.
	young := make(chan error, 1)
	go func() {
		_, err := edge.client.UnaryCall(ctx, echoRequest("slow"))
		young <- err
	}()
	require.Eventually(t, func() bool { return backend.openStreams() == streams+1 }, waitFor, tick)

	start := time.Now()
	shutdown := make(chan error, 1)
	go func() { shutdown <- edge.Shutdown(context.Background()) }()

	// The health check fails at once, and new calls are still served.
	require.Eventually(t, func() bool {
		_, err := health.Check(ctx, &grpc_health_v1.HealthCheckRequest{})
		return status.Code(err) == codes.Unavailable
	}, time.Second, time.Millisecond)
	require.Less(t, len(ends), streams/2)
	_, err = edge.client.UnaryCall(ctx, echoRequest("new"))
	require.NoError(t, err)

	time.Sleep(500 * time.Millisecond)
	close(proceed)
	require.NoError(t, <-young, "a call open for less than the limit was ended")

	perWave := map[int]int{}
	for range streams {
		at := (<-ends).Sub(start)
		if at < spread/2 {
			early.Add(1)
		}
		perWave[int(at/(spread/waves))]++
	}
	require.LessOrEqual(t, time.Since(start), spread+time.Second)
	require.NotZero(t, early.Load())
	for wave, ended := range perWave {
		require.LessOrEqual(t, ended, 2*streams/waves, "wave %d: %v", wave, perWave)
	}
	require.GreaterOrEqual(t, len(perWave), waves-2, "%v", perWave)

	require.NoError(t, <-shutdown)
	require.GreaterOrEqual(t, time.Since(start), spread)
	requireStopped(t, edge, backend.wireListener)
	require.EqualValues(t, streams, edge.metrics.count("Edge/Calls/backend/Unavailable"))
	require.EqualValues(t, 2, edge.metrics.count("Edge/Calls/backend/OK"))
}

func testBackendConfig(b *testBackend) Config { return backendConfig(b.Addr().String()) }

// What is left at the end of the spread ends then, however young.
func TestShutdown_EndsWhatIsLeft(t *testing.T) {
	backend := startBackend(t, nil)
	edge := startEdge(t, testBackendConfig(backend), WithShutdownSpread(300*time.Millisecond, 3))
	ctx := testContext(t)
	var streams []duplexStream
	for range 200 { // over more than one connection
		streams = append(streams, openStream(t, ctx, edge.client))
	}
	start := time.Now()
	require.NoError(t, edge.Shutdown(ctx))
	require.GreaterOrEqual(t, time.Since(start), 300*time.Millisecond)
	for _, stream := range streams {
		_, err := stream.Recv()
		require.Equal(t, codes.Unavailable, status.Code(err), err)
	}
	requireStopped(t, edge, backend.wireListener)
}

func TestShutdown_ContextEndsItSooner(t *testing.T) {
	backend := startBackend(t, nil)
	edge := startEdge(t, testBackendConfig(backend), WithShutdownSpread(time.Hour, 10))
	stream := openStream(t, testContext(t), edge.client)

	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	require.ErrorIs(t, edge.Shutdown(ctx), context.DeadlineExceeded)
	require.Less(t, time.Since(start), 5*time.Second)
	_, err := stream.Recv()
	require.Equal(t, codes.Unavailable, status.Code(err), err)
	requireStopped(t, edge, backend.wireListener)

	require.NoError(t, edge.Shutdown(t.Context()), "a later call has nothing to do")
}

// Calls at every stage but a quiet stream: waiting for a connection, waiting
// for an answer, and with an app that doesn't read its own.
func TestShutdown_EndsCallsAtEveryStage(t *testing.T) {
	flooding := make(chan struct{}, 1)
	backend := startBackend(t, func(b *testBackend) {
		b.unary = func(ctx context.Context, _ *testgrpc.SimpleRequest) (*testgrpc.SimpleResponse, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		b.duplex = func(stream grpc.BidiStreamingServer[testgrpc.StreamingOutputCallRequest, testgrpc.StreamingOutputCallResponse]) error {
			for {
				if err := stream.Send(&testgrpc.StreamingOutputCallResponse{Payload: &testgrpc.Payload{Body: make([]byte, 64<<10)}}); err != nil {
					return err
				}
				select {
				case flooding <- struct{}{}:
				default:
				}
			}
		}
	})
	backend.clientStream = func(stream grpc.ClientStreamingServer[testgrpc.StreamingInputCallRequest, testgrpc.StreamingInputCallResponse]) error {
		stream.SendHeader(nil)
		<-stream.Context().Done()
		return stream.Context().Err()
	}
	silent := newWireListener(t) // takes connections and says nothing
	go func() {
		for {
			if _, err := silent.Accept(); err != nil {
				return
			}
		}
	}()
	config := testBackendConfig(backend)
	config.Endpoints = append(config.Endpoints, EndpointConfig{Name: "silent", Address: silent.Addr().String()})
	config.Routes = append([]RouteConfig{{Match: `.*/EmptyCall`, Endpoint: "silent"}}, config.Routes...)
	edge := startEdge(t, config)
	ctx := testContext(t)

	var group sync.WaitGroup
	group.Go(func() {
		if _, err := edge.client.EmptyCall(ctx, &testgrpc.Empty{}); status.Code(err) != codes.Unavailable {
			t.Errorf("waiting for a connection: %v", err)
		}
	})
	group.Go(func() {
		if _, err := edge.client.UnaryCall(ctx, echoRequest("")); status.Code(err) != codes.Unavailable {
			t.Errorf("waiting for an answer: %v", err)
		}
	})
	group.Go(func() {
		stream, err := edge.client.StreamingInputCall(ctx)
		if err == nil {
			_, err = stream.Header()
		}
		for err == nil {
			err = stream.Send(&testgrpc.StreamingInputCallRequest{Payload: &testgrpc.Payload{Body: make([]byte, 16<<10)}})
		}
		if _, err := stream.CloseAndRecv(); status.Code(err) != codes.Unavailable {
			t.Errorf("waiting for a backend that doesn't read: %v", err)
		}
	})
	body, _ := io.Pipe()
	resp := rawCall(t, edge.address, duplexMethod, body, nil) // never read
	<-flooding
	require.Eventually(t, func() bool { return edge.openCalls() == 4 }, waitFor, tick)
	time.Sleep(200 * time.Millisecond) // for the flood to fill every buffer

	start := time.Now()
	require.NoError(t, edge.Shutdown(ctx))
	require.Less(t, time.Since(start), 5*time.Second)
	group.Wait()
	_, err := io.Copy(io.Discard, resp.Body)
	require.Error(t, err, "the answer was cut, and must not look whole")
	require.Zero(t, edge.logs.FilterMessageSnippet("still running").Len())
	requireStopped(t, edge, backend.wireListener)
}

func TestShutdown_BeforeServe(t *testing.T) {
	server, err := NewServer(testLog(), newTestMetrics(), fixedAddr, backendConfig("127.0.0.1:1"))
	require.NoError(t, err)
	start := time.Now()
	require.NoError(t, server.Shutdown(t.Context()))
	require.Less(t, time.Since(start), time.Second)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, server.Serve(lis))
	_, err = net.Dial("tcp", lis.Addr().String())
	require.Error(t, err)
}

func TestServe_ReturnsAListenersError(t *testing.T) {
	server, err := NewServer(testLog(), newTestMetrics(), fixedAddr, backendConfig("127.0.0.1:1"))
	require.NoError(t, err)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	lis.Close()
	err = server.Serve(lis)
	require.Error(t, err)
	require.NotErrorIs(t, err, http.ErrServerClosed)
}
