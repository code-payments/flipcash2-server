package edge

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	testgrpc "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/code-payments/flipcash2-server/cluster/internalrpc"
	ocp_headers "github.com/code-payments/ocp-server/grpc/headers"
)

// callKinds makes one call of each kind, ending in whatever status the
// backend gives it, and returns what the client got.
var callKinds = map[string]func(context.Context, testgrpc.TestServiceClient, ...grpc.CallOption) ([]string, error){
	"unary": func(ctx context.Context, client testgrpc.TestServiceClient, opts ...grpc.CallOption) ([]string, error) {
		resp, err := client.UnaryCall(ctx, echoRequest("one"), opts...)
		if err != nil {
			return nil, err
		}
		return []string{string(resp.Payload.Body)}, nil
	},
	"client streaming": func(ctx context.Context, client testgrpc.TestServiceClient, opts ...grpc.CallOption) ([]string, error) {
		stream, err := client.StreamingInputCall(ctx, opts...)
		if err != nil {
			return nil, err
		}
		for _, text := range []string{"one", "two", "three"} {
			if err := stream.Send(&testgrpc.StreamingInputCallRequest{Payload: payload(text)}); err != nil {
				break // CloseAndRecv has the status
			}
		}
		resp, err := stream.CloseAndRecv()
		if err != nil {
			return nil, err
		}
		return []string{fmt.Sprint(resp.AggregatedPayloadSize)}, nil
	},
	"server streaming": func(ctx context.Context, client testgrpc.TestServiceClient, opts ...grpc.CallOption) ([]string, error) {
		stream, err := client.StreamingOutputCall(ctx, duplexRequest("one"), opts...)
		if err != nil {
			return nil, err
		}
		return receiveAll(stream)
	},
	"two-way streaming": func(ctx context.Context, client testgrpc.TestServiceClient, opts ...grpc.CallOption) ([]string, error) {
		stream, err := client.FullDuplexCall(ctx, opts...)
		if err != nil {
			return nil, err
		}
		for _, text := range []string{"one", "two", "three"} {
			if err := stream.Send(duplexRequest(text)); err != nil {
				break
			}
		}
		stream.CloseSend()
		return receiveAll(stream)
	},
}

func receiveAll(stream interface {
	Recv() (*testgrpc.StreamingOutputCallResponse, error)
}) ([]string, error) {
	var got []string
	for {
		resp, err := stream.Recv()
		if err == io.EOF {
			return got, nil
		}
		if err != nil {
			return got, err
		}
		got = append(got, string(resp.Payload.Body))
	}
}

// answerAll makes a backend answer every kind of call with two or so messages
// and metadata around them, ending with err.
func answerAll(err error) func(*testBackend) {
	decorate := func(stream grpc.ServerStream) {
		stream.SetHeader(metadata.Pairs("x-header", "a", "x-header", "b", "x-header-bin", "\x00\xff", "x-both", "header", "te", "x", "proxy-authenticate", "y", "proxy-authorization", "z"))
		stream.SetTrailer(metadata.Pairs("x-trailer", "c", "x-trailer", "d", "x-trailer-bin", "\x01\xfe", "x-both", "trailer"))
	}
	return func(b *testBackend) {
		b.unary = func(ctx context.Context, req *testgrpc.SimpleRequest) (*testgrpc.SimpleResponse, error) {
			grpc.SetHeader(ctx, metadata.Pairs("x-header", "a", "x-header", "b", "x-header-bin", "\x00\xff", "x-both", "header", "te", "x", "proxy-authenticate", "y", "proxy-authorization", "z"))
			grpc.SetTrailer(ctx, metadata.Pairs("x-trailer", "c", "x-trailer", "d", "x-trailer-bin", "\x01\xfe", "x-both", "trailer"))
			return &testgrpc.SimpleResponse{Payload: req.Payload}, err
		}
		b.clientStream = func(stream grpc.ClientStreamingServer[testgrpc.StreamingInputCallRequest, testgrpc.StreamingInputCallResponse]) error {
			decorate(stream)
			total := 0
			for {
				req, rerr := stream.Recv()
				if rerr == io.EOF {
					break
				}
				if rerr != nil {
					return rerr
				}
				total += len(req.Payload.Body)
			}
			if err != nil {
				return err
			}
			return stream.SendAndClose(&testgrpc.StreamingInputCallResponse{AggregatedPayloadSize: int32(total)})
		}
		b.serverStream = func(req *testgrpc.StreamingOutputCallRequest, stream grpc.ServerStreamingServer[testgrpc.StreamingOutputCallResponse]) error {
			decorate(stream)
			for _, text := range []string{"first", "second"} {
				if serr := stream.Send(&testgrpc.StreamingOutputCallResponse{Payload: payload(text)}); serr != nil {
					return serr
				}
			}
			return err
		}
		b.duplex = func(stream grpc.BidiStreamingServer[testgrpc.StreamingOutputCallRequest, testgrpc.StreamingOutputCallResponse]) error {
			decorate(stream)
			for {
				req, rerr := stream.Recv()
				if rerr == io.EOF {
					return err
				}
				if rerr != nil {
					return rerr
				}
				if serr := stream.Send(&testgrpc.StreamingOutputCallResponse{Payload: req.Payload}); serr != nil {
					return serr
				}
			}
		}
	}
}

func detailedError(t *testing.T) error {
	st, err := status.New(codes.FailedPrecondition, "naïve: 100% wrong\nsecond line").WithDetails(
		&testgrpc.EchoStatus{Code: 7, Message: "a detail"},
		payload(strings.Repeat("d", 3000)),
	)
	require.NoError(t, err)
	return st.Err()
}

// A call through the edge must be what a direct one is, on both sides.
func TestEdge_CallsAreAsDirectOnes(t *testing.T) {
	for name, want := range map[string]error{"ok": nil, "error with details": detailedError(t)} {
		backend := startBackend(t, answerAll(want))
		edge := startEdge(t, backendConfig(backend.Addr().String()))
		direct := testgrpc.NewTestServiceClient(dialTest(t, backend.Addr().String()))

		for kind, call := range callKinds {
			t.Run(name+"/"+kind, func(t *testing.T) {
				ctx := metadata.AppendToOutgoingContext(testContext(t),
					"x-meta", "1", "x-meta", "2", "x-meta-bin", "\x00\x01\xff",
					"forwarded", "for=1.2.3.4", "x-forwarded-host", "host.example", "x-forwarded-proto", "https",
					"proxy-authorization", "kept", "authorization", "kept too", "accept-encoding", "br",
				)
				type result struct {
					got             []string
					err             error
					header, trailer metadata.MD
					backend         metadata.MD
				}
				run := func(client testgrpc.TestServiceClient) (r result) {
					before := len(backend.received())
					r.got, r.err = call(ctx, client, grpc.Header(&r.header), grpc.Trailer(&r.trailer))
					require.Len(t, backend.received(), before+1)
					r.backend = backend.received()[before]
					return r
				}
				viaDirect, viaEdge := run(direct), run(edge.client)

				require.Equal(t, viaDirect.got, viaEdge.got)
				if want == nil {
					require.NoError(t, viaEdge.err)
					require.NotEmpty(t, viaEdge.got)
				} else {
					require.True(t, proto.Equal(status.Convert(want).Proto(), status.Convert(viaEdge.err).Proto()), viaEdge.err)
					require.Len(t, status.Convert(viaEdge.err).Details(), 2)
				}
				require.Equal(t, viaDirect.header, viaEdge.header)
				require.Equal(t, viaDirect.trailer, viaEdge.trailer)
				require.Contains(t, viaEdge.trailer, "x-trailer-bin")

				require.Equal(t, []string{backend.Addr().String()}, viaEdge.backend.Get(":authority"))
				require.True(t, strings.HasPrefix(viaEdge.backend.Get("user-agent")[0], testUserAgent))
				require.Equal(t, viaDirect.backend, viaEdge.backend)
			})
		}
		edge.requireNothingLeft(t, backend.wireListener)
	}
}

func TestEdge_ClientAddressIsTheOnlyForwardedForEntry(t *testing.T) {
	backend := startBackend(t, answerAll(nil))
	edge := startEdge(t, backendConfig(backend.Addr().String()))

	for kind, call := range callKinds {
		t.Run(kind, func(t *testing.T) {
			before := len(backend.received())
			// The load balancer's entry is the last; everything before it is
			// the app's to choose, in as many headers as it likes.
			_, err := call(metadata.AppendToOutgoingContext(testContext(t),
				"X-Forwarded-For", "198.51.100.1, 198.51.100.2",
				"x-forwarded-for", "198.51.100.3",
				"x-forwarded-for", "",
			), edge.client)
			require.NoError(t, err)
			received := backend.received()[before:]
			require.Len(t, received, 1)
			require.Equal(t, []string{testClientAddr}, received[0].Get("x-forwarded-for"))
		})
	}
}

func TestEdge_UnreadableClientAddressIsRefused(t *testing.T) {
	const secret = "not-an-address-198.51.100.9"
	backend := startBackend(t, answerAll(nil))
	edge := startEdge(t, backendConfig(backend.Addr().String()))

	var refused uint64
	for name, forwardedFor := range map[string]string{"missing": "", "unreadable": secret} {
		client := testgrpc.NewTestServiceClient(dialTestAs(t, edge.address, insecure.NewCredentials(), forwardedFor))
		for kind, call := range callKinds {
			t.Run(name+"/"+kind, func(t *testing.T) {
				_, err := call(testContext(t), client)
				require.Equal(t, codes.Internal, status.Code(err), err)
				require.NotContains(t, err.Error(), secret)
				refused++
			})
		}
	}
	require.Empty(t, backend.received())
	require.Empty(t, backend.accepted())
	require.Eventually(t, func() bool { return edge.metrics.count("Edge/Calls/(none)/Internal") == refused }, waitFor, tick)
	require.Equal(t, refused, edge.metrics.count(unreadableAddrMetric))

	logged := edge.logs.FilterMessageSnippet("client address can't be read")
	require.EqualValues(t, refused, logged.Len())
	for _, entry := range logged.All() {
		require.Equal(t, zap.ErrorLevel, entry.Level)
		require.NotContains(t, fmt.Sprint(entry.Message, entry.ContextMap()), "198.51")
	}
}

func TestEdge_ResolverCanReadTheConnection(t *testing.T) {
	backend := startBackend(t, nil)
	edge := startEdgeWith(t, backendConfig(backend.Addr().String()), func(ctx context.Context) (netip.Addr, error) {
		p, ok := peer.FromContext(ctx)
		if !ok {
			return netip.Addr{}, errors.New("no peer")
		}
		addr, err := netip.ParseAddrPort(p.Addr.String())
		return addr.Addr(), err
	})
	_, err := edge.client.UnaryCall(testContext(t), echoRequest("hello"))
	require.NoError(t, err)
	require.Equal(t, []string{"127.0.0.1"}, backend.received()[0].Get("x-forwarded-for"))
}

func TestEdge_ResolverGivingNothingOrPanickingIsRefused(t *testing.T) {
	backend := startBackend(t, nil)
	for name, resolver := range map[string]func(context.Context) (netip.Addr, error){
		"no address": func(context.Context) (netip.Addr, error) { return netip.Addr{}, nil },
		"panic":      func(context.Context) (netip.Addr, error) { panic("198.51.100.9") },
	} {
		t.Run(name, func(t *testing.T) {
			edge := startEdgeWith(t, backendConfig(backend.Addr().String()), resolver)
			_, err := edge.client.UnaryCall(testContext(t), echoRequest("hello"))
			require.Equal(t, codes.Internal, status.Code(err), err)
			require.Empty(t, backend.received())
			for _, entry := range edge.logs.All() {
				require.NotContains(t, fmt.Sprint(entry.Message, entry.ContextMap()), "198.51.100.9")
			}
		})
	}
}

// Such a call is answered with headers alone, which must also leave the edge
// as headers alone, or the client reports INTERNAL. Getting that wrong shows
// only some of the time, hence the many calls.
func TestEdge_ErrorWithNoReplyMessage(t *testing.T) {
	want := detailedError(t)
	backend := startBackend(t, func(b *testBackend) {
		b.unary = func(context.Context, *testgrpc.SimpleRequest) (*testgrpc.SimpleResponse, error) { return nil, want }
		b.clientStream = func(grpc.ClientStreamingServer[testgrpc.StreamingInputCallRequest, testgrpc.StreamingInputCallResponse]) error {
			return want
		}
		b.serverStream = func(*testgrpc.StreamingOutputCallRequest, grpc.ServerStreamingServer[testgrpc.StreamingOutputCallResponse]) error {
			return want
		}
		b.duplex = func(grpc.BidiStreamingServer[testgrpc.StreamingOutputCallRequest, testgrpc.StreamingOutputCallResponse]) error {
			return want
		}
	})
	edge := startEdge(t, backendConfig(backend.Addr().String()))

	for kind, call := range callKinds {
		t.Run(kind, func(t *testing.T) {
			ctx := testContext(t)
			var group sync.WaitGroup
			for range 10 {
				group.Go(func() {
					for range 50 {
						_, err := call(ctx, edge.client)
						if !proto.Equal(status.Convert(want).Proto(), status.Convert(err).Proto()) {
							t.Errorf("got %v", err)
							return
						}
					}
				})
			}
			group.Wait()
		})
	}
	edge.requireNothingLeft(t, backend.wireListener)
}

func TestEdge_BackendEndsATwoWayStreamFirst(t *testing.T) {
	for name, want := range map[string]error{"ok": nil, "error": detailedError(t)} {
		t.Run(name, func(t *testing.T) {
			backend := startBackend(t, func(b *testBackend) {
				b.duplex = func(stream grpc.BidiStreamingServer[testgrpc.StreamingOutputCallRequest, testgrpc.StreamingOutputCallResponse]) error {
					req, err := stream.Recv()
					if err != nil {
						return err
					}
					if err := stream.Send(&testgrpc.StreamingOutputCallResponse{Payload: req.Payload}); err != nil {
						return err
					}
					return want
				}
			})
			edge := startEdge(t, backendConfig(backend.Addr().String()))
			for range 50 {
				stream := openStream(t, testContext(t), edge.client)
				_, err := stream.Recv() // the client's side is still open
				if want == nil {
					require.Equal(t, io.EOF, err)
				} else {
					require.True(t, proto.Equal(status.Convert(want).Proto(), status.Convert(err).Proto()), err)
				}
			}
			edge.requireNothingLeft(t, backend.wireListener)
		})
	}
}

func TestEdge_AnswersArriveAsTheyAreSent(t *testing.T) {
	proceed := make(chan struct{})
	backend := startBackend(t, func(b *testBackend) {
		b.serverStream = func(_ *testgrpc.StreamingOutputCallRequest, stream grpc.ServerStreamingServer[testgrpc.StreamingOutputCallResponse]) error {
			stream.SendHeader(metadata.Pairs("x-header", "early"))
			<-proceed
			stream.Send(&testgrpc.StreamingOutputCallResponse{Payload: payload("first")})
			<-proceed
			return nil
		}
	})
	edge := startEdge(t, backendConfig(backend.Addr().String()))
	stream, err := edge.client.StreamingOutputCall(testContext(t), duplexRequest(""))
	require.NoError(t, err)
	header, err := stream.Header()
	require.NoError(t, err)
	require.Equal(t, []string{"early"}, header.Get("x-header"))
	proceed <- struct{}{}
	resp, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, "first", string(resp.Payload.Body))
	proceed <- struct{}{}
	_, err = stream.Recv()
	require.Equal(t, io.EOF, err)
}

func TestEdge_LargeMessages(t *testing.T) {
	backend := startBackend(t, nil)
	edge := startEdge(t, backendConfig(backend.Addr().String()))
	body := bytes.Repeat([]byte("0123456789abcdef"), 3<<16) // 3 MB
	var group sync.WaitGroup
	for range 8 {
		group.Go(func() {
			resp, err := edge.client.UnaryCall(testContext(t), &testgrpc.SimpleRequest{Payload: &testgrpc.Payload{Body: body}})
			if err != nil || !bytes.Equal(body, resp.Payload.Body) {
				t.Errorf("not echoed: %v", err)
			}
		})
	}
	group.Wait()
}

func TestEdge_CancellationReachesTheBackend(t *testing.T) {
	started, cancelled := make(chan struct{}, 2), make(chan error, 2)
	wait := func(ctx context.Context) error {
		started <- struct{}{}
		<-ctx.Done()
		cancelled <- ctx.Err()
		return status.FromContextError(ctx.Err()).Err()
	}
	backend := startBackend(t, func(b *testBackend) {
		b.unary = func(ctx context.Context, _ *testgrpc.SimpleRequest) (*testgrpc.SimpleResponse, error) {
			return nil, wait(ctx)
		}
		b.duplex = func(stream grpc.BidiStreamingServer[testgrpc.StreamingOutputCallRequest, testgrpc.StreamingOutputCallResponse]) error {
			return wait(stream.Context())
		}
	})
	edge := startEdge(t, backendConfig(backend.Addr().String()))

	for _, kind := range []string{"unary", "two-way streaming"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithCancel(testContext(t))
			errs := make(chan error, 1)
			go func() {
				_, err := callKinds[kind](ctx, edge.client)
				errs <- err
			}()
			<-started
			cancel()
			require.Equal(t, codes.Canceled, status.Code(<-errs))
			select {
			case <-cancelled:
			case <-time.After(waitFor):
				t.Fatal("the backend was never told")
			}
		})
	}

	t.Run("an open stream", func(t *testing.T) {
		ctx, cancel := context.WithCancel(testContext(t))
		stream, err := edge.client.FullDuplexCall(ctx)
		require.NoError(t, err)
		<-started
		cancel()
		<-cancelled
		_, err = stream.Recv()
		require.Equal(t, codes.Canceled, status.Code(err))
	})

	t.Run("the app's connection is lost", func(t *testing.T) {
		conn := dialTest(t, edge.address)
		_, err := testgrpc.NewTestServiceClient(conn).FullDuplexCall(testContext(t))
		require.NoError(t, err)
		<-started
		conn.Close()
		<-cancelled
	})
	edge.requireNothingLeft(t, backend.wireListener)
	require.Eventually(t, func() bool { return edge.metrics.count("Edge/Calls/backend/Canceled") == 4 }, waitFor, tick)
}

func TestEdge_DeadlineReachesTheBackend(t *testing.T) {
	deadlines := make(chan time.Duration, 1)
	backend := startBackend(t, func(b *testBackend) {
		b.unary = func(ctx context.Context, _ *testgrpc.SimpleRequest) (*testgrpc.SimpleResponse, error) {
			deadline, _ := ctx.Deadline()
			deadlines <- time.Until(deadline)
			return &testgrpc.SimpleResponse{}, nil
		}
	})
	edge := startEdge(t, backendConfig(backend.Addr().String()))
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	_, err := edge.client.UnaryCall(ctx, echoRequest(""))
	require.NoError(t, err)
	require.InDelta(t, time.Minute, <-deadlines, float64(5*time.Second))
}

// The client here sends a deadline but doesn't keep it itself, so what it
// gets is what the backend made of it.
func TestEdge_BackendEnforcesTheDeadline(t *testing.T) {
	backend := startBackend(t, func(b *testBackend) {
		b.duplex = func(stream grpc.BidiStreamingServer[testgrpc.StreamingOutputCallRequest, testgrpc.StreamingOutputCallResponse]) error {
			stream.SendHeader(nil)
			<-stream.Context().Done()
			return status.FromContextError(stream.Context().Err()).Err()
		}
	})
	edge := startEdge(t, backendConfig(backend.Addr().String()))
	body, _ := io.Pipe()
	resp := rawCall(t, edge.address, duplexMethod, body, func(r *http.Request) { r.Header.Set("grpc-timeout", "100m") })
	_, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, "4", resp.Trailer.Get("Grpc-Status"))
}

// 500 streams opened at once and held, and the limit watched from the
// backend's side of its connections.
func TestEdge_MoreStreamsThanOneConnectionTakes(t *testing.T) {
	const streams = 500
	for name, opts := range map[string][]grpc.ServerOption{
		"the backend announces 128":  {grpc.MaxConcurrentStreams(128)},
		"the backend announces none": nil,
	} {
		t.Run(name, func(t *testing.T) {
			backend := startBackend(t, nil, opts...)
			edge := startEdge(t, backendConfig(backend.Addr().String()))
			ctx := testContext(t)

			var group sync.WaitGroup
			held := make([]duplexStream, streams)
			for i := range streams {
				group.Go(func() {
					stream, err := edge.client.FullDuplexCall(ctx)
					if err == nil {
						err = stream.Send(duplexRequest("open"))
					}
					if err == nil {
						_, err = stream.Recv()
					}
					if err != nil {
						t.Errorf("stream %d: %v", i, err)
						return
					}
					held[i] = stream
				})
			}
			group.Wait()
			require.False(t, t.Failed())
			require.Equal(t, streams, backend.openStreams())
			require.LessOrEqual(t, backend.maxStreams(), 128)
			require.LessOrEqual(t, len(backend.accepted()), 5, "a burst should share its dials")

			_, err := edge.client.UnaryCall(ctx, echoRequest("one more"))
			require.NoError(t, err)
			for _, stream := range held {
				echo(t, stream, "still open")
			}

			for _, stream := range held {
				require.NoError(t, stream.CloseSend())
			}
			for _, stream := range held {
				_, err := stream.Recv()
				require.Equal(t, io.EOF, err)
			}
			edge.requireNothingLeft(t, backend.wireListener)
			require.LessOrEqual(t, backend.maxStreams(), 128)
		})
	}
}

func TestEdge_UnmatchedMethod(t *testing.T) {
	backend := startBackend(t, nil)
	config := backendConfig(backend.Addr().String())
	config.Routes = []RouteConfig{{Match: `/grpc\.testing\.TestService/Unary.*`, Endpoint: "backend"}}
	edge := startEdge(t, config)

	_, err := edge.client.UnaryCall(testContext(t), echoRequest("routed"))
	require.NoError(t, err)
	stream, err := edge.client.FullDuplexCall(testContext(t))
	require.NoError(t, err)
	_, err = stream.Recv()
	require.Equal(t, codes.Unimplemented, status.Code(err), err)
	require.Len(t, backend.received(), 1)
}

func TestEdge_RoutesToTheFirstMatch(t *testing.T) {
	first, second := startBackend(t, nil), startBackend(t, answerAll(nil))
	edge := startEdge(t, Config{
		Endpoints: []EndpointConfig{{Name: "first", Address: first.Addr().String()}, {Name: "second", Address: second.Addr().String()}},
		Routes:    []RouteConfig{{Match: `.*/UnaryCall`, Endpoint: "first"}, {Match: `.*`, Endpoint: "second"}},
	})
	for _, call := range callKinds {
		_, err := call(testContext(t), edge.client)
		require.NoError(t, err)
	}
	require.Len(t, first.received(), 1)
	require.Len(t, second.received(), 3)
	require.Eventually(t, func() bool {
		return edge.metrics.count("Edge/Calls/first/OK") == 1 && edge.metrics.count("Edge/Calls/second/OK") == 3
	}, waitFor, tick)
}

// Paths gRPC clients don't send, with a route that takes everything.
func TestEdge_MalformedPathsAreNeverForwarded(t *testing.T) {
	backend := startBackend(t, nil)
	config := backendConfig(backend.Addr().String())
	config.Routes = []RouteConfig{{Match: `(?s).*`, Endpoint: "backend"}}
	edge := startEdge(t, config)

	for _, path := range []string{
		"/", "//", "/a", "/a.B/", "/a.B/C/", "/a.B/C/D", "//a.B/C", "/a.B//C", "/a.B/C?x=1", "/a.B/C?",
		"/a.B/%43", "/a%2eB/C", "/a.B%2fC", "/../a.B/C", "/a.B/../C", "/a..B/C", "/.a.B/C", "/a.B./C", "/a-b.B/C", "/a.B/C;x",
		"/grpc.health.v1.Health/Check/", "/grpc.health.v1.Health%2FCheck",
	} {
		t.Run(path, func(t *testing.T) {
			resp := rawCall(t, edge.address, path, http.NoBody, nil)
			require.Equal(t, http.StatusOK, resp.StatusCode)
			require.Equal(t, "12", resp.Header.Get("Grpc-Status"))
		})
	}
	t.Run("not a POST", func(t *testing.T) {
		resp := rawCall(t, edge.address, unaryMethod, http.NoBody, func(r *http.Request) { r.Method = http.MethodGet })
		require.Equal(t, "12", resp.Header.Get("Grpc-Status"))
	})
	require.Empty(t, backend.received())
}

// An internal RPC, checked as the real ones are, that a broad route reaches.
func TestEdge_InternalKeyNeverReachesABackend(t *testing.T) {
	const key = "internal-key"
	authenticator := internalrpc.NewAuthenticator(key)
	internal := func(ctx context.Context) error {
		if ok, err := authenticator.Allow(ctx); err != nil || !ok {
			return status.Error(codes.PermissionDenied, "denied")
		}
		return nil
	}
	backend := startBackend(t, func(b *testBackend) {
		b.unary = func(ctx context.Context, _ *testgrpc.SimpleRequest) (*testgrpc.SimpleResponse, error) {
			return &testgrpc.SimpleResponse{Payload: payload("let in")}, internal(ctx)
		}
		b.duplex = func(stream grpc.BidiStreamingServer[testgrpc.StreamingOutputCallRequest, testgrpc.StreamingOutputCallResponse]) error {
			return internal(stream.Context())
		}
	}, grpc.ChainUnaryInterceptor(ocp_headers.UnaryServerInterceptor()), grpc.ChainStreamInterceptor(ocp_headers.StreamServerInterceptor()))
	config := backendConfig(backend.Addr().String())
	config.Routes = []RouteConfig{{Match: `.*`, Endpoint: "backend"}}
	edge := startEdge(t, config)

	direct := testgrpc.NewTestServiceClient(dialTest(t, backend.Addr().String()))

	for _, kind := range []string{"unary", "two-way streaming"} {
		ctx := metadata.AppendToOutgoingContext(testContext(t), internalrpc.APIKeyHeaderName, key)
		_, err := callKinds[kind](ctx, direct)
		require.NoError(t, err, "the key is good without the edge in between")

		before := len(backend.received())
		for _, headers := range [][]string{
			{internalrpc.APIKeyHeaderName, key},
			{strings.ToUpper(internalrpc.APIKeyHeaderName), key},
			{internalrpc.APIKeyHeaderName, key, internalrpc.APIKeyHeaderName, key},
		} {
			_, err := callKinds[kind](metadata.AppendToOutgoingContext(testContext(t), headers...), edge.client)
			require.Equal(t, codes.PermissionDenied, status.Code(err), err)
		}
		require.Len(t, backend.received(), before+3)
		for _, md := range backend.received()[before:] {
			require.Empty(t, md.Get(internalrpc.APIKeyHeaderName))
		}
	}
}

// What a request's trailers carry is metadata to some servers.
func TestEdge_RequestTrailersAreDropped(t *testing.T) {
	trailers := make(chan http.Header, 1)
	address := startHTTPBackend(t, func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		trailers <- r.Trailer.Clone()
		Refuse(w, codes.NotFound, "")
	})
	edge := startEdge(t, backendConfig(address))
	rawCall(t, edge.address, unaryMethod, io.MultiReader(strings.NewReader("body")), func(r *http.Request) {
		r.Trailer = http.Header{"X-Forwarded-For": {"198.51.100.1"}, http.CanonicalHeaderKey(internalrpc.APIKeyHeaderName): {"key"}}
	})
	require.Empty(t, <-trailers)
}

func TestEdge_UnreachableBackend(t *testing.T) {
	lis := newWireListener(t)
	lis.Close()
	edge := startEdge(t, backendConfig(lis.Addr().String()))
	for kind, call := range callKinds {
		t.Run(kind, func(t *testing.T) {
			_, err := call(testContext(t), edge.client)
			require.Equal(t, codes.Unavailable, status.Code(err), err)
			require.NotContains(t, err.Error(), "127.0.0.1")
		})
	}
	edge.requireNothingLeft(t)
}

func TestEdge_BackendLostMidStream(t *testing.T) {
	backend := startBackend(t, func(b *testBackend) {
		b.unary = func(ctx context.Context, _ *testgrpc.SimpleRequest) (*testgrpc.SimpleResponse, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}
	})
	edge := startEdge(t, backendConfig(backend.Addr().String()))
	ctx := testContext(t)
	var streams []duplexStream
	for range 20 {
		streams = append(streams, openStream(t, ctx, edge.client))
	}
	unary := make(chan error, 1)
	go func() {
		_, err := edge.client.UnaryCall(ctx, echoRequest(""))
		unary <- err
	}()
	require.Eventually(t, func() bool { return backend.openStreams() == 21 }, waitFor, tick)

	for _, conn := range backend.accepted() {
		conn.Close()
	}
	for _, stream := range streams {
		_, err := stream.Recv()
		require.Equal(t, codes.Unavailable, status.Code(err), err)
	}
	require.Equal(t, codes.Unavailable, status.Code(<-unary))
	edge.requireNothingLeft(t)

	// The backend is still there, and the next call finds it again.
	openStream(t, ctx, edge.client)
	require.Eventually(t, func() bool { return edge.metrics.count("Edge/Calls/backend/Unavailable") == 21 }, waitFor, tick)
}

// A stream reset by the backend gets the code it has on a direct connection,
// before the answer's headers and after them.
func TestEdge_BackendResetsAStream(t *testing.T) {
	address := startHTTPBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("x-when") == "after" {
			w.Header().Set("Content-Type", grpcContentType)
			w.(http.Flusher).Flush()
		}
		panic(http.ErrAbortHandler)
	})
	edge := startEdge(t, backendConfig(address))
	for _, when := range []string{"before", "after"} {
		for _, client := range []testgrpc.TestServiceClient{edge.client, testgrpc.NewTestServiceClient(dialTest(t, address))} {
			_, err := callKinds["two-way streaming"](metadata.AppendToOutgoingContext(testContext(t), "x-when", when), client)
			require.Equal(t, codes.Internal, status.Code(err), err)
		}
	}
}

// A load balancer with no backend answers in HTTP, which clients understand
// as they do on a direct connection.
func TestEdge_PlainHTTPAnswersPassThrough(t *testing.T) {
	address := startHTTPBackend(t, func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "<html>no targets</html>", http.StatusServiceUnavailable)
	})
	edge := startEdge(t, backendConfig(address))
	_, direct := testgrpc.NewTestServiceClient(dialTest(t, address)).UnaryCall(testContext(t), echoRequest(""))
	_, err := edge.client.UnaryCall(testContext(t), echoRequest(""))
	require.Equal(t, codes.Unavailable, status.Code(err), err)
	require.Equal(t, direct.Error(), err.Error())
	require.Eventually(t, func() bool { return edge.metrics.count("Edge/Calls/backend/Unavailable") == 1 }, waitFor, tick)
}

// A backend that says beforehand which trailers it will send, one of them by
// the name of a header.
func TestEdge_AnnouncedTrailersStayTrailers(t *testing.T) {
	address := startHTTPBackend(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", grpcContentType)
		w.Header().Set("Trailer", "Grpc-Status, X-Both")
		w.Header().Set("X-Both", "header")
		w.(http.Flusher).Flush()
		w.Header().Set("Grpc-Status", "5")
		w.Header().Set("X-Both", "trailer")
	})
	edge := startEdge(t, backendConfig(address))
	resp := rawCall(t, edge.address, unaryMethod, http.NoBody, nil)
	_, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, []string{"header"}, resp.Header.Values("X-Both"))
	require.Equal(t, []string{"trailer"}, resp.Trailer.Values("X-Both"))
	require.Equal(t, "5", resp.Trailer.Get("Grpc-Status"))
}

func TestEdge_HealthCheck(t *testing.T) {
	backend := startBackend(t, nil)
	config := backendConfig(backend.Addr().String())
	config.Routes = []RouteConfig{{Match: `.*`, Endpoint: "backend"}}
	edge := startEdge(t, config)

	// A load balancer's check doesn't come through it: no x-forwarded-for.
	client := grpc_health_v1.NewHealthClient(dialTestAs(t, edge.address, insecure.NewCredentials(), ""))
	for _, service := range []string{"", "flipcash.chat.v1.Chat"} {
		resp, err := client.Check(testContext(t), &grpc_health_v1.HealthCheckRequest{Service: service})
		require.NoError(t, err)
		require.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, resp.Status)
	}
	stream, err := client.Watch(testContext(t), &grpc_health_v1.HealthCheckRequest{})
	require.NoError(t, err)
	_, err = stream.Recv()
	require.Equal(t, codes.Unimplemented, status.Code(err), err)
	_, err = client.List(testContext(t), &grpc_health_v1.HealthListRequest{})
	require.Equal(t, codes.Unimplemented, status.Code(err), err)
	require.Empty(t, backend.received())
	edge.metrics.mu.Lock()
	defer edge.metrics.mu.Unlock()
	for name := range edge.metrics.counts {
		require.NotContains(t, name, "Edge/Calls/")
	}
}

func TestEdge_MetricsNameOnlyKnownCodes(t *testing.T) {
	address := startHTTPBackend(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", grpcContentType)
		w.Header().Set("Grpc-Status", r.Header.Get("x-status"))
	})
	edge := startEdge(t, backendConfig(address))
	for value, name := range map[string]string{"0": "OK", "5": "NotFound", "16": "Unauthenticated", "17": "Other", "99999": "Other", "-1": "Other", "junk": "Other"} {
		before := edge.metrics.count("Edge/Calls/backend/" + name)
		rawCall(t, edge.address, unaryMethod, http.NoBody, func(r *http.Request) { r.Header.Set("x-status", value) })
		require.Eventually(t, func() bool { return edge.metrics.count("Edge/Calls/backend/"+name) == before+1 }, waitFor, tick, value)
	}
	edge.metrics.mu.Lock()
	defer edge.metrics.mu.Unlock()
	for _, prefix := range []string{"Edge/Calls/", "Edge/Duration/"} {
		names := 0
		for k := range edge.metrics.counts {
			if strings.HasPrefix(k, prefix) {
				names++
			}
		}
		for k := range edge.metrics.durations {
			if strings.HasPrefix(k, prefix) {
				names++
			}
		}
		require.Equal(t, 4, names)
	}
}

func TestEdge_Checks(t *testing.T) {
	backend := startBackend(t, nil)
	var order []string
	named := func(name string) func(http.Handler) http.Handler {
		return func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				order = append(order, name)
				next.ServeHTTP(w, r)
			})
		}
	}
	var seen Call
	edge := startEdge(t, backendConfig(backend.Addr().String()), WithChecks(named("first"), named("second")), WithChecks(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			order = append(order, "third")
			seen, _ = CallFromContext(r.Context())
			require.Equal(t, []string{testClientAddr}, r.Header.Values("x-forwarded-for"))
			switch r.Header.Get("x-do") {
			case "refuse":
				Refuse(w, codes.ResourceExhausted, "slow down: 100%")
				return
			case "refuse with OK":
				Refuse(w, codes.OK, "")
				return
			case "panic":
				panic(r.Header.Get("x-secret"))
			case "lose the context":
				next.ServeHTTP(w, r.WithContext(context.Background()))
				return
			case "tamper":
				r.Header.Set("x-forwarded-for", "198.51.100.1")
				r.Header.Set(internalrpc.APIKeyHeaderName, "key")
				r.Header["x-forwarded-for"] = []string{"198.51.100.2"}
				r.Header["X-FORWARDED-FOR"] = []string{"198.51.100.3"}
				r.Header[internalrpc.APIKeyHeaderName] = []string{"key"}
				r.Header.Set("x-added", "by a check")
				r.URL.Path = duplexMethod
				r.RequestURI = duplexMethod
				r.Method = http.MethodGet
			}
			next.ServeHTTP(w, r)
		})
	}))
	call := func(do string) error {
		order = nil
		ctx := metadata.AppendToOutgoingContext(testContext(t), "x-do", do, "x-secret", "do-not-log")
		_, err := edge.client.UnaryCall(ctx, echoRequest("hello"))
		return err
	}

	require.NoError(t, call("pass"))
	require.Equal(t, []string{"first", "second", "third"}, order)
	require.Equal(t, Call{Method: unaryMethod, ClientAddr: netip.MustParseAddr(testClientAddr)}, seen)

	require.NoError(t, call("tamper"))
	require.Len(t, backend.received(), 2)
	require.Equal(t, []string{testClientAddr}, backend.received()[1].Get("x-forwarded-for"))
	require.Equal(t, []string{"by a check"}, backend.received()[1].Get("x-added"))
	require.Empty(t, backend.received()[1].Get(internalrpc.APIKeyHeaderName))

	err := call("refuse")
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	require.Equal(t, "slow down: 100%", status.Convert(err).Message())
	require.Equal(t, codes.Internal, status.Code(call("refuse with OK")))
	require.Equal(t, codes.Internal, status.Code(call("panic")))
	require.Equal(t, codes.Internal, status.Code(call("lose the context")))
	require.Len(t, backend.received(), 2)

	require.Equal(t, 1, edge.logs.FilterMessageSnippet("panicked").Len())
	for _, entry := range edge.logs.All() {
		require.NotContains(t, fmt.Sprint(entry.Message, entry.ContextMap()), "do-not-log")
	}
	edge.requireNothingLeft(t, backend.wireListener)
}

type panickingWriter struct{ http.ResponseWriter }

func (w panickingWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (panickingWriter) Write([]byte) (int, error)     { panic("writing") }

// A panic while an answer is being copied, here from a writer a check put in
// front of the real one.
func TestEdge_PanicWhileAnsweringLeavesNothingBehind(t *testing.T) {
	address := startHTTPBackend(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", grpcContentType)
		w.Write([]byte("an answer"))
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	})
	edge := startEdge(t, backendConfig(address), WithChecks(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(panickingWriter{w}, r)
		})
	}))
	for range 5 {
		_, err := callKinds["two-way streaming"](testContext(t), edge.client)
		require.Equal(t, codes.Internal, status.Code(err), err)
	}
	require.Equal(t, 5, edge.logs.FilterMessageSnippet("panicked").Len())
	edge.requireNothingLeft(t)
}

// An app that doesn't read its stream holds up nobody else on the connection
// it shares with them, nor do calls a backend doesn't take in.
func TestEdge_SlowCallsDontStallOthers(t *testing.T) {
	backend := startBackend(t, func(b *testBackend) {
		// Sends without end and never receives.
		b.duplex = func(stream grpc.BidiStreamingServer[testgrpc.StreamingOutputCallRequest, testgrpc.StreamingOutputCallResponse]) error {
			for {
				if err := stream.Send(&testgrpc.StreamingOutputCallResponse{Payload: &testgrpc.Payload{Body: make([]byte, 32<<10)}}); err != nil {
					return err
				}
			}
		}
	}, grpc.InitialWindowSize(64<<10)) // which also keeps it from growing
	edge := startEdge(t, backendConfig(backend.Addr().String()))
	ctx, cancel := context.WithCancel(testContext(t))
	defer cancel()

	// On the one connection edge.client has, as behind a load balancer. Each
	// sends until it is stopped by the window it is given, and reads nothing.
	for range 40 {
		stream, err := edge.client.FullDuplexCall(ctx)
		require.NoError(t, err)
		go func() {
			for stream.Send(&testgrpc.StreamingOutputCallRequest{Payload: &testgrpc.Payload{Body: make([]byte, 16<<10)}}) == nil {
			}
		}()
	}
	require.Eventually(t, func() bool { return backend.openStreams() == 40 }, waitFor, tick)
	time.Sleep(200 * time.Millisecond)

	for range 20 {
		start := time.Now()
		_, err := edge.client.UnaryCall(ctx, echoRequest("hello"))
		require.NoError(t, err)
		require.Less(t, time.Since(start), 5*time.Second)
	}
	cancel()
	edge.requireNothingLeft(t, backend.wireListener)
}

func TestEdge_LogsNothingOfACall(t *testing.T) {
	const secret = "123-45-6789"
	backend := startBackend(t, nil)
	edge := startEdge(t, backendConfig(backend.Addr().String()))
	ctx := metadata.AppendToOutgoingContext(testContext(t), "x-secret", secret)
	stream, err := edge.client.FullDuplexCall(ctx)
	require.NoError(t, err)
	echo(t, stream, secret)
	backend.server.Stop()
	_, err = stream.Recv()
	require.Equal(t, codes.Unavailable, status.Code(err))
	_, err = edge.client.UnaryCall(ctx, echoRequest(secret))
	require.Equal(t, codes.Unavailable, status.Code(err))

	// Connections that aren't HTTP/2, or break off in the middle of it.
	for _, junk := range []string{
		"GET /" + secret + " HTTP/1.1\r\nHost: x\r\nX-Secret: " + secret + "\r\n\r\n",
		clientPreface + "\x00\x00\x04\x03\x00\x00\x00\x00\x01\x00\x00\x00\x00" + secret,
		"PRI * HTTP/2.0\r\n\r\n" + secret,
	} {
		conn, err := net.Dial("tcp", edge.address)
		require.NoError(t, err)
		conn.Write([]byte(junk))
		conn.SetReadDeadline(time.Now().Add(waitFor))
		io.Copy(io.Discard, conn)
		conn.Close()
	}
	for _, entry := range edge.logs.All() {
		text := fmt.Sprint(entry.Message, entry.ContextMap())
		require.NotContains(t, text, secret)
		require.NotContains(t, text, testClientAddr)
	}
}

func TestErrorLog_RepeatsNothing(t *testing.T) {
	core, logs := newObserver()
	errorLog := newErrorLog(zap.New(core), "Something else")
	for _, line := range []string{
		"http: TLS handshake error from 203.0.113.7:1234: EOF",
		"http2: server connection error from 203.0.113.7:1234: PROTOCOL_ERROR",
		"http2: server: error reading preface from client 203.0.113.7:1234: 203.0.113.7",
		"http2: panic serving 203.0.113.7:1234: 203.0.113.7\ngoroutine 1",
		"http2: request header \"x: 203.0.113.7\"",
		"203.0.113.7",
	} {
		errorLog.Print(line)
	}
	errorLog.Print("http: Accept error: accept tcp: too many open files; retrying in 5ms")
	require.Equal(t, 7, logs.Len())
	for _, entry := range logs.All() {
		require.NotContains(t, fmt.Sprint(entry.Message, entry.ContextMap()), "203.0.113.7")
	}
	require.Equal(t, 1, logs.FilterMessage("Accepting connections failed").Len())
}

func TestNewServer_RefusesABadSetup(t *testing.T) {
	good := backendConfig("127.0.0.1:1")
	resolver := func(context.Context) (netip.Addr, error) { return netip.Addr{}, nil }
	build := func(config Config, opts ...Option) error {
		_, err := NewServer(zap.NewNop(), newTestMetrics(), resolver, config, opts...)
		return err
	}
	server, err := NewServer(zap.NewNop(), newTestMetrics(), resolver, good)
	require.NoError(t, err)
	require.Equal(t, 10_000, server.maxStreams)
	require.Equal(t, 10*time.Second, server.shutdownSpread)
	require.Equal(t, 10, server.shutdownWaves)
	require.Equal(t, 5*time.Second, server.spareFor)
	require.NoError(t, build(good, WithMaxStreamsPerConnection(128), WithShutdownSpread(0, 1)))
	require.NoError(t, build(good, WithMaxStreamsPerConnection(maxMaxStreams)))

	for name, opt := range map[string]Option{
		"too few incoming streams":  WithMaxStreamsPerConnection(127),
		"no incoming streams":       WithMaxStreamsPerConnection(0),
		"too many incoming streams": WithMaxStreamsPerConnection(maxMaxStreams + 1),
		"negative spread":           WithShutdownSpread(-1, 1),
		"no waves":                  WithShutdownSpread(time.Second, 0),
		"no certificate":            WithTLS(nil),
		"nil check":                 WithChecks(nil),
	} {
		require.Error(t, build(good, opt), name)
	}

	noRoutes := good
	noRoutes.Routes = nil
	require.Error(t, build(noRoutes))
	badEndpoint := backendConfig("no port")
	require.Error(t, build(badEndpoint))
	_, err = NewServer(zap.NewNop(), nil, resolver, good)
	require.Error(t, err)
	_, err = NewServer(zap.NewNop(), newTestMetrics(), nil, good)
	require.Error(t, err)

	t.Setenv("GODEBUG", "http2debug=0")
	require.NoError(t, build(good))
	for _, value := range []string{"http2debug=1", "gctrace=0,http2debug=2", "gctrace=0, http2debug=2", "http2debug=10"} {
		t.Setenv("GODEBUG", value)
		require.Error(t, build(good), value)
	}
}
