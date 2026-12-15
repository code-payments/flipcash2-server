package edge

import (
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

const (
	waitFor = 10 * time.Second
	tick    = 5 * time.Millisecond
)

// holdServer is an HTTP/2 backend that answers each request's headers at once
// and then holds the stream open until told to end it.
type holdServer struct {
	*wireListener
	server  *http.Server
	release chan struct{} // closed to end every stream
}

func newHoldServer(t *testing.T, announced int, change func(*wireListener)) *holdServer {
	s := &holdServer{wireListener: newWireListener(t), release: make(chan struct{})}
	if change != nil {
		change(s.wireListener)
	}
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	s.server = &http.Server{
		Protocols: protocols,
		HTTP2:     &http.HTTP2Config{MaxConcurrentStreams: announced},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/silent" {
				<-r.Context().Done()
				return
			}
			w.(http.Flusher).Flush()
			if r.URL.Path == "/quick" {
				return
			}
			select {
			case <-s.release:
			case <-r.Context().Done():
			}
		}),
	}
	go s.server.Serve(s.wireListener)
	t.Cleanup(func() { s.server.Close() })
	return s
}

func newPool(log *zap.Logger, maxStreams int, dial func(context.Context) (*http.ClientConn, error)) *pool {
	configs, err := validateEndpoints([]EndpointConfig{{Name: "test", Address: "localhost:1", MaxStreamsPerConnection: maxStreams}})
	if err != nil {
		panic(err)
	}
	return newEndpointPool(log, newTestMetrics(), configs["test"], dial)
}

func newTestPool(t *testing.T, address string, maxStreams int) *pool {
	dialer := newConnDialer(EndpointConfig{Name: "test", Address: address}, nil)
	p := newPool(zap.NewNop(), maxStreams, dialer.dial)
	t.Cleanup(p.Close)
	return p
}

func poolRequest(ctx context.Context, p *pool, path string) (*http.Response, error) {
	body, _ := io.Pipe() // never ends, as a stream's doesn't
	return poolRequestWith(ctx, p, path, body)
}

func poolRequestWith(ctx context.Context, p *pool, path string, body io.ReadCloser) (*http.Response, error) {
	return p.RoundTrip((&http.Request{
		Method:        http.MethodPost,
		URL:           &url.URL{Scheme: "http", Host: "test", Path: path},
		Header:        http.Header{},
		Body:          body,
		ContentLength: -1,
	}).WithContext(ctx))
}

func (p *pool) counts() (conns, calls, waiting, dialing int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, conn := range p.conns {
		calls += conn.calls
	}
	return len(p.conns), calls, p.waiting.Len(), p.dialing
}

func requireNoCalls(t *testing.T, p *pool) {
	t.Helper()
	require.Eventually(t, func() bool {
		_, calls, waiting, _ := p.counts()
		return calls == 0 && waiting == 0
	}, waitFor, tick)
}

func TestPool_BurstKeepsToTheCapAndSharesDials(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		maxStreams, announced int
		calls, limit          int
	}{
		{name: "the endpoint's cap is lower", maxStreams: 16, announced: 250, calls: 160, limit: 16},
		{name: "the peer's limit is lower", maxStreams: 128, announced: 10, calls: 100, limit: 10},
		{name: "one stream a connection", maxStreams: 1, announced: 250, calls: 20, limit: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := newHoldServer(t, tc.announced, nil)
			p := newTestPool(t, backend.Addr().String(), tc.maxStreams)

			var group sync.WaitGroup
			bodies := make(chan io.Closer, tc.calls)
			for range tc.calls {
				group.Go(func() {
					resp, err := poolRequest(t.Context(), p, "/hold")
					if err != nil {
						t.Errorf("call failed: %v", err)
						return
					}
					bodies <- resp.Body
				})
			}
			group.Wait() // no call waited for another: none has ended
			close(bodies)

			require.Equal(t, tc.calls, backend.openStreams())
			require.Equal(t, tc.limit, backend.maxStreams())
			// As many connections as the calls fill. A few more may be open
			// when the peer's limit only became known with the first.
			conns := len(backend.accepted())
			require.GreaterOrEqual(t, conns, tc.calls/tc.limit)
			require.LessOrEqual(t, conns, tc.calls/tc.limit+1)

			for body := range bodies {
				body.Close()
			}
			requireNoCalls(t, p)
			require.Eventually(t, func() bool { return backend.openStreams() == 0 }, waitFor, tick)
		})
	}
}

func TestPool_ReusesPlaces(t *testing.T) {
	backend := newHoldServer(t, 250, nil)
	p := newTestPool(t, backend.Addr().String(), 4)
	for range 50 {
		var bodies []io.Closer
		for range 4 {
			resp, err := poolRequest(t.Context(), p, "/quick")
			require.NoError(t, err)
			bodies = append(bodies, resp.Body)
		}
		for _, body := range bodies {
			body.Close()
		}
	}
	require.Len(t, backend.accepted(), 1)
}

func TestPool_CancelledCallsGiveTheirPlacesBack(t *testing.T) {
	backend := newHoldServer(t, 250, nil)
	p := newTestPool(t, backend.Addr().String(), 8)
	for range 20 {
		var group sync.WaitGroup
		ctx, cancel := context.WithCancel(t.Context())
		for range 8 {
			group.Go(func() {
				_, err := poolRequest(ctx, p, "/silent")
				if !errors.Is(err, context.Canceled) {
					t.Errorf("got %v, want a cancelled call", err)
				}
			})
		}
		require.Eventually(t, func() bool { return backend.openStreams() == 8 }, waitFor, time.Millisecond)
		cancel()
		group.Wait()
		// Go frees a reset stream's place once the peer answers its PING.
		require.Eventually(t, func() bool {
			p.mu.Lock()
			defer p.mu.Unlock()
			return p.conns[0].calls == 0 && p.conns[0].cc.InFlight() == 0
		}, waitFor, time.Millisecond)
	}
	require.Len(t, backend.accepted(), 1)
	require.LessOrEqual(t, backend.maxStreams(), 8)
}

type endless struct{}

func (endless) Read(p []byte) (int, error) { return len(p), nil }

// Once the response has begun, whatever the call is waiting for, on a
// connection where nothing else happens.
func TestPool_CancellingEndsACallInProgress(t *testing.T) {
	waiting, _ := io.Pipe()
	for name, body := range map[string]io.ReadCloser{
		"waiting for the app":  waiting,
		"waiting for the peer": io.NopCloser(endless{}), // which doesn't read it
	} {
		t.Run(name, func(t *testing.T) {
			backend := newHoldServer(t, 250, nil)
			p := newTestPool(t, backend.Addr().String(), 4)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			resp, err := poolRequestWith(ctx, p, "/hold", body)
			require.NoError(t, err)
			time.Sleep(50 * time.Millisecond)

			read := make(chan error, 1)
			go func() {
				_, err := io.ReadAll(resp.Body)
				resp.Body.Close()
				read <- err
			}()
			cancel()
			select {
			case err := <-read:
				require.Error(t, err)
			case <-time.After(waitFor):
				t.Fatal("the call went on")
			}
			requireNoCalls(t, p)
			require.Eventually(t, func() bool { return backend.openStreams() == 0 }, waitFor, tick)
		})
	}
}

// As when the handler reading the response panicked.
func TestPool_ResponseNeverClosedGivesItsPlaceBack(t *testing.T) {
	backend := newHoldServer(t, 250, nil)
	p := newTestPool(t, backend.Addr().String(), 4)
	p.idleTimeout = 100 * time.Millisecond
	for _, path := range []string{"/hold", "/quick"} {
		ctx, cancel := context.WithCancel(t.Context())
		for range 8 {
			_, err := poolRequest(ctx, p, path)
			require.NoError(t, err)
		}
		cancel()
		requireNoCalls(t, p)
	}
	require.Eventually(t, func() bool { return backend.openConns() == 0 }, waitFor, tick)
}

// A peer that never answers Go's PINGs leaves the places of reset streams
// taken. The connection must neither go over the cap nor stay open for good.
func TestPool_ClosesAConnectionWithNoCallsAndNoFreePlaces(t *testing.T) {
	backend := newHoldServer(t, 250, func(l *wireListener) { l.dropPings = true })
	p := newTestPool(t, backend.Addr().String(), 4)
	p.idleTimeout = 200 * time.Millisecond

	ctx, cancel := context.WithCancel(t.Context())
	var group sync.WaitGroup
	for range 4 {
		group.Go(func() { poolRequest(ctx, p, "/silent") })
	}
	require.Eventually(t, func() bool { return backend.openStreams() == 4 }, waitFor, time.Millisecond)
	cancel()
	group.Wait()
	requireNoCalls(t, p)

	require.Eventually(t, func() bool { return backend.openStreams() == 0 }, waitFor, time.Millisecond)
	p.mu.Lock()
	places, broken := p.conns[0].cc.InFlight(), p.conns[0].cc.Err()
	p.mu.Unlock()
	require.GreaterOrEqual(t, places, 4, "the test no longer reproduces a connection with no free places")
	require.NoError(t, broken)

	// The next call opens another connection rather than waiting.
	resp, err := poolRequest(t.Context(), p, "/hold")
	require.NoError(t, err)
	require.Len(t, backend.accepted(), 2)

	require.Eventually(t, func() bool { return backend.accepted()[0].isClosed() }, waitFor, tick)
	require.False(t, backend.accepted()[1].isClosed(), "a connection with a call was closed")
	resp.Body.Close()
	require.Eventually(t, func() bool { return backend.openConns() == 0 }, waitFor, tick)
	conns, _, _, _ := p.counts()
	require.Zero(t, conns)
}

func TestPool_ConnectionBeingClosedGetsNoNewCalls(t *testing.T) {
	backend := newHoldServer(t, 250, nil)
	p := newTestPool(t, backend.Addr().String(), 128)

	resp, err := poolRequest(t.Context(), p, "/hold")
	require.NoError(t, err)

	// The server sends GOAWAY and waits for the call, so it also stops
	// listening: take new connections to another one.
	second := newHoldServer(t, 250, nil)
	p.dial = newConnDialer(EndpointConfig{Address: second.Addr().String()}, nil).dial
	go backend.server.Shutdown(t.Context())
	require.Eventually(t, func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.conns[0].cc.Available() == 0
	}, waitFor, tick)

	for range 5 {
		other, err := poolRequest(t.Context(), p, "/quick")
		require.NoError(t, err)
		other.Body.Close()
	}
	require.Equal(t, 1, backend.accepted()[0].opened())
	require.Equal(t, 5, second.accepted()[0].opened())

	// The call on it finishes, and then it is forgotten.
	close(backend.release)
	_, err = io.ReadAll(resp.Body)
	require.NoError(t, err)
	resp.Body.Close()
	require.Eventually(t, func() bool { conns, _, _, _ := p.counts(); return conns == 1 }, waitFor, tick)
}

func TestPool_BrokenConnectionGetsNoNewCalls(t *testing.T) {
	backend := newHoldServer(t, 250, nil)
	p := newTestPool(t, backend.Addr().String(), 128)
	resp, err := poolRequest(t.Context(), p, "/hold")
	require.NoError(t, err)

	backend.accepted()[0].Close()
	_, err = io.ReadAll(resp.Body)
	require.Error(t, err)

	other, err := poolRequest(t.Context(), p, "/quick")
	require.NoError(t, err)
	other.Body.Close()
	resp.Body.Close()
	require.Len(t, backend.accepted(), 2)
	conns, _, _, _ := p.counts()
	require.Equal(t, 1, conns)
}

func TestPool_FailedDialFailsTheCallsItWasFor(t *testing.T) {
	fail := make(chan struct{})
	var dials atomic.Int32
	p := newPool(zap.NewNop(), 4, func(context.Context) (*http.ClientConn, error) {
		dials.Add(1)
		<-fail
		return nil, errors.New("connection refused")
	})
	defer p.Close()

	errs := make(chan error, 8)
	for range 8 {
		go func() {
			_, err := poolRequest(t.Context(), p, "/quick")
			errs <- err
		}()
	}
	require.Eventually(t, func() bool { _, _, waiting, dialing := p.counts(); return waiting == 8 && dialing == 2 }, waitFor, tick)
	close(fail)
	for range 8 {
		require.ErrorContains(t, <-errs, "connection refused")
	}
	require.EqualValues(t, 2, dials.Load())
}

func TestPool_PeerThatIsNotHTTP2FailsTheCall(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()
	go http.Serve(lis, http.NotFoundHandler())

	p := newTestPool(t, lis.Addr().String(), 4)
	start := time.Now()
	_, err = poolRequest(t.Context(), p, "/quick")
	require.Error(t, err)
	require.Less(t, time.Since(start), dialTimeout)
}

func TestPool_WaitsForADialNoLongerThanTheCallsContext(t *testing.T) {
	// A peer that accepts connections and never says anything.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()

	p := newTestPool(t, lis.Addr().String(), 4)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = poolRequest(ctx, p, "/quick")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(start), dialTimeout/2)
	_, _, waiting, _ := p.counts()
	require.Zero(t, waiting)
}

// A call that stopped waiting leaves its connection to the next one.
func TestPool_DialOutlivesTheCallItWasFor(t *testing.T) {
	backend := newHoldServer(t, 250, nil)
	p := newTestPool(t, backend.Addr().String(), 4)
	dial, proceed := p.dial, make(chan struct{})
	p.dial = func(ctx context.Context) (*http.ClientConn, error) {
		<-proceed
		return dial(ctx)
	}

	ctx, cancel := context.WithCancel(t.Context())
	errs := make(chan error, 1)
	go func() {
		_, err := poolRequest(ctx, p, "/quick")
		errs <- err
	}()
	require.Eventually(t, func() bool { _, _, waiting, _ := p.counts(); return waiting == 1 }, waitFor, tick)
	cancel()
	require.ErrorIs(t, <-errs, context.Canceled)

	close(proceed)
	resp, err := poolRequest(t.Context(), p, "/quick")
	require.NoError(t, err)
	resp.Body.Close()
	require.Len(t, backend.accepted(), 1)
}

func TestPool_CloseEndsCallsAndRefusesMore(t *testing.T) {
	backend := newHoldServer(t, 250, nil)
	p := newTestPool(t, backend.Addr().String(), 4)
	resp, err := poolRequest(t.Context(), p, "/hold")
	require.NoError(t, err)

	p.Close()
	_, err = io.ReadAll(resp.Body)
	require.Error(t, err)
	resp.Body.Close()
	_, err = poolRequest(t.Context(), p, "/quick")
	require.ErrorIs(t, err, errPoolClosed)
	require.Eventually(t, func() bool { return backend.openConns() == 0 }, waitFor, tick)
}

// Calls of every kind at once, with connections breaking under them: the cap
// holds throughout, and nothing is left held at the end.
func TestPool_CapHoldsUnderChurn(t *testing.T) {
	backend := newHoldServer(t, 250, nil)
	p := newTestPool(t, backend.Addr().String(), 8)

	var group sync.WaitGroup
	for range 64 {
		group.Go(func() {
			for range 40 {
				ctx, cancel := context.WithCancel(t.Context())
				switch rand.IntN(4) {
				case 0:
					if resp, err := poolRequest(ctx, p, "/quick"); err == nil {
						io.Copy(io.Discard, resp.Body)
						resp.Body.Close()
					}
				case 1:
					if resp, err := poolRequest(ctx, p, "/hold"); err == nil {
						time.Sleep(time.Duration(rand.IntN(3)) * time.Millisecond)
						resp.Body.Close()
					}
				case 2:
					time.AfterFunc(time.Duration(rand.IntN(3000))*time.Microsecond, cancel)
					if resp, err := poolRequest(ctx, p, "/silent"); err == nil {
						resp.Body.Close()
					}
				case 3:
					time.AfterFunc(time.Duration(rand.IntN(3000))*time.Microsecond, cancel)
					if resp, err := poolRequest(ctx, p, "/hold"); err == nil {
						io.Copy(io.Discard, resp.Body)
						resp.Body.Close()
					}
				}
				cancel()
			}
		})
	}
	stop := make(chan struct{})
	var breaker sync.WaitGroup
	breaker.Go(func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
				conns := backend.accepted()
				conns[rand.IntN(len(conns))].Close()
			}
		}
	})
	group.Wait()
	close(stop)
	breaker.Wait()

	require.LessOrEqual(t, backend.maxStreams(), 8)
	requireNoCalls(t, p)
	require.Eventually(t, func() bool { return backend.openStreams() == 0 }, waitFor, tick)
}
