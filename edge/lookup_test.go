package edge

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Full entries share a real ClientConn for Err. Their local counters alone
// preclude reservation. Only the tail is ever used to reserve a stream.
func lookupFixture(t testing.TB, n int, hit bool) (*pool, *poolConn) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { l.Close() })
	go func() {
		c, err := l.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		c.Write([]byte{0, 0, 0, 4, 0, 0, 0, 0, 0})
		io.Copy(io.Discard, c)
	}()
	cc, err := newConnDialer(EndpointConfig{Address: l.Addr().String()}, nil).dial(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { cc.Close() })
	p := &pool{maxStreams: 1}
	for range n {
		c := &poolConn{cc: cc, calls: 1, index: -1}
		p.conns = append(p.conns, c)
		p.refresh(c)
	}
	var tail *poolConn
	if hit {
		tail = &poolConn{cc: cc, index: -1}
		p.refresh(tail)
		p.conns = append(p.conns, tail)
	}
	return p, tail
}

func TestPoolIndexedLookup(t *testing.T) {
	t.Run("unacknowledged reset", testUnacknowledgedReset)
	t.Run("peer limit", TestPool_BurstKeepsToTheCapAndSharesDials)
	t.Run("GOAWAY", TestPool_ConnectionBeingClosedGetsNoNewCalls)
	t.Run("idle", TestPool_ClosesAConnectionWithNoCallsAndNoFreePlaces)
	t.Run("broken", TestPool_BrokenConnectionGetsNoNewCalls)
	t.Run("reset", TestPool_CancelledCallsGiveTheirPlacesBack)
	t.Run("churn", TestPool_CapHoldsUnderChurn)
	t.Run("settings", func(t *testing.T) {
		lis := newWireListener(t)
		peer := make(chan net.Conn, 1)
		go func() {
			c, err := lis.Listener.Accept()
			if err != nil {
				return
			}
			defer c.Close()
			peer <- c
			c.Write([]byte{0, 0, 6, 4, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 1})
			io.Copy(io.Discard, c)
		}()
		p := newTestPool(t, lis.Addr().String(), 4)
		p.limits.MaxConnections = 1
		first, _, err := p.acquire(t.Context(), acquisitionBudget{until: time.Now().Add(waitFor)})
		require.NoError(t, err)
		defer func() { first.cc.Release(); p.done(first) }()
		// Increase MAX_CONCURRENT_STREAMS while the only slot is held.
		socket := <-peer
		_, err = socket.Write([]byte{0, 0, 6, 4, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 2})
		require.NoError(t, err)
		require.Eventually(t, func() bool { p.mu.Lock(); defer p.mu.Unlock(); return len(p.ready) == 1 }, waitFor, tick)
		p.mu.Lock()
		c := p.lookup()
		p.mu.Unlock()
		require.NotNil(t, c)
		c.cc.Release()
		p.done(c)
		require.Same(t, first, c)

		// Reduce the peer limit back to one. Pressure beyond GOAWAY
		// grace must leave this connection ready for a later increase.
		_, err = socket.Write(frame(settingsFrame, 0, 0, 3, 0, 0, 0, 1))
		require.NoError(t, err)
		require.Eventually(t, func() bool { return first.cc.Available() == 0 }, waitFor, tick)
		require.Never(t, func() bool {
			got, _, err := p.acquire(t.Context(), acquisitionBudget{until: time.Now().Add(waitFor)})
			if got != nil {
				got.cc.Release()
				p.done(got)
			}
			return err != errOverloaded || first.cc.Err() != nil
		}, drainGrace+100*time.Millisecond, 25*time.Millisecond)
		_, err = socket.Write(frame(settingsFrame, 0, 0, 3, 0, 0, 0, 2))
		require.NoError(t, err)
		require.Eventually(t, func() bool { p.mu.Lock(); defer p.mu.Unlock(); return len(p.ready) == 1 && p.ready[0] == first }, waitFor, tick)
	})

	for _, n := range []int{1, 32, 512} {
		for _, hit := range []bool{true, false} {
			t.Run(fmt.Sprint(n, hit), func(t *testing.T) {
				p, want := lookupFixture(t, n, hit)
				visits := len(p.ready)
				got := p.lookup()
				require.Same(t, want, got)
				if got != nil {
					got.cc.Release()
				}
				require.LessOrEqual(t, visits, 1)
			})
		}
	}
}

func BenchmarkPoolLookup(b *testing.B) {
	for _, n := range []int{1, 32, 512} {
		for _, mode := range []string{"hit", "miss", "parallel"} {
			b.Run(fmt.Sprintf("%s/%d", mode, n), func(b *testing.B) {
				p, want := lookupFixture(b, n, mode != "miss")
				lookup := func() {
					p.mu.Lock()
					got := p.lookup()
					if got != want {
						b.Fatal("wrong connection")
					}
					if got != nil {
						got.cc.Release()
						p.assigned--
						got.calls--
						p.refresh(got)
					}
					p.mu.Unlock()
				}
				b.ResetTimer()
				if mode == "parallel" {
					b.RunParallel(func(pb *testing.PB) {
						for pb.Next() {
							lookup()
						}
					})
				} else {
					for range b.N {
						lookup()
					}
				}
			})
		}
	}
}

// Let RoundTrip return on cancellation before the transport finishes
// reading the request. Hold the reset write while the pool checks capacity.
type delayedRead struct{ resume chan struct{} }

func (b delayedRead) Read([]byte) (int, error) { <-b.resume; return 0, io.EOF }
func (delayedRead) Close() error               { return nil }

type delayedReset struct {
	net.Conn
	resume chan struct{}
}

func (c delayedReset) Write(data []byte) (int, error) {
	if len(data) >= 9 && data[3] == frameReset {
		<-c.resume
	}
	return c.Conn.Write(data)
}

func testUnacknowledgedReset(t *testing.T) {
	backend := newHoldServer(t, 128, func(l *wireListener) { l.dropPings = true })
	d := newConnDialer(EndpointConfig{Address: backend.Addr().String()}, nil)
	resumeWrite := make(chan struct{})
	unblockWrite := sync.OnceFunc(func() { close(resumeWrite) })
	dial := d.transport.DialContext
	d.transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		c, err := dial(ctx, network, address)
		return delayedReset{c, resumeWrite}, err
	}
	p := newPool(testLog(), 3, d.dial)
	p.limits.MaxConnections = 1
	defer p.Close()
	held, err := poolRequest(t.Context(), p, "/hold")
	require.NoError(t, err)
	defer held.Body.Close()
	defer unblockWrite()
	body := delayedRead{make(chan struct{})}
	unblockRead := sync.OnceFunc(func() { close(body.resume) })
	defer unblockRead()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() { _, err := poolRequestWith(ctx, p, "/silent", body); result <- err }()
	require.Eventually(t, func() bool { return backend.openStreams() == 2 }, time.Second, tick)
	cancel()
	require.ErrorIs(t, <-result, context.Canceled)
	unblockRead()
	p.mu.Lock()
	conn := p.conns[0]
	p.mu.Unlock()
	require.Eventually(t, func() bool { return conn.cc.InFlight() == 3 }, time.Second, tick)
	// The cancelled stream and its pending reset both count right now.
	_, err = poolRequest(t.Context(), p, "/quick")
	require.ErrorIs(t, err, errOverloaded)
	unblockWrite()
	require.Eventually(t, func() bool { return conn.cc.InFlight() == 2 }, time.Second, tick)
	require.Eventually(t, func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return len(p.ready) == 1
	}, 2*time.Second, tick)
	next, err := poolRequest(t.Context(), p, "/quick")
	require.NoError(t, err)
	next.Body.Close()
	require.Len(t, backend.accepted(), 1)
}
