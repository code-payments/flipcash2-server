package edge

import (
	"fmt"
	"io"
	"net"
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
		first, err := p.acquire(t.Context(), acquisitionBudget{until: time.Now().Add(waitFor)})
		require.NoError(t, err)
		defer func() { first.cc.Release(); p.done(first) }()
		// Increase MAX_CONCURRENT_STREAMS while the only slot is held.
		_, err = (<-peer).Write([]byte{0, 0, 6, 4, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 2})
		require.NoError(t, err)
		require.Eventually(t, func() bool { p.mu.Lock(); defer p.mu.Unlock(); return len(p.ready) == 1 }, waitFor, tick)
		p.mu.Lock()
		c := p.lookup()
		p.mu.Unlock()
		require.NotNil(t, c)
		c.cc.Release()
		p.done(c)
		require.Same(t, first, c)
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
