package edge

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestEdgeAcquisitionBudget(t *testing.T) {
	stalled := newWireListener(t)
	p := newTestPool(t, stalled.Addr().String(), 2)
	held := newHoldServer(t, 128, nil)
	stream, err := poolRequest(t.Context(), newTestPool(t, held.Addr().String(), 128), "/hold")
	require.NoError(t, err)
	defer stream.Body.Close()

	// Two calls share the first handshake. A later third call opens another.
	start := time.Now()
	results := make(chan error, 3)
	call := func() { _, err := poolRequest(t.Context(), p, "/quick"); results <- err }
	go call()
	go call()
	require.Eventually(t, func() bool { _, _, n, d := p.counts(); return n == 2 && d == 1 }, time.Second, tick)
	time.Sleep(time.Second)
	go call()
	require.Eventually(t, func() bool { _, _, n, d := p.counts(); return n == 3 && d == 2 }, time.Second, tick)
	for range 2 {
		require.Error(t, <-results)
	}
	require.Less(t, time.Since(start), dialTimeout+500*time.Millisecond)
	require.Equal(t, 1, held.openStreams())
	p.Close()
	require.Error(t, <-results)

	t.Run("cancel during handoff", func(t *testing.T) {
		backend := newHoldServer(t, 128, nil)
		p := newTestPool(t, backend.Addr().String(), 1)
		first, err := poolRequest(t.Context(), p, "/hold")
		require.NoError(t, err)
		defer first.Body.Close()
		p.dial = func(ctx context.Context) (*http.ClientConn, error) { <-ctx.Done(); return nil, ctx.Err() }
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 1)
		go func() { _, err := poolRequest(ctx, p, "/quick"); result <- err }()
		require.Eventually(t, func() bool { _, _, n, _ := p.counts(); return n == 1 }, time.Second, tick)
		// Make both cancellation and assignment visible before removal can run.
		p.mu.Lock()
		cancel()
		conn := p.conns[0]
		p.maxStreams = 2
		p.serveWaiting(conn)
		assigned := p.waiting.Len() == 0
		p.mu.Unlock()
		require.True(t, assigned)
		require.ErrorIs(t, <-result, context.Canceled)
		require.Equal(t, 1, conn.cc.InFlight())
		require.Equal(t, 1, backend.accepted()[0].opened())
	})
	t.Run("earlier context", TestPool_WaitsForADialNoLongerThanTheCallsContext)
	t.Run("independent handshake", TestPool_DialOutlivesTheCallItWasFor)
	t.Run("raw deadline", func(t *testing.T) {
		e := startEdge(t, backendConfig(stalled.Addr().String()))
		start := time.Now()
		resp := rawCall(t, e.address, duplexMethod, nil, func(r *http.Request) { r.Header.Set(timeoutHeader, "100m") })
		require.Equal(t, "4", resp.Header.Get(statusHeader))
		require.Less(t, time.Since(start), time.Second)
	})
	t.Run("elapsed before forwarding", func(t *testing.T) {
		got := make(chan string, 2)
		addr := startHTTPBackend(t, func(w http.ResponseWriter, r *http.Request) {
			got <- r.Header.Get(timeoutHeader)
			Refuse(w, 13, "test")
		})
		e := startEdge(t, backendConfig(addr), WithChecks(func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { time.Sleep(100 * time.Millisecond); next.ServeHTTP(w, r) })
		}))
		for _, value := range []string{"20S", "bad"} {
			rawCall(t, e.address, duplexMethod, nil, func(r *http.Request) { r.Header.Set(timeoutHeader, value) })
			header := <-got
			if value == "bad" {
				require.Equal(t, value, header)
				continue
			}
			d, ok := parseTimeout(header)
			require.True(t, ok)
			require.Greater(t, d, 15*time.Second)
			require.LessOrEqual(t, d, 19900*time.Millisecond)
		}
	})
}
