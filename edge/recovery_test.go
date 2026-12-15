package edge

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestEdgeDialRecovery(t *testing.T) {
	var attempts atomic.Int32
	p := newPool(testLog(), 128, func(context.Context) (*http.ClientConn, error) { attempts.Add(1); return nil, errors.New("refused") })
	defer p.Close()
	for range 20 {
		_, err := poolRequest(t.Context(), p, "/quick")
		require.Error(t, err)
	}
	require.EqualValues(t, 1, attempts.Load())

	for _, base := range []time.Duration{100 * time.Millisecond, time.Second, 2 * time.Second} {
		for range 100 {
			d := jitteredDelay(base)
			require.GreaterOrEqual(t, d, base*4/5)
			require.LessOrEqual(t, d, min(2*time.Second, base*6/5))
		}
	}
	// Advance only the eligibility time, keeping the failure history.
	for _, want := range []time.Duration{200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond, 1600 * time.Millisecond, 2 * time.Second, 2 * time.Second} {
		p.mu.Lock()
		p.retryAt = time.Time{}
		p.mu.Unlock()
		_, err := poolRequest(t.Context(), p, "/quick")
		require.Error(t, err)
		require.Equal(t, want, p.backoff)
	}
	t.Run("concurrent failures share a cooldown", func(t *testing.T) {
		fail := make(chan struct{})
		p := newPool(testLog(), 128, func(ctx context.Context) (*http.ClientConn, error) {
			select {
			case <-fail:
				return nil, errors.New("refused")
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})
		defer p.Close()
		results := make(chan error, 500)
		for range 500 {
			go func() { _, err := poolRequest(t.Context(), p, "/quick"); results <- err }()
		}
		require.Eventually(t, func() bool { _, _, w, d := p.counts(); return w == 500 && d == 4 }, waitFor, tick)
		start := time.Now()
		close(fail)
		for range 500 {
			require.Error(t, <-results)
		}
		p.mu.Lock()
		base, until := p.backoff, p.retryAt
		p.retryAt = time.Time{}
		p.mu.Unlock()
		require.Equal(t, 100*time.Millisecond, base)
		require.GreaterOrEqual(t, until.Sub(start), 80*time.Millisecond)
		require.LessOrEqual(t, time.Until(until), 120*time.Millisecond)
		_, err := poolRequest(t.Context(), p, "/quick")
		require.Error(t, err)
		require.Equal(t, 200*time.Millisecond, p.backoff)
	})
	t.Run("one probe and reset", func(t *testing.T) {
		backend := newHoldServer(t, 128, nil)
		p := newTestPool(t, backend.Addr().String(), 1)
		dial := p.dial
		gate := make(chan struct{})
		var attempts atomic.Int32
		p.dial = func(ctx context.Context) (*http.ClientConn, error) {
			if attempts.Add(1) == 1 {
				return nil, errors.New("refused")
			}
			select {
			case <-gate:
				return dial(ctx)
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		_, err := poolRequest(t.Context(), p, "/quick")
		require.Error(t, err)
		time.Sleep(130 * time.Millisecond)
		require.EqualValues(t, 1, attempts.Load())
		results := make(chan error, 4)
		for range 4 {
			go func() {
				resp, err := poolRequest(t.Context(), p, "/quick")
				if err == nil {
					resp.Body.Close()
				}
				results <- err
			}()
		}
		require.Eventually(t, func() bool { _, _, n, d := p.counts(); return n == 4 && d == 1 && attempts.Load() == 2 }, time.Second, tick)
		close(gate)
		for range 4 {
			require.NoError(t, <-results)
		}
		p.mu.Lock()
		reset := p.backoff == 0 && p.retryAt.IsZero()
		p.mu.Unlock()
		require.True(t, reset)
	})
	t.Run("reuse during cooldown", func(t *testing.T) {
		backend := newHoldServer(t, 128, nil)
		p := newTestPool(t, backend.Addr().String(), 1)
		first, err := poolRequest(t.Context(), p, "/hold")
		require.NoError(t, err)
		p.dial = func(context.Context) (*http.ClientConn, error) { return nil, errors.New("refused") }
		_, err = poolRequest(t.Context(), p, "/quick")
		require.Error(t, err)
		first.Body.Close()
		require.Eventually(t, func() bool { p.mu.Lock(); defer p.mu.Unlock(); return len(p.ready) == 1 }, time.Second, tick)
		next, err := poolRequest(t.Context(), p, "/quick")
		require.NoError(t, err)
		next.Body.Close()
		require.Equal(t, 2, backend.accepted()[0].opened())
	})
	t.Run("broken stream is not replayed", func(t *testing.T) {
		backend := newHoldServer(t, 128, nil)
		p := newTestPool(t, backend.Addr().String(), 1)
		p.limits.MaxConnections = 1
		result := make(chan error, 1)
		go func() { _, err := poolRequest(t.Context(), p, "/silent"); result <- err }()
		require.Eventually(t, func() bool { return backend.openStreams() == 1 }, waitFor, tick)
		backend.accepted()[0].Close()
		select {
		case err := <-result:
			require.Error(t, err)
		case <-time.After(time.Second):
			t.Fatal("broken call did not return")
		}
		require.Len(t, backend.accepted(), 1)
		require.Equal(t, 1, backend.accepted()[0].opened())
		require.Eventually(t, func() bool { n, _, _, _ := p.counts(); return n == 0 }, time.Second, tick)
		next, err := poolRequest(t.Context(), p, "/quick")
		require.NoError(t, err)
		next.Body.Close()
	})
	t.Run("shutdown during probe", func(t *testing.T) {
		p := newPool(testLog(), 1, func(ctx context.Context) (*http.ClientConn, error) { <-ctx.Done(); return nil, ctx.Err() })
		defer p.Close()
		p.backoff = time.Second
		result := make(chan error, 1)
		go func() { _, err := poolRequest(t.Context(), p, "/hold"); result <- err }()
		require.Eventually(t, func() bool { _, _, _, d := p.counts(); return d == 1 }, time.Second, tick)
		p.Close()
		require.ErrorIs(t, <-result, errPoolClosed)
		requireNoCalls(t, p)
	})
}
