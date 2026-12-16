package edge

import (
	"context"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPool_GOAWAYPacesFullConnections(t *testing.T) {
	old := newHoldServer(t, 1, nil)
	next := newHoldServer(t, 1, nil)
	p := newTestPool(t, old.Addr().String(), 1)
	p.limits.MaxConnections = 2
	for range 2 {
		resp, err := poolRequest(t.Context(), p, "/hold")
		require.NoError(t, err)
		defer resp.Body.Close()
	}
	p.dial = newConnDialer(EndpointConfig{Address: next.Addr().String()}, nil).dial
	go old.server.Shutdown(t.Context())
	require.Eventually(t, func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.draining.Len() == 2
	}, waitFor, tick)

	first := requestUnderPressure(t, p, "/hold")
	defer first.Body.Close()
	p.mu.Lock()
	earliest := p.nextForce
	remaining := p.draining.Len()
	p.mu.Unlock()
	require.Equal(t, 1, remaining)
	require.WithinDuration(t, time.Now().Add(drainSpacing), earliest, 250*time.Millisecond)
	second := requestUnderPressure(t, p, "/hold")
	defer second.Body.Close()
	require.False(t, time.Now().Before(earliest))
	require.Len(t, next.accepted(), 2)
	require.False(t, next.accepted()[0].isClosed())
}

func TestPool_GOAWAYCloseOverlapsDialsAndShutdown(t *testing.T) {
	var sockets socketCount
	closing, resume := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	old := newHoldServer(t, 1, nil)
	next := newHoldServer(t, 1, nil)
	p := newPool(testLog(), 1, sockets.dialer(old, func() {
		close(closing)
		<-resume
	}).dial)
	p.limits.MaxConnections = 3
	defer p.Close()
	held, err := poolRequest(t.Context(), p, "/hold")
	require.NoError(t, err)
	defer held.Body.Close()
	defer unblock()
	go old.server.Shutdown(t.Context())
	require.Eventually(t, func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.draining.Len() == 1
	}, waitFor, tick)

	// Two more sockets finish gracefully while the forced close blocks.
	graceful := newHoldServer(t, 1, nil)
	p.dial = sockets.dialer(graceful, nil).dial
	var calls []*http.Response
	for range 2 {
		resp, err := poolRequest(t.Context(), p, "/hold")
		require.NoError(t, err)
		calls = append(calls, resp)
	}
	p.mu.Lock()
	p.draining.Front().Value.(*poolConn).forceAfter = time.Now()
	p.mu.Unlock()
	_, err = poolRequest(t.Context(), p, "/quick")
	require.ErrorIs(t, err, errOverloaded)
	select {
	case <-closing:
	case <-time.After(waitFor):
		t.Fatal("close never started")
	}
	go graceful.server.Shutdown(t.Context())
	require.Eventually(t, func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.draining.Len() == 2
	}, waitFor, tick)
	close(graceful.release)
	for _, resp := range calls {
		_, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		resp.Body.Close()
	}
	require.Eventually(t, func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return len(p.conns) == 0 && p.retiring == 1
	}, waitFor, tick)

	d := sockets.dialer(next, nil)
	ready := make(chan struct{}, 3)
	release := make(chan struct{})
	p.dial = func(ctx context.Context) (*endpointConn, error) {
		cc, err := d.dial(ctx)
		ready <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
		}
		return cc, err
	}
	responses := make(chan *http.Response, 3)
	results := make(chan error, 3)
	for range 3 {
		go func() {
			resp, err := poolRequest(t.Context(), p, "/hold")
			if resp != nil {
				responses <- resp
			}
			results <- err
		}()
	}
	for range 2 {
		select {
		case <-ready:
		case <-time.After(waitFor):
			t.Fatal("missing concurrent dial")
		}
	}
	require.Eventually(t, func() bool { _, _, w, d := p.counts(); return w == 3 && d == 2 }, time.Second, tick)
	close(release)
	var successes int
	for range 3 {
		if err := <-results; err == nil {
			successes++
		} else {
			require.ErrorIs(t, err, errOverloaded)
		}
	}
	require.Equal(t, 2, successes)
	for range successes {
		(<-responses).Body.Close()
	}
	require.EqualValues(t, 3, sockets.peak.Load())
	done := make(chan struct{})
	go func() { p.Close(); close(done) }()
	<-p.ctx.Done()
	select {
	case <-done:
		t.Fatal("shutdown returned during close")
	default:
	}
	unblock()
	<-done
	held.Body.Close()
	require.Zero(t, p.assigned)
	require.Zero(t, sockets.live.Load())
}
