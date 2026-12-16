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
)

func TestPool_GOAWAYAtConnectionLimit(t *testing.T) {
	first := newHoldServer(t, 128, nil)
	second := newHoldServer(t, 128, nil)
	replacement := newHoldServer(t, 128, nil)
	var sockets socketCount
	p := newPool(testLog(), 128, sockets.dialer(first, nil).dial)
	t.Cleanup(p.Close)
	p.limits.MaxConnections = 2

	// Each generation leaves just one stream behind. The next generation
	// is reachable, but the pool has to reclaim a socket to get there.
	for i, backend := range []*holdServer{first, second} {
		held, err := poolRequest(t.Context(), p, "/hold")
		require.NoError(t, err)
		defer held.Body.Close()
		go backend.server.Shutdown(t.Context())
		require.Eventually(t, func() bool {
			p.mu.Lock()
			defer p.mu.Unlock()
			return len(p.conns) == i+1 && p.conns[i].cc.Available() == 0
		}, waitFor, tick)
		next := []*holdServer{second, replacement}[i]
		p.dial = sockets.dialer(next, nil).dial
	}

	start := time.Now()
	resp := requestUnderPressure(t, p, "/quick")
	defer resp.Body.Close()
	_, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Greater(t, time.Since(start), time.Second)
	require.Len(t, replacement.accepted(), 1)
	require.Equal(t, 1, replacement.accepted()[0].opened())
	require.EqualValues(t, 2, sockets.peak.Load())
}

func requestUnderPressure(t *testing.T, p *pool, path string) *http.Response {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	t.Cleanup(cancel)
	for {
		resp, err := poolRequest(ctx, p, path)
		if err == nil {
			return resp
		}
		require.ErrorIs(t, err, errOverloaded, "fresh calls remained overloaded with a reachable replacement")
		time.Sleep(tick)
	}
}

// Count sockets from the start of HTTP/2 setup through physical close,
// including overlapping opens and concurrent transport and pool closes.
type socketCount struct {
	live, peak atomic.Int32
}

type countedSocket struct {
	net.Conn
	close func() error
}

func (c countedSocket) Close() error { return c.close() }

func (s *socketCount) dialer(server *holdServer, beforeClose func()) *connDialer {
	d := newConnDialer(EndpointConfig{Address: server.Addr().String()}, nil)
	dial := d.transport.DialContext
	d.transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		c, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		n := s.live.Add(1)
		for peak := s.peak.Load(); n > peak && !s.peak.CompareAndSwap(peak, n); peak = s.peak.Load() {
		}
		return countedSocket{c, sync.OnceValue(func() error {
			if beforeClose != nil {
				beforeClose()
			}
			err := c.Close()
			s.live.Add(-1)
			return err
		})}, nil
	}
	return d
}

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
