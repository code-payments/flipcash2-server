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
