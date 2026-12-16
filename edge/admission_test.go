package edge

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/health/grpc_health_v1"
)

func TestEdgeEndpointAdmission(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	p := newPool(testLog(), 128, func(ctx context.Context) (*endpointConn, error) { <-ctx.Done(); return nil, ctx.Err() })
	defer p.Close()
	defer cancel()
	results := make(chan error, 513)
	for range 513 {
		go func() { _, err := poolRequest(ctx, p, "/hold"); results <- err }()
	}
	require.Eventually(t, func() bool { _, _, w, _ := p.counts(); return w+len(results) == 513 }, time.Second, tick)
	_, _, w, d := p.counts()
	require.Equal(t, 512, w)
	require.Equal(t, 4, d)
	cancel()
	for range 513 {
		require.Error(t, <-results)
	}
	requireNoCalls(t, p)
	t.Run("config", func(t *testing.T) {
		c := EndpointConfig{Name: "test", Address: "localhost:1"}
		configs, err := validateEndpoints([]EndpointConfig{c})
		require.NoError(t, err)
		got := configs["test"]
		require.Equal(t, []int{2048, 512, 32, 4}, []int{got.MaxActiveCalls, got.MaxWaiters, got.MaxConnections, got.MaxConcurrentDials})
		for _, field := range []*int{&c.MaxActiveCalls, &c.MaxWaiters, &c.MaxConnections, &c.MaxConcurrentDials} {
			*field = -1
			_, err := validateEndpoints([]EndpointConfig{c})
			require.Error(t, err)
			*field = 0
		}
	})
	t.Run("isolation", func(t *testing.T) {
		healthy := startBackend(t, nil)
		stalled := newWireListener(t)
		config := backendConfig(healthy.Addr().String())
		config.Endpoints = append(config.Endpoints, EndpointConfig{Name: "slow", Address: stalled.Addr().String(), MaxWaiters: 1})
		config.Routes = append(config.Routes, RouteConfig{Match: "/slow.Service/Call", Endpoint: "slow"})
		e := startEdge(t, config)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 1)
		go func() { _, err := rawCallContext(ctx, e.address, "/slow.Service/Call", nil, nil); result <- err }()
		slow := e.endpoints["slow"].backend.(*pool)
		require.Eventually(t, func() bool { _, _, n, _ := slow.counts(); return n == 1 }, time.Second, tick)
		resp := rawCall(t, e.address, "/slow.Service/Call", nil, nil)
		require.Equal(t, "8", resp.Header.Get(statusHeader))
		_, err := e.client.UnaryCall(testContext(t), echoRequest("healthy"))
		require.NoError(t, err)
		_, err = grpc_health_v1.NewHealthClient(e.conn).Check(testContext(t), &grpc_health_v1.HealthCheckRequest{})
		require.NoError(t, err)
		cancel()
		require.Error(t, <-result)
		requireNoCalls(t, slow)
	})
	t.Run("FIFO and caps", func(t *testing.T) {
		backend := newHoldServer(t, 1, nil)
		// Expect three places, but each peer connection offers only one.
		p := newTestPool(t, backend.Addr().String(), 3)
		m := p.metrics.(*testMetrics)
		p.limits.MaxWaiters = 3
		p.limits.MaxConcurrentDials = 1
		p.limits.MaxConnections = 2
		p.limits.MaxActiveCalls = 3
		dial := p.dial
		gate := make(chan struct{})
		p.dial = func(ctx context.Context) (*endpointConn, error) {
			select {
			case <-gate:
				return dial(ctx)
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		type result struct {
			resp *http.Response
			err  error
		}
		var calls [3]chan result
		for i := range calls {
			calls[i] = make(chan result, 1)
			go func() { resp, err := poolRequest(t.Context(), p, "/hold"); calls[i] <- result{resp, err} }()
			require.Eventually(t, func() bool { _, _, w, d := p.counts(); return w == i+1 && d == 1 }, time.Second, tick)
		}
		_, err := poolRequest(t.Context(), p, "/quick")
		require.ErrorIs(t, err, errOverloaded)
		requireRejections(t, m, "test", 1, 0, 0)
		gate <- struct{}{}
		first := <-calls[0]
		require.NoError(t, first.err)
		// One assigned plus two waiting still fills Active, with queue space left.
		_, err = poolRequest(t.Context(), p, "/quick")
		require.Equal(t, errOverloaded, err)
		requireRejections(t, m, "test", 2, 0, 0)
		gate <- struct{}{}
		second := <-calls[1]
		require.NoError(t, second.err)
		require.ErrorIs(t, (<-calls[2]).err, errOverloaded)
		requireRejections(t, m, "test", 2, 0, 1)
		require.Len(t, backend.accepted(), 2)
		_, err = poolRequest(t.Context(), p, "/quick")
		require.ErrorIs(t, err, errOverloaded)
		requireRejections(t, m, "test", 2, 0, 2)
		first.resp.Body.Close()
		first.resp.Body.Close()
		second.resp.Body.Close()
		requireNoCalls(t, p)
		p.mu.Lock()
		assigned := p.assigned
		p.mu.Unlock()
		require.Zero(t, assigned)
	})
}

func requireRejections(t *testing.T, m *testMetrics, endpoint string, active, waiting, connections uint64) {
	t.Helper()
	key := "Edge/Rejected/" + endpoint
	require.Equal(t, active, m.count(key+"/ActiveLimit"))
	require.Equal(t, waiting, m.count(key+"/WaiterLimit"))
	require.Equal(t, connections, m.count(key+"/ConnectionLimit"))
	require.Equal(t, active+waiting+connections, m.count(key))
}

// Expire between the initial budget check and the check after admission.
type expireAfterAdmission struct {
	context.Context
	err    error
	checks int
}

func (c *expireAfterAdmission) Err() error {
	c.checks++
	if c.checks == 1 {
		return nil
	}
	return c.err
}

func TestEdgeRejectionPrecedence(t *testing.T) {
	p := newPool(testLog(), 1, nil)
	defer p.Close()
	m := p.metrics.(*testMetrics)
	p.assigned = p.limits.MaxActiveCalls
	for _, tc := range []struct {
		err     error
		outcome string
	}{{context.Canceled, "Canceled"}, {context.DeadlineExceeded, "DeadlineExceeded"}} {
		ctx := &expireAfterAdmission{Context: t.Context(), err: tc.err}
		_, err := poolRequest(ctx, p, "/quick")
		require.Equal(t, tc.err, err)
		require.Equal(t, 1, m.durations["Edge/Acquisition/test/"+tc.outcome])
		requireRejections(t, m, "test", 0, 0, 0)
	}
	ctx := context.WithValue(t.Context(), callKey{}, &call{started: time.Now().Add(-2 * dialTimeout)})
	_, err := poolRequest(ctx, p, "/quick")
	require.Equal(t, errAcquisitionTimeout, err)
	requireRejections(t, m, "test", 0, 0, 0)

	p.assigned = 0
	p.retryAt = time.Now().Add(time.Minute)
	_, err = poolRequest(t.Context(), p, "/quick")
	require.Equal(t, errCoolingDown, err)
	requireRejections(t, m, "test", 0, 0, 0)
}
