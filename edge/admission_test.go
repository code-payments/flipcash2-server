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
	p := newPool(testLog(), 128, func(ctx context.Context) (*http.ClientConn, error) { <-ctx.Done(); return nil, ctx.Err() })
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
		p := newTestPool(t, backend.Addr().String(), 1)
		p.limits.MaxConcurrentDials = 1
		p.limits.MaxConnections = 2
		p.limits.MaxActiveCalls = 3
		dial := p.dial
		gate := make(chan struct{})
		p.dial = func(ctx context.Context) (*http.ClientConn, error) {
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
		gate <- struct{}{}
		first := <-calls[0]
		require.NoError(t, first.err)
		gate <- struct{}{}
		second := <-calls[1]
		require.NoError(t, second.err)
		require.ErrorIs(t, (<-calls[2]).err, errOverloaded)
		require.Len(t, backend.accepted(), 2)
		_, err = poolRequest(t.Context(), p, "/quick")
		require.ErrorIs(t, err, errOverloaded)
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
