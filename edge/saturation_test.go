package edge

import (
	"context"
	"maps"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestEdgeLiveSaturation(t *testing.T) {
	stalled := newWireListener(t)
	config := backendConfig(stalled.Addr().String())
	limits := &config.Endpoints[0]
	limits.MaxActiveCalls, limits.MaxWaiters = 11, 1
	limits.MaxConnections, limits.MaxConcurrentDials = 7, 2
	limits.MaxStreamsPerConnection = 19
	refused := newWireListener(t)
	refused.Close()
	config.Endpoints = append(config.Endpoints, EndpointConfig{Name: "offline", Address: refused.Addr().String()})
	config.Routes = append(config.Routes, RouteConfig{Match: "/offline.Service/.*", Endpoint: "offline"})
	e := startEdge(t, config)
	m := e.metrics
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() { _, err := e.client.UnaryCall(ctx, echoRequest("")); result <- err }()
	require.Eventually(t, func() bool { return e.metrics.count("Edge/Waiting/backend") > 0 }, 2500*time.Millisecond, tick)
	require.Eventually(t, func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.last["Edge/Active/backend"] == 1 && m.last["Edge/Dialing/backend"] == 1 && m.ages["Edge/OldestWait/backend"] > 0
	}, time.Second, tick)
	m.mu.Lock()
	age := m.ages["Edge/OldestWait/backend"]
	m.mu.Unlock()
	require.Eventually(t, func() bool { m.mu.Lock(); defer m.mu.Unlock(); return m.ages["Edge/OldestWait/backend"] > age }, 2*time.Second, tick)
	rawCall(t, e.address, duplexMethod, nil, nil)
	requireRejections(t, m, "backend", 0, 1, 0)
	resp := rawCall(t, e.address, "/offline.Service/Arbitrary", nil, nil)
	require.Equal(t, "14", resp.Header.Get(statusHeader))
	require.Eventually(t, func() bool { return m.count("Edge/DialFailures/offline") == 1 }, time.Second, tick)
	cancel()
	require.Error(t, <-result)
	e.requireNothingLeft(t)
	rawCall(t, e.address, duplexMethod, nil, func(r *http.Request) { r.Header.Set(timeoutHeader, "0m") })

	// Finish the still-shared handshake, then reuse its connection.
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	server := &http.Server{Protocols: protocols, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { Refuse(w, 13, "test") })}
	go server.Serve(stalled)
	defer server.Close()
	rawCall(t, e.address, duplexMethod, nil, nil)
	require.Eventually(t, func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.last["Edge/Open/backend"] == 1 && m.last["Edge/Active/backend"] == 0 && m.last["Edge/Waiting/backend"] == 0 && m.last["Edge/Dialing/backend"] == 0 && m.ages["Edge/OldestWait/backend"] == 0
	}, 2*time.Second, tick)
	require.NoError(t, e.Shutdown(testContext(t)))
	m.mu.Lock()
	counts := maps.Clone(m.counts)
	samples := m.durations["Edge/OldestWait/backend"]
	m.mu.Unlock()
	requireRejections(t, m, "backend", 0, 1, 0)
	requireRejections(t, m, "offline", 0, 0, 0)
	time.Sleep(1100 * time.Millisecond)
	m.mu.Lock()
	defer m.mu.Unlock()
	require.Equal(t, counts, m.counts)
	for endpoint, want := range map[string][]uint64{
		"backend": {11, 1, 7, 2, 19},
		"offline": {2048, 512, 32, 4, 128},
	} {
		for i, suffix := range []string{"Active", "Waiting", "Connections", "Dialing", "StreamsPerConnection"} {
			key := "Edge/Capacity/" + endpoint + "/" + suffix
			require.Equal(t, want[i], m.last[key], key)
			require.Equal(t, uint64(m.durations["Edge/OldestWait/"+endpoint])*want[i], counts[key], key)
		}
	}
	require.Equal(t, samples, m.durations["Edge/OldestWait/backend"])
	for _, suffix := range []string{"backend/OK", "backend/ResourceExhausted", "backend/Canceled", "backend/DeadlineExceeded", "offline/Unavailable"} {
		require.Equal(t, 1, m.durations["Edge/Acquisition/"+suffix], suffix)
	}
	for _, key := range []string{"Active", "Waiting", "Dialing", "Open"} {
		require.Contains(t, m.last, "Edge/"+key+"/offline")
		require.Zero(t, m.last["Edge/"+key+"/offline"])
	}
	for k := range m.counts {
		require.False(t, strings.Contains(k, "Arbitrary"))
	}
	for k := range m.durations {
		require.False(t, strings.Contains(k, "Arbitrary"))
	}
}
