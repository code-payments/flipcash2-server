package edge

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
)

func testConfig() Config {
	return Config{
		Endpoints: []EndpointConfig{
			{Name: "flipcash", Address: "flipcash.internal.example:443", TLS: true},
			{Name: "ocp", Address: "ocp.internal.example:443", TLS: true},
			{Name: "events", Address: "10.0.0.1:8086"},
		},
		Routes: []RouteConfig{
			{Match: `/flipcash\.event\.v1\.EventStreaming/StreamEvents`, Endpoint: "events"},
			{Match: `/ocp\..*`, Endpoint: "ocp"},
			{Match: `/flipcash\..*`, Endpoint: "flipcash"},
		},
	}
}

func TestRouter_Route(t *testing.T) {
	router, err := NewRouter(testConfig())
	require.NoError(t, err)

	for _, tc := range []struct {
		method   string
		endpoint string
	}{
		{"/flipcash.event.v1.EventStreaming/StreamEvents", "events"},
		{"/flipcash.event.v1.EventStreaming/ForwardEvents", "flipcash"},
		{"/flipcash.chat.v1.Chat/GetChat", "flipcash"},
		{"/ocp.transaction.v1.Transaction/SubmitIntent", "ocp"},
		// A part of the method matching is not enough.
		{"/other.flipcash.chat.v1.Chat/GetChat", ""},
		{"/flipcash/GetChat", ""},
		{"/other.Service/Method", ""},
	} {
		endpoint, ok := router.Route(tc.method)
		require.Equal(t, tc.endpoint, endpoint, tc.method)
		require.Equal(t, tc.endpoint != "", ok, tc.method)
	}
}

func TestRouter_MatchesTheWholeMethod(t *testing.T) {
	for _, tc := range []struct {
		match   string
		matches bool
	}{
		{`/a\.B/Get`, true},
		{`.*`, true},
		// Alternatives are tried past the first that matches only a part, and
		// lazy repetition is not held against an expression.
		{`/a\.B/G|/a\.B/Get`, true},
		{`/a\.B/.*?`, true},
		{`^/a\.B/Get$`, true},
		{`/a\.B/Ge`, false},
		{`a\.B/Get`, false},
		{`/a\.B/Gets?t`, false},
		{`/A\.B/GET`, false},
		{`(?i)/A\.B/GET`, true},
	} {
		config := testConfig()
		config.Routes = []RouteConfig{{Match: tc.match, Endpoint: "ocp"}}
		router, err := NewRouter(config)
		require.NoError(t, err, tc.match)
		_, ok := router.Route("/a.B/Get")
		require.Equal(t, tc.matches, ok, tc.match)
	}
}

func TestRouter_NeverRoutesWhatTheEdgeRefuses(t *testing.T) {
	config := testConfig()
	config.Routes = []RouteConfig{{Match: `(?s).*`, Endpoint: "ocp"}}
	router, err := NewRouter(config)
	require.NoError(t, err)

	for _, method := range []string{"/a.b.C/Get", "/C/Get", "/a_b.C1/Get_2"} {
		_, ok := router.Route(method)
		require.True(t, ok, method)
	}
	for _, method := range []string{
		"",
		"/",
		"//",
		"a.b.C/Get",
		"/a.b.C",
		"/a.b.C/",
		"//Get",
		"/a.b.C/Get/",
		"/a.b.C//Get",
		"/a.b.C/Get/More",
		"/a.b.C/Get?x=1",
		"/a.b.C/Get?",
		"/a.b.C/Get#x",
		"/a.b.C/G%65t",
		"/a.b.C/../Get",
		"/a.b.C/..",
		"/../Get",
		"/a..C/Get",
		"/.C/Get",
		"/a.b.C./Get",
		"/a.b.C/Get.More",
		"/a.b.C/1Get",
		"/a.b.C/Get ",
		"/a.b.C/Get\n",
		"/a.b.C/Gét",
		"/a.b-c.C/Get",
		`/a.b.C\Get`,
		"/grpc.health.v1.Health/Check",
		"/grpc.health.v1.Health/Watch",
		"/grpc.health.v1.Health/Anything",
	} {
		_, ok := router.Route(method)
		require.False(t, ok, "%q", method)
	}
}

func TestRouter_RefusesABadConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Config)
		want   string
	}{
		{"no routes", func(c *Config) { c.Routes = nil }, "no routes"},
		{"no endpoints", func(c *Config) { c.Endpoints = nil }, "no endpoint named"},
		{"empty match", func(c *Config) { c.Routes[0].Match = "" }, "match is empty"},
		{"match that does not compile", func(c *Config) { c.Routes[1].Match = `/ocp\.(.*` }, "route 1"},
		{"match that only compiles once wrapped", func(c *Config) { c.Routes[0].Match = `a)|(?:b` }, "route 0"},
		{"unknown endpoint", func(c *Config) { c.Routes[0].Endpoint = "Events" }, `no endpoint named "Events"`},
		{"unnamed endpoint", func(c *Config) { c.Endpoints[0].Name = "" }, "name"},
		{"endpoint name with a slash", func(c *Config) { c.Endpoints[0].Name = "a/b" }, "name"},
		{"endpoint name used twice", func(c *Config) { c.Endpoints[1].Name = "flipcash" }, "used twice"},
		{"no address", func(c *Config) { c.Endpoints[0].Address = "" }, "address"},
		{"address without a port", func(c *Config) { c.Endpoints[0].Address = "flipcash.internal.example" }, "address"},
		{"address without a host", func(c *Config) { c.Endpoints[0].Address = ":443" }, "address"},
		{"address with a scheme", func(c *Config) { c.Endpoints[0].Address = "https://flipcash.internal.example:443" }, "address"},
		{"address with a path", func(c *Config) { c.Endpoints[0].Address = "flipcash.internal.example/x:443" }, "address"},
		{"address with a named port", func(c *Config) { c.Endpoints[0].Address = "flipcash.internal.example:https" }, "port"},
		{"address with port zero", func(c *Config) { c.Endpoints[0].Address = "flipcash.internal.example:0" }, "port"},
		{"address with a port out of range", func(c *Config) { c.Endpoints[0].Address = "flipcash.internal.example:65536" }, "port"},
		{"negative stream cap", func(c *Config) { c.Endpoints[0].MaxStreamsPerConnection = -1 }, "max_streams_per_connection"},
		{"stream cap out of range", func(c *Config) { c.Endpoints[0].MaxStreamsPerConnection = 1001 }, "max_streams_per_connection"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := testConfig()
			tc.change(&config)
			_, err := NewRouter(config)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestConfig_EndpointDefaultsAndAddresses(t *testing.T) {
	endpoints, err := validateEndpoints([]EndpointConfig{
		{Name: "default", Address: "a.example:443"},
		{Name: "one", Address: "localhost:1", MaxStreamsPerConnection: 1},
		{Name: "most", Address: "[::1]:65535", MaxStreamsPerConnection: 1000},
		{Name: "rooted", Address: "a-b.c_d.example.:80"},
	})
	require.NoError(t, err)
	require.Equal(t, 128, endpoints["default"].MaxStreamsPerConnection)
	require.Equal(t, 1, endpoints["one"].MaxStreamsPerConnection)
	require.Equal(t, 1000, endpoints["most"].MaxStreamsPerConnection)
}

// The parent decodes Config with mapstructure, which would silently leave a
// field with a missing or misspelled tag at its zero value.
func TestConfig_MapstructureTags(t *testing.T) {
	for config, want := range map[any]map[string]string{
		reflect.TypeFor[Config](): {"Endpoints": "endpoints", "Routes": "routes"},
		reflect.TypeFor[EndpointConfig](): {"Name": "name", "Address": "address", "TLS": "tls", "MaxStreamsPerConnection": "max_streams_per_connection",
			"MaxActiveCalls": "max_active_calls", "MaxWaiters": "max_waiters",
			"MaxConnections": "max_connections", "MaxConcurrentDials": "max_concurrent_dials"},
		reflect.TypeFor[RouteConfig](): {"Match": "match", "Endpoint": "endpoint"},
	} {
		got := map[string]string{}
		for field := range config.(reflect.Type).Fields() {
			got[field.Name] = field.Tag.Get("mapstructure")
		}
		require.Equal(t, want, got)
	}
}
