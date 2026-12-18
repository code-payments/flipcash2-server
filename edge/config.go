package edge

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"regexp"
	"strconv"
)

const (
	// defaultEndpointMaxStreams is an endpoint's MaxStreamsPerConnection when
	// the configuration gives none: what an AWS Application Load Balancer
	// takes from one client connection.
	defaultEndpointMaxStreams = 128

	// maxEndpointMaxStreams is the highest MaxStreamsPerConnection accepted.
	// Go's HTTP/2 client assumes a limit of 1,000 for a peer that announces
	// none, so a higher one would not be used.
	maxEndpointMaxStreams = 1000
)

// Config is what the edge is configured with: the endpoints it forwards calls
// to and the routes that choose between them. The parent application decodes
// it from its own section of the configuration file; both are lists, so their
// order and the case of every name survive its loader.
//
//	endpoints:
//	  - name: flipcash
//	    address: "flipcash.internal.example:443"
//	    tls: true
//	    max_active_calls: 2048
//	    max_waiters: 512
//	    max_connections: 32
//	    max_concurrent_dials: 4
//	    max_streams_per_connection: 128
//	  - {name: ocp,      address: "ocp.internal.example:443",      tls: true}
//	routes:                       # the first match wins
//	  - {match: '/ocp\..*',      endpoint: ocp}
//	  - {match: '/flipcash\..*', endpoint: flipcash}
//
// NewServer checks all of it and refuses a bad one; nothing is re-read after.
type Config struct {
	Endpoints []EndpointConfig `mapstructure:"endpoints"`

	// Routes are tried in order, and the first whose Match fits a call's
	// method decides its endpoint. There must be at least one.
	Routes []RouteConfig `mapstructure:"routes"`
}

// EndpointConfig is one place calls are forwarded to: a load balancer, or a
// single server.
type EndpointConfig struct {
	// Name is what routes and metrics call the endpoint: letters, digits,
	// hyphens and underscores, unique among the endpoints.
	Name string `mapstructure:"name"`

	// Address is the endpoint's host and port, the host a DNS name or an IP
	// address. It is also the :authority its backends see, and the host is
	// the name its certificate must be for.
	Address string `mapstructure:"address"`

	// TLS says whether connections to the endpoint use TLS. An Application
	// Load Balancer takes gRPC only with it.
	TLS bool `mapstructure:"tls"`

	// MaxStreamsPerConnection is the most calls one connection to the
	// endpoint ever carries at a time, from 1 to 1,000. Zero means 128, what
	// an Application Load Balancer takes: it documents that limit, but not
	// that it announces it, so the edge keeps to it unasked. A lower limit
	// the endpoint does announce is kept to as well.
	MaxStreamsPerConnection int `mapstructure:"max_streams_per_connection"`

	// Limits are per endpoint on each replica. Zero selects the documented
	// default. Smaller outer limits take precedence over larger inner ones.
	MaxActiveCalls     int `mapstructure:"max_active_calls"`     // including waiters, default 2048
	MaxWaiters         int `mapstructure:"max_waiters"`          // FIFO acquisition queue, default 512
	MaxConnections     int `mapstructure:"max_connections"`      // including dials, default 32
	MaxConcurrentDials int `mapstructure:"max_concurrent_dials"` // default 4
}

// RouteConfig sends the methods a regular expression matches to an endpoint.
type RouteConfig struct {
	// Match is a regular expression (Go's syntax) that must match the whole
	// of a call's method, "/flipcash.chat.v1.Chat/GetChat", not a part of it.
	Match string `mapstructure:"match"`

	// Endpoint is the Name of the endpoint the matching calls go to.
	Endpoint string `mapstructure:"endpoint"`
}

var (
	endpointNamePattern = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

	// dnsNamePattern accepts a DNS name, with the underscores and the final
	// dot that resolvers also take.
	dnsNamePattern = regexp.MustCompile(`^[A-Za-z0-9_]([A-Za-z0-9_-]*[A-Za-z0-9_])?(\.[A-Za-z0-9_]([A-Za-z0-9_-]*[A-Za-z0-9_])?)*\.?$`)
)

// validateEndpoints checks every endpoint and returns them by name, with the
// defaults filled in.
func validateEndpoints(configs []EndpointConfig) (map[string]EndpointConfig, error) {
	endpoints := make(map[string]EndpointConfig, len(configs))
	for i, config := range configs {
		if !endpointNamePattern.MatchString(config.Name) {
			return nil, fmt.Errorf("endpoint %d: name %q is not letters, digits, hyphens and underscores", i, config.Name)
		}
		if _, ok := endpoints[config.Name]; ok {
			return nil, fmt.Errorf("endpoint %d: name %q is used twice", i, config.Name)
		}
		if err := validateAddress(config.Address); err != nil {
			return nil, fmt.Errorf("endpoint %q: address %q: %w", config.Name, config.Address, err)
		}
		if config.MaxStreamsPerConnection == 0 {
			config.MaxStreamsPerConnection = defaultEndpointMaxStreams
		}
		if config.MaxStreamsPerConnection < 1 || config.MaxStreamsPerConnection > maxEndpointMaxStreams {
			return nil, fmt.Errorf("endpoint %q: max_streams_per_connection must be from 1 to %d", config.Name, maxEndpointMaxStreams)
		}
		for _, limit := range []struct {
			name     string
			value    *int
			fallback int
		}{
			{"max_active_calls", &config.MaxActiveCalls, 2048},
			{"max_waiters", &config.MaxWaiters, 512},
			{"max_connections", &config.MaxConnections, 32},
			{"max_concurrent_dials", &config.MaxConcurrentDials, 4},
		} {
			if *limit.value < 0 {
				return nil, fmt.Errorf("endpoint %q: %s must not be negative", config.Name, limit.name)
			}
			if *limit.value == 0 {
				*limit.value = limit.fallback
			}
		}
		endpoints[config.Name] = config
	}
	return endpoints, nil
}

func validateAddress(address string) error {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return errors.New("is not a host and a port")
	}
	if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
		return errors.New("port is not a number from 1 to 65535")
	}
	if _, err := netip.ParseAddr(host); err != nil && !dnsNamePattern.MatchString(host) {
		return errors.New("host is neither a DNS name nor an IP address")
	}
	return nil
}
