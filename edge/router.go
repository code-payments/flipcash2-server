package edge

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// healthService is the gRPC health service, which the edge answers itself and
// never forwards (see the package doc).
const healthService = "grpc.health.v1.Health"

// Router decides which endpoint a call goes to. It never changes once built.
type Router struct {
	routes []route
}

type route struct {
	match    *regexp.Regexp
	endpoint string
}

// NewRouter builds the router a configuration describes, or says what is
// wrong with it. It checks the endpoints as well as the routes, so a parent
// application's tests can hold its real configuration to the same checks
// NewServer makes, and then ask where each method goes.
func NewRouter(config Config) (*Router, error) {
	endpoints, err := validateEndpoints(config.Endpoints)
	if err != nil {
		return nil, err
	}
	if len(config.Routes) == 0 {
		return nil, errors.New("there are no routes")
	}
	router := &Router{routes: make([]route, 0, len(config.Routes))}
	for i, config := range config.Routes {
		if config.Match == "" {
			return nil, fmt.Errorf("route %d: match is empty", i)
		}
		match, err := regexp.Compile(config.Match)
		if err != nil {
			return nil, fmt.Errorf("route %d: %w", i, err)
		}
		// With the longest match preferred, an expression that can match a
		// whole method is found doing so (see matchesWhole). The expression
		// is never wrapped in anchors, which one like `a)|(?:b` could escape.
		match.Longest()
		if _, ok := endpoints[config.Endpoint]; !ok {
			return nil, fmt.Errorf("route %d: there is no endpoint named %q", i, config.Endpoint)
		}
		router.routes = append(router.routes, route{match: match, endpoint: config.Endpoint})
	}
	return router, nil
}

// Route returns the name of the endpoint a method's calls go to, the method
// given as "/package.Service/Method". It returns false for a method the edge
// does not forward: one no route matches, one that isn't written that way
// (see validMethod), or one of the gRPC health service's.
func (r *Router) Route(method string) (endpoint string, ok bool) {
	if !validMethod(method) || isHealthMethod(method) {
		return "", false
	}
	for _, route := range r.routes {
		if matchesWhole(route.match, method) {
			return route.endpoint, true
		}
	}
	return "", false
}

// matchesWhole reports whether an expression that prefers the longest match
// matches all of s.
func matchesWhole(match *regexp.Regexp, s string) bool {
	loc := match.FindStringIndex(s)
	return loc != nil && loc[0] == 0 && loc[1] == len(s)
}

// validMethod reports whether a request's path is one a gRPC method can have:
// exactly "/package.Service/Method", where the service is one or more names
// joined by dots, the method is one name, and a name is what protobuf allows,
// ASCII letters, digits and underscores not starting with a digit. Anything
// else (an escape, a query, a dot segment, a third part) could mean one thing
// to the routes and another to whatever is behind the edge, so it is never
// matched or forwarded.
func validMethod(path string) bool {
	if path == "" || path[0] != '/' {
		return false
	}
	service, method, ok := strings.Cut(path[1:], "/")
	if !ok || !validName(method) {
		return false
	}
	for name := range strings.SplitSeq(service, ".") {
		if !validName(name) {
			return false
		}
	}
	return true
}

func validName(name string) bool {
	for i := range len(name) {
		c := name[i]
		switch {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', c == '_':
		case '0' <= c && c <= '9' && i > 0:
		default:
			return false
		}
	}
	return name != ""
}

func isHealthMethod(method string) bool {
	return strings.HasPrefix(method, "/"+healthService+"/")
}
