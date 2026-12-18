package edge

import (
	"crypto/tls"
	"io"
	"maps"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"

	"github.com/code-payments/flipcash2-server/cluster/internalrpc"
	ocp_metrics "github.com/code-payments/ocp-server/metrics"
)

const forwardedForHeader = "X-Forwarded-For"

// copyBufferSize is the size of the buffer a response is copied through, one
// per call in progress. A stream holds its buffer for as long as it is open,
// and most are event streams with nothing to send, so the 32 KB
// httputil.ReverseProxy takes by default would be mostly waste. The size is
// what net/http buffers of a response itself, so a larger one would not make
// larger frames.
const copyBufferSize = 4 << 10

// copyBuffers is the httputil.BufferPool of every endpoint's proxy.
type copyBuffers struct{ pool sync.Pool }

func newCopyBuffers() *copyBuffers {
	return &copyBuffers{pool: sync.Pool{New: func() any { return new([copyBufferSize]byte) }}}
}

func (b *copyBuffers) Get() []byte    { return b.pool.Get().(*[copyBufferSize]byte)[:] }
func (b *copyBuffers) Put(buf []byte) { b.pool.Put((*[copyBufferSize]byte)(buf)) }

// endpoint is one endpoint's way out: a proxy over a pool of connections.
type endpoint struct {
	backend backend
	proxy   http.Handler
}

func newEndpoint(log *zap.Logger, metrics ocp_metrics.Provider, config EndpointConfig, tlsBase *tls.Config, buffers *copyBuffers) *endpoint {
	log = log.With(zap.String("endpoint", config.Name))
	return newEndpointOver(log, config, newEndpointPool(log, metrics, config, newConnDialer(config, tlsBase).dial), buffers)
}

func newEndpointOver(log *zap.Logger, config EndpointConfig, backend backend, buffers *copyBuffers) *endpoint {
	scheme := "http"
	if config.TLS {
		scheme = "https"
	}
	return &endpoint{
		backend: backend,
		// FlushInterval stays zero. An answer whose length isn't known, as
		// every stream's is, is flushed as it comes either way; a negative
		// interval would also flush the headers of one that is all headers,
		// and so split the status of a call that failed from the end of its
		// stream, which a client takes for INTERNAL.
		proxy: &httputil.ReverseProxy{
			Rewrite:        func(r *httputil.ProxyRequest) { rewrite(r, scheme, config.Address) },
			Transport:      keepMetadata{backend},
			ModifyResponse: modifyResponse,
			ErrorHandler:   answerFailure,
			BufferPool:     buffers,
			ErrorLog:       newErrorLog(log, "Proxying reported a problem"),
		},
	}
}

// betweenNeighbours are the headers ReverseProxy strips from an answer because
// HTTP says they are between neighbours, but that are metadata like any other
// in gRPC. The others it strips are about the connection, which HTTP/2 has no
// headers for, and Trailer, which is how HTTP announces trailers.
var betweenNeighbours = []string{"Proxy-Authenticate", "Proxy-Authorization", "Te"}

// keepMetadata is a backend that keeps those headers of an answer for
// modifyResponse to put back, which is called with them already gone.
type keepMetadata struct{ http.RoundTripper }

func (k keepMetadata) RoundTrip(r *http.Request) (*http.Response, error) {
	res, err := k.RoundTripper.RoundTrip(r)
	if err != nil {
		return nil, err
	}
	c := requestCall(r)
	for _, name := range betweenNeighbours {
		if values, ok := res.Header[name]; ok {
			if c.stripped == nil {
				c.stripped = http.Header{}
			}
			c.stripped[name] = values
		}
	}
	return res, nil
}

// requestCall returns the call of a request the proxy step was given, which
// Server.forward has checked has one.
func requestCall(r *http.Request) *call {
	return r.Context().Value(callKey{}).(*call)
}

// rewrite makes the request sent to the backend: the app's own, every header
// as it came, but for what the package doc lists. It is the last thing to
// touch it, so what it sets and removes holds whatever the app sent and
// whatever a check did.
func rewrite(r *httputil.ProxyRequest, scheme, address string) {
	c := requestCall(r.In)

	// ReverseProxy strips what HTTP says is between neighbours, along with
	// forwarding headers. A gRPC backend was getting all of them as metadata,
	// and HTTP/2 itself refuses the ones that would be about the connection.
	for name, values := range r.In.Header {
		if _, ok := r.Out.Header[name]; !ok {
			r.Out.Header[name] = values
		}
	}
	// In any case: net/http sends a name as the map has it, and a check can
	// have put one there that isn't in the canonical form.
	maps.DeleteFunc(r.Out.Header, func(name string, _ []string) bool {
		return strings.EqualFold(name, forwardedForHeader) || strings.EqualFold(name, internalrpc.APIKeyHeaderName)
	})
	r.Out.Header[forwardedForHeader] = []string{c.ClientAddr.String()}

	// gRPC clients send no trailers, and they could carry either header.
	r.Out.Trailer = nil

	r.Out.Method = http.MethodPost
	r.Out.URL = &url.URL{Scheme: scheme, Host: address, Path: c.Method}
	r.Out.Host = "" // the endpoint's own, from the URL
}

// modifyResponse prepares a backend's answer to be copied to the app.
func modifyResponse(res *http.Response) error {
	c := requestCall(res.Request)
	c.httpStatus = res.StatusCode
	withoutDefaults(c.writer.Header())
	maps.Copy(res.Header, c.stripped)

	// Trailers the backend announced would be copied under their own names,
	// mixing with headers of the same name. Without the announcement they go
	// out as trailers whatever they are called.
	res.Trailer = nil

	if res.Body == http.NoBody {
		return nil // all headers, and it must leave the edge that way
	}

	// The status can still change how the answer ends, so no length is
	// promised.
	res.Header.Del("Content-Length")
	res.ContentLength = -1
	res.Body = &responseBody{ReadCloser: res.Body, res: res, call: c}
	return nil
}

// responseBody is a backend's answer as it is copied to the app. If the
// backend's stream fails, the answer ends there with a status that says so,
// in its trailers. Left to itself, ReverseProxy resets the app's stream,
// which a gRPC client reports as INTERNAL.
type responseBody struct {
	io.ReadCloser
	res  *http.Response
	call *call
}

func (b *responseBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil && err != io.EOF {
		code, message := b.call.failure(err)
		b.res.Trailer = http.Header{
			statusHeader:  {strconv.Itoa(int(code))},
			messageHeader: {encodeMessage(message)},
		}
		err = io.EOF
	}
	return n, err
}

// answerFailure answers a call whose backend didn't.
func answerFailure(w http.ResponseWriter, r *http.Request, err error) {
	code, message := requestCall(r).failure(err)
	Refuse(w, code, message)
}

// forward is the last two steps of a call: pick the route and proxy.
func (s *Server) forward(w http.ResponseWriter, r *http.Request) {
	c, ok := r.Context().Value(callKey{}).(*call)
	if !ok {
		// A check replaced the context. Without the call there is no address
		// to forward it with.
		s.log.Error("A check lost a call's context; the call was refused")
		Refuse(w, codes.Internal, "internal error")
		return
	}
	// The method is the one the call came with, whatever a check did to the
	// request.
	name, ok := s.router.Route(c.Method)
	if !ok {
		Refuse(w, codes.Unimplemented, "unknown method")
		return
	}
	c.endpoint = name
	c.forwarded = true
	s.endpoints[name].proxy.ServeHTTP(w, r)
}
