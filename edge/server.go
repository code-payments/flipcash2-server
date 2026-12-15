package edge

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/proto"

	ocp_client "github.com/code-payments/ocp-server/grpc/client"
	ocp_metrics "github.com/code-payments/ocp-server/metrics"
)

const (
	// minMaxStreams is the lowest WithMaxStreamsPerConnection accepted: what
	// an Application Load Balancer puts on one connection.
	minMaxStreams = 128

	// defaultMaxStreams is far more calls than a load balancer is expected to
	// put on one connection. The servers behind it today announce no limit,
	// and nobody has checked what it does on reaching one.
	defaultMaxStreams = 10_000

	// maxMaxStreams keeps the window of a whole connection, which must hold
	// every stream's (see newHTTPServer), within what HTTP/2 allows.
	maxMaxStreams = math.MaxInt32 / streamWindow

	// clientHeaderTimeout bounds how long a connection can take to get
	// through its TLS handshake and first bytes.
	clientHeaderTimeout = 10 * time.Second

	// clientIdleTimeout closes a connection with no calls on it. It is longer
	// than the 60 seconds after which an Application Load Balancer closes
	// one itself, so the edge never closes a connection that is about to be
	// given a call.
	clientIdleTimeout = 2 * time.Minute

	// The default shutdown spread and waves, the event server's own.
	defaultShutdownSpread = 10 * time.Second
	defaultShutdownWaves  = 10
)

const (
	noEndpoint           = "(none)" // in metrics; no endpoint can be named it
	unreadableAddrMetric = "Edge/UnreadableClientAddress"
)

// Option configures a Server.
type Option func(*Server)

// WithChecks adds custom logic every call passes through before its route is
// picked: ordinary HTTP middleware, the first given outermost. A check sees
// the method and the client address (CallFromContext) and the headers, and
// either calls the next handler or turns the call away with Refuse.
//
// A check must not log a header's value or anything of a body. It can change
// the headers a backend gets, other than those the edge sets or removes
// itself, but not the method, which the edge takes from the call as it came.
// A request it passes on must keep the context it came with, or one derived
// from it, and a http.ResponseWriter it wraps must have an Unwrap method, as
// http.ResponseController describes, or streams stop being flushed. A panic
// in a check refuses the call with INTERNAL.
func WithChecks(checks ...func(http.Handler) http.Handler) Option {
	return func(s *Server) { s.checks = append(s.checks, checks...) }
}

// WithTLS makes the server take TLS connections, with the certificate in
// config. Without it connections are plaintext HTTP/2.
func WithTLS(config *tls.Config) Option {
	return func(s *Server) { s.useTLS, s.tls = true, config }
}

// WithEndpointTLS sets what the TLS configuration of connections to endpoints
// starts from, for one that a certificate authority of our own has signed.
// The default trusts the system's. It has no effect on an endpoint without
// TLS.
func WithEndpointTLS(config *tls.Config) Option {
	return func(s *Server) { s.endpointTLS = config }
}

// WithMaxStreamsPerConnection sets how many calls one incoming connection can
// carry at a time, from 128 to 32,767. The default is 10,000.
//
// It is high because the connections are a load balancer's, each shared by
// many apps. Once apps connect to the edge themselves, as a later phase may
// have them do, this is what stops one app from opening calls without end,
// and it will want to be far lower: around the 128 allowed here, or the 250
// that Go's own server defaults to.
func WithMaxStreamsPerConnection(n int) Option {
	return func(s *Server) { s.maxStreams = n }
}

// WithShutdownSpread sets how long Shutdown spreads the ending of open calls
// over, and in how many waves. The default is 10 waves over 10 seconds. With
// a spread of zero they all end at once.
func WithShutdownSpread(spread time.Duration, waves int) Option {
	return func(s *Server) { s.shutdownSpread, s.shutdownWaves = spread, waves }
}

// Server is the edge: it takes the apps' gRPC calls and forwards each to the
// endpoint its method is routed to. See the package doc.
type Server struct {
	log       *zap.Logger
	metrics   ocp_metrics.Provider
	resolve   ocp_client.IPResolver
	router    *Router
	endpoints map[string]*endpoint
	http      *http.Server
	handler   http.Handler // the checks, then forward
	serving   []byte       // the health check's answer

	checks         []func(http.Handler) http.Handler
	useTLS         bool
	tls            *tls.Config
	endpointTLS    *tls.Config
	maxStreams     int
	shutdownSpread time.Duration
	shutdownWaves  int
	spareFor       time.Duration // spareYoungerThan, shorter in tests

	draining     atomic.Bool // Shutdown was called: the health check fails
	shutdownOnce sync.Once
	hurryOnce    sync.Once
	hurry        chan struct{} // closed to end the waves early
	drained      chan struct{} // closed once Shutdown's work is done

	mu      sync.Mutex
	served  bool // Serve was called
	stopped bool // no more calls are taken
	calls   map[*call]struct{}
	noCalls chan struct{} // closed once stopped with no call left
}

// NewServer returns a server for a configuration, or says what is wrong with
// it. Nothing is listened on or connected to until Serve.
//
// resolver reads an app's address from a call: ocp_client.ResolveIPAddr
// behind OCP's gRPC app, or whatever fits the proxies in front of the edge.
func NewServer(
	log *zap.Logger,
	metrics ocp_metrics.Provider,
	resolver ocp_client.IPResolver,
	config Config,
	opts ...Option,
) (*Server, error) {
	if metrics == nil {
		return nil, errors.New("there is no metrics provider")
	}
	if resolver == nil {
		return nil, errors.New("there is no client address resolver")
	}
	if err := checkDebugLogging(); err != nil {
		return nil, err
	}
	router, err := NewRouter(config)
	if err != nil {
		return nil, err
	}
	endpoints, err := validateEndpoints(config.Endpoints)
	if err != nil {
		return nil, err
	}
	serving, err := proto.Marshal(&grpc_health_v1.HealthCheckResponse{
		Status: grpc_health_v1.HealthCheckResponse_SERVING,
	})
	if err != nil {
		return nil, err
	}

	s := &Server{
		log:            log,
		metrics:        metrics,
		resolve:        resolver,
		router:         router,
		endpoints:      make(map[string]*endpoint, len(endpoints)),
		serving:        append([]byte{0, 0, 0, 0, byte(len(serving))}, serving...), // gRPC's message prefix
		maxStreams:     defaultMaxStreams,
		shutdownSpread: defaultShutdownSpread,
		shutdownWaves:  defaultShutdownWaves,
		spareFor:       spareYoungerThan,
		hurry:          make(chan struct{}),
		drained:        make(chan struct{}),
		calls:          make(map[*call]struct{}),
		noCalls:        make(chan struct{}),
	}
	for _, opt := range opts {
		opt(s)
	}
	if err := s.validateOptions(); err != nil {
		return nil, err
	}

	s.handler = http.HandlerFunc(s.forward)
	for i := len(s.checks) - 1; i >= 0; i-- {
		s.handler = s.checks[i](s.handler)
	}
	buffers := newCopyBuffers()
	for name, config := range endpoints {
		s.endpoints[name] = newEndpoint(log, metrics, config, s.endpointTLS, buffers)
	}
	s.http = s.newHTTPServer()
	return s, nil
}

func (s *Server) validateOptions() error {
	if s.maxStreams < minMaxStreams || s.maxStreams > maxMaxStreams {
		return fmt.Errorf("the streams per incoming connection must be from %d to %d", minMaxStreams, maxMaxStreams)
	}
	if s.shutdownSpread < 0 {
		return errors.New("the shutdown spread is negative")
	}
	if s.shutdownWaves < 1 {
		return errors.New("there must be at least 1 shutdown wave")
	}
	if s.useTLS && (s.tls == nil || len(s.tls.Certificates) == 0 && s.tls.GetCertificate == nil && s.tls.GetConfigForClient == nil) {
		return errors.New("the tls configuration has no certificate")
	}
	for _, check := range s.checks {
		if check == nil {
			return errors.New("a check is nil")
		}
	}
	return nil
}

func (s *Server) newHTTPServer() *http.Server {
	protocols := new(http.Protocols)
	if s.useTLS {
		protocols.SetHTTP2(true)
	} else {
		protocols.SetUnencryptedHTTP2(true)
	}
	return &http.Server{
		Handler:   s,
		Protocols: protocols,
		TLSConfig: s.tls,

		// There is no read or write timeout: they would cut long streams.
		ReadHeaderTimeout: clientHeaderTimeout,
		IdleTimeout:       clientIdleTimeout,
		MaxHeaderBytes:    maxHeaderBytes,
		HTTP2: &http.HTTP2Config{
			MaxConcurrentStreams:      s.maxStreams,
			MaxReceiveBufferPerStream: streamWindow,
			// Every stream's window at once, so that calls a backend is slow
			// to take in can't use up the connection's and stall the others
			// on it.
			MaxReceiveBufferPerConnection: s.maxStreams * streamWindow,
			MaxReadFrameSize:              maxReadFrameSize,
			WriteByteTimeout:              writeStallTimeout,
		},
		// A client's priorities would let one call hold back the others.
		DisableClientPriority: true,

		ErrorLog: newErrorLog(s.log, "The HTTP server reported a problem"),
		ConnContext: func(ctx context.Context, conn net.Conn) context.Context {
			return peer.NewContext(ctx, &peer.Peer{Addr: conn.RemoteAddr(), LocalAddr: conn.LocalAddr()})
		},
	}
}

// Serve takes calls on a listener, which it closes, until Shutdown is called
// or the listener fails. It returns nil after Shutdown, once that has ended
// every call.
func (s *Server) Serve(lis net.Listener) error {
	s.mu.Lock()
	if s.draining.Load() {
		s.mu.Unlock()
		return lis.Close()
	}
	if !s.served {
		for _, e := range s.endpoints {
			e.backend.startReporting()
		}
		s.served = true
	}
	s.mu.Unlock()

	var err error
	if s.useTLS {
		err = s.http.ServeTLS(lis, "", "")
	} else {
		err = s.http.Serve(lis)
	}
	if errors.Is(err, http.ErrServerClosed) {
		<-s.drained
		return nil
	}
	return err
}

// ServeHTTP takes one call through its steps.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c := &call{
		Call:     Call{Method: r.RequestURI}, // the path as it was sent
		started:  time.Now(),
		request:  r.Context(),
		timeout:  r.Header.Get(timeoutHeader),
		endpoint: noEndpoint,
		body:     r.Body,
		writer:   w,
	}
	if r.Method != http.MethodPost || !validMethod(c.Method) {
		Refuse(w, codes.Unimplemented, "unknown method")
		s.record(c)
		return
	}
	if isHealthMethod(c.Method) {
		s.answerHealth(w, c.Method)
		return
	}

	var ctx context.Context
	ctx, c.cancel = context.WithCancel(context.WithValue(r.Context(), callKey{}, c))
	if !s.begin(c) {
		c.cancel()
		Refuse(w, codes.Unavailable, "the server is shutting down")
		s.record(c)
		return
	}
	defer func() {
		v := recover()
		if v != nil && v != http.ErrAbortHandler {
			// What it panicked with could hold anything the call did.
			s.log.Error("Handling a call panicked", zap.String("type", fmt.Sprintf("%T", v)), zap.Stack("stack"))
			if !c.forwarded {
				Refuse(w, codes.Internal, "internal error")
				v = nil
			}
		}
		s.record(c)
		s.finish(c)
		if v != nil {
			panic(http.ErrAbortHandler) // which net/http doesn't log
		}
	}()

	addr, err := s.clientAddr(r)
	if err != nil {
		// An IPResolver's errors don't name what it read.
		s.log.Error("A call's client address can't be read; the call was refused", zap.Error(err))
		s.metrics.RecordCount(unreadableAddrMetric, 1)
		Refuse(w, codes.Internal, "internal error")
		return
	}
	c.ClientAddr = addr
	// So that a check can't mistake what the client sent for the address.
	r.Header[forwardedForHeader] = []string{addr.String()}

	s.handler.ServeHTTP(w, r.WithContext(ctx))
}

// clientAddr reads the app's address with the parent's resolver, which takes
// it from a gRPC call's context: from the metadata, where it is given the
// x-forwarded-for values and nothing else, or from the peer, which is the
// connection's (see ConnContext).
func (s *Server) clientAddr(r *http.Request) (netip.Addr, error) {
	md := metadata.MD{"x-forwarded-for": r.Header[forwardedForHeader]}
	addr, err := s.resolve(metadata.NewIncomingContext(r.Context(), md))
	if err == nil && !addr.IsValid() {
		err = errors.New("the resolver returned no address")
	}
	return addr, err
}

// answerHealth answers a call to the gRPC health service. It says whether the
// edge takes calls, whatever service the request names, so the request isn't
// read. While shutting down the status is an error, and not a reply that says
// NOT_SERVING, because a load balancer judges the status alone.
func (s *Server) answerHealth(w http.ResponseWriter, method string) {
	if method != grpc_health_v1.Health_Check_FullMethodName {
		Refuse(w, codes.Unimplemented, "unknown method")
		return
	}
	if s.draining.Load() {
		Refuse(w, codes.Unavailable, "the server is shutting down")
		return
	}
	header := w.Header()
	withoutDefaults(header)
	header.Set("Content-Type", grpcContentType)
	header.Set(http.TrailerPrefix+statusHeader, "0")
	w.Write(s.serving)
}

// record counts a finished call and its duration.
func (s *Server) record(c *call) {
	labels := c.endpoint + "/" + c.outcome(c.writer.Header())
	s.metrics.RecordCount("Edge/Calls/"+labels, 1)
	s.metrics.RecordDuration("Edge/Duration/"+labels, time.Since(c.started))
}
