package edge

import (
	"container/heap"
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"go.uber.org/zap"

	ocp_metrics "github.com/code-payments/ocp-server/metrics"
)

const (
	// At the socket cap the first otherwise admissible miss after two
	// seconds of GOAWAY grace reclaims one slot. This gives short calls
	// time to finish without waiting indefinitely for streams. Further
	// forced closes start at least half a second after the last completes.
	// With sustained demand and no dial or close outstanding, the wait
	// to start reclaiming is thus at most two seconds plus the interval
	// to the next miss. Close latency and normal dial budgets still apply.
	// A miss never queues behind grace or close, nor gets replayed.
	drainGrace   = 2 * time.Second
	drainSpacing = 500 * time.Millisecond

	// dialTimeout bounds opening a connection to an endpoint, TLS and HTTP/2
	// handshakes included, and separately each call's entire wait. Endpoints
	// are in the same network, where it takes milliseconds.
	dialTimeout = 5 * time.Second

	// connIdleTimeout closes a connection this long after its last call. It
	// is well under the 60 seconds after which an Application Load Balancer
	// closes one, so a call is never placed on a connection being closed
	// under it for that.
	connIdleTimeout = 30 * time.Second

	// dialWarnInterval is how often, at most, a pool logs that it can't open
	// a connection during an outage.
	dialWarnInterval = 10 * time.Second
)

var (
	errCoolingDown = errors.New("endpoint connection attempts paused")
	errOverloaded  = errors.New("endpoint capacity exhausted")
	errPoolClosed  = errors.New("connection pool is closed")
	errNoStreams   = errors.New("the peer takes no calls on a new connection")
)

// backend carries calls to one endpoint. It is all the rest of the edge knows
// of how an endpoint is reached, so that a later one can pick live servers
// itself, with no load balancer in between, and change nothing else.
type backend interface {
	// RoundTrip sends one call, as http.RoundTripper describes. The call is
	// in progress until the response's body is closed or its context ends,
	// which ends it at once, whatever it is waiting for.
	http.RoundTripper
	startReporting()

	// Close ends every call still in progress and releases the connections.
	// Later calls fail.
	Close()
}

// pool is the backend for an endpoint behind one address: HTTP/2 connections
// to it, opened as calls need them.
//
// Every connection carries at most maxStreams calls at a time, or fewer if
// the peer announces a lower limit. The cap is the pool's own, and not left
// to Go's HTTP/2 client, because the client assumes 1,000 for a peer that
// announces none, which an Application Load Balancer, documented to take 128,
// is not documented to announce. A call takes a place on a connection before
// it is sent (reserve), since Go makes a call sent to a full connection wait
// for another to end.
//
// A call goes to the oldest connection with a free place, so that when there
// are fewer calls the newest connections empty and close. When every
// connection is full the pool opens connections up to the endpoint limits,
// counting those already being opened, and a call waits for nothing but
// that: never for another call to end (though it takes the place of one that
// does), and no longer than its own context. When a connection can't be
// opened, the calls it was for fail. Nothing is ever retried.
//
// A connection the peer is closing (it sent GOAWAY), or that broke, takes no
// new call; those on it finish subject to drainGrace under pressure. A connection that has had no call
// for idleTimeout is closed. That does not depend on every place being free,
// because Go can hold the place of a call that was cancelled: it resets such
// a stream and, if nothing has come from the peer since the call was sent,
// counts it until the peer answers a PING. Load balancers are not documented
// to answer one. A connection can therefore lose places, which is safe, but
// with no calls left it still closes.
type pool struct {
	metrics     ocp_metrics.Provider
	log         *zap.Logger
	dial        func(context.Context) (*endpointConn, error)
	limits      EndpointConfig
	maxStreams  int
	idleTimeout time.Duration

	// ctx ends every dial when the pool closes. Wait for dials and state hooks.
	ctx     context.Context
	cancel  context.CancelFunc
	workers sync.WaitGroup

	mu        sync.Mutex // guards everything below, and every poolConn
	closed    bool
	conns     []*poolConn
	ready     eligible
	sequence  uint64
	assigned  int       // reservations and calls until done, including on broken sockets
	waiting   list.List // of *waiter, oldest first
	dialing   int       // connections being opened
	retiring  int       // sockets being closed outside mu
	draining  list.List // busy GOAWAY connections in observation order
	nextForce time.Time

	// placesPerConn is how many calls the next connection is expected to
	// take: what the newest one did, or maxStreams before there is one. It
	// only decides how many connections a burst of calls opens at once.
	placesPerConn int

	backoff    time.Duration // nonzero until a usable connection opens
	retryAt    time.Time
	dialWarned time.Time // when a failed dial was last logged
}

type poolConn struct {
	cc      *endpointConn
	slot    int // in conns, -1 once removed
	index   int // in ready, -1 when unavailable
	order   uint64
	stop    chan struct{}
	recheck *time.Timer // owned by the state worker, scheduled under mu

	drain      *list.Element
	forceAfter time.Time

	// calls is how many calls hold the connection, from reserve to done.
	calls     int
	idleSince time.Time
	idleTimer *time.Timer // nil until the connection is first idle
}

// waiter is a call waiting for a connection to be opened. conn or err is set
// before ready is closed.
type waiter struct {
	since time.Time
	ready chan struct{}
	conn  *poolConn
	err   error
}

func newEndpointPool(log *zap.Logger, metrics ocp_metrics.Provider, limits EndpointConfig, dial func(context.Context) (*endpointConn, error)) *pool {
	ctx, cancel := context.WithCancel(context.Background())
	return &pool{
		metrics:       metrics,
		log:           log,
		dial:          dial,
		limits:        limits,
		maxStreams:    limits.MaxStreamsPerConnection,
		idleTimeout:   connIdleTimeout,
		ctx:           ctx,
		cancel:        cancel,
		placesPerConn: limits.MaxStreamsPerConnection,
	}
}

func (p *pool) RoundTrip(req *http.Request) (*http.Response, error) {
	start := time.Now()
	budget := budgetFor(req)
	conn, reason, err := p.acquire(req.Context(), budget)
	// Assignment can win the select just as the caller times out or cancels.
	now := time.Now()
	if expired := budget.expired(req.Context(), now); expired != nil {
		err = expired
	}
	p.recordAcquisition(now.Sub(start), reason, err)
	// A provider may take time. Check again immediately before sending.
	if err == nil {
		now = time.Now()
		err = budget.expired(req.Context(), now)
	}
	if err != nil {
		if conn != nil {
			conn.cc.Release()
			p.done(conn)
		}
		if req.Body != nil {
			req.Body.Close()
		}
		return nil, err
	}
	if !budget.client.IsZero() {
		req = req.WithContext(req.Context())
		req.Header = req.Header.Clone()
		req.Header.Set(timeoutHeader, formatTimeout(budget.client.Sub(now)))
	}
	resp, err := conn.cc.RoundTrip(req) // uses up the place reserved
	if err != nil {
		p.done(conn)
		return nil, err
	}
	if resp.Body == http.NoBody {
		// Over already, which the caller can tell by the body.
		p.done(conn)
		return resp, nil
	}
	// Go's client stops looking at the context once the response has begun. A
	// call that is waiting for the app's next message, or for a peer that
	// takes in no more, would go on until something else happened on the
	// connection. Closing the response's body is what resets the stream. The
	// place is given back then too, and not only by the caller's Close, which
	// a handler that panics never gets to.
	//
	// It all happens only once, also because each time the body is closed Go
	// tells the peer again that it may send as much more as was left unread.
	body := resp.Body
	end := sync.OnceValue(func() error {
		defer p.done(conn)
		return body.Close()
	})
	resp.Body = &pooledBody{
		ReadCloser: body,
		end:        end,
		unwatch:    context.AfterFunc(req.Context(), func() { end() }),
	}
	return resp, nil
}

// pooledBody is a response body that ends its call's hold on a connection
// when it is closed.
type pooledBody struct {
	io.ReadCloser
	end     func() error
	unwatch func() bool // stops waiting for the call's context
}

func (b *pooledBody) Close() error {
	b.unwatch()
	return b.end()
}

// acquire returns a connection with a place reserved on it for one call,
// which must then either be sent on it or give the place back (release).
func (p *pool) acquire(ctx context.Context, budget acquisitionBudget) (*poolConn, rejectionReason, error) {
	if err := budget.expired(ctx, time.Now()); err != nil {
		return nil, "", err
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, "", errPoolClosed
	}
	if p.assigned+p.waiting.Len() >= p.limits.MaxActiveCalls {
		p.mu.Unlock()
		return nil, activeLimit, errOverloaded
	}
	if conn := p.lookup(); conn != nil {
		p.mu.Unlock()
		return conn, "", nil
	}
	if p.dialing == 0 && time.Now().Before(p.retryAt) {
		p.mu.Unlock()
		return nil, "", errCoolingDown
	}
	if p.waiting.Len() >= p.limits.MaxWaiters {
		p.mu.Unlock()
		return nil, waiterLimit, errOverloaded
	}
	if p.dialing == 0 && len(p.conns)+p.retiring >= p.limits.MaxConnections {
		// A close in progress will already free a slot. Never interrupt
		// another stream while that or a replacement dial can help.
		if front := p.draining.Front(); front != nil && p.retiring == 0 {
			c := front.Value.(*poolConn)
			now := time.Now()
			if !now.Before(c.forceAfter) && !now.Before(p.nextForce) && budget.expired(ctx, now) == nil {
				p.retire(c, true)
			}
		}
		p.mu.Unlock()
		return nil, connectionLimit, errOverloaded
	}
	w := &waiter{since: time.Now(), ready: make(chan struct{})}
	place := p.waiting.PushBack(w)
	p.dialForWaiting()
	p.mu.Unlock()

	timer := time.NewTimer(time.Until(budget.until))
	defer timer.Stop()
	select {
	case <-w.ready:
		// Only dialForWaiting can reject a call already in the queue.
		if w.err == errOverloaded {
			return nil, connectionLimit, w.err
		}
		return w.conn, "", w.err
	case <-ctx.Done():
	case <-timer.C:
	}
	p.mu.Lock()
	p.waiting.Remove(place) // no-op if already answered
	p.mu.Unlock()
	if w.conn != nil {
		w.conn.cc.Release()
		p.done(w.conn)
	}
	return nil, "", budget.expired(ctx, time.Now())
}

// reserve takes a place on a connection, if it has one. Both counts are held
// to the cap: InFlight is Go's, of every stream that is or will be open on
// the connection, and calls is the pool's own, which spares asking about a
// connection that is plainly full. Only the pool reserves, and only with mu
// held, so neither can grow between the check and the reservation. Requires
// mu.
func (p *pool) reserve(conn *poolConn) bool {
	if conn.calls >= p.maxStreams || conn.cc.InFlight() >= p.maxStreams || conn.cc.Reserve() != nil {
		return false
	}
	p.assigned++
	conn.calls++
	return true
}

// done ends a call's hold on a connection.
func (p *pool) done(conn *poolConn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.doneLocked(conn)
}

func (p *pool) doneLocked(conn *poolConn) {
	p.assigned--
	conn.calls--
	if p.closed || conn.slot < 0 {
		return
	}
	p.serveWaiting(conn)
	if conn.calls > 0 {
		return
	}
	if conn.drain != nil || conn.cc.Err() != nil {
		p.retire(conn, false)
		return
	}
	p.startIdle(conn)
}

// startIdle starts the clock on a connection with no calls. Requires mu.
func (p *pool) startIdle(conn *poolConn) {
	conn.idleSince = time.Now()
	if conn.idleTimer == nil {
		conn.idleTimer = time.AfterFunc(p.idleTimeout, func() { p.closeIdle(conn) })
	} else {
		conn.idleTimer.Reset(p.idleTimeout)
	}
}

// closeIdle closes a connection if it has had no call since its clock was
// started. The clock isn't stopped when a call arrives; it is restarted when
// the last one ends.
func (p *pool) closeIdle(conn *poolConn) {
	p.mu.Lock()
	if p.closed || conn.slot < 0 || conn.calls > 0 || time.Since(conn.idleSince) < p.idleTimeout {
		p.mu.Unlock()
		return
	}
	p.retire(conn, false)
	p.mu.Unlock()
}

// retire detaches a socket, keeping it charged until Close returns. Calls
// still own their assignments until doneLocked, even after removal. Requires mu.
func (p *pool) retire(conn *poolConn, forced bool) {
	if conn.drain != nil {
		p.draining.Remove(conn.drain)
		conn.drain = nil
	}
	if conn.index >= 0 {
		heap.Remove(&p.ready, conn.index)
	}
	last := len(p.conns) - 1
	p.conns[conn.slot] = p.conns[last]
	p.conns[conn.slot].slot = conn.slot
	p.conns[last] = nil
	p.conns = p.conns[:last]
	conn.slot = -1
	close(conn.stop)
	if conn.idleTimer != nil {
		conn.idleTimer.Stop()
	}
	p.retiring++
	p.workers.Go(func() {
		conn.cc.Close()
		p.mu.Lock()
		p.retiring--
		if forced {
			p.nextForce = time.Now().Add(drainSpacing)
		}
		p.mu.Unlock()
	})
}

// serveWaiting gives a connection's free places to the calls that have waited
// longest. Requires mu.
func (p *pool) serveWaiting(conn *poolConn) {
	p.refresh(conn)
	for p.waiting.Len() > 0 {
		next := p.lookup()
		if next == nil {
			return
		}
		p.answerOldest(next, nil)
	}
}

// answerOldest ends the oldest waiting call's wait. Requires mu.
func (p *pool) answerOldest(conn *poolConn, err error) {
	w := p.waiting.Remove(p.waiting.Front()).(*waiter)
	w.conn, w.err = conn, err
	close(w.ready)
}

func jitteredDelay(base time.Duration) time.Duration {
	spread := base / 5
	return min(2*time.Second, base-spread+rand.N(2*spread+1))
}

// dialForWaiting starts enough opens for outstanding demand, within the
// endpoint limits. Requires mu.
func (p *pool) dialForWaiting() {
	// During recovery, demand after retryAt starts one shared probe.
	// No timer or background retries are needed.
	limit := p.limits.MaxConcurrentDials
	if p.backoff != 0 {
		limit = 1
	}
	for !p.closed && p.dialing < limit &&
		len(p.conns)+p.retiring+p.dialing < p.limits.MaxConnections && p.waiting.Len() > p.dialing*p.placesPerConn {
		p.dialing++
		probe := p.backoff != 0
		p.workers.Go(func() { p.open(probe) })
	}
	// The last opening connection may have advertised fewer places than
	// expected. Never queue behind established streams.
	if p.dialing == 0 {
		for p.waiting.Len() > 0 {
			p.answerOldest(nil, errOverloaded)
		}
	}
}

// open opens one connection and gives it to the waiting calls, or fails the
// ones it was for.
func (p *pool) open(probe bool) {
	ctx, cancel := context.WithTimeout(p.ctx, dialTimeout)
	defer cancel()
	cc, err := p.dial(ctx)

	p.mu.Lock()
	places := 0
	if err == nil {
		places = min(p.maxStreams, cc.Available())
		if places == 0 || cc.Err() != nil {
			p.mu.Unlock()
			cc.Close()
			cc = nil
			err = errNoStreams
			p.mu.Lock()
		}
	}
	p.dialing--
	if p.closed {
		p.mu.Unlock()
		if cc != nil {
			cc.Close()
		}
		return
	}
	if err != nil {
		now := time.Now()
		// Overlapping opens observe the same outage. Only the first failure
		// starts a cooldown. Only a failed recovery probe advances it.
		if p.backoff == 0 || probe {
			p.backoff = min(2*time.Second, max(100*time.Millisecond, 2*p.backoff))
			p.retryAt = now.Add(jitteredDelay(p.backoff))
		}
		warn := now.Sub(p.dialWarned) >= dialWarnInterval
		if warn {
			p.dialWarned = now
		}
		// Fail demand that the remaining opens cannot cover. A subsequent
		// caller can probe once the cooldown expires.
		failure := fmt.Errorf("opening endpoint connection: %w", err)
		for p.waiting.Len() > p.dialing*p.placesPerConn {
			p.answerOldest(nil, failure)
		}
		p.mu.Unlock()
		p.metrics.RecordCount("Edge/DialFailures/"+p.limits.Name, 1)
		if warn {
			p.log.Warn("Failed to open a connection to an endpoint", zap.Error(err))
		}
		return
	}
	defer p.mu.Unlock()
	p.backoff = 0
	p.retryAt = time.Time{}
	p.placesPerConn = places
	p.sequence++
	conn := &poolConn{cc: cc, slot: len(p.conns), index: -1, order: p.sequence}
	p.watch(conn)
	p.conns = append(p.conns, conn)
	p.serveWaiting(conn)
	p.dialForWaiting()
	if conn.calls == 0 {
		p.startIdle(conn)
	}
}

func (p *pool) Close() {
	p.mu.Lock()
	p.closed = true
	conns := p.conns
	p.conns = nil
	p.ready = nil
	p.draining.Init()
	for _, conn := range conns {
		close(conn.stop)
		if conn.idleTimer != nil {
			conn.idleTimer.Stop()
		}
	}
	for p.waiting.Len() > 0 {
		p.answerOldest(nil, errPoolClosed)
	}
	p.mu.Unlock()

	p.cancel()
	p.workers.Wait()
	var closes sync.WaitGroup
	for _, conn := range conns {
		closes.Go(func() { conn.cc.Close() })
	}
	closes.Wait()
}
