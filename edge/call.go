package edge

import (
	"context"
	"io"
	"net/http"
	"net/netip"
	"strconv"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
)

// resetAfter is how long a call the edge ended has to send its status. Only
// one whose app is not reading takes longer, and its stream is then reset.
const resetAfter = time.Second

// Call is what the edge has worked out about a call by the time its checks
// run. A check gets it with CallFromContext.
type Call struct {
	// Method is the full method name, "/package.Service/Method", the one the
	// call is routed by.
	Method string

	// ClientAddr is the app's address, from the resolver NewServer was given.
	ClientAddr netip.Addr
}

type callKey struct{}

// CallFromContext returns the call a request's context belongs to.
func CallFromContext(ctx context.Context) (Call, bool) {
	c, ok := ctx.Value(callKey{}).(*call)
	if !ok {
		return Call{}, false
	}
	return c.Call, true
}

// call is one call in progress. What isn't under mu belongs to its handler.
type call struct {
	Call
	started time.Time
	request context.Context // the app's: done once the app gives up or is gone
	timeout string          // the grpc-timeout header

	endpoint   string      // once routed
	forwarded  bool        // handed to the endpoint's proxy
	httpStatus int         // of the backend's answer, once there is one
	stripped   http.Header // of the backend's answer, see betweenNeighbours

	cancel context.CancelFunc
	body   io.Closer // the request's
	writer http.ResponseWriter

	mu       sync.Mutex
	ended    bool // by the edge, for shutdown
	finished bool // the handler is about to return
}

// end ends a call for shutdown. The handler then sees its backend stream fail
// and answers with a status (see failure). The request's body is closed too,
// because a read of it that is waiting for the app's next message doesn't
// notice the context. If the handler can't answer, because the app isn't
// reading what came before, the stream is reset.
func (c *call) end() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ended || c.finished {
		return
	}
	c.ended = true
	c.cancel()
	c.body.Close()
	time.AfterFunc(resetAfter, c.reset)
}

// reset resets the app's stream, which is what a write deadline in the past
// does. The writer can't be touched once the handler has returned.
func (c *call) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.finished {
		http.NewResponseController(c.writer).SetWriteDeadline(time.Unix(1, 0))
	}
}

func (c *call) finish() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.finished = true
	c.cancel()
}

func (c *call) isEnded() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ended
}

// failure returns the status of a call whose backend stream failed with err,
// before its answer or in the middle of it. The message says nothing of the
// endpoint, nor of what err says.
func (c *call) failure(err error) (codes.Code, string) {
	if c.isEnded() {
		return codes.Unavailable, "the server is shutting down"
	}
	if c.request.Err() == context.DeadlineExceeded {
		return codes.DeadlineExceeded, "the call timed out"
	}
	if c.request.Err() != nil {
		return codes.Canceled, "the call was cancelled"
	}
	if err == errOverloaded {
		return codes.ResourceExhausted, "the endpoint is busy"
	}
	// A wrapped deadline from the shared dial is a backend failure.
	if err == context.DeadlineExceeded {
		return codes.DeadlineExceeded, "the call timed out"
	}
	timeout, ok := parseTimeout(c.timeout)
	if code, ok := resetCode(err, ok && time.Since(c.started) >= timeout); ok {
		return code, "the server ended the call"
	}
	return codes.Unavailable, "the server can't be reached"
}

// outcome returns the code the call ended with, for metrics: the status that
// was sent, and otherwise the one the app's gRPC client will come up with.
func (c *call) outcome(header http.Header) string {
	for _, name := range []string{http.TrailerPrefix + statusHeader, statusHeader} {
		if values := header[name]; len(values) > 0 {
			// A backend can send any number, and each would be a metric.
			code, err := strconv.ParseUint(values[0], 10, 32)
			if err != nil || codes.Code(code) > codes.Unauthenticated {
				return "Other"
			}
			return codes.Code(code).String()
		}
	}
	switch {
	case c.isEnded():
		return codes.Unavailable.String()
	case c.request.Err() != nil:
		return codes.Canceled.String()
	}
	return httpStatusCode(c.httpStatus).String()
}
