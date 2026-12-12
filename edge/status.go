package edge

import (
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
)

const (
	grpcContentType = "application/grpc"
	statusHeader    = "Grpc-Status"
	messageHeader   = "Grpc-Message"
	timeoutHeader   = "Grpc-Timeout"
)

// Refuse answers a call with a gRPC status instead of forwarding it. It is
// how a check (see WithChecks) turns a call away: call it, then return without
// calling the next handler. The message reaches the app, so it must not say
// anything the app shouldn't know. A code that isn't an error's is sent as
// codes.Internal.
//
// The status goes out in the headers, and they end the stream: that is how
// gRPC sends an error with no reply message, and a client ignores a status in
// headers that don't. So nothing may be written to w before or after.
func Refuse(w http.ResponseWriter, code codes.Code, message string) {
	if code == codes.OK || code > codes.Unauthenticated {
		code = codes.Internal
	}
	header := w.Header()
	withoutDefaults(header)
	header.Set("Content-Type", grpcContentType)
	header.Set(statusHeader, strconv.Itoa(int(code)))
	header.Set(messageHeader, encodeMessage(message))
	w.WriteHeader(http.StatusOK)
}

// withoutDefaults keeps net/http from adding a date, or a length of zero to
// an answer with no body, which the backend didn't send.
func withoutDefaults(header http.Header) {
	for _, name := range []string{"Date", "Content-Length"} {
		if _, ok := header[name]; !ok {
			header[name] = nil
		}
	}
}

// encodeMessage percent-encodes a status message as gRPC does.
func encodeMessage(message string) string {
	var encoded strings.Builder
	for i := range len(message) {
		if c := message[i]; c >= ' ' && c <= '~' && c != '%' {
			encoded.WriteByte(c)
		} else {
			fmt.Fprintf(&encoded, "%%%02X", c)
		}
	}
	return encoded.String()
}

// parseTimeout reads a grpc-timeout header: up to eight digits and a unit.
func parseTimeout(value string) (time.Duration, bool) {
	if len(value) < 2 || len(value) > 9 {
		return 0, false
	}
	unit, ok := map[byte]time.Duration{
		'H': time.Hour,
		'M': time.Minute,
		'S': time.Second,
		'm': time.Millisecond,
		'u': time.Microsecond,
		'n': time.Nanosecond,
	}[value[len(value)-1]]
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseUint(value[:len(value)-1], 10, 32)
	if err != nil {
		return 0, false
	}
	if n > uint64(math.MaxInt64/unit) {
		return math.MaxInt64, true // some 292 years
	}
	return time.Duration(n) * unit, true
}

// streamReset is how net/http reports that the peer reset a stream: its own
// error type isn't exported, but converts itself to one of the same fields.
type streamReset struct {
	StreamID uint32
	Code     uint32
	Cause    error
}

func (e streamReset) Error() string { return fmt.Sprintf("stream reset with code %d", e.Code) }

// resetCode returns the gRPC code for an error that is the backend resetting
// a call's stream: the code a gRPC client gives it, which the app would have
// seen had it been connected to the backend itself. timedOut is whether the
// call's deadline has passed, since a backend cancels a stream when it does.
func resetCode(err error, timedOut bool) (codes.Code, bool) {
	var reset streamReset
	if !errors.As(err, &reset) {
		return codes.OK, false
	}
	switch reset.Code {
	case 0x0, 0x1, 0x2, 0x4, 0x5, 0x6, 0x9, 0xa, 0xd: // errors of the protocol or the peer
		return codes.Internal, true
	case 0x3, 0xb: // FLOW_CONTROL_ERROR, ENHANCE_YOUR_CALM
		return codes.ResourceExhausted, true
	case 0x7: // REFUSED_STREAM
		return codes.Unavailable, true
	case 0x8: // CANCEL
		if timedOut {
			return codes.DeadlineExceeded, true
		}
		return codes.Canceled, true
	case 0xc: // INADEQUATE_SECURITY
		return codes.PermissionDenied, true
	}
	return codes.Unknown, true
}

// httpStatusCode returns the gRPC code a client gives an answer that has an
// HTTP status and no gRPC one, as a load balancer's own errors are.
func httpStatusCode(status int) codes.Code {
	switch status {
	case http.StatusBadRequest:
		return codes.Internal
	case http.StatusUnauthorized:
		return codes.Unauthenticated
	case http.StatusForbidden:
		return codes.PermissionDenied
	case http.StatusNotFound:
		return codes.Unimplemented
	case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return codes.Unavailable
	}
	return codes.Unknown
}
