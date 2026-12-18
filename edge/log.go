package edge

import (
	"errors"
	"log"
	"os"
	"strings"

	"go.uber.org/zap"
)

// newErrorLog returns the logger net/http and httputil.ReverseProxy report
// problems to. They put what they like in a line, and it can be a header's
// value or a client's address, so what they say is not repeated: a line is
// logged as the problem it is recognized as, and any other only as message.
func newErrorLog(logger *zap.Logger, message string) *log.Logger {
	return log.New(&errorLog{log: logger, message: message}, "", 0)
}

type errorLog struct {
	log     *zap.Logger
	message string
}

func (l *errorLog) Write(line []byte) (int, error) {
	text := strings.TrimSpace(string(line))
	switch {
	case strings.HasPrefix(text, "http: Accept error:"):
		// The operating system's error, and about the listener.
		l.log.Error("Accepting connections failed", zap.String("reason", text))
	case strings.HasPrefix(text, "http: TLS handshake error"):
		l.log.Info("A connection's TLS handshake failed")
	case strings.HasPrefix(text, "http2: server: error reading preface"):
		l.log.Info("A connection was not HTTP/2")
	case strings.HasPrefix(text, "http2: server connection error"):
		l.log.Warn("A connection was closed for breaking the HTTP/2 protocol")
	case strings.Contains(text, "panic serving"):
		l.log.Error("Serving a connection panicked")
	default:
		l.log.Warn(l.message)
	}
	return len(line), nil
}

// checkDebugLogging refuses the GODEBUG settings that make net/http write
// every header's value, and at level 2 every body, to the standard logger. It
// looks for them as net/http does: anywhere in the variable.
func checkDebugLogging() error {
	setting := os.Getenv("GODEBUG")
	if strings.Contains(setting, "http2debug=1") || strings.Contains(setting, "http2debug=2") {
		return errors.New("GODEBUG has http2debug set, which logs headers and bodies")
	}
	return nil
}
