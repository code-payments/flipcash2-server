package edge

import (
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
)

func TestRefuse(t *testing.T) {
	w := httptest.NewRecorder()
	Refuse(w, codes.PermissionDenied, "100% café\n")
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "7", w.Header().Get("grpc-status"))
	require.Equal(t, "100%25 caf%C3%A9%0A", w.Header().Get("grpc-message"))
	require.False(t, w.Flushed)

	for _, code := range []codes.Code{codes.OK, 17, 1 << 30} {
		w := httptest.NewRecorder()
		Refuse(w, code, "")
		require.Equal(t, "13", w.Header().Get("grpc-status"))
	}
}

func TestParseTimeout(t *testing.T) {
	for value, want := range map[string]time.Duration{
		"1H": time.Hour, "2M": 2 * time.Minute, "3S": 3 * time.Second, "4m": 4 * time.Millisecond,
		"5u": 5 * time.Microsecond, "6n": 6, "99999999H": math.MaxInt64,
	} {
		got, ok := parseTimeout(value)
		require.True(t, ok, value)
		require.Equal(t, want, got)
	}
	for _, value := range []string{"", "1", "S", "1s", "-1S", "+1S", "1.5S", "123456789S"} {
		_, ok := parseTimeout(value)
		require.False(t, ok, value)
	}
}

func TestResetCode(t *testing.T) {
	want := map[uint32]codes.Code{
		0: codes.Internal, 1: codes.Internal, 2: codes.Internal, 3: codes.ResourceExhausted, 7: codes.Unavailable,
		8: codes.Canceled, 11: codes.ResourceExhausted, 12: codes.PermissionDenied, 13: codes.Internal, 99: codes.Unknown,
	}
	for code, want := range want {
		got, ok := resetCode(fmt.Errorf("wrapped: %w", streamReset{Code: code}), false)
		require.True(t, ok)
		require.Equal(t, want, got, code)
	}
	got, _ := resetCode(streamReset{Code: 8}, true)
	require.Equal(t, codes.DeadlineExceeded, got)
	_, ok := resetCode(http.ErrAbortHandler, true)
	require.False(t, ok)
}

func TestHTTPStatusCode(t *testing.T) {
	for status, want := range map[int]codes.Code{
		0: codes.Unknown, 200: codes.Unknown, 400: codes.Internal, 401: codes.Unauthenticated, 403: codes.PermissionDenied,
		404: codes.Unimplemented, 429: codes.Unavailable, 500: codes.Unknown, 502: codes.Unavailable, 503: codes.Unavailable, 504: codes.Unavailable,
	} {
		require.Equal(t, want, httpStatusCode(status), status)
	}
}
