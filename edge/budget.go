package edge

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"
)

var errAcquisitionTimeout = errors.New("timed out acquiring an endpoint connection")

// Only the wait uses the edge deadline. The original context owns the stream.
type acquisitionBudget struct {
	until  time.Time
	client time.Time
}

func budgetFor(req *http.Request) acquisitionBudget {
	ctx := req.Context()
	started := time.Now()
	value := req.Header.Get(timeoutHeader)
	if c, ok := ctx.Value(callKey{}).(*call); ok {
		started, value = c.started, c.timeout
	}
	b := acquisitionBudget{until: started.Add(dialTimeout)}
	if timeout, ok := parseTimeout(value); ok {
		b.client = started.Add(timeout)
		if b.client.Before(b.until) {
			b.until = b.client
		}
	}
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(b.until) {
		b.until = deadline
	}
	return b
}

func (b acquisitionBudget) expired(ctx context.Context, now time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if now.Before(b.until) {
		return nil
	}
	if !b.client.IsZero() && !now.Before(b.client) {
		return context.DeadlineExceeded
	}
	if deadline, ok := ctx.Deadline(); ok && !now.Before(deadline) {
		return context.DeadlineExceeded
	}
	return errAcquisitionTimeout
}

// Use the finest unit fitting eight digits. Round up as a gRPC client does.
func formatTimeout(d time.Duration) string {
	for i, unit := range [...]time.Duration{time.Nanosecond, time.Microsecond, time.Millisecond, time.Second, time.Minute, time.Hour} {
		n := 1 + (d-1)/unit
		if n < 100000000 {
			return strconv.FormatInt(int64(n), 10) + "numSMH"[i:i+1]
		}
	}
	panic("duration exceeds gRPC timeout range")
}
