package edge

import (
	"context"
	"math/rand/v2"
	"time"

	"go.uber.org/zap"
)

const (
	// spareYoungerThan is how long a call must have been open for a shutdown
	// wave to end it. Ordinary requests take far less, so they finish.
	spareYoungerThan = 5 * time.Second

	// endedCallsTimeout bounds waiting for the handlers of ended calls. One
	// that can't send its status is reset after resetAfter, so past this only
	// a check that ignores its context is still running.
	endedCallsTimeout = resetAfter + time.Second

	// flushPause is left between the last call ending and the connections
	// closing. A handler returns a moment before net/http has written its
	// last frames, and closing an idle connection doesn't wait for them.
	flushPause = 100 * time.Millisecond

	// closeTimeout bounds closing the incoming connections cleanly.
	closeTimeout = time.Second
)

// Shutdown stops the server, ending every call still open, and returns once
// nothing is left. Call it once the process is told to stop.
//
// The health check fails from the first moment, so that the load balancer
// sends new calls elsewhere. Until it has noticed they keep coming, and they
// are served: the rest takes the whole spread even if nothing is open. The
// open calls are ended in waves, evenly over the spread and the first at
// once, so that the streams apps reopen, each with a sync behind it, reach
// the other servers a wave at a time rather than as one herd. A wave ends its
// share, picked at random, of the calls that have been open for 5 seconds or
// more: the younger ones are mostly ordinary requests about to finish, and a
// stream among them is old enough for a later wave. At the end of the spread
// the server takes no more calls and ends whatever is left.
//
// A call the edge ends gets UNAVAILABLE, which apps already see when a server
// behind the edge is deployed. One whose app isn't reading what came before
// can't be sent a status, so after a second its stream is reset instead, which
// a gRPC client reports as INTERNAL: a stuck app can't hold up the shutdown.
//
// If ctx ends sooner, every call still open is ended at once, and Shutdown
// returns ctx's error within a few seconds. Give it the spread and a few
// seconds more. A later call to Shutdown waits for the first one's work, and
// its ctx can cut that short too.
func (s *Server) Shutdown(ctx context.Context) error {
	s.shutdownOnce.Do(func() {
		s.mu.Lock()
		s.draining.Store(true)
		served := s.served
		s.mu.Unlock()
		go s.drain(served)
	})
	select {
	case <-s.drained:
		return nil
	case <-ctx.Done():
	}
	s.hurryOnce.Do(func() { close(s.hurry) })
	<-s.drained
	return ctx.Err()
}

func (s *Server) drain(served bool) {
	defer close(s.drained)
	if served {
		s.log.Info("Shutting down", zap.Int("calls", s.openCalls()), zap.Duration("spread", s.shutdownSpread), zap.Int("waves", s.shutdownWaves))
		s.runWaves()
	}

	left := s.stop()
	s.log.Info("Taking no more calls and ending the ones left", zap.Int("calls", len(left)))
	for _, c := range left {
		c.end()
	}
	select {
	case <-s.noCalls:
	case <-time.After(endedCallsTimeout):
		s.log.Warn("Some calls are still running after they were ended", zap.Int("calls", s.openCalls()))
	}
	if served {
		time.Sleep(flushPause)
	}

	ctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
	defer cancel()
	if s.http.Shutdown(ctx) != nil {
		s.http.Close()
	}
	for _, endpoint := range s.endpoints {
		endpoint.backend.Close()
	}
}

// runWaves ends open calls a wave at a time, until the spread is over or
// Shutdown is hurried.
func (s *Server) runWaves() {
	if s.shutdownSpread == 0 {
		return
	}
	ticker := time.NewTicker(max(1, s.shutdownSpread/time.Duration(s.shutdownWaves)))
	defer ticker.Stop()
	for left := s.shutdownWaves; left > 0; left-- {
		select {
		case <-s.hurry: // both may be ready below
			return
		default:
		}
		s.endWave(left)
		select {
		case <-ticker.C:
		case <-s.hurry:
			return
		}
	}
}

// endWave ends one wave's share of the open calls: with one wave left all
// that are old enough, with two left half of them, and so on.
func (s *Server) endWave(wavesLeft int) {
	var old []*call
	s.mu.Lock()
	for c := range s.calls {
		if time.Since(c.started) >= s.spareFor && !c.isEnded() {
			old = append(old, c)
		}
	}
	s.mu.Unlock()
	rand.Shuffle(len(old), func(i, j int) { old[i], old[j] = old[j], old[i] })
	for _, c := range old[:(len(old)+wavesLeft-1)/wavesLeft] {
		c.end()
	}
}

// begin takes a call, unless the server takes no more.
func (s *Server) begin(c *call) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return false
	}
	s.calls[c] = struct{}{}
	return true
}

// finish ends a call's handling. Nothing touches its writer after.
func (s *Server) finish(c *call) {
	c.finish()
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.calls, c)
	if s.stopped && len(s.calls) == 0 {
		close(s.noCalls)
	}
}

// stop takes no more calls from here on, and returns the ones still open.
func (s *Server) stop() []*call {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopped = true
	if len(s.calls) == 0 {
		close(s.noCalls)
	}
	left := make([]*call, 0, len(s.calls))
	for c := range s.calls {
		left = append(left, c)
	}
	return left
}

func (s *Server) openCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}
