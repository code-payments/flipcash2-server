package edge

import (
	"container/heap"
	"net/http"
	"time"
)

// eligible is a min-heap by opening order. Full connections cost nothing
// to skip. A peer may lower its limit or send GOAWAY before the worker runs,
// so lookup verifies the candidate and drops stale entries as it finds them.
type eligible []*poolConn

func (h eligible) Len() int           { return len(h) }
func (h eligible) Less(i, j int) bool { return h[i].order < h[j].order }
func (h eligible) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}
func (h *eligible) Push(x any) {
	c := x.(*poolConn)
	c.index = len(*h)
	*h = append(*h, c)
}
func (h *eligible) Pop() any {
	i := len(*h) - 1
	c := (*h)[i]
	(*h)[i] = nil
	*h = (*h)[:i]
	c.index = -1
	return c
}

// All index operations require p.mu.
func (p *pool) refresh(c *poolConn) {
	available := c.drain == nil && c.calls < p.maxStreams && c.cc.InFlight() < p.maxStreams && c.cc.Available() > 0
	if available && c.index < 0 {
		heap.Push(&p.ready, c)
	}
	if !available {
		p.unavailable(c)
	}
}

// A reset can briefly count twice in Go (stream plus pending reset).
// The state hook may never see that increase, so returning to the old
// count need not trigger it. When Go alone reports a full connection,
// recheck locally until the counts settle or the connection retires.
// This sends no frames and adds no search to acquisition or release.
func (p *pool) unavailable(c *poolConn) {
	if c.index >= 0 {
		heap.Remove(&p.ready, c.index)
	}
	if c.drain == nil && c.calls < p.maxStreams {
		c.recheck.Reset(250 * time.Millisecond)
	}
}

func (p *pool) lookup() *poolConn {
	for len(p.ready) > 0 {
		c := p.ready[0]
		if p.reserve(c) {
			p.refresh(c)
			return c
		}
		p.unavailable(c)
	}
	return nil
}

// Reserve and Release can invoke the state hook synchronously under mu.
// Coalesce notifications without taking the lock. A worker per socket
// handles asynchronous SETTINGS, GOAWAY, reset acknowledgements and failures.
func (p *pool) watch(c *poolConn) {
	changed := make(chan struct{}, 1)
	c.stop = make(chan struct{})
	c.recheck = time.NewTimer(time.Hour)
	c.recheck.Stop()
	c.cc.SetStateHook(func(*http.ClientConn) {
		select {
		case changed <- struct{}{}:
		default:
		}
	})
	p.workers.Go(func() {
		defer c.recheck.Stop()
		goAway := c.cc.goAway
		for {
			select {
			case <-c.stop:
				return
			case <-goAway:
				goAway = nil
			case <-changed:
			case <-c.recheck.C:
			}
			p.mu.Lock()
			if !p.closed && c.slot >= 0 {
				if goAway == nil && c.drain == nil {
					c.forceAfter = time.Now().Add(drainGrace)
					c.drain = p.draining.PushBack(c)
					c.recheck.Stop()
				}
				if c.cc.Err() != nil || (c.drain != nil && c.calls == 0) {
					p.retire(c, false)
				} else {
					p.serveWaiting(c)
				}
			}
			p.mu.Unlock()
		}
	})
}
