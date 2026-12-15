package edge

import (
	"container/heap"
	"net/http"
)

// eligible is a min-heap by opening order. Full connections cost nothing
// to skip. A peer may lower its limit or send GOAWAY without notification,
// so lookup verifies the candidate and drops stale entries as it finds them.
type eligible []*poolConn

func (h eligible) Len() int           { return len(h) }
func (h eligible) Less(i, j int) bool { return h[i].order < h[j].order }
func (h eligible) Swap(i, j int)      { h[i], h[j] = h[j], h[i]; h[i].index = i; h[j].index = j }
func (h *eligible) Push(x any)        { c := x.(*poolConn); c.index = len(*h); *h = append(*h, c) }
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
	available := c.calls < p.maxStreams && c.cc.InFlight() < p.maxStreams && c.cc.Available() > 0
	if available && c.index < 0 {
		heap.Push(&p.ready, c)
	}
	if !available && c.index >= 0 {
		heap.Remove(&p.ready, c.index)
	}
}

func (p *pool) lookup() *poolConn {
	for len(p.ready) > 0 {
		c := p.ready[0]
		if p.reserve(c) {
			p.refresh(c)
			return c
		}
		heap.Pop(&p.ready)
	}
	return nil
}

// Reserve and Release can invoke the state hook synchronously under mu.
// Coalesce notifications without taking the lock. A worker per socket
// handles asynchronous SETTINGS, reset acknowledgements and failures.
func (p *pool) watch(c *poolConn) {
	changed := make(chan struct{}, 1)
	c.stop = make(chan struct{})
	c.cc.SetStateHook(func(*http.ClientConn) {
		select {
		case changed <- struct{}{}:
		default:
		}
	})
	p.workers.Go(func() {
		for {
			select {
			case <-c.stop:
				return
			case <-changed:
				p.mu.Lock()
				if !p.closed && c.slot >= 0 {
					if c.cc.Err() != nil {
						p.remove(c)
					} else {
						p.serveWaiting(c)
					}
				}
				p.mu.Unlock()
			}
		}
	})
}
