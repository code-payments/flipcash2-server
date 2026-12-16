package edge

import (
	"context"
	"time"
)

// Start once when serving. Close cancels and joins the reporter with
// the pool's other workers. No provider call runs under the pool lock.
func (p *pool) startReporting() {
	p.workers.Go(func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-p.ctx.Done():
				return
			case <-ticker.C:
				p.sample()
			}
		}
	})
}

func (p *pool) sample() {
	p.mu.Lock()
	waiting := p.waiting.Len()
	active := p.assigned + waiting
	open, dialing := len(p.conns)+p.retiring, p.dialing
	var age time.Duration
	if first := p.waiting.Front(); first != nil {
		age = time.Since(first.Value.(*waiter).since)
	}
	p.mu.Unlock()

	name := p.limits.Name
	p.metrics.RecordCount("Edge/Active/"+name, uint64(active))
	p.metrics.RecordCount("Edge/Waiting/"+name, uint64(waiting))
	p.metrics.RecordDuration("Edge/OldestWait/"+name, age)
	p.metrics.RecordCount("Edge/Open/"+name, uint64(open))
	p.metrics.RecordCount("Edge/Dialing/"+name, uint64(dialing))
	capacity := "Edge/Capacity/" + name + "/"
	p.metrics.RecordCount(capacity+"Active", uint64(p.limits.MaxActiveCalls))
	p.metrics.RecordCount(capacity+"Waiting", uint64(p.limits.MaxWaiters))
	p.metrics.RecordCount(capacity+"Connections", uint64(p.limits.MaxConnections))
	p.metrics.RecordCount(capacity+"Dialing", uint64(p.limits.MaxConcurrentDials))
	p.metrics.RecordCount(capacity+"StreamsPerConnection", uint64(p.limits.MaxStreamsPerConnection))
}

type rejectionReason string

const (
	activeLimit     rejectionReason = "ActiveLimit"
	waiterLimit     rejectionReason = "WaiterLimit"
	connectionLimit rejectionReason = "ConnectionLimit"
)

func (p *pool) recordAcquisition(elapsed time.Duration, reason rejectionReason, err error) {
	outcome := "Unavailable"
	switch err {
	case nil:
		outcome = "OK"
	case context.Canceled:
		outcome = "Canceled"
	case context.DeadlineExceeded:
		outcome = "DeadlineExceeded"
	case errOverloaded:
		outcome = "ResourceExhausted"
		rejected := "Edge/Rejected/" + p.limits.Name
		p.metrics.RecordCount(rejected, 1)
		p.metrics.RecordCount(rejected+"/"+string(reason), 1)
	}
	p.metrics.RecordDuration("Edge/Acquisition/"+p.limits.Name+"/"+outcome, elapsed)
}
