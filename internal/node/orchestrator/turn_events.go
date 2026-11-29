package orchestrator

import (
	"context"
	"sync"

	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
)

type queuedTurnEvent struct {
	ctx context.Context
	ev  channel.TurnEvent
}

// turnEventDispatcher serializes onTurnEvent deliveries per channelSlot on a dedicated
// background worker in strict lossless FIFO order without artificial drop thresholds or
// per-call/close cutoffs (0.3 parity F13, bazaar_core/bazaar.py:577-630).
type turnEventDispatcher struct {
	ad *channel.Adapter

	mu     sync.Mutex
	cond   *sync.Cond
	queue  []queuedTurnEvent
	closed bool
	done   chan struct{}
}

func newTurnEventDispatcher(ad *channel.Adapter) *turnEventDispatcher {
	if ad == nil || !ad.HasCapability("turn_events") {
		return nil
	}
	d := &turnEventDispatcher{
		ad:   ad,
		done: make(chan struct{}),
	}
	d.cond = sync.NewCond(&d.mu)
	go d.run()
	return d
}

func (d *turnEventDispatcher) Enqueue(ctx context.Context, ev channel.TurnEvent) {
	if d == nil {
		return
	}
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return
	}
	d.queue = append(d.queue, queuedTurnEvent{ctx: ctx, ev: ev})
	d.cond.Signal()
	d.mu.Unlock()
}

func (d *turnEventDispatcher) Close() {
	if d == nil {
		return
	}
	d.mu.Lock()
	if !d.closed {
		d.closed = true
		d.cond.Broadcast()
	}
	d.mu.Unlock()
	<-d.done
}

func (d *turnEventDispatcher) run() {
	defer close(d.done)
	for {
		d.mu.Lock()
		for len(d.queue) == 0 && !d.closed {
			d.cond.Wait()
		}
		if len(d.queue) == 0 && d.closed {
			d.mu.Unlock()
			return
		}
		item := d.queue[0]
		d.queue[0] = queuedTurnEvent{}
		d.queue = d.queue[1:]
		if len(d.queue) == 0 {
			d.queue = nil
		}
		closing := d.closed
		d.mu.Unlock()

		base := item.ctx
		if base == nil {
			base = context.Background()
		}
		if closing {
			base = context.WithoutCancel(base)
		}
		_ = d.ad.NotifyTurnEvent(base, item.ev)
	}
}
