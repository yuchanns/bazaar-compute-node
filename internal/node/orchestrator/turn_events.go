package orchestrator

import (
	"context"
	"sync"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
)

const (
	turnEventMaxQueued        = 256
	turnEventCallLimit        = 5 * time.Second
	turnEventCloseDrainBudget = 5 * time.Second
)

type queuedTurnEvent struct {
	ctx context.Context
	ev  channel.TurnEvent
}

// turnEventDispatcher serializes onTurnEvent deliveries per channelSlot on a dedicated
// background worker so non-terminal progress events and final terminal events arrive in strict
// FIFO order without ever blocking the harness event pump or turn start path.
type turnEventDispatcher struct {
	ad *channel.Adapter

	mu            sync.Mutex
	cond          *sync.Cond
	queue         []queuedTurnEvent
	closed        bool
	closeDeadline time.Time
	done          chan struct{}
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

func isTerminalTurnEvent(evType string) bool {
	switch evType {
	case "turn_completed", "turn_failed", "turn_cancelled":
		return true
	default:
		return false
	}
}

func isCriticalTurnEvent(evType string) bool {
	return evType == "turn_started" || isTerminalTurnEvent(evType)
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
	if len(d.queue) >= turnEventMaxQueued && !isCriticalTurnEvent(ev.Type) {
		// Drop intermediate progress deltas under extreme backpressure while preserving
		// turn_started and terminal turn lifecycle events.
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
		d.closeDeadline = time.Now().Add(turnEventCloseDrainBudget)
		// Drop queued non-terminal events on shutdown, but drain already-accepted terminal
		// lifecycle events within the bounded budget before the channel disconnects.
		kept := d.queue[:0]
		for _, item := range d.queue {
			if isTerminalTurnEvent(item.ev.Type) {
				kept = append(kept, item)
			}
		}
		clear(d.queue[len(kept):])
		if len(kept) == 0 {
			d.queue = nil
		} else {
			d.queue = kept
		}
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
		deadline := d.closeDeadline
		d.mu.Unlock()

		timeout := turnEventCallLimit
		base := item.ctx
		if base == nil {
			base = context.Background()
		}
		if closing {
			rem := time.Until(deadline)
			if rem <= 0 {
				d.mu.Lock()
				d.queue = nil
				d.mu.Unlock()
				return
			}
			timeout = min(timeout, rem)
			base = context.WithoutCancel(base)
		}
		tctx, cancel := context.WithTimeout(base, timeout)
		_ = d.ad.NotifyTurnEvent(tctx, item.ev)
		cancel()
	}
}
