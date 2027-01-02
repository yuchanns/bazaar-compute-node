package starlink

import (
	"sync"
	"time"
)

// Event represents a lightweight SSE invalidation notification pushed to browser sessions.
type Event struct {
	Topic       string         `json:"topic"`
	ComputerID  string         `json:"computer_id,omitempty"`
	AgentID     string         `json:"agent_id,omitempty"`
	Data        map[string]any `json:"data,omitempty"`
	TimestampMs int64          `json:"ts"`
}

// Bus fans out live invalidation events to connected SSE streams without ever blocking
// WebSocket readers or SpaceNet actors.
type Bus struct {
	mu        sync.RWMutex
	nextID    uint64
	subs      map[uint64]chan Event
	done      chan struct{}
	closeOnce sync.Once
}

func NewBus() *Bus {
	return &Bus{
		subs: make(map[uint64]chan Event),
		done: make(chan struct{}),
	}
}

// Done is closed when the hub shuts down so active SSE handlers exit immediately.
func (b *Bus) Done() <-chan struct{} {
	return b.done
}

// Close closes Done to wake all connected SSE streams for immediate shutdown.
func (b *Bus) Close() {
	b.closeOnce.Do(func() {
		close(b.done)
	})
}

func (b *Bus) Publish(ev Event) {
	if ev.TimestampMs == 0 {
		ev.TimestampMs = time.Now().UnixMilli()
	}
	b.mu.RLock()
	for _, ch := range b.subs {
		select {
		case ch <- ev:
		default:
			// Drop oldest queued event so slow browsers always see fresh invalidation.
			select {
			case <-ch:
			default:
			}
			select {
			case ch <- ev:
			default:
			}
		}
	}
	b.mu.RUnlock()
}

func (b *Bus) Subscribe() (<-chan Event, func()) {
	ch := make(chan Event, 32)
	b.mu.Lock()
	b.nextID++
	id := b.nextID
	b.subs[id] = ch
	b.mu.Unlock()

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			b.mu.Lock()
			delete(b.subs, id)
			b.mu.Unlock()
		})
	}
	return ch, cancel
}
