package bridge

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

const defaultEventHistoryCap = 2048

// AuditEvent is an in-memory, monotonically sequenced node event (run_id + seq).
type AuditEvent struct {
	Seq       int64          `json:"seq"`
	RunID     string         `json:"runId"`
	Type      string         `json:"type"`
	AgentID   string         `json:"agentId,omitempty"`
	ActorID   string         `json:"actorId,omitempty"`
	PluginID  string         `json:"pluginId,omitempty"`
	Payload   map[string]any `json:"payload,omitempty"`
	CreatedAt int64          `json:"createdAt"`
}

// EventBus records recent structured events in a bounded in-memory ring buffer and fans
// them out to live subscribers without persisting an unbounded audit table to the database.
type EventBus struct {
	runID  string
	cap    int
	logger atomic.Pointer[slog.Logger]

	mu       sync.RWMutex
	seq      int64
	ring     []AuditEvent
	ringHead int
	ringLen  int
	subs     map[uint64]chan AuditEvent
	next     uint64
}

// NewEventBus creates an in-memory EventBus with a unique run_id for this node lifecycle.
func NewEventBus() *EventBus {
	return NewEventBusWithCapacity(defaultEventHistoryCap)
}

// NewEventBusWithCapacity creates an in-memory EventBus retaining at most capacity recent events.
func NewEventBusWithCapacity(capacity int) *EventBus {
	if capacity <= 0 {
		capacity = defaultEventHistoryCap
	}
	return &EventBus{
		runID: uuid.NewV7().String(),
		cap:   capacity,
		ring:  make([]AuditEvent, capacity),
		subs:  make(map[uint64]chan AuditEvent),
	}
}

// SetLogger attaches an optional standard slog.Logger to record every published audit event.
func (b *EventBus) SetLogger(l *slog.Logger) {
	if b == nil {
		return
	}
	b.logger.Store(l)
}

func auditEventLogLevel(eventType string) slog.Level {
	ev := strings.ToLower(strings.TrimSpace(eventType))
	switch {
	case strings.HasSuffix(ev, ".error"),
		strings.HasSuffix(ev, "_error"),
		strings.HasSuffix(ev, ".failed"),
		strings.HasSuffix(ev, "_failed"):
		return slog.LevelError
	case strings.HasSuffix(ev, ".disconnected"),
		strings.HasSuffix(ev, "_disconnected"),
		strings.HasSuffix(ev, ".banned"),
		strings.HasSuffix(ev, "_expired"):
		return slog.LevelWarn
	default:
		return slog.LevelInfo
	}
}

func (b *EventBus) logEvent(ctx context.Context, ev AuditEvent) {
	l := b.logger.Load()
	if l == nil {
		return
	}
	lvl := auditEventLogLevel(ev.Type)
	if !l.Enabled(ctx, lvl) {
		return
	}
	attrs := make([]slog.Attr, 0, 7)
	attrs = append(attrs,
		slog.String("source", "audit"),
		slog.Int64("seq", ev.Seq),
		slog.String("run_id", ev.RunID),
	)
	if ev.AgentID != "" {
		attrs = append(attrs, slog.String("agent_id", ev.AgentID))
	}
	if ev.ActorID != "" {
		attrs = append(attrs, slog.String("actor_id", ev.ActorID))
	}
	if ev.PluginID != "" {
		attrs = append(attrs, slog.String("plugin_id", ev.PluginID))
	}
	if len(ev.Payload) > 0 {
		attrs = append(attrs, slog.Any("payload", ev.Payload))
	}
	l.LogAttrs(ctx, lvl, ev.Type, attrs...)
}

// RunID returns the current node process run identifier.
func (b *EventBus) RunID() string { return b.runID }

func clonePayloadMap(in map[string]any) map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = clonePayloadValue(v)
	}
	return out
}

func clonePayloadValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		return clonePayloadMap(x)
	case []any:
		if x == nil {
			return []any(nil)
		}
		cp := make([]any, len(x))
		for i, item := range x {
			cp[i] = clonePayloadValue(item)
		}
		return cp
	default:
		return v
	}
}

// Publish records ev in the in-memory ring buffer, logs it, and fans it out without blocking on slow consumers.
func (b *EventBus) Publish(ctx context.Context, eventType, agentID, actorID, pluginID string, payload map[string]any) (AuditEvent, error) {
	nowMs := time.Now().UTC().UnixMilli()
	clonedPayload := clonePayloadMap(payload)

	b.mu.Lock()
	b.seq++
	ev := AuditEvent{
		Seq:       b.seq,
		RunID:     b.runID,
		Type:      eventType,
		AgentID:   agentID,
		ActorID:   actorID,
		PluginID:  pluginID,
		Payload:   clonedPayload,
		CreatedAt: nowMs,
	}
	if b.cap > 0 {
		if b.ringLen < b.cap {
			b.ring[(b.ringHead+b.ringLen)%b.cap] = ev
			b.ringLen++
		} else {
			b.ring[b.ringHead] = ev
			b.ringHead = (b.ringHead + 1) % b.cap
		}
	}
	for _, ch := range b.subs {
		select {
		case ch <- ev:
		default:
		}
	}
	b.mu.Unlock()

	b.logEvent(ctx, ev)
	return ev, nil
}

// Since returns buffered in-memory audit events with seq > afterSeq in ascending order.
func (b *EventBus) Since(_ context.Context, afterSeq int64, limit int) ([]AuditEvent, error) {
	if b == nil {
		return nil, nil
	}
	if limit <= 0 {
		limit = 200
	}
	b.mu.RLock()
	defer b.mu.RUnlock()

	if b.ringLen == 0 {
		return nil, nil
	}
	out := make([]AuditEvent, 0, min(b.ringLen, limit))
	for i := range b.ringLen {
		ev := b.ring[(b.ringHead+i)%b.cap]
		if ev.Seq <= afterSeq {
			continue
		}
		ev.Payload = clonePayloadMap(ev.Payload)
		out = append(out, ev)
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}

// Subscribe returns a live channel of future AuditEvents and an unsubscribe function.
func (b *EventBus) Subscribe() (<-chan AuditEvent, func()) {
	ch := make(chan AuditEvent, 128)
	b.mu.Lock()
	b.next++
	id := b.next
	b.subs[id] = ch
	b.mu.Unlock()

	return ch, func() {
		b.mu.Lock()
		if existing, ok := b.subs[id]; ok {
			delete(b.subs, id)
			close(existing)
		}
		b.mu.Unlock()
	}
}

// Adapter wraps a resident moelua bridge plugin (e.g. external reporting / control bridge).
type Adapter struct {
	InstanceID string
	PluginID   string
	inst       *plugin.Instance
	options    map[string]any
}

// NewAdapter wraps an already-started bridge *plugin.Instance.
func NewAdapter(instanceID string, inst *plugin.Instance, options map[string]any) (*Adapter, error) {
	if inst == nil || inst.Manifest == nil {
		return nil, errors.New("bridge: nil plugin instance")
	}
	if inst.Manifest.Kind != plugin.KindBridge {
		return nil, fmt.Errorf("bridge: plugin %q has kind %q (expected bridge)", inst.Manifest.ID, inst.Manifest.Kind)
	}
	return &Adapter{
		InstanceID: instanceID,
		PluginID:   inst.Manifest.ID,
		inst:       inst,
		options:    options,
	}, nil
}

// Start invokes the bridge plugin's start(ctx, config) export.
func (a *Adapter) Start(ctx context.Context) error {
	_, err := a.inst.Call(ctx, "start", map[string]any{"instanceId": a.InstanceID}, a.options)
	return err
}

// Stop invokes stop() and terminates the moelua instance.
func (a *Adapter) Stop(ctx context.Context) error {
	_, err := a.inst.Call(ctx, "stop")
	stopErr := a.inst.Stop()
	if err != nil {
		return err
	}
	return stopErr
}
