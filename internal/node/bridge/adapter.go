package bridge

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

const defaultEventHistoryCap = 2048

var monotonicOrigin = time.Now()

// AuditContext carries the 0.3 13-field structured audit correlation context (contrib/audit/__init__.py:27-41).
type AuditContext struct {
	AgentID           string `json:"agentId,omitempty"`
	Channel           string `json:"channel,omitempty"`
	Connection        string `json:"connection,omitempty"`
	Harness           string `json:"harness,omitempty"`
	TargetKind        string `json:"targetKind,omitempty"`
	ThreadID          string `json:"threadId,omitempty"`
	MessageID         string `json:"messageId,omitempty"`
	SenderID          string `json:"senderId,omitempty"`
	SessionID         string `json:"sessionId,omitempty"`
	TurnID            string `json:"turnId,omitempty"`
	CallID            string `json:"callId,omitempty"`
	ProviderSessionID string `json:"providerSessionId,omitempty"`
	ProviderTurnID    string `json:"providerTurnId,omitempty"`
}

// AuditError classifies an audit failure event (contrib/audit/__init__.py:44-49).
type AuditError struct {
	Kind    string `json:"kind"`
	Message string `json:"message,omitempty"`
}

func cloneAuditError(e *AuditError) *AuditError {
	if e == nil {
		return nil
	}
	cp := *e
	return &cp
}

// AuditEvent is an in-memory, monotonically sequenced node event preserving the 0.3
// audit envelope (event id, run_id, sequence, level, occurred/observed/monotonic timestamps,
// structured context, explicit error, and payload).
type AuditEvent struct {
	ID           string         `json:"id"`
	Seq          int64          `json:"seq"`
	RunID        string         `json:"runId"`
	Type         string         `json:"type"`
	Level        string         `json:"level"`
	Error        *AuditError    `json:"error,omitempty"`
	OccurredAtMs int64          `json:"occurredAtMs"`
	ObservedAtMs int64          `json:"observedAtMs"`
	MonotonicNs  int64          `json:"monotonicNs"`
	Context      AuditContext   `json:"context"`
	AgentID      string         `json:"agentId,omitempty"`
	ActorID      string         `json:"actorId,omitempty"`
	PluginID     string         `json:"pluginId,omitempty"`
	Payload      map[string]any `json:"payload,omitempty"`
	CreatedAt    int64          `json:"createdAt"`
}

// PublishOptions provides full control over 0.3 audit event fields.
type PublishOptions struct {
	Type         string
	Level        string
	AgentID      string
	ActorID      string
	PluginID     string
	Context      AuditContext
	Payload      map[string]any
	OccurredAtMs *int64
	MonotonicNs  *int64
	Error        *AuditError
}

func cloneAuditEvent(ev AuditEvent) AuditEvent {
	ev.Error = cloneAuditError(ev.Error)
	ev.Payload = clonePayloadMap(ev.Payload)
	return ev
}

// eventSubscriber implements 0.3's lossless unbounded FIFO listener queue (core/bazaar.py:586-628)
// so Publish never drops events for slow consumers while remaining non-blocking.
type eventSubscriber struct {
	mu       sync.Mutex
	queue    []AuditEvent
	closed   bool
	notify   chan struct{}
	cancelCh chan struct{}
	out      chan AuditEvent
	done     chan struct{}
}

func newEventSubscriber() *eventSubscriber {
	s := &eventSubscriber{
		notify:   make(chan struct{}, 1),
		cancelCh: make(chan struct{}),
		out:      make(chan AuditEvent, 16),
		done:     make(chan struct{}),
	}
	go s.drain()
	return s
}

func (s *eventSubscriber) enqueue(ev AuditEvent) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.queue = append(s.queue, cloneAuditEvent(ev))
	s.mu.Unlock()
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

func (s *eventSubscriber) close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		<-s.done
		return
	}
	s.closed = true
	s.queue = nil
	close(s.cancelCh)
	s.mu.Unlock()
	<-s.done
}

func (s *eventSubscriber) drain() {
	defer close(s.done)
	defer close(s.out)
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return
		}
		if len(s.queue) == 0 {
			s.mu.Unlock()
			select {
			case <-s.cancelCh:
				return
			case <-s.notify:
			}
			continue
		}
		ev := s.queue[0]
		s.queue[0] = AuditEvent{}
		s.queue = s.queue[1:]
		if len(s.queue) == 0 && cap(s.queue) > 256 {
			s.queue = nil
		}
		s.mu.Unlock()

		select {
		case s.out <- ev:
		case <-s.cancelCh:
			return
		}
	}
}

// EventBus records recent structured events in a bounded in-memory ring buffer and fans
// them out losslessly in strict FIFO order to live subscribers and synchronous observers.
type EventBus struct {
	runID  string
	cap    int
	logger atomic.Pointer[slog.Logger]

	mu        sync.RWMutex
	seq       int64
	ring      []AuditEvent
	ringHead  int
	ringLen   int
	subs      map[uint64]*eventSubscriber
	observers map[uint64]func(AuditEvent)
	next      uint64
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
		runID:     uuid.NewV7().String(),
		cap:       capacity,
		ring:      make([]AuditEvent, capacity),
		subs:      make(map[uint64]*eventSubscriber),
		observers: make(map[uint64]func(AuditEvent)),
	}
}

// SetLogger attaches an optional standard slog.Logger to record every published audit event.
func (b *EventBus) SetLogger(l *slog.Logger) {
	if b == nil {
		return
	}
	b.logger.Store(l)
}

// AddObserver registers a synchronous callback invoked for every published audit event
// (used by ActivityTracker so internal state stays in lock-step without queue loss).
func (b *EventBus) AddObserver(fn func(AuditEvent)) func() {
	if b == nil || fn == nil {
		return func() {}
	}
	b.mu.Lock()
	b.next++
	id := b.next
	b.observers[id] = fn
	b.mu.Unlock()
	return func() {
		b.mu.Lock()
		delete(b.observers, id)
		b.mu.Unlock()
	}
}

func auditEventLogLevel(ev AuditEvent) slog.Level {
	if ev.Error != nil || strings.EqualFold(strings.TrimSpace(ev.Level), "error") {
		return slog.LevelError
	}
	name := strings.ToLower(strings.TrimSpace(ev.Type))
	switch {
	case strings.HasSuffix(name, ".error"),
		strings.HasSuffix(name, "_error"),
		strings.HasSuffix(name, ".failed"),
		strings.HasSuffix(name, "_failed"):
		return slog.LevelError
	case strings.HasSuffix(name, ".disconnected"),
		strings.HasSuffix(name, "_disconnected"),
		strings.HasSuffix(name, ".banned"),
		strings.HasSuffix(name, "_expired"):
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
	lvl := auditEventLogLevel(ev)
	if !l.Enabled(ctx, lvl) {
		return
	}
	attrs := make([]slog.Attr, 0, 12)
	attrs = append(attrs,
		slog.String("source", "audit"),
		slog.String("event_id", ev.ID),
		slog.Int64("seq", ev.Seq),
		slog.String("run_id", ev.RunID),
		slog.String("audit_level", ev.Level),
		slog.Int64("occurred_at_ms", ev.OccurredAtMs),
		slog.Int64("observed_at_ms", ev.ObservedAtMs),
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
	if ev.Error != nil {
		attrs = append(attrs, slog.Any("error", ev.Error))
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
	case map[string]string:
		if x == nil {
			return map[string]string(nil)
		}
		return maps.Clone(x)
	case []any:
		if x == nil {
			return []any(nil)
		}
		cp := make([]any, len(x))
		for i, item := range x {
			cp[i] = clonePayloadValue(item)
		}
		return cp
	case []string:
		return slices.Clone(x)
	case []int:
		return slices.Clone(x)
	case []int64:
		return slices.Clone(x)
	case []float64:
		return slices.Clone(x)
	case []bool:
		return slices.Clone(x)
	case []map[string]any:
		if x == nil {
			return []map[string]any(nil)
		}
		cp := make([]map[string]any, len(x))
		for i, item := range x {
			cp[i] = clonePayloadMap(item)
		}
		return cp
	case *AuditError:
		return cloneAuditError(x)
	default:
		return v
	}
}

// Publish records an event using the shorthand signature while populating the full 0.3 audit envelope.
func (b *EventBus) Publish(ctx context.Context, eventType, agentID, actorID, pluginID string, payload map[string]any) (AuditEvent, error) {
	return b.PublishEvent(ctx, PublishOptions{
		Type:     eventType,
		AgentID:  agentID,
		ActorID:  actorID,
		PluginID: pluginID,
		Context:  AuditContext{AgentID: agentID},
		Payload:  payload,
	})
}

// PublishEvent records a complete 0.3 audit event in the ring buffer, delivers it losslessly
// to every live subscriber, invokes synchronous observers, and emits structured logs.
func (b *EventBus) PublishEvent(ctx context.Context, opts PublishOptions) (AuditEvent, error) {
	observedMs := time.Now().UTC().UnixMilli()
	occurredMs := observedMs
	if opts.OccurredAtMs != nil {
		occurredMs = *opts.OccurredAtMs
	}
	monoNs := time.Since(monotonicOrigin).Nanoseconds()
	if opts.MonotonicNs != nil && *opts.MonotonicNs > 0 {
		monoNs = *opts.MonotonicNs
	}

	auditCtx := opts.Context
	agentID := opts.AgentID
	if agentID == "" {
		agentID = auditCtx.AgentID
	} else if auditCtx.AgentID == "" {
		auditCtx.AgentID = agentID
	}

	errCopy := cloneAuditError(opts.Error)
	level := strings.TrimSpace(opts.Level)
	if level == "" {
		level = "info"
	}
	if errCopy != nil {
		level = "error"
	}

	clonedPayload := clonePayloadMap(opts.Payload)

	b.mu.Lock()
	b.seq++
	ev := AuditEvent{
		ID:           uuid.NewV7().String(),
		Seq:          b.seq,
		RunID:        b.runID,
		Type:         opts.Type,
		Level:        level,
		Error:        errCopy,
		OccurredAtMs: occurredMs,
		ObservedAtMs: observedMs,
		MonotonicNs:  monoNs,
		Context:      auditCtx,
		AgentID:      agentID,
		ActorID:      opts.ActorID,
		PluginID:     opts.PluginID,
		Payload:      clonedPayload,
		CreatedAt:    observedMs,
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
	for _, sub := range b.subs {
		sub.enqueue(ev)
	}
	var obs []func(AuditEvent)
	if len(b.observers) > 0 {
		obs = make([]func(AuditEvent), 0, len(b.observers))
		for _, fn := range b.observers {
			obs = append(obs, fn)
		}
	}
	b.mu.Unlock()

	for _, fn := range obs {
		fn(cloneAuditEvent(ev))
	}
	b.logEvent(ctx, ev)
	return cloneAuditEvent(ev), nil
}

// Since returns buffered in-memory audit events with seq > afterSeq in ascending order.
func (b *EventBus) Since(ctx context.Context, afterSeq int64, limit int) ([]AuditEvent, error) {
	evs, _, _, err := b.SinceWithCursor(ctx, afterSeq, limit)
	return evs, err
}

// SinceWithCursor returns buffered events with seq > afterSeq along with the oldest retained
// sequence in the ring buffer and whether events after afterSeq were evicted before reading.
func (b *EventBus) SinceWithCursor(_ context.Context, afterSeq int64, limit int) (events []AuditEvent, oldestRetainedSeq int64, gapped bool, err error) {
	if b == nil {
		return nil, 0, false, nil
	}
	if limit <= 0 {
		limit = 200
	}
	b.mu.RLock()
	defer b.mu.RUnlock()

	if b.ringLen == 0 {
		return nil, 0, false, nil
	}
	oldestRetainedSeq = b.ring[b.ringHead].Seq
	if afterSeq > 0 && oldestRetainedSeq > afterSeq+1 {
		gapped = true
	}
	out := make([]AuditEvent, 0, min(b.ringLen, limit))
	for i := range b.ringLen {
		ev := b.ring[(b.ringHead+i)%b.cap]
		if ev.Seq <= afterSeq {
			continue
		}
		out = append(out, cloneAuditEvent(ev))
		if len(out) >= limit {
			break
		}
	}
	return out, oldestRetainedSeq, gapped, nil
}

// Subscribe returns a live lossless FIFO channel of future AuditEvents and an unsubscribe function.
func (b *EventBus) Subscribe() (<-chan AuditEvent, func()) {
	sub := newEventSubscriber()
	b.mu.Lock()
	b.next++
	id := b.next
	b.subs[id] = sub
	b.mu.Unlock()

	return sub.out, func() {
		b.mu.Lock()
		existing, ok := b.subs[id]
		if ok {
			delete(b.subs, id)
		}
		b.mu.Unlock()
		if ok {
			existing.close()
		}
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

// Stop invokes stop() and terminates the moelua instance, preserving errors from both steps.
func (a *Adapter) Stop(ctx context.Context) error {
	_, err := a.inst.Call(ctx, "stop")
	stopErr := a.inst.Stop()
	return errors.Join(err, stopErr)
}
