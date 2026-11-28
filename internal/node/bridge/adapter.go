package bridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

// AuditEvent is a persisted, monotonically sequenced node event (run_id + seq).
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

// EventBus persists structured events into audit_events and fans them out to bridge subscribers.
type EventBus struct {
	dbSrc  storage.DBSource
	runID  string
	logger atomic.Pointer[slog.Logger]

	mu   sync.RWMutex
	subs map[uint64]chan AuditEvent
	next uint64
}

// NewEventBus creates a new EventBus with a unique run_id for this node lifecycle.
func NewEventBus(dbSrc storage.DBSource) *EventBus {
	return &EventBus{
		dbSrc: dbSrc,
		runID: uuid.NewV7().String(),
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

// Publish persists ev and fans it out without blocking on slow consumers.
func (b *EventBus) Publish(ctx context.Context, eventType, agentID, actorID, pluginID string, payload map[string]any) (AuditEvent, error) {
	nowMs := time.Now().UTC().UnixMilli()
	payloadJSON := "{}"
	if len(payload) > 0 {
		if raw, err := json.Marshal(payload); err == nil {
			payloadJSON = string(raw)
		}
	}

	var seq int64
	if b.dbSrc != nil {
		db, err := b.dbSrc.DB(ctx)
		if err != nil {
			return AuditEvent{}, err
		}
		if db.Dialect == storage.DialectPostgres {
			if err := db.QueryRowContext(ctx,
				`INSERT INTO audit_events (run_id, event_type, agent_id, actor_id, plugin_id, payload_json, created_at)
				 VALUES (?, ?, ?, ?, ?, ?, ?) RETURNING seq`,
				b.runID, eventType, agentID, actorID, pluginID, payloadJSON, nowMs,
			).Scan(&seq); err != nil {
				return AuditEvent{}, fmt.Errorf("bridge: insert audit event returning seq: %w", err)
			}
		} else {
			res, err := db.ExecContext(ctx,
				`INSERT INTO audit_events (run_id, event_type, agent_id, actor_id, plugin_id, payload_json, created_at)
				 VALUES (?, ?, ?, ?, ?, ?, ?)`,
				b.runID, eventType, agentID, actorID, pluginID, payloadJSON, nowMs,
			)
			if err != nil {
				return AuditEvent{}, err
			}
			id, err := res.LastInsertId()
			if err != nil {
				return AuditEvent{}, fmt.Errorf("bridge: retrieve audit event seq: %w", err)
			}
			seq = id
		}
	}

	ev := AuditEvent{
		Seq:       seq,
		RunID:     b.runID,
		Type:      eventType,
		AgentID:   agentID,
		ActorID:   actorID,
		PluginID:  pluginID,
		Payload:   payload,
		CreatedAt: nowMs,
	}

	b.logEvent(ctx, ev)

	b.mu.RLock()
	for _, ch := range b.subs {
		select {
		case ch <- ev:
		default:
		}
	}
	b.mu.RUnlock()
	return ev, nil
}

// Since queries persisted audit events with seq > afterSeq.
func (b *EventBus) Since(ctx context.Context, afterSeq int64, limit int) ([]AuditEvent, error) {
	if b.dbSrc == nil {
		return nil, nil
	}
	db, err := b.dbSrc.DB(ctx)
	if err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 200
	}
	rows, err := db.QueryContext(ctx,
		`SELECT seq, run_id, event_type, agent_id, actor_id, plugin_id, payload_json, created_at
		 FROM audit_events WHERE seq > ? ORDER BY seq ASC LIMIT ?`,
		afterSeq, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []AuditEvent
	for rows.Next() {
		var ev AuditEvent
		var rawPayload string
		if err := rows.Scan(&ev.Seq, &ev.RunID, &ev.Type, &ev.AgentID, &ev.ActorID, &ev.PluginID, &rawPayload, &ev.CreatedAt); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(rawPayload), &ev.Payload)
		out = append(out, ev)
	}
	return out, rows.Err()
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
