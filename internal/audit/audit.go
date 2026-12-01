// Package audit publishes structured execution events and writes service logs; it is
// the .audit service.
package audit

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"
	"uuid"

	"github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"

	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
)

// ServiceName is the native service that registers itself as .audit.
const ServiceName = "bcn_audit"

// CoreModule is required by bcn.lua and plugin.lua to push audit events and logs
// directly to .audit as typed messages without Lua JSON encoding or c.pack.
const CoreModule = "bcn.audit.core"

const extKey = "bcn.audit"

// Error marks an event as a failure.
type Error struct {
	Kind    string `json:"kind"`
	Message string `json:"message,omitempty"`
}

// Event is one publish from Go code. Context holds the 0.3 AuditContext fields
// (agent_id, channel, connection, harness, target_kind, thread_id, message_id,
// sender_id, session_id, turn_id, call_id, provider_session_id, provider_turn_id).
type Event struct {
	Name         string
	Context      map[string]any
	Payload      any
	OccurredAtMs int64
	Error        *Error
}

type (
	publish   Event
	subscribe struct {
		address uint32
		cancel  bool
	}
	logEntry struct {
		level     slog.Level
		publisher string
		message   string
		source    string
	}
)

type service struct {
	logger      *slog.Logger
	runID       string
	sequence    int64
	origin      time.Time
	subscribers map[uint32]struct{}
}

// Contrib provides the .audit service, which writes to logger, and the bcn.audit.core preload.
func Contrib(logger *slog.Logger) *contrib.Contrib {
	return contrib.New("audit",
		contrib.WithService(ServiceName, func() runtime.ServiceHandler {
			return &service{logger: logger}
		}),
		contrib.WithPreload(CoreModule, newPreload(logger)),
	)
}

func (s *service) Init(actor *runtime.Actor, _ string) error {
	s.runID = uuid.NewV7().String()
	s.origin = time.Now()
	s.subscribers = map[uint32]struct{}{}
	actor.Node().SetExt(extKey, &Audit{node: actor.Node(), handle: actor.Handle()})
	actor.Node().Command(actor, "REG", ".audit")
	return nil
}

func (s *service) Dispatch(actor *runtime.Actor, msg *runtime.Message) error {
	switch p := msg.Payload.(type) {
	case publish:
		s.publish(actor, Event(p))
	case logEntry:
		s.logger.Log(context.Background(), p.level, p.message, "publisher", p.publisher, "source", p.source)
	case subscribe:
		s.subscribe(p)
	default:
		if msg.Type == runtime.PTypeLua {
			s.command(actor, msg)
		}
	}
	return nil
}

// command decodes publish(event_name, context, payload, occurred_at_ms, error),
// log(level, publisher, message, source), subscribe() and unsubscribe() from Lua.
func (s *service) command(actor *runtime.Actor, msg *runtime.Message) {
	args, _ := runtime.UnpackGoValues(msg.Data)
	if len(args) == 0 {
		return
	}
	switch args[0] {
	case "publish":
		ev := Event{Name: arg[string](args, 1), Payload: luaJSON(arg[any](args, 3)), OccurredAtMs: arg[int64](args, 4)}
		ev.Context, _ = luaJSON(arg[any](args, 2)).(map[string]any)
		if e, ok := luaJSON(arg[any](args, 5)).(map[string]any); ok {
			ev.Error = &Error{}
			ev.Error.Kind, _ = e["kind"].(string)
			ev.Error.Message, _ = e["message"].(string)
		}
		s.publish(actor, ev)
	case "publish_json":
		ev := Event{Name: arg[string](args, 1), Payload: decodeAuditJSON(arg[string](args, 3)), OccurredAtMs: arg[int64](args, 4)}
		ev.Context, _ = decodeAuditJSON(arg[string](args, 2)).(map[string]any)
		if e, ok := decodeAuditJSON(arg[string](args, 5)).(map[string]any); ok {
			ev.Error = &Error{}
			ev.Error.Kind, _ = e["kind"].(string)
			ev.Error.Message, _ = e["message"].(string)
		}
		s.publish(actor, ev)
	case "log":
		s.logger.Log(context.Background(), level(arg[string](args, 1)), arg[string](args, 3),
			"publisher", arg[string](args, 2), "source", arg[string](args, 4))
	case "subscribe", "unsubscribe":
		s.subscribe(subscribe{address: msg.Source, cancel: args[0] == "unsubscribe"})
	case "flush":
		// FIFO actor mailbox guarantees all earlier publish/log messages have been written.
	}
	if msg.Session != 0 {
		actor.Node().Send(actor, 0, msg.Source, runtime.PTypeResponse, msg.Session, nil)
	}
}

func (s *service) subscribe(p subscribe) {
	if p.cancel {
		delete(s.subscribers, p.address)
	} else {
		s.subscribers[p.address] = struct{}{}
	}
}

// publish stamps the event like 0.3 NodeAudit, logs it as sorted JSON at info or
// error level, and forwards it to every subscriber as audit(record).
func (s *service) publish(actor *runtime.Actor, ev Event) {
	observed := time.Now().UnixMilli()
	s.sequence++
	occurred := ev.OccurredAtMs
	if occurred == 0 {
		occurred = observed
	}
	record := map[string]any{
		"id":             uuid.NewV7().String(),
		"run_id":         s.runID,
		"sequence":       s.sequence,
		"event_name":     ev.Name,
		"occurred_at_ms": occurred,
		"observed_at_ms": observed,
		"monotonic_ns":   time.Since(s.origin).Nanoseconds(),
		"context":        ev.Context,
		"payload":        ev.Payload,
		"level":          "info",
	}
	lvl := slog.LevelInfo
	if ev.Error != nil {
		record["level"] = "error"
		errMap := map[string]any{"kind": ev.Error.Kind}
		if ev.Error.Message != "" {
			errMap["message"] = ev.Error.Message
		}
		record["error"] = errMap
		lvl = slog.LevelError
	}
	line, _ := json.Marshal(record)
	s.logger.Log(context.Background(), lvl, string(line), "publisher", "audit")
	if len(s.subscribers) == 0 {
		return
	}
	data, err := runtime.PackGoValues("audit", record)
	if err != nil {
		return
	}
	for address := range s.subscribers {
		actor.Node().Send(actor, 0, address, runtime.PTypeLua, 0, data)
	}
}

func (s *service) Signal(*runtime.Actor, int) {}

func (s *service) Close(*runtime.Actor) {}

// Audit publishes events from Go code.
type Audit struct {
	node   *runtime.Node
	handle uint32
}

// From returns the node's audit once the .audit service has started.
func From(node *runtime.Node) (*Audit, bool) {
	return node.Ext[*Audit](extKey)
}

// Publish records ev.
func (a *Audit) Publish(ev Event) {
	a.node.PushTypedMessage(a.handle, runtime.Message{Type: runtime.PTypeClient, Payload: publish(ev)})
}

// Log writes a service log entry through the .audit mailbox.
func (a *Audit) Log(lvl slog.Level, publisher, message, source string) {
	a.node.PushTypedMessage(a.handle, runtime.Message{
		Type:    runtime.PTypeClient,
		Payload: logEntry{level: lvl, publisher: publisher, message: message, source: source},
	})
}

// Subscribe delivers audit(record) to address for every event; cancel stops it.
func (a *Audit) Subscribe(address uint32) (cancel func()) {
	a.node.PushTypedMessage(a.handle, runtime.Message{Type: runtime.PTypeClient, Payload: subscribe{address: address}})
	return func() {
		a.node.PushTypedMessage(a.handle, runtime.Message{Type: runtime.PTypeClient, Payload: subscribe{address: address, cancel: true}})
	}
}

func arg[T any](args []any, i int) T {
	var zero T
	if i >= len(args) {
		return zero
	}
	v, _ := args[i].(T)
	return v
}

// decodeAuditJSON decodes JSON strings sent by bcn.audit.publish, preserving empty
// JSON arrays and exact integer precision.
func decodeAuditJSON(raw string) any {
	if raw == "" {
		return nil
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	var parsed any
	if err := dec.Decode(&parsed); err != nil {
		return nil
	}
	return normalizeJSONNumbers(parsed)
}

func normalizeJSONNumbers(v any) any {
	switch x := v.(type) {
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i
		}
		if f, err := x.Float64(); err == nil {
			return f
		}
		return x.String()
	case []any:
		for i, item := range x {
			x[i] = normalizeJSONNumbers(item)
		}
		return x
	case map[string]any:
		for k, item := range x {
			x[k] = normalizeJSONNumbers(item)
		}
		return x
	}
	return v
}

// luaJSON turns an unpacked Lua table into JSON-shaped Go values: a table whose keys
// are exactly 1..n becomes a slice, any other table an object with string keys.
func luaJSON(v any) any {
	if v == lualib.NullToken {
		return nil
	}
	t, ok := v.(map[any]any)
	if !ok {
		return v
	}
	if len(t) > 0 {
		list := make([]any, len(t))
		for i := range list {
			item, ok := t[int64(i+1)]
			if !ok {
				list = nil
				break
			}
			list[i] = luaJSON(item)
		}
		if list != nil {
			return list
		}
	}
	obj := make(map[string]any, len(t))
	for k, item := range t {
		obj[fmt.Sprint(k)] = luaJSON(item)
	}
	return obj
}

func level(name string) slog.Level {
	switch name {
	case "debug":
		return slog.LevelDebug
	case "warning", "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	}
	return slog.LevelInfo
}
