// Package audit publishes structured execution events and writes service logs; it is
// the .audit service.
package audit

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"log/slog"
	"time"
	"uuid"

	"github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"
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

// command handles subscribe(), unsubscribe(), and flush() from Lua services.
func (s *service) command(actor *runtime.Actor, msg *runtime.Message) {
	args, err := runtime.UnpackGoValues(msg.Data)
	if err != nil || len(args) == 0 {
		if msg.Session != 0 {
			actor.Node().Send(actor, 0, msg.Source, runtime.PTypeResponse, msg.Session, nil)
		}
		return
	}
	switch args[0] {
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
	line, err := json.Marshal(record, json.Deterministic(true), jsontext.AllowInvalidUTF8(true))
	if err != nil {
		s.logger.Log(context.Background(), slog.LevelError, "audit marshal failed: "+err.Error(), "publisher", "audit", "event_name", ev.Name)
		return
	}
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
