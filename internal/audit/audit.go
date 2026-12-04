// Package audit publishes structured execution events and writes service logs; it is
// the .audit service.
package audit

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"log/slog"
	"maps"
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

// Event is one publish from Go code. Context holds structured audit context fields
// (agent_id, channel, connection, harness, target_kind, thread_id, message_id,
// sender_id, session_id, turn_id, call_id, provider_session_id, provider_turn_id).
type Event struct {
	Name         string
	Context      map[string]any
	Payload      any
	OccurredAtMs int64
	Error        *Error
}

type subMode uint8

const (
	subRecord subMode = iota
	subRaw
	subActivity
)

type subscriber struct {
	mode    subMode
	agentID string
}

type (
	publish   Event
	subscribe struct {
		address uint32
		mode    subMode
		agentID string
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
	logger          *slog.Logger
	runID           string
	sequence        int64
	timer           *runtime.TimerManager
	subscribers     map[uint32]subscriber
	activityByAgent map[string]map[uint32]struct{}
	otherSubs       map[uint32]subscriber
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
	s.timer = actor.Node().Timer()
	s.subscribers = map[uint32]subscriber{}
	s.activityByAgent = map[string]map[uint32]struct{}{}
	s.otherSubs = map[uint32]subscriber{}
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

// command handles subscribe([mode[, agent_id]]), unsubscribe(), and flush() from Lua services.
func (s *service) command(actor *runtime.Actor, msg *runtime.Message) {
	args, err := runtime.UnpackGoValues(msg.Data)
	if err != nil || len(args) == 0 {
		if msg.Session != 0 {
			actor.Node().Send(actor, 0, msg.Source, runtime.PTypeResponse, msg.Session, nil)
		}
		return
	}
	switch args[0] {
	case "subscribe":
		mode := subRecord
		if len(args) > 1 {
			switch args[1] {
			case "raw":
				mode = subRaw
			case "activity":
				mode = subActivity
			}
		}
		var agentID string
		if len(args) > 2 {
			agentID, _ = args[2].(string)
		}
		s.subscribe(subscribe{address: msg.Source, mode: mode, agentID: agentID})
	case "unsubscribe":
		s.subscribe(subscribe{address: msg.Source, cancel: true})
	case "flush":
		// FIFO actor mailbox guarantees all earlier publish/log messages have been written.
	}
	if msg.Session != 0 {
		actor.Node().Send(actor, 0, msg.Source, runtime.PTypeResponse, msg.Session, nil)
	}
}

func (s *service) removeSubscriber(address uint32) {
	prev, ok := s.subscribers[address]
	if !ok {
		return
	}
	delete(s.subscribers, address)
	if prev.mode == subActivity {
		if group := s.activityByAgent[prev.agentID]; group != nil {
			delete(group, address)
			if len(group) == 0 {
				delete(s.activityByAgent, prev.agentID)
			}
		}
		return
	}
	delete(s.otherSubs, address)
}

func (s *service) subscribe(p subscribe) {
	s.removeSubscriber(p.address)
	if p.cancel {
		return
	}
	sub := subscriber{mode: p.mode, agentID: p.agentID}
	s.subscribers[p.address] = sub
	if p.mode == subActivity {
		group := s.activityByAgent[p.agentID]
		if group == nil {
			group = map[uint32]struct{}{}
			s.activityByAgent[p.agentID] = group
		}
		group[p.address] = struct{}{}
		return
	}
	s.otherSubs[p.address] = sub
}

func scalarNumber(v any) any {
	switch v.(type) {
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		return v
	}
	return nil
}

func packActivity(ev Event, ctx map[string]any, occurred int64) ([]byte, error) {
	switch ev.Name {
	case "harness.usage.updated":
		if payload, ok := ev.Payload.(map[string]any); ok {
			if sessionID, ok := payload["session_id"].(string); ok {
				if inner, ok := payload["payload"].(map[string]any); ok {
					if total, ok := inner["total"].(map[string]any); ok {
						return runtime.PackGoValues(
							"audit", ev.Name, occurred,
							sessionID,
							scalarNumber(total["input_tokens"]),
							scalarNumber(total["cache_write_input_tokens"]),
							scalarNumber(total["output_tokens"]),
							scalarNumber(total["cached_input_tokens"]),
							scalarNumber(inner["cost_usd"]),
						)
					}
				}
			}
		}
	case "channel.connection.connected":
		if conn, ok := ctx["connection"].(string); ok {
			return runtime.PackGoValues("audit", ev.Name, occurred, conn)
		}
	case "channel.connection.failed":
		if conn, ok := ctx["connection"].(string); ok {
			var errMsg any
			if ev.Error != nil && ev.Error.Message != "" {
				errMsg = ev.Error.Message
			}
			payload, _ := ev.Payload.(map[string]any)
			retrying := payload != nil && payload["retry_in_ms"] != nil
			return runtime.PackGoValues("audit", ev.Name, occurred, conn, errMsg, retrying)
		}
	}
	return runtime.PackGoValues("audit", ev.Name, occurred)
}

// publish stamps the audit record, logs it as sorted JSON at info or
// error level, and forwards it to matching subscribers: activity subscribers receive
// flat scalar fields for their own agent_id, record subscribers receive audit(record),
// and raw subscribers receive audit(run_id, sequence, json_line).
func (s *service) publish(actor *runtime.Actor, ev Event) {
	observed := time.Now().UnixMilli()
	s.sequence++
	occurred := ev.OccurredAtMs
	if occurred == 0 {
		occurred = observed
	}
	ctx := ev.Context
	evAgentID := ""
	if ctx == nil {
		ctx = map[string]any{"agent_id": ""}
	} else if id, ok := ctx["agent_id"].(string); ok {
		evAgentID = id
	} else {
		ctx = maps.Clone(ctx)
		ctx["agent_id"] = ""
	}
	record := map[string]any{
		"id":             uuid.NewV7().String(),
		"run_id":         s.runID,
		"sequence":       s.sequence,
		"event_name":     ev.Name,
		"occurred_at_ms": occurred,
		"observed_at_ms": observed,
		"monotonic_ns":   s.timer.HPC(),
		"context":        ctx,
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
	if activitySubs := s.activityByAgent[evAgentID]; len(activitySubs) > 0 {
		if activityData, err := packActivity(ev, ctx, occurred); err == nil {
			for address := range activitySubs {
				if actor.Node().Send(actor, 0, address, runtime.PTypeLua, 0, activityData) < 0 {
					s.removeSubscriber(address)
				}
			}
		}
	}
	if len(s.otherSubs) == 0 {
		return
	}
	var recordData, rawData []byte
	for address, sub := range s.otherSubs {
		if sub.mode == subRaw {
			if rawData == nil {
				var err error
				rawData, err = runtime.PackGoValues("audit", s.runID, s.sequence, string(line))
				if err != nil {
					continue
				}
			}
			if actor.Node().Send(actor, 0, address, runtime.PTypeLua, 0, rawData) < 0 {
				s.removeSubscriber(address)
			}
			continue
		}
		if sub.agentID != "" && sub.agentID != evAgentID {
			continue
		}
		if recordData == nil {
			var err error
			recordData, err = runtime.PackGoValues("audit", record)
			if err != nil {
				continue
			}
		}
		if actor.Node().Send(actor, 0, address, runtime.PTypeLua, 0, recordData) < 0 {
			s.removeSubscriber(address)
		}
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
