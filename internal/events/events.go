// Package events carries transient, high-volume events such as streamed output to the
// services that subscribed to them; it is the .events service. Events are neither
// logged nor sequenced, and publishing one nobody subscribed to does no work.
package events

import (
	"strings"
	"sync/atomic"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"

	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

// ServiceName is the native service that registers itself as .events.
const ServiceName = "bcn_events"

// CoreModule is the preload behind bcn.events.publish and bcn.events.subscribed.
const CoreModule = "bcn.events.core"

const extKey = "bcn.events"

// subscription is one subscriber's interest: a name, or a prefix when it ends in ".",
// for one agent or, with an empty agent, every agent.
type subscription struct {
	address uint32
	pattern string
	agent   string
}

func (s subscription) matches(name string) bool {
	if strings.HasSuffix(s.pattern, ".") {
		return strings.HasPrefix(name, s.pattern)
	}
	return name == s.pattern
}

// Events is the subscription snapshot publishers read without a message to .events.
type Events struct {
	node   *runtime.Node
	handle uint32
	subs   atomic.Pointer[[]subscription]
}

type (
	subscribe struct {
		subscription
		cancel bool
	}
	gone struct{ address uint32 }
)

// Contrib provides the .events service and the bcn.events.core preload.
func Contrib() *contrib.Contrib {
	return contrib.New("events",
		contrib.WithService(ServiceName, func() runtime.ServiceHandler { return &service{} }),
		contrib.WithPreload(CoreModule, preload),
	)
}

type service struct {
	events *Events
	subs   []subscription
}

func (s *service) Init(actor *runtime.Actor, _ string) error {
	s.events = &Events{node: actor.Node(), handle: actor.Handle()}
	s.events.subs.Store(&[]subscription{})
	actor.Node().SetExt(extKey, s.events)
	// a subscriber's subscriptions end when it exits, whether or not an event came
	if reg, ok := plugin.From(actor.Node()); ok {
		reg.ForwardExits(actor.Handle())
	}
	actor.Node().Command(actor, "REG", ".events")
	return nil
}

func (s *service) Dispatch(actor *runtime.Actor, msg *runtime.Message) error {
	if msg.Type == runtime.PTypeClient && msg.Payload == nil {
		s.update(func(sub subscription) bool { return sub.address != msg.Source }, nil)
		return nil
	}
	switch p := msg.Payload.(type) {
	case gone:
		s.update(func(sub subscription) bool { return sub.address != p.address }, nil)
	case subscribe:
		if p.cancel {
			s.update(func(sub subscription) bool {
				return sub.address != p.address || (p.pattern != "" && sub.pattern != p.pattern)
			}, nil)
		} else {
			s.update(func(sub subscription) bool {
				return sub.address != p.address || sub.pattern != p.pattern
			}, &p.subscription)
		}
	default:
		if msg.Type == runtime.PTypeLua {
			s.command(actor, msg)
		}
	}
	return nil
}

// update keeps the subscriptions keep accepts, adds add, and publishes the snapshot.
func (s *service) update(keep func(subscription) bool, add *subscription) {
	next := make([]subscription, 0, len(s.subs)+1)
	for _, sub := range s.subs {
		if keep(sub) {
			next = append(next, sub)
		}
	}
	if add != nil {
		next = append(next, *add)
	}
	s.subs = next
	s.events.subs.Store(&next)
}

// command handles subscribe(pattern[, agent_id]) and unsubscribe([pattern]) from the
// caller, for the caller.
func (s *service) command(actor *runtime.Actor, msg *runtime.Message) {
	args, _ := runtime.UnpackGoValues(msg.Data)
	str := func(i int) string {
		if i < len(args) {
			v, _ := args[i].(string)
			return v
		}
		return ""
	}
	switch str(0) {
	case "subscribe":
		if pattern := str(1); pattern != "" {
			s.Dispatch(actor, &runtime.Message{Payload: subscribe{subscription: subscription{address: msg.Source, pattern: pattern, agent: str(2)}}})
		}
	case "unsubscribe":
		s.Dispatch(actor, &runtime.Message{Payload: subscribe{subscription: subscription{address: msg.Source, pattern: str(1)}, cancel: true}})
	}
	if msg.Session != 0 {
		actor.Node().Send(actor, 0, msg.Source, runtime.PTypeResponse, msg.Session, nil)
	}
}

func (s *service) Signal(*runtime.Actor, int) {}

func (s *service) Close(*runtime.Actor) {}

// subscribed reports whether anyone subscribed to name for agent; an empty agent
// asks about any agent.
func (e *Events) subscribed(name, agent string) bool {
	for _, sub := range *e.subs.Load() {
		if sub.matches(name) && (agent == "" || sub.agent == "" || sub.agent == agent) {
			return true
		}
	}
	return false
}

// From returns the node's events once the .events service has started.
func From(node *runtime.Node) (*Events, bool) {
	return node.Ext[*Events](extKey)
}

func preload(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	var cached *Events
	resolve := func(st *moelua.State) (*Events, *runtime.Actor) {
		actor, err := runtime.ActorFromState(st)
		if err != nil {
			return nil, nil
		}
		if cached == nil {
			cached, _ = From(actor.Node())
		}
		return cached, actor
	}
	subscribed := func(st *moelua.State, args []moelua.Value) (moelua.Value, error) {
		name, err := lualib.ArgString(st, args, 0)
		if err != nil {
			return moelua.Nil(), err
		}
		agent := ""
		if v := lualib.Arg(args, 1); v.IsString() {
			agent, _ = st.ToString(v)
		}
		e, _ := resolve(st)
		return moelua.Bool(e != nil && e.subscribed(name, agent)), nil
	}
	// publish(name, context, payload[, occurred_at_ms]) sends event(record) to every
	// subscriber of name whose agent, if any, is context.agent_id.
	publish := func(st *moelua.State, args []moelua.Value) (moelua.Value, error) {
		name, err := lualib.ArgString(st, args, 0)
		if err != nil {
			return moelua.Nil(), err
		}
		e, actor := resolve(st)
		if e == nil {
			return moelua.Nil(), nil
		}
		target := ""
		if v := lualib.Arg(args, 1); v.IsTable() {
			if id := st.TableOf(v).GetString("agent_id"); id.IsString() {
				target, _ = st.ToString(id)
			}
		}
		if !e.subscribed(name, target) {
			return moelua.Nil(), nil
		}
		ctxValue, err := toGo(st, lualib.Arg(args, 1))
		if err != nil {
			return moelua.Nil(), err
		}
		payload, err := toGo(st, lualib.Arg(args, 2))
		if err != nil {
			return moelua.Nil(), err
		}
		ctx, _ := ctxValue.(map[string]any)
		agent, _ := ctx["agent_id"].(string)
		record := map[string]any{"event_name": name, "context": ctx, "payload": payload}
		if v := lualib.Arg(args, 3); !v.IsNil() {
			if ts, err := lualib.ArgInt(args, 3); err == nil {
				record["occurred_at_ms"] = ts
			}
		}
		var data []byte
		for _, sub := range *e.subs.Load() {
			if !sub.matches(name) || (sub.agent != "" && sub.agent != agent) {
				continue
			}
			if data == nil {
				if data, err = runtime.PackGoValues("event", record); err != nil {
					return moelua.Nil(), err
				}
			}
			if actor.Node().Send(actor, 0, sub.address, runtime.PTypeLua, 0, data) < 0 {
				e.node.PushTypedMessage(e.handle, runtime.Message{Type: runtime.PTypeClient, Payload: gone{sub.address}})
			}
		}
		return moelua.Nil(), nil
	}
	module, err := lualib.Namespace(s, map[string]any{
		"publish":    moelua.GoFunc1(publish),
		"subscribed": moelua.GoFunc1(subscribed),
	})
	if err != nil {
		return nil, err
	}
	return []moelua.Value{module}, nil
}

func toGo(st *moelua.State, v moelua.Value) (any, error) {
	if v.IsNil() || lualib.IsNull(st, v) {
		return nil, nil
	}
	return lualib.ToGo(st, v)
}
