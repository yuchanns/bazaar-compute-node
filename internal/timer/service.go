package timer

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"
)

// ServiceName is the native service that owns the wheel; it registers itself as .timer.
const ServiceName = "bcn_timer"

const extKey = "bcn.timer"

// PType is the protocol .timer tells a Lua caller of an expiry on, with its token,
// as skynet tells socket events on their own protocol.
const PType = 13

// key names one pending timer: a Lua caller's address and its token, or source 0 and
// the id of a Go timer.
type key struct {
	source uint32
	token  any
}

// request is one create or cancel, decoded from a Lua message or carried as the Payload
// of a Go one. A Go timer runs fire at expiry; a Lua one is told timer(token).
type request struct {
	cancel bool
	key    key
	delay  int64
	fire   func()
}

type advance struct{}

type service struct {
	timers  *Timers
	origin  time.Time
	wheel   *wheel[key]
	fires   map[key]func()
	pending atomic.Int64
	wake    chan struct{}
	stop    chan struct{}
}

// Contrib provides the .timer service.
func Contrib() *contrib.Contrib {
	return contrib.New("timer", contrib.WithService(ServiceName, func() runtime.ServiceHandler {
		return &service{}
	}))
}

func (s *service) Init(actor *runtime.Actor, _ string) error {
	node := actor.Node()
	s.timers = &Timers{node: node, handle: actor.Handle()}
	s.origin = time.Now()
	s.wheel = newWheel[key](0)
	s.fires = map[key]func(){}
	s.wake = make(chan struct{}, 1)
	s.stop = make(chan struct{})
	node.SetExt(extKey, s.timers)
	node.Command(actor, "REG", ".timer")
	go s.drive(node, actor.Handle())
	return nil
}

// drive is the wheel's only clock: while timers are pending it asks the service to
// advance every tick, and it sleeps when none are.
func (s *service) drive(node *runtime.Node, handle uint32) {
	for {
		select {
		case <-s.stop:
			return
		case <-s.wake:
		}
		ticker := time.NewTicker(tickMs * time.Millisecond)
		for s.pending.Load() > 0 {
			select {
			case <-s.stop:
				ticker.Stop()
				return
			case <-ticker.C:
			}
			node.PushTypedMessage(handle, runtime.Message{Type: runtime.PTypeClient, Payload: advance{}})
		}
		ticker.Stop()
	}
}

func (s *service) now() uint64 {
	return uint64(time.Since(s.origin) / (tickMs * time.Millisecond))
}

func (s *service) Dispatch(actor *runtime.Actor, msg *runtime.Message) error {
	switch p := msg.Payload.(type) {
	case advance:
		s.fire(actor, s.wheel.advance(s.now()))
	case request:
		s.handle(actor, p)
	default:
		if msg.Type == runtime.PTypeLua {
			s.command(actor, msg)
		}
	}
	s.pending.Store(int64(s.wheel.len()))
	if s.pending.Load() > 0 {
		select {
		case s.wake <- struct{}{}:
		default:
		}
	}
	return nil
}

func (s *service) handle(actor *runtime.Actor, r request) error {
	if r.cancel {
		s.wheel.remove(r.key)
		delete(s.fires, r.key)
		return nil
	}
	expired, err := s.wheel.add(r.key, r.delay, s.now())
	if err == nil && r.fire != nil {
		s.fires[r.key] = r.fire
	}
	s.fire(actor, expired)
	return err
}

// command decodes create(delay_ms, token) and cancel(token) from a Lua service; the
// token is a string or an integer chosen by the caller. A call receives an empty reply,
// or the error text when the delay is out of range.
func (s *service) command(actor *runtime.Actor, msg *runtime.Message) {
	args, _ := runtime.UnpackGoValues(msg.Data)
	var err error
	switch {
	case len(args) == 3 && args[0] == "create":
		delay, _ := args[1].(int64)
		err = s.handle(actor, request{key: key{source: msg.Source, token: args[2]}, delay: delay})
	case len(args) == 2 && args[0] == "cancel":
		err = s.handle(actor, request{cancel: true, key: key{source: msg.Source, token: args[1]}})
	}
	if msg.Session == 0 {
		return
	}
	var reply []any
	if err != nil {
		reply = []any{err.Error()}
	}
	data, _ := runtime.PackGoValues(reply...)
	actor.Node().Send(actor, 0, msg.Source, runtime.PTypeResponse, msg.Session, data)
}

func (s *service) fire(actor *runtime.Actor, keys []key) {
	for _, k := range keys {
		if fire, ok := s.fires[k]; ok {
			delete(s.fires, k)
			fire()
			continue
		}
		data, _ := runtime.PackGoValues(k.token)
		actor.Node().Send(actor, 0, k.source, PType, 0, data)
	}
}

func (s *service) Signal(*runtime.Actor, int) {}

func (s *service) Close(*runtime.Actor) {
	close(s.stop)
}

// Timers schedules callbacks on the wheel from Go code.
type Timers struct {
	node   *runtime.Node
	handle uint32
	nextID atomic.Uint64
}

// From returns the node's timers once the .timer service has started.
func From(node *runtime.Node) (*Timers, bool) {
	return node.Ext[*Timers](extKey)
}

// After runs fire on the .timer service once delay has passed, unless the returned
// stop is called first. fire must return promptly.
func (t *Timers) After(delay time.Duration, fire func()) (stop func(), err error) {
	ms := delay.Milliseconds()
	if ms < 0 || ms > MaxDelayMs {
		return nil, ErrDelay
	}
	k := key{token: t.nextID.Add(1)}
	if !t.node.PushTypedMessage(t.handle, runtime.Message{Type: runtime.PTypeClient, Payload: request{key: k, delay: ms, fire: fire}}) {
		return nil, errors.New("timer: service stopped")
	}
	return func() {
		t.node.PushTypedMessage(t.handle, runtime.Message{Type: runtime.PTypeClient, Payload: request{cancel: true, key: k}})
	}, nil
}

// Context returns a context canceled with cause context.DeadlineExceeded once delay
// has passed, so blocking calls are bounded by the wheel.
func (t *Timers) Context(parent context.Context, delay time.Duration) (context.Context, context.CancelFunc, error) {
	ctx, cancel := context.WithCancelCause(parent)
	stop, err := t.After(delay, func() { cancel(context.DeadlineExceeded) })
	if err != nil {
		cancel(err)
		return nil, nil, err
	}
	return ctx, func() {
		stop()
		cancel(context.Canceled)
	}, nil
}
