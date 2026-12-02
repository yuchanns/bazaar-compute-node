package plugin

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/yuchanns/spacenet/runtime"
)

// native runs one instance of a Go plugin: calls reach its Handler in their own
// goroutines, answered as a Lua plugin's bcn.start would answer them.
type native struct {
	node    *runtime.Node
	actor   *runtime.Actor
	handle  uint32
	ctx     context.Context
	cancel  context.CancelFunc
	ready   chan struct{}
	handler Handler
	err     error
	calls   sync.Map // session → chan *runtime.Message
	closing sync.Once
}

// close ends the handler once, whether quit asked or the service is going anyway.
func (n *native) close() {
	n.closing.Do(func() {
		<-n.ready
		if n.handler != nil {
			n.handler.Close()
		}
		n.cancel()
	})
}

func (n *native) Init(actor *runtime.Actor, id string) error {
	reg, ok := From(actor.Node())
	if !ok {
		return errors.New("plugins: .plugins is not running")
	}
	v, ok := reg.instances.Load(id)
	if !ok {
		return fmt.Errorf("plugins: unknown instance %s", id)
	}
	i := v.(*instance)
	n.node, n.actor, n.handle = actor.Node(), actor, actor.Handle()
	i.handle.Store(n.handle)
	reg.handles.Store(n.handle, i)
	n.ctx, n.cancel = context.WithCancel(actor.Context())
	n.ready = make(chan struct{})
	go func() {
		n.handler, n.err = i.plugin.base().native.New(n.ctx, i.Instance, n)
		close(n.ready)
		if n.err != nil {
			n.node.Kill(n.actor, n.handle)
			return
		}
		n.node.PushTypedMessage(reg.handle, runtime.Message{Type: runtime.PTypeClient, Payload: ready{n.handle}})
	}()
	return nil
}

func (n *native) Dispatch(_ *runtime.Actor, msg *runtime.Message) error {
	switch msg.Type {
	case runtime.PTypeResponse, runtime.PTypeError:
		if v, ok := n.calls.LoadAndDelete(msg.Session); ok {
			v.(chan *runtime.Message) <- msg
		}
	case runtime.PTypeLua:
		args, err := runtime.UnpackGoValues(msg.Data)
		source, session := msg.Source, msg.Session
		go func() {
			<-n.ready
			if err == nil {
				err = n.err
			}
			command := argAt[string](args, 0)
			if command == "quit" {
				// quit, as a Lua plugin's: Close cleans up and returns, then the service exits
				n.close()
				n.answer(source, session, nil, nil)
				n.node.Kill(n.actor, n.handle)
				return
			}
			var out []any
			if err == nil {
				out, err = n.handler.Call(n.ctx, command, args[min(1, len(args)):])
			}
			n.answer(source, session, out, err)
		}()
	}
	return nil
}

func (n *native) answer(dest uint32, session int32, out []any, err error) {
	if session == 0 {
		return
	}
	if err != nil {
		n.node.Send(nil, n.handle, dest, runtime.PTypeError, session, nil)
		return
	}
	data, err := runtime.PackGoValues(packable(out)...)
	if err != nil {
		n.node.Send(nil, n.handle, dest, runtime.PTypeError, session, nil)
		return
	}
	n.node.Send(nil, n.handle, dest, runtime.PTypeResponse, session, data)
}

// Send is Peer.Send from this instance.
func (n *native) Send(address string, args ...any) error {
	dest := n.node.Handles().ParseHandle(address)
	if dest == 0 {
		return fmt.Errorf("plugins: unknown address %s", address)
	}
	data, err := runtime.PackGoValues(packable(args)...)
	if err != nil {
		return err
	}
	if n.node.Send(nil, n.handle, dest, runtime.PTypeLua, 0, data) < 0 {
		return fmt.Errorf("plugins: %s is not running", address)
	}
	return nil
}

// Call is Peer.Call from this instance.
func (n *native) Call(ctx context.Context, address string, args ...any) ([]any, error) {
	dest := n.node.Handles().ParseHandle(address)
	if dest == 0 {
		return nil, fmt.Errorf("plugins: unknown address %s", address)
	}
	data, err := runtime.PackGoValues(packable(args)...)
	if err != nil {
		return nil, err
	}
	session := n.actor.NewSession()
	reply := make(chan *runtime.Message, 1)
	n.calls.Store(session, reply)
	defer n.calls.Delete(session)
	if n.node.Send(nil, n.handle, dest, runtime.PTypeLua, session, data) < 0 {
		return nil, fmt.Errorf("plugins: %s is not running", address)
	}
	select {
	case msg := <-reply:
		if msg.Type == runtime.PTypeError {
			return nil, fmt.Errorf("plugins: call to %s failed", address)
		}
		return runtime.UnpackGoValues(msg.Data)
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.ctx.Done():
		return nil, n.ctx.Err()
	}
}

func (n *native) Signal(*runtime.Actor, int) {}

func (n *native) Close(*runtime.Actor) {
	n.close()
}

// packable lets a Go plugin hand back the tables it was given: they arrive as
// map[any]any, which SpaceNet packs once their keys are strings.
func packable(values []any) []any {
	out := make([]any, len(values))
	for i, v := range values {
		out[i] = packableValue(v)
	}
	return out
}

func packableValue(v any) any {
	switch t := v.(type) {
	case map[any]any:
		// a Lua sequence comes back a list
		list := make([]any, len(t))
		for i := range list {
			item, ok := t[int64(i+1)]
			if !ok {
				list = nil
				break
			}
			list[i] = packableValue(item)
		}
		if list != nil && len(t) > 0 {
			return list
		}
		m := make(map[string]any, len(t))
		for k, item := range t {
			m[fmt.Sprint(k)] = packableValue(item)
		}
		return m
	case map[string]any:
		m := make(map[string]any, len(t))
		for k, item := range t {
			m[k] = packableValue(item)
		}
		return m
	case []any:
		return packable(t)
	}
	return v
}
