package plugin

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"

	"github.com/yuchanns/spacenet/runtime"

	"github.com/yuchanns/bazaar-compute-node/internal/audit"
	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
)

// native runs one instance of a Go plugin: calls reach its Handler in their own
// goroutines, answered as a Lua plugin's bcn.start would answer them.
type native struct {
	node    *runtime.Node
	actor   *runtime.Actor
	handle  uint32
	id      string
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
		defer n.cancel()
		if n.handler != nil {
			defer func() {
				if r := recover(); r != nil {
					n.recovered("Close", r)
				}
			}()
			n.handler.Close()
		}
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
	n.node, n.actor, n.handle, n.id = actor.Node(), actor, actor.Handle(), id
	reg.handles.Store(n.handle, i)
	i.handle.Store(n.handle)
	n.ctx, n.cancel = context.WithCancel(actor.Context())
	n.ready = make(chan struct{})
	go func() {
		n.handler, n.err = n.newHandler(i)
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
			panicked := false
			if err == nil {
				out, err, panicked = n.call(command, args[min(1, len(args)):])
			}
			n.answer(source, session, out, err)
			if panicked {
				// the instance stops as if it had exited; Kill notifies .plugins and runs
				// Close asynchronously so a hung Handler.Close cannot block restart
				n.node.Kill(n.actor, n.handle)
			}
		}()
	}
	return nil
}

// newHandler runs the plugin's New, turning a panic into the instance failing to start.
func (n *native) newHandler(i *instance) (h Handler, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = n.recovered("New", r)
		}
	}()
	return i.plugin.base().native.New(n.ctx, i.Instance, n)
}

// call runs one Handler call; a panic fails the call and is reported as panicked
// so the instance can be stopped instead of taking the node down.
func (n *native) call(command string, args []any) (out []any, err error, panicked bool) {
	defer func() {
		if r := recover(); r != nil {
			out, err, panicked = nil, n.recovered(command, r), true
		}
	}()
	out, err = n.handler.Call(n.ctx, command, args)
	return out, err, false
}

// recovered logs a panic in a Go plugin with its stack through the node's logger
// and returns it as an error.
func (n *native) recovered(where string, r any) error {
	err := fmt.Errorf("plugins: %s panicked in %s: %v", n.id, where, r)
	stack := string(debug.Stack())
	if a, ok := audit.From(n.node); ok {
		a.Log(slog.LevelError, "plugins", err.Error()+"\n"+stack, "")
	} else {
		slog.Error(err.Error(), "stack", stack)
	}
	return err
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
	n.cancel()
	go n.close()
}

// packable lets a Go plugin hand back the tables it was given: they arrive as
// map[any]any, which SpaceNet packs once their keys are strings, while preserving
// lualib.NullToken across the Go↔Lua transport boundary.
func packable(values []any) []any {
	return lualib.PackableValues(values)
}
