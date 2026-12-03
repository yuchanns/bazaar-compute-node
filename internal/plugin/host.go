package plugin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"

	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
)

// ServiceName is the native service that starts and stops plugin instances; it
// registers itself as .plugins.
const ServiceName = "bcn_plugins"

// goService runs one instance of a Go plugin.
const goService = "bcn_plugin_go"

const extKey = "bcn.plugins"

var (
	applyQuitTimeout  = 5 * time.Second
	applyStartTimeout = 60 * time.Second
)

// Registry is what the instances' own services read: each instance by id while it
// starts, and by address while it runs.
type Registry struct {
	handle    uint32
	node      *runtime.Node
	instances sync.Map // id → *instance
	handles   sync.Map // address → *instance
	exits     atomic.Uint32
	catalogs  atomic.Pointer[catalogs]
}

type instance struct {
	Instance
	plugin  Plugin
	grant   Grant
	starter uint32
	handle  atomic.Uint32
	// started is answered once the instance is up, or failed to come up
	started func(address string, err error)
	// quitting is set once quit was asked; after runs once the service has exited, and
	// reconcile restarts or notifies according to the latest s.plugins when it exits.
	quitting   bool
	reconcile  bool
	after      []func()
	quitTimer  *time.Timer
	startTimer *time.Timer
}

func (i *instance) stopTimers() {
	if i.quitTimer != nil {
		i.quitTimer.Stop()
		i.quitTimer = nil
	}
	if i.startTimer != nil {
		i.startTimer.Stop()
		i.startTimer = nil
	}
}

type (
	quitTimeout  struct{ i *instance }
	startTimeout struct{ i *instance }
)

// ready is what a Go instance's service sends .plugins once New has returned.
type ready struct{ address uint32 }

// launched is .launcher's answer for a Lua instance, as skynet.newservice's: the
// address once its bcn.start has run, or the error it failed with.
type launched struct {
	i       *instance
	address uint32
	err     error
}

// ForwardExits sends the exits .plugins learns of on to address too, as .plugins
// receives them: from the exiting service, with no payload.
func (r *Registry) ForwardExits(address uint32) {
	r.exits.Store(address)
}

// From returns the node's registry once .plugins is up.
func From(node *runtime.Node) (*Registry, bool) {
	return node.Ext[*Registry](extKey)
}

// Running returns the instance at address and its grant, nil when it may do anything.
func (r *Registry) Running(address uint32) (Instance, Grant, bool) {
	v, ok := r.handles.Load(address)
	if !ok {
		return Instance{}, nil, false
	}
	i := v.(*instance)
	return i.Instance, i.grant, true
}

type apply struct {
	plugins []Plugin
	done    chan error
}

// Apply replaces the node's plugins: the instances of a plugin that is gone quit, and
// those of a plugin whose revision or kind changed quit and, once they have exited,
// start again from the new one.
func (r *Registry) Apply(ctx context.Context, plugins []Plugin) error {
	done := make(chan error, 1)
	if !r.node.PushTypedMessage(r.handle, runtime.Message{Type: runtime.PTypeClient, Payload: apply{plugins, done}}) {
		return errors.New("plugins: the node is not running")
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Contrib provides .plugins with the node's initial plugins, and the services that run
// their instances.
func Contrib(plugins []Plugin, language string, modules map[string]moelua.GoFunc) *contrib.Contrib {
	return contrib.New("plugins",
		contrib.WithService(ServiceName, func() runtime.ServiceHandler {
			return &service{initial: plugins, language: language}
		}),
		contrib.WithService(goService, func() runtime.ServiceHandler {
			return &native{}
		}),
		contrib.WithPreloads(modules),
		contrib.WithPreload(SandboxModule, func(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
			return sandbox(s, args, modules)
		}),
	)
}

type service struct {
	initial  []Plugin
	language string
	reg      *Registry
	node     *runtime.Node
	actor    *runtime.Actor
	handle   uint32
	plugins  map[string]Plugin
	running  map[string]*instance
}

func (s *service) Init(actor *runtime.Actor, _ string) error {
	s.node, s.actor, s.handle = actor.Node(), actor, actor.Handle()
	s.reg = &Registry{handle: s.handle, node: s.node}
	s.node.SetExt(extKey, s.reg)
	plugins, err := byName(s.initial)
	if err != nil {
		return err
	}
	catalogs, err := buildCatalogs(s.initial, s.language)
	if err != nil {
		return err
	}
	s.reg.catalogs.Store(catalogs)
	s.plugins, s.running = plugins, map[string]*instance{}
	s.node.Command(actor, "REG", ".plugins")
	// every service that exits is reported here, so a quitting instance's successor
	// starts only once it has gone
	s.node.Command(actor, "MONITOR", runtime.FormatHandle(s.handle))
	return nil
}

func byName(list []Plugin) (map[string]Plugin, error) {
	plugins := make(map[string]Plugin, len(list))
	for _, p := range list {
		b := p.base()
		if _, ok := plugins[b.name]; ok {
			return nil, fmt.Errorf("plugins: %s is given twice", b.name)
		}
		plugins[b.name] = p
	}
	return plugins, nil
}

func (s *service) Dispatch(actor *runtime.Actor, msg *runtime.Message) error {
	switch p := msg.Payload.(type) {
	case apply:
		p.done <- s.apply(p.plugins)
		return nil
	case ready:
		s.up(p.address)
		return nil
	case launched:
		s.launched(p)
		return nil
	case quitTimeout:
		s.onQuitTimeout(p.i)
		return nil
	case startTimeout:
		s.onStartTimeout(p.i)
		return nil
	}
	if msg.Type == runtime.PTypeClient && msg.Payload == nil {
		s.exited(msg.Source)
		return nil
	}
	if msg.Type != runtime.PTypeLua {
		return nil
	}
	args, err := runtime.UnpackGoValues(msg.Data)
	if err != nil || len(args) == 0 {
		s.reply(msg, nil, errors.New("plugins: malformed request"))
		return nil
	}
	switch args[0] {
	case "start":
		// answered once the instance is up
		source, session := msg.Source, msg.Session
		s.start(argAt[string](args, 1), argAt[string](args, 2), argAt[string](args, 3), argAt[string](args, 4), source,
			func(address string, err error) {
				s.reply(&runtime.Message{Source: source, Session: session}, []any{address}, err)
			})
	case "options":
		out, err := s.options(argAt[string](args, 1), args[2])
		s.reply(msg, []any{out}, err)
	case "stop":
		// answered once the instance has exited
		source, session := msg.Source, msg.Session
		answer := func() { s.reply(&runtime.Message{Source: source, Session: session}, nil, nil) }
		if i, ok := s.running[argAt[string](args, 1)]; ok {
			i.reconcile = false
		}
		if !s.quit(argAt[string](args, 1), answer) {
			answer()
		}
	case "kill":
		// forcibly retires a hung instance and answers once it is forgotten
		source, session := msg.Source, msg.Session
		answer := func() { s.reply(&runtime.Message{Source: source, Session: session}, nil, nil) }
		if !s.kill(argAt[string](args, 1), answer) {
			answer()
		}
	default:
		s.reply(msg, nil, fmt.Errorf("plugins: unknown command %v", args[0]))
	}
	return nil
}

// start runs instance id of plugin name for agent, telling starter when apply replaces
// or stops it; started is answered once the instance is up, with its address.
func (s *service) start(id, name, agent, workspace string, starter uint32, started func(string, error)) {
	if _, ok := s.running[id]; ok {
		started("", fmt.Errorf("plugins: instance %s is running", id))
		return
	}
	p, ok := s.plugins[name]
	if !ok {
		started("", fmt.Errorf("plugins: %s is not installed", name))
		return
	}
	b := p.base()
	if b.kind == Locale {
		started("", fmt.Errorf("plugins: %s is a data-only locale package", name))
		return
	}
	i := &instance{Instance: Instance{Plugin: name, Kind: b.kind, ID: id, Agent: agent, Workspace: workspace},
		plugin: p, starter: starter, started: started}
	if g, ok := p.(Granter); ok && b.lua != nil {
		grant, err := g.Grant(i.Instance)
		if err != nil {
			started("", err)
			return
		}
		i.grant = grant
	}
	s.reg.instances.Store(id, i)
	s.running[id] = i
	if b.native != nil {
		h, err := s.node.Launch(goService, id)
		if err != nil {
			s.failed(i, err)
			return
		}
		s.reg.handles.Store(h, i)
		i.handle.Store(h)
		return
	}
	// as skynet.newservice: .launcher answers once the service's bcn.start has run, so
	// nothing is sent to it before it can receive
	go func() {
		out, err := s.node.CallLua(context.Background(), ".launcher", "LAUNCH", "snlua", "plugin", id)
		l := launched{i: i, err: err}
		if err == nil {
			l.address = uint32(argAt[int64](out, 0))
		}
		if l.err == nil && l.address == 0 {
			l.err = fmt.Errorf("plugins: %s did not start", id)
		}
		s.node.PushTypedMessage(s.handle, runtime.Message{Type: runtime.PTypeClient, Payload: l})
	}()
}

func (s *service) launched(l launched) {
	if s.running[l.i.ID] != l.i {
		if l.err == nil && l.address != 0 {
			s.node.Kill(s.actor, l.address)
		}
		return
	}
	if l.err != nil {
		s.failed(l.i, fmt.Errorf("plugins: %s exited while starting: %w", l.i.ID, l.err))
		return
	}
	s.reg.handles.Store(l.address, l.i)
	l.i.handle.Store(l.address)
	s.up(l.address)
}

// failed forgets an instance that did not come up and answers whoever waited on it.
func (s *service) failed(i *instance, err error) {
	i.stopTimers()
	if h := i.handle.Load(); h != 0 {
		s.reg.handles.Delete(h)
	}
	s.reg.instances.Delete(i.ID)
	delete(s.running, i.ID)
	if i.started != nil {
		i.started("", err)
		i.started = nil
	}
	after := i.after
	i.after = nil
	i.reconcile = false
	for _, fn := range after {
		fn()
	}
}

// up answers the start of the instance at address.
func (s *service) up(address uint32) {
	v, ok := s.reg.handles.Load(address)
	if !ok {
		return
	}
	i := v.(*instance)
	if i.startTimer != nil {
		i.startTimer.Stop()
		i.startTimer = nil
	}
	if i.started != nil {
		i.started(runtime.FormatHandle(address), nil)
		i.started = nil
	}
	// quit was asked while it was coming up
	if i.quitting {
		s.ask(i)
	}
}

// quit asks instance id to quit, as ltask's root asks a service: its quit command
// cleans up and returns, then it exits. after runs once it has; quit is false when
// no such instance runs.
func (s *service) quit(id string, after func()) bool {
	i, ok := s.running[id]
	if !ok {
		return false
	}
	if after != nil {
		i.after = append(i.after, after)
	}
	if !i.quitting {
		i.quitting = true
		if i.started == nil {
			s.ask(i)
		}
	}
	return true
}

func (s *service) ask(i *instance) {
	data, _ := runtime.PackGoValues("quit")
	s.node.Send(nil, s.handle, i.handle.Load(), runtime.PTypeLua, s.actor.NewSession(), data)
}

// kill forcibly terminates instance id without waiting for its quit handler.
// after runs once the instance is cleaned up; kill is false when no such instance runs.
func (s *service) kill(id string, after func()) bool {
	i, ok := s.running[id]
	if !ok {
		return false
	}
	i.quitting = true
	i.reconcile = false
	if after != nil {
		i.after = append(i.after, after)
	}
	h := i.handle.Load()
	if h == 0 {
		s.failed(i, fmt.Errorf("plugins: %s killed while starting", i.ID))
		return true
	}
	s.node.Kill(s.actor, h)
	return true
}

func (s *service) onQuitTimeout(i *instance) {
	if s.running[i.ID] != i || !i.quitting {
		return
	}
	i.quitTimer = nil
	if h := i.handle.Load(); h != 0 {
		// Keep i.reconcile intact so exited() still launches the replacement.
		s.node.Kill(s.actor, h)
		return
	}
	reconcile := i.reconcile
	starting := i.started != nil
	s.failed(i, fmt.Errorf("plugins: %s quit timed out", i.ID))
	if reconcile && !starting {
		s.reconcileAfterExit(i)
	}
}

func (s *service) onStartTimeout(i *instance) {
	if s.running[i.ID] != i || i.started == nil {
		return
	}
	i.startTimer = nil
	i.quitting = true
	i.reconcile = false
	if h := i.handle.Load(); h != 0 {
		s.node.Kill(s.actor, h)
		return
	}
	s.failed(i, fmt.Errorf("plugins: %s start timed out", i.ID))
}

// exited forgets the instance at address, if it was one, and runs what waited for it.
func (s *service) exited(address uint32) {
	if forward := s.reg.exits.Load(); forward != 0 {
		s.node.PushTypedMessage(forward, runtime.Message{Source: address, Type: runtime.PTypeClient})
	}
	v, ok := s.reg.handles.LoadAndDelete(address)
	if !ok {
		return
	}
	i := v.(*instance)
	if i.started != nil {
		s.failed(i, fmt.Errorf("plugins: %s exited while starting", i.ID))
		return
	}
	i.stopTimers()
	s.reg.instances.Delete(i.ID)
	delete(s.running, i.ID)
	reconcile := i.reconcile
	i.reconcile = false
	after := i.after
	i.after = nil
	if !i.quitting {
		s.notify(i.starter, i.ID, nil)
	}
	for _, fn := range after {
		fn()
	}
	if reconcile {
		s.reconcileAfterExit(i)
	}
}

func (s *service) reconcileAfterExit(i *instance) {
	if _, ok := s.plugins[i.Plugin]; !ok {
		s.notify(i.starter, i.ID, nil)
		return
	}
	s.start(i.ID, i.Plugin, i.Agent, i.Workspace, i.starter, func(address string, err error) {
		if err != nil {
			s.notify(i.starter, i.ID, nil)
			return
		}
		s.notify(i.starter, i.ID, address)
	})
	if next := s.running[i.ID]; next != nil && next.started != nil {
		next.startTimer = time.AfterFunc(applyStartTimeout, func() {
			s.node.PushTypedMessage(s.handle, runtime.Message{Type: runtime.PTypeClient, Payload: startTimeout{i: next}})
		})
	}
}

func (s *service) apply(list []Plugin) error {
	plugins, err := byName(list)
	if err != nil {
		return err
	}
	catalogs, err := buildCatalogs(list, s.language)
	if err != nil {
		return err
	}
	s.reg.catalogs.Store(catalogs)
	s.plugins = plugins
	for id, i := range s.running {
		if i.quitting {
			// Already exiting from an earlier Apply (or stop); reconcileAfterExit will
			// observe the updated s.plugins once exit completes.
			continue
		}
		old, now := i.plugin.base(), plugins[i.Plugin]
		if now != nil && now.base().revision == old.revision && now.base().kind == old.kind {
			continue
		}
		i.reconcile = true
		s.quit(id, nil)
		if i.quitTimer == nil {
			inst := i
			i.quitTimer = time.AfterFunc(applyQuitTimeout, func() {
				s.node.PushTypedMessage(s.handle, runtime.Message{Type: runtime.PTypeClient, Payload: quitTimeout{i: inst}})
			})
		}
	}
	return nil
}

// notify tells starter instance id now runs at address, or stopped when it is nil.
func (s *service) notify(starter uint32, id string, address any) {
	data, err := runtime.PackGoValues("plugin", id, address)
	if err != nil {
		return
	}
	s.node.Send(nil, s.handle, starter, runtime.PTypeLua, 0, data)
}

func (s *service) reply(msg *runtime.Message, out []any, err error) {
	if msg.Session == 0 {
		return
	}
	values := append([]any{"ok"}, out...)
	if err != nil {
		values = []any{"error", err.Error()}
	}
	data, _ := runtime.PackGoValues(values...)
	s.node.Send(nil, s.handle, msg.Source, runtime.PTypeResponse, msg.Session, data)
}

func (s *service) Signal(*runtime.Actor, int) {}
func (s *service) Close(*runtime.Actor) {
	for _, i := range s.running {
		i.stopTimers()
	}
}

func argAt[T any](args []any, i int) T {
	var zero T
	if i >= len(args) {
		return zero
	}
	v, _ := args[i].(T)
	return v
}

// options fills, for instance id, each option field the user configured as field_env
// from the environment variable it names, before the options reach the instance: the
// instance itself has no way to read the environment. A field its grant does not
// allow, a variable that is not set, or both field and field_env is an error.
func (s *service) options(id string, options any) (any, error) {
	i, ok := s.running[id]
	if !ok {
		return nil, fmt.Errorf("plugins: instance %s is not running", id)
	}
	in, _ := options.(map[any]any)
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[fmt.Sprint(k)] = lualib.PackableValue(v)
	}
	for key, value := range out {
		field, ok := strings.CutSuffix(key, "_env")
		if !ok || field == "" {
			continue
		}
		name, ok := value.(string)
		if !ok || name == "" {
			return nil, fmt.Errorf("%s: %s must name an environment variable", i.Plugin, key)
		}
		if _, both := out[field]; both {
			return nil, fmt.Errorf("%s: configure %s or %s, not both", i.Plugin, field, key)
		}
		if i.grant != nil {
			if err := i.grant.Env(field); err != nil {
				return nil, err
			}
		}
		v, set := os.LookupEnv(name)
		if !set {
			return nil, fmt.Errorf("%s: environment variable %s for %s is not set", i.Plugin, name, field)
		}
		delete(out, key)
		out[field] = v
	}
	return out, nil
}
