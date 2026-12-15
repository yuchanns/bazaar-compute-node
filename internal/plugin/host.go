package plugin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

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

// Registry is what the instances' own services read: each instance by id while it
// starts, and by address while it runs.
type Registry struct {
	handle    uint32
	node      *runtime.Node
	instances sync.Map // id → *instance
	handles   sync.Map // address → *instance
	exitsMu   sync.Mutex
	exits     atomic.Pointer[[]uint32]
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
	quitting  bool
	reconcile bool
	ephemeral bool
	tempDir   string
	assetDir  string
	after     []func()
}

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
	r.exitsMu.Lock()
	defer r.exitsMu.Unlock()
	var next []uint32
	if cur := r.exits.Load(); cur != nil {
		next = append(next, *cur...)
	}
	next = append(next, address)
	r.exits.Store(&next)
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
	initial   []Plugin
	language  string
	reg       *Registry
	node      *runtime.Node
	actor     *runtime.Actor
	handle    uint32
	plugins   map[string]Plugin
	assetDirs map[string]string
	managed   map[string]int
	running   map[string]*instance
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
	s.managed = map[string]int{}
	assetDirs, created, err := s.prepareAssets(plugins)
	if err != nil {
		return err
	}
	s.retainManaged(assetDirs, created)
	s.reg.catalogs.Store(catalogs)
	s.plugins, s.assetDirs, s.running = plugins, assetDirs, map[string]*instance{}
	s.node.Command(actor, "REG", ".plugins")
	// every service that exits is reported here, so a quitting instance's successor
	// starts only once it has gone
	s.node.Command(actor, "MONITOR", runtime.FormatHandle(s.handle))
	return nil
}

func (s *service) prepareAssets(next map[string]Plugin) (map[string]string, map[string]bool, error) {
	dirs := make(map[string]string)
	created := make(map[string]bool)
	cleanup := func() {
		for dir := range created {
			_ = RemoveReadOnlyTree(filepath.Dir(dir))
		}
	}
	for name, p := range next {
		lua := p.base().lua
		if lua == nil || len(lua.Manifest.Assets) == 0 {
			continue
		}
		if lua.Manifest.Kind == Locale {
			cleanup()
			return nil, nil, fmt.Errorf("plugins: %s is a locale package and cannot declare assets", name)
		}
		norm, err := NormalizeAssets(lua.Manifest.Assets)
		if err != nil {
			cleanup()
			return nil, nil, fmt.Errorf("plugins: %s: %w", name, err)
		}
		if lua.AssetDir != "" {
			cleanDir := filepath.Clean(lua.AssetDir)
			if err := verifyNormalizedAssets(cleanDir, norm); err != nil {
				cleanup()
				return nil, nil, fmt.Errorf("plugins: %s: %w", name, err)
			}
			dirs[name] = cleanDir
			continue
		}
		// Reuse existing managed directory when the plugin revision and declared asset set are unchanged.
		if prev, ok := s.plugins[name]; ok {
			prevLua := prev.base().lua
			if prevDir := s.assetDirs[name]; prevLua != nil && prevDir != "" && s.managed[prevDir] > 0 &&
				prevLua.Revision == lua.Revision && prevLua.Revision != "" {
				if prevNorm, err := NormalizeAssets(prevLua.Manifest.Assets); err == nil &&
					slices.Equal(prevNorm, norm) && verifyNormalizedAssets(prevDir, norm) == nil {
					dirs[name] = prevDir
					continue
				}
			}
		}
		parent, err := os.MkdirTemp("", "bcn-plugin-assets-*")
		if err != nil {
			cleanup()
			return nil, nil, fmt.Errorf("plugins: %s: %w", name, err)
		}
		absParent, err := filepath.Abs(parent)
		if err != nil {
			_ = RemoveReadOnlyTree(parent)
			cleanup()
			return nil, nil, fmt.Errorf("plugins: %s: %w", name, err)
		}
		target := filepath.Join(absParent, "assets")
		if err := extractNormalizedAssets(lua.Files, norm, target); err != nil {
			_ = RemoveReadOnlyTree(absParent)
			cleanup()
			return nil, nil, fmt.Errorf("plugins: %s: %w", name, err)
		}
		// Keep target as the read-only asset root; releaseManaged removes its temp parent directory.
		dirs[name] = target
		created[target] = true
	}
	return dirs, created, nil
}

func (s *service) retainManaged(dirs map[string]string, created map[string]bool) {
	for _, dir := range dirs {
		if created[dir] || s.managed[dir] > 0 {
			s.managed[dir]++
		}
	}
}

func (s *service) releaseManaged(dir string) {
	if dir == "" {
		return
	}
	refs, ok := s.managed[dir]
	if !ok {
		return
	}
	if refs <= 1 {
		delete(s.managed, dir)
		_ = RemoveReadOnlyTree(filepath.Dir(dir))
		return
	}
	s.managed[dir] = refs - 1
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
		s.start(
			argAt[string](args, 1),
			argAt[string](args, 2),
			Kind(argAt[string](args, 5)),
			argAt[string](args, 3),
			argAt[string](args, 4),
			argAt[bool](args, 6),
			source,
			func(address, workspace string, err error) {
				s.reply(&runtime.Message{Source: source, Session: session}, []any{address, workspace}, err)
			},
		)
	case "options":
		out, err := s.options(argAt[string](args, 1), args[2], argAt[bool](args, 3))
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
	default:
		s.reply(msg, nil, fmt.Errorf("plugins: unknown command %v", args[0]))
	}
	return nil
}

// start runs instance id of plugin name (optionally requiring expectedKind), telling
// starter when apply replaces or stops it unless ephemeral is true. For an ephemeral
// harness instance, an empty workspace gets a private temporary directory cleaned up
// when the instance exits, and a given workspace is created if missing.
func (s *service) start(id, name string, expectedKind Kind, agent, workspace string, ephemeral bool, starter uint32, started func(string, string, error)) {
	if _, ok := s.running[id]; ok {
		started("", "", fmt.Errorf("plugins: instance %s is running", id))
		return
	}
	p, ok := s.plugins[name]
	if !ok {
		started("", "", fmt.Errorf("plugins: %s is not installed", name))
		return
	}
	b := p.base()
	if b.kind == Locale {
		started("", "", fmt.Errorf("plugins: %s is a data-only locale package", name))
		return
	}
	if expectedKind != "" && b.kind != expectedKind {
		started("", "", fmt.Errorf("plugins: %s is a %s plugin, expected %s", name, b.kind, expectedKind))
		return
	}
	tempDir := ""
	if ephemeral && b.kind == Harness {
		if workspace == "" {
			dir, err := os.MkdirTemp("", "bcn-inspect-*")
			if err != nil {
				started("", "", err)
				return
			}
			tempDir, workspace = dir, dir
		} else if err := os.MkdirAll(workspace, 0o700); err != nil {
			started("", "", err)
			return
		}
	}
	assetDir := s.assetDirs[name]
	i := &instance{
		Instance:  Instance{Plugin: name, Kind: b.kind, ID: id, Agent: agent, Workspace: workspace},
		plugin:    p,
		starter:   starter,
		started:   func(address string, err error) { started(address, workspace, err) },
		ephemeral: ephemeral,
		tempDir:   tempDir,
		assetDir:  assetDir,
	}
	if g, ok := p.(Granter); ok && b.lua != nil {
		grant, err := g.Grant(i.Instance)
		if err != nil {
			if tempDir != "" {
				_ = os.RemoveAll(tempDir)
			}
			started("", "", err)
			return
		}
		i.grant = grant
	}
	if assetDir != "" && s.managed[assetDir] > 0 {
		s.managed[assetDir]++
	}
	s.reg.instances.Store(id, i)
	s.running[id] = i
	if b.native != nil {
		h, err := s.node.Launch(goService, id)
		if err != nil {
			s.failed(i, err)
			return
		}
		i.handle.Store(h)
		s.reg.handles.Store(h, i)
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
		return
	}
	if l.err != nil {
		s.failed(l.i, fmt.Errorf("plugins: %s exited while starting: %w", l.i.ID, l.err))
		return
	}
	l.i.handle.Store(l.address)
	s.reg.handles.Store(l.address, l.i)
	s.up(l.address)
}

// failed forgets an instance that did not come up and answers whoever waited on it.
func (s *service) failed(i *instance, err error) {
	if h := i.handle.Load(); h != 0 {
		s.reg.handles.Delete(h)
	}
	s.reg.instances.Delete(i.ID)
	delete(s.running, i.ID)
	if i.tempDir != "" {
		_ = os.RemoveAll(i.tempDir)
		i.tempDir = ""
	}
	if i.assetDir != "" {
		s.releaseManaged(i.assetDir)
		i.assetDir = ""
	}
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

// exited forgets the instance at address, if it was one, and runs what waited for it.
func (s *service) exited(address uint32) {
	if forwards := s.reg.exits.Load(); forwards != nil {
		for _, forward := range *forwards {
			s.node.PushTypedMessage(forward, runtime.Message{Source: address, Type: runtime.PTypeClient})
		}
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
	s.reg.instances.Delete(i.ID)
	delete(s.running, i.ID)
	if i.tempDir != "" {
		_ = os.RemoveAll(i.tempDir)
		i.tempDir = ""
	}
	if i.assetDir != "" {
		s.releaseManaged(i.assetDir)
		i.assetDir = ""
	}
	reconcile := i.reconcile
	i.reconcile = false
	after := i.after
	i.after = nil
	if !i.quitting && !i.ephemeral {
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
	if p, ok := s.plugins[i.Plugin]; !ok || p.base().kind != i.Kind {
		s.notify(i.starter, i.ID, nil)
		return
	}
	s.start(i.ID, i.Plugin, i.Kind, i.Agent, i.Workspace, false, i.starter, func(address, _ string, err error) {
		if err != nil {
			s.notify(i.starter, i.ID, nil)
			return
		}
		s.notify(i.starter, i.ID, address)
	})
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
	assetDirs, created, err := s.prepareAssets(plugins)
	if err != nil {
		return err
	}
	s.reg.catalogs.Store(catalogs)
	prevAssetDirs := s.assetDirs
	s.retainManaged(assetDirs, created)
	s.plugins, s.assetDirs = plugins, assetDirs
	for _, prevDir := range prevAssetDirs {
		s.releaseManaged(prevDir)
	}
	for id, i := range s.running {
		if i.quitting || i.ephemeral {
			// Already exiting from an earlier Apply (or stop), or a one-shot ephemeral
			// instance that stops itself once its call returns.
			continue
		}
		old, now := i.plugin.base(), plugins[i.Plugin]
		if now != nil && now.base().revision == old.revision && now.base().kind == old.kind {
			continue
		}
		i.reconcile = true
		s.quit(id, nil)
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
func (s *service) Close(actor *runtime.Actor) {
	for _, i := range s.running {
		if h := i.handle.Load(); h != 0 {
			s.node.Kill(actor, h)
		}
		if i.tempDir != "" {
			_ = os.RemoveAll(i.tempDir)
			i.tempDir = ""
		}
		i.assetDir = ""
	}
	for dir := range s.managed {
		_ = RemoveReadOnlyTree(filepath.Dir(dir))
		delete(s.managed, dir)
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
// instance itself has no way to read the environment. When bestEffort is false, a field
// its grant does not allow, a variable that is not set, or both field and field_env is
// an error; when bestEffort is true (used for offline inspection such as conversation_key),
// only approved set variables are substituted and unresolvable entries are left intact.
func (s *service) options(id string, options any, bestEffort bool) (any, error) {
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
			if bestEffort {
				continue
			}
			return nil, fmt.Errorf("%s: %s must name an environment variable", i.Plugin, key)
		}
		if _, both := out[field]; both {
			if bestEffort {
				continue
			}
			return nil, fmt.Errorf("%s: configure %s or %s, not both", i.Plugin, field, key)
		}
		if i.grant != nil {
			if err := i.grant.Env(field); err != nil {
				if bestEffort {
					continue
				}
				return nil, err
			}
		}
		v, set := os.LookupEnv(name)
		if !set {
			if bestEffort {
				continue
			}
			return nil, fmt.Errorf("%s: environment variable %s for %s is not set", i.Plugin, name, field)
		}
		delete(out, key)
		out[field] = v
	}
	return out, nil
}
