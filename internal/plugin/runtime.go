package plugin

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin/luatask"
	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

//go:embed lua/bootstrap.lua
var bootstrapLuaSrc string

// DefaultMemoryLimit is the default per-instance moelua Arena memory budget (64 MiB),
// providing sufficient headroom to decode up to 16 MiB host JSON/ACP payloads into Lua tables.
const DefaultMemoryLimit int64 = 64 << 20

// DefaultLoadTimeout bounds top-level module evaluation during startup so an
// allocation-free infinite loop cannot stall the host indefinitely.
const DefaultLoadTimeout = 10 * time.Second

var (
	ErrInstanceClosed   = errors.New("plugin: instance is closed")
	ErrNotApproved      = errors.New("plugin: cannot start unapproved plugin")
	ErrPluginDisabled   = errors.New("plugin: plugin is disabled")
	ErrThemeNotRunnable = errors.New("plugin: declarative theme does not run in moelua")
	ErrMemoryLimit      = luatask.ErrMemoryLimit
)

// Stats snapshots resource usage of a running plugin Lua State.
type Stats = luatask.Stats

// InstanceConfig configures a resident SpaceNet-hosted moelua plugin actor.
type InstanceConfig struct {
	InstanceID       string
	HostVersion      string
	LifecycleContext context.Context
	MemoryLimit      int64
	WorkspaceDir    string
	Secrets         map[string]string
	AttachmentStore host.AttachmentStore
	KVStore         host.KVStore
	CollectionStore    host.CollectionStore
	HostAPIHandler     host.HostAPIHandler
	ReviewStatusLookup host.ReviewStatusLookup
	HostModules        map[string]HostModule
	AccessChecker   host.AccessChecker
	LogSink         host.LogSink
	AuditSink       host.AuditSink
	TimerWheel      *timerwheel.Wheel
	SpaceNet        *spacenet.Node
	OnError         func(err error)
	OnIdle          func()
	OnWake          func() error
}

// Instance manages one isolated, sandboxed SpaceNet plugin actor + coroutine loop + policy-gated host.* primitives.
type Instance struct {
	ID          string
	InstanceID  string
	Manifest    *Manifest
	actorHandle uint32

	loop          *luatask.Loop
	mod           *CompiledModule
	exportsPin    *moelua.Handle
	exportsVal    moelua.Value
	netGuard      *host.NetworkGuard
	wsMgr         *host.WebSocketManager
	procMgr       *host.ProcessManager
	timerMgr      *host.TimerManager
	redactor      *host.Redactor
	ctx           context.Context
	cancel        context.CancelFunc
	closed        atomic.Bool
	resourcesOnce sync.Once
	closeOnce     sync.Once
	onError       func(error)
}

// Handle returns the SpaceNet Actor handle backing this plugin instance.
func (i *Instance) Handle() uint32 {
	if i == nil {
		return 0
	}
	return i.actorHandle
}

func (i *Instance) closeResources() {
	i.resourcesOnce.Do(func() {
		if i.timerMgr != nil {
			i.timerMgr.CloseAll()
		}
		if i.wsMgr != nil {
			i.wsMgr.CloseAll()
		}
		if i.procMgr != nil {
			i.procMgr.CloseAll()
		}
		if i.netGuard != nil {
			i.netGuard.CloseIdleConnections()
		}
	})
}

// StartInstance starts a disk-installed plugin from store enforcing store's manifest + receipts AccessChecker
// unless cfg.AccessChecker overrides it.
func StartInstance(ctx context.Context, store *PackageStore, id string, cfg InstanceConfig) (*Instance, error) {
	if store == nil {
		return nil, errors.New("plugin: nil PackageStore")
	}
	if cfg.AccessChecker == nil {
		cfg.AccessChecker = store.AccessChecker()
	}
	return StartFromSource(ctx, store, id, cfg)
}

// StartFromSource resolves id from src using ctx, then starts the loaded plugin via StartLoaded.
func StartFromSource(ctx context.Context, src Source, id string, cfg InstanceConfig) (*Instance, error) {
	if src == nil {
		return nil, errors.New("plugin: nil plugin Source")
	}
	loaded, err := src.LoadPlugin(ctx, id)
	if err != nil {
		return nil, err
	}
	return StartLoaded(ctx, loaded, cfg)
}

// StartLoaded validates startup and module access through cfg.AccessChecker (defaulting to
// host.AllowAllAccessChecker when nil), compiles and verifies the Lua module under ctx, and starts
// the resident SpaceNet plugin actor. Post-startup VM lifetime is governed by cfg.LifecycleContext
// when provided (otherwise ctx).
func StartLoaded(ctx context.Context, loaded *LoadedPlugin, cfg InstanceConfig) (*Instance, error) {
	if loaded == nil || loaded.Archive == nil || loaded.Archive.Manifest == nil {
		return nil, errors.New("plugin: nil archive or manifest")
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	arc := loaded.Archive
	if !arc.Manifest.Kind.UsesCode() {
		return nil, ErrThemeNotRunnable
	}
	if hostVer := strings.TrimSpace(cfg.HostVersion); hostVer != "" && strings.TrimSpace(arc.Manifest.MinHostVersion) != "" {
		cmp, err := CompareSemver(hostVer, arc.Manifest.MinHostVersion)
		if err != nil {
			return nil, fmt.Errorf("plugin: compare host version: %w", err)
		}
		if cmp < 0 {
			return nil, fmt.Errorf("plugin: %q requires host >= %s (current host is %s)", arc.Manifest.ID, arc.Manifest.MinHostVersion, hostVer)
		}
	}

	checker := cfg.AccessChecker
	if checker == nil {
		checker = host.AllowAllAccessChecker
	}

	instID := cfg.InstanceID
	if instID == "" {
		instID = arc.Manifest.ID
	}
	info := PluginInfo{
		ID:         arc.Manifest.ID,
		Kind:       arc.Manifest.Kind,
		InstanceID: instID,
	}

	if err := checker(host.AccessRequest{
		PluginID:   info.ID,
		PluginKind: string(info.Kind),
		InstanceID: info.InstanceID,
		Action:     host.AccessStartup,
		Target:     info.ID,
		Workspace:  cfg.WorkspaceDir,
	}); err != nil {
		return nil, err
	}

	var permittedMods map[string]HostModule
	var allowedModNames map[string]struct{}
	if len(cfg.HostModules) > 0 {
		permittedMods = make(map[string]HostModule, len(cfg.HostModules))
		allowedModNames = make(map[string]struct{}, len(cfg.HostModules))
		for name, mod := range cfg.HostModules {
			if err := ValidateHostModule(name, mod); err != nil {
				return nil, err
			}
			if err := checker(host.AccessRequest{
				PluginID:   info.ID,
				PluginKind: string(info.Kind),
				InstanceID: info.InstanceID,
				Action:     host.AccessModule,
				Target:     name,
				Workspace:  cfg.WorkspaceDir,
			}); err == nil {
				permittedMods[name] = mod
				allowedModNames[name] = struct{}{}
			}
		}
	}

	mod, err := CompileAndVerifyArchiveWithModules(ctx, arc, allowedModNames)
	if err != nil {
		return nil, err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	snNode := cfg.SpaceNet
	if snNode == nil {
		snNode, err = getDefaultSpaceNetNode()
		if err != nil {
			return nil, fmt.Errorf("plugin: init default spacenet node: %w", err)
		}
	}
	snHost, err := lookupPluginHost(snNode)
	if err != nil {
		return nil, err
	}

	memLimit := cfg.MemoryLimit
	if memLimit <= 0 {
		memLimit = DefaultMemoryLimit
	}

	parent := cfg.LifecycleContext
	if parent == nil {
		parent = ctx
	}
	if parent == nil {
		parent = context.Background()
	}
	instCtx, cancel := context.WithCancel(parent)

	var execOverrides map[string]string
	if len(loaded.ExecOverrides) > 0 {
		execOverrides = make(map[string]string, len(loaded.ExecOverrides))
		maps.Copy(execOverrides, loaded.ExecOverrides)
	}

	launchToken := snHost.nextToken()
	spec := &pluginLaunchSpec{
		arc:           arc,
		mod:           mod,
		checker:       checker,
		execOverrides: execOverrides,
		cfg:           cfg,
		hostModules:   permittedMods,
		pluginInfo:    info,
		memLimit:      memLimit,
		instID:        instID,
		instCtx:       instCtx,
		cancel:        cancel,
	}
	snHost.pending.Store(launchToken, spec)

	if _, err := snNode.Launch(SpaceNetServiceName, launchToken); err != nil {
		snHost.pending.Delete(launchToken)
		cancel()
		return nil, err
	}
	if spec.inst == nil {
		cancel()
		return nil, ErrInstanceClosed
	}
	return spec.inst, nil
}

// Call invokes an exported Lua function in its own coroutine on the resident event loop
// and waits until the coroutine returns or raises an error.
func (i *Instance) Call(ctx context.Context, exportName string, goArgs ...any) (any, error) {
	if i.closed.Load() || i.ctx.Err() != nil {
		return nil, ErrInstanceClosed
	}
	if ctx == nil {
		ctx = i.ctx
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	type callResult struct {
		val any
		err error
	}
	resCh := make(chan callResult, 1)
	var settled atomic.Bool
	finish := func(val any, err error) {
		if settled.CompareAndSwap(false, true) {
			resCh <- callResult{val: val, err: err}
		}
	}

	posted := i.loop.Post(func(s *moelua.State) {
		if i.closed.Load() || i.ctx.Err() != nil {
			finish(nil, ErrInstanceClosed)
			return
		}
		if err := ctx.Err(); err != nil {
			finish(nil, err)
			return
		}
		exportsTbl := s.TableOf(i.exportsVal)
		if exportsTbl == nil {
			finish(nil, fmt.Errorf("plugin: export %q unavailable (exports table invalid)", exportName))
			return
		}
		fn := exportsTbl.GetString(exportName)
		if !luatask.IsCallable(s, fn) {
			finish(nil, fmt.Errorf("plugin: export %q is not a callable function", exportName))
			return
		}

		luaArgs := make([]moelua.Value, len(goArgs))
		pins := make([]*moelua.Handle, 0, len(goArgs))
		releasePins := func() {
			for _, p := range pins {
				p.Release()
			}
		}
		for idx, a := range goArgs {
			v, convErr := luatask.FromGo(s, a)
			if convErr != nil {
				releasePins()
				finish(nil, luatask.WrapError(convErr))
				return
			}
			luaArgs[idx] = v
			if !v.IsNil() {
				pins = append(pins, s.Pin(v))
			}
		}
		err := i.loop.DispatchWithContext(ctx, fn, luaArgs, func(val any, callErr error) {
			finish(val, callErr)
		})
		releasePins()
		if err != nil {
			finish(nil, err)
		}
	})
	if !posted {
		return nil, ErrInstanceClosed
	}

	select {
	case out := <-resCh:
		return out.val, out.err
	case <-ctx.Done():
		// 0.3 parity (F80): cancelling a single call cancels only this call's coroutine
		// via DispatchWithContext without terminating the entire plugin instance or
		// disrupting sibling sessions/connect loops. Briefly wait for the loop's
		// cancelCallOnLoop completion so per-call context propagation settles cleanly.
		settle := time.NewTimer(150 * time.Millisecond)
		defer settle.Stop()
		select {
		case <-resCh:
		case <-settle.C:
		case <-i.ctx.Done():
			return nil, ErrInstanceClosed
		}
		return nil, ctx.Err()
	case <-i.ctx.Done():
		return nil, ErrInstanceClosed
	}
}

// CallWithCallback invokes an exported Lua function passing a Go event callback as the final
// Lua function argument (used for connect(ctx, config, emit), openSession(..., emit), watch(..., emit)).
func (i *Instance) CallWithCallback(ctx context.Context, exportName string, onEvent func(event any), goArgs ...any) (any, error) {
	if onEvent == nil {
		return i.CallWithCallbackE(ctx, exportName, nil, goArgs...)
	}
	return i.CallWithCallbackE(ctx, exportName, func(event any) error {
		onEvent(event)
		return nil
	}, goArgs...)
}

// CallWithCallbackE invokes exportName with a trailing Lua callback function whose Go error
// return value propagates synchronously back to Lua (raising an error to abort further work).
func (i *Instance) CallWithCallbackE(ctx context.Context, exportName string, onEvent func(event any) error, goArgs ...any) (any, error) {
	if i.closed.Load() {
		return nil, ErrInstanceClosed
	}
	emitFn := moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		if onEvent != nil {
			val, err := luatask.ToGo(s, luatask.Arg(args, 0))
			if err != nil {
				return moelua.Nil(), err
			}
			if cbErr := onEvent(val); cbErr != nil {
				return moelua.Nil(), cbErr
			}
		}
		return moelua.Nil(), nil
	})
	all := append(slices.Clone(goArgs), emitFn)
	return i.Call(ctx, exportName, all...)
}

// Stats returns a snapshot of the runtime's Arena memory usage via the event loop.
func (i *Instance) Stats(ctx context.Context) (Stats, error) {
	if i.closed.Load() {
		return Stats{}, ErrInstanceClosed
	}
	ch := make(chan Stats, 1)
	ok := i.loop.RunOnLoop(func(s *moelua.State) {
		ch <- Stats{MemoryUsage: s.MemoryUsage()}
	})
	if !ok {
		return Stats{}, ErrInstanceClosed
	}
	select {
	case st := <-ch:
		return st, nil
	case <-ctx.Done():
		return Stats{}, ctx.Err()
	}
}

// Stop cancels all active network requests, WebSockets, child process trees, and timers,
// and terminates the SpaceNet plugin actor (which closes the Lua State).
func (i *Instance) Stop() error {
	i.closeOnce.Do(func() {
		i.closed.Store(true)
		i.cancel()
		i.closeResources()
		i.loop.Terminate()
	})
	return nil
}

// Interrupt halts runaway Lua execution and wakes the event loop with cause.
func (i *Instance) Interrupt(cause any) {
	i.loop.Interrupt(cause)
}

// Redact replaces any registered instance secret substrings in s with [REDACTED].
func (i *Instance) Redact(s string) string {
	if i == nil || i.redactor == nil || s == "" {
		return s
	}
	return i.redactor.RedactString(s)
}

func buildHostPolicy(m *Manifest, instanceID string, approved Permissions, overrides PermissionOverrides, workspaceDir string) host.Policy {
	norm := approved.Normalize()
	allowedHosts := append([]string(nil), norm.Network...)
	for _, h := range overrides.Network {
		h = strings.ToLower(strings.TrimSpace(h))
		if h != "" {
			allowedHosts = append(allowedHosts, h)
		}
	}
	slices.Sort(allowedHosts)
	allowedHosts = slices.Compact(allowedHosts)

	priv := append([]string(nil), norm.PrivateHosts...)
	priv = append(priv, overrides.PrivateHosts...)
	slices.Sort(priv)
	priv = slices.Compact(priv)

	var execOverrides map[string]string
	if len(overrides.ExecOverrides) > 0 {
		execOverrides = make(map[string]string, len(overrides.ExecOverrides))
		maps.Copy(execOverrides, overrides.ExecOverrides)
	}

	var cols map[string]map[string]string
	if len(m.Collections) > 0 {
		cols = make(map[string]map[string]string, len(m.Collections))
		for colName, spec := range m.Collections {
			idx := make(map[string]string, len(spec.Indexes))
			maps.Copy(idx, spec.Indexes)
			cols[colName] = idx
		}
	}

	return host.Policy{
		PluginID:         m.ID,
		InstanceID:       instanceID,
		Kind:             string(m.Kind),
		AllowedHosts:     allowedHosts,
		PrivateHosts:     priv,
		AllowWebhook:     norm.Webhook,
		AllowAttachments: norm.Attachments,
		AllowedExec:      norm.Exec,
		ExecOverrides:    execOverrides,
		WorkspaceDir:     workspaceDir,
		AllowedFSRead:    norm.FSRead,
		AllowedHostAPI:   norm.HostAPI,
		Collections:      cols,
	}
}
