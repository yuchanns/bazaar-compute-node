package plugin

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yuchanns/moelua"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin/luatask"
	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

//go:embed lua/bootstrap.lua
var bootstrapLuaSrc string

// DefaultMemoryLimit is the default per-instance moelua Arena memory budget (32 MiB).
const DefaultMemoryLimit int64 = 32 << 20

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

var (
	baseTemplateOnce sync.Once
	baseTemplate     *moelua.Template
	baseTemplateErr  error
)

func getPluginTemplate() (*moelua.Template, error) {
	baseTemplateOnce.Do(func() {
		bootChunk, err := moelua.Compile("@internal/plugin/lua/bootstrap.lua", bootstrapLuaSrc)
		if err != nil {
			baseTemplateErr = fmt.Errorf("compile bootstrap.lua: %w", err)
			return
		}
		baseTemplate, baseTemplateErr = moelua.NewTemplate(
			func(s *moelua.State) error {
				// Run embedded bootstrap.lua (disables load(), enables Lua 5.5 generational GC).
				bootFn, err := s.Load(bootChunk)
				if err != nil {
					return err
				}
				if _, err := s.Call(bootFn); err != nil {
					return err
				}
				// Pre-register the JSON array metatable in the template registry.
				if _, _, err := s.TryNewMetatable(luatask.ArrayMetatableName); err != nil {
					return err
				}
				// Pre-bake stateless bazaar.* modules into package.loaded (global = false)
				// inside the compacted Arena template so every cloned plugin State inherits
				// them via require("bazaar.*") in nanoseconds with zero rebuild or _G pollution.
				stateless := []struct {
					name  string
					build func(*moelua.State) map[string]any
				}{
					{"bazaar.crypto", host.NewCryptoNamespace},
					{"bazaar.compress", func(st *moelua.State) map[string]any { return host.NewCompressNamespace(st, 0) }},
					{"bazaar.json", host.NewJSONNamespace},
					{"bazaar.url", host.NewURLNamespace},
					{"bazaar.time", func(*moelua.State) map[string]any { return host.NewTimeNamespace() }},
				}
				for _, entry := range stateless {
					entry := entry
					if _, err := s.RequireLib(entry.name, func(st *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
						val, err := luatask.FromGo(st, entry.build(st))
						if err != nil {
							return nil, fmt.Errorf("template %s: %w", entry.name, err)
						}
						return []moelua.Value{val}, nil
					}, false); err != nil {
						return fmt.Errorf("template preload %s: %w", entry.name, err)
					}
				}
				return nil
			},
			moelua.WithLibs(moelua.LibSafe|moelua.LibPackageSafe),
			moelua.WithNoEnv(),
		)
	})
	return baseTemplate, baseTemplateErr
}

// InstanceConfig configures a resident moelua plugin instance.
type InstanceConfig struct {
	InstanceID      string
	MemoryLimit     int64
	WorkspaceDir    string
	Secrets         map[string]string
	AttachmentStore host.AttachmentStore
	KVStore         host.KVStore
	CollectionStore host.CollectionStore
	HostAPIHandler  host.HostAPIHandler
	LogSink         host.LogSink
	TimerWheel      *timerwheel.Wheel
	OnError         func(err error)
	OnIdle          func()
	OnWake          func() error
}

// Instance manages one isolated, resident moelua.State + coroutine event loop + policy-gated host.* primitives.
type Instance struct {
	ID         string
	InstanceID string
	Manifest   *Manifest

	loop       *luatask.Loop
	mod        *CompiledModule
	exportsPin *moelua.Handle
	exportsVal moelua.Value
	netGuard   *host.NetworkGuard
	wsMgr      *host.WebSocketManager
	procMgr    *host.ProcessManager
	timerMgr   *host.TimerManager
	redactor   *host.Redactor
	ctx        context.Context
	cancel     context.CancelFunc
	closed     atomic.Bool
	closeOnce  sync.Once
	stopErr    error
	stopErrMu  sync.Mutex
	onError    func(error)
}

// StartInstance compiles, verifies, wires policy-gated host.* primitives, loads the Lua module,
// and starts the resident coroutine event loop for an approved plugin receipt.
func StartInstance(ctx context.Context, store *PackageStore, id string, cfg InstanceConfig) (*Instance, error) {
	if store == nil {
		return nil, errors.New("plugin: nil PackageStore")
	}
	rec, ok, err := store.Get(id)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNotInstalled, id)
	}
	if !rec.Enabled {
		return nil, fmt.Errorf("%w: %s", ErrPluginDisabled, id)
	}
	if rec.Status != StatusApproved {
		return nil, fmt.Errorf("%w: %s (status=%s)", ErrNotApproved, id, rec.Status)
	}

	insp, err := store.InspectArchive(ctx, store.PackagePath(id), rec.SHA256)
	if err != nil {
		return nil, fmt.Errorf("plugin: verify installed archive %q: %w", id, err)
	}
	if diff := AddedPermissions(rec.ApprovedPermissions, insp.Archive.Manifest.Permissions); !diff.IsEmpty() {
		return nil, fmt.Errorf("%w: %s has unapproved permissions", ErrNotApproved, id)
	}
	if !insp.Archive.Manifest.Kind.UsesCode() {
		return nil, ErrThemeNotRunnable
	}

	return StartArchiveInstance(ctx, insp.Archive, rec.ApprovedPermissions, rec.Overrides, cfg)
}

// StartArchiveInstance starts a resident moelua instance directly from a verified Archive and explicit
// approved permissions (used by StartInstance and direct unit tests).
func StartArchiveInstance(
	ctx context.Context,
	arc *Archive,
	approved Permissions,
	overrides PermissionOverrides,
	cfg InstanceConfig,
) (*Instance, error) {
	if arc == nil || arc.Manifest == nil {
		return nil, errors.New("plugin: nil archive or manifest")
	}
	if !arc.Manifest.Kind.UsesCode() {
		return nil, ErrThemeNotRunnable
	}

	mod, err := CompileAndVerifyArchive(ctx, arc)
	if err != nil {
		return nil, err
	}

	tmpl, err := getPluginTemplate()
	if err != nil {
		return nil, fmt.Errorf("plugin: init moelua template: %w", err)
	}

	memLimit := cfg.MemoryLimit
	if memLimit <= 0 {
		memLimit = DefaultMemoryLimit
	}
	instID := cfg.InstanceID
	if instID == "" {
		instID = arc.Manifest.ID
	}

	parent := ctx
	if parent == nil {
		parent = context.Background()
	}
	instCtx, cancel := context.WithCancel(parent)

	state := tmpl.NewState(
		moelua.WithJIT(),
		moelua.WithMemoryLimit(memLimit),
		moelua.WithNoEnv(),
		moelua.WithOutput(io.Discard),
		moelua.WithErrorOutput(io.Discard),
	)

	// Install archive-only Lua require() searcher using precompiled chunks (zero disk access).
	state.AddSearcher("bazaar_archive", func(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		spec, err := luatask.ArgString(s, args, 0)
		if err != nil {
			return nil, err
		}
		if IsBuiltinHostModule(spec) {
			msg, _ := s.TryString(fmt.Sprintf("\n\thost module %q is not permitted for this plugin", spec))
			return []moelua.Value{msg}, nil
		}
		target, err := ResolveArchiveLuaModule(arc.Files, spec)
		if err != nil {
			msg, _ := s.TryString("\n\t" + err.Error())
			return []moelua.Value{msg}, nil
		}
		ch, ok := mod.Chunks[target]
		if !ok {
			msg, _ := s.TryString(fmt.Sprintf("\n\tno compiled chunk for %q", target))
			return []moelua.Value{msg}, nil
		}
		fn, err := s.Load(ch)
		if err != nil {
			return nil, err
		}
		fnPin := s.Pin(fn)
		defer fnPin.Release()
		pathVal, err := s.TryString(target)
		if err != nil {
			return nil, err
		}
		return []moelua.Value{fn, pathVal}, nil
	})

	inst := &Instance{
		ID:         arc.Manifest.ID,
		InstanceID: instID,
		Manifest:   arc.Manifest,
		mod:        mod,
		ctx:        instCtx,
		cancel:     cancel,
		redactor:   host.NewRedactor(),
		onError:    cfg.OnError,
	}

	loop, err := luatask.New(state, luatask.Options{
		Context: instCtx,
		OnError: func(e error) {
			if inst.onError != nil {
				inst.onError(e)
			}
		},
		OnIdle: cfg.OnIdle,
		OnWake: cfg.OnWake,
		OnClose: func(*moelua.State) {
			if inst.exportsPin != nil {
				inst.exportsPin.Release()
				inst.exportsPin = nil
			}
		},
	})
	if err != nil {
		state.Close()
		cancel()
		return nil, fmt.Errorf("plugin: init luatask: %w", err)
	}
	inst.loop = loop

	cleanupInit := func() {
		if inst.exportsPin != nil {
			inst.exportsPin.Release()
			inst.exportsPin = nil
		}
		if inst.timerMgr != nil {
			inst.timerMgr.CloseAll()
		}
		if inst.wsMgr != nil {
			inst.wsMgr.CloseAll()
		}
		if inst.procMgr != nil {
			inst.procMgr.CloseAll()
		}
		if inst.netGuard != nil {
			inst.netGuard.CloseIdleConnections()
		}
		loop.Terminate()
		cancel()
	}

	policy := buildHostPolicy(arc.Manifest, instID, approved, overrides, cfg.WorkspaceDir)
	netGuard := host.NewNetworkGuard(policy)
	inst.netGuard = netGuard

	preloadMap := func(modName string, ns map[string]any) error {
		return luatask.WrapError(state.Preload(modName, func(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
			val, err := luatask.FromGo(s, ns)
			if err != nil {
				return nil, fmt.Errorf("plugin: build %s: %w", modName, luatask.WrapError(err))
			}
			return []moelua.Value{val}, nil
		}))
	}

	if err := loop.RegisterTaskModule(); err != nil {
		cleanupInit()
		return nil, err
	}
	inst.timerMgr = host.NewTimerManager(loop, instCtx, cfg.TimerWheel)
	if err := inst.timerMgr.RegisterModule(); err != nil {
		cleanupInit()
		return nil, err
	}
	if err := preloadMap("bazaar.log", host.NewLogNamespace(state, arc.Manifest.ID, instID, inst.redactor, cfg.LogSink)); err != nil {
		cleanupInit()
		return nil, err
	}
	if err := preloadMap("bazaar.secrets", host.NewSecretsNamespace(cfg.Secrets, inst.redactor)); err != nil {
		cleanupInit()
		return nil, err
	}

	if netGuard.Enabled() {
		if err := host.RegisterHTTPModule(loop, instCtx, netGuard); err != nil {
			cleanupInit()
			return nil, err
		}
		inst.wsMgr = host.NewWebSocketManager(loop, instCtx, netGuard)
		inst.wsMgr.SetTimerWheel(inst.timerMgr.Wheel())
		if err := inst.wsMgr.RegisterModule(); err != nil {
			cleanupInit()
			return nil, err
		}
	}

	if policy.AllowAttachments && cfg.AttachmentStore != nil {
		attBridge := host.NewAttachmentBridge(loop, instCtx, netGuard, cfg.AttachmentStore, 0)
		if err := attBridge.RegisterModule(); err != nil {
			cleanupInit()
			return nil, err
		}
	}

	if arc.Manifest.Kind == KindHarness {
		if len(policy.AllowedExec) > 0 {
			inst.procMgr = host.NewProcessManager(loop, instCtx, policy)
			inst.procMgr.SetTimerWheel(inst.timerMgr.Wheel())
			if err := inst.procMgr.RegisterModule(); err != nil {
				cleanupInit()
				return nil, err
			}
		}
		if policy.WorkspaceDir != "" || len(policy.AllowedFSRead) > 0 {
			pathGuard, err := host.NewPathGuard(policy.WorkspaceDir, policy.AllowedFSRead)
			if err != nil {
				cleanupInit()
				return nil, err
			}
			fsBridge := host.NewFSBridge(loop, instCtx, pathGuard)
			if err := fsBridge.RegisterFSModule(); err != nil {
				cleanupInit()
				return nil, err
			}
		}
	}

	kvStore := cfg.KVStore
	if kvStore == nil {
		kvStore = host.NewMemoryKVStore()
	}
	if err := host.RegisterKVModule(loop, instCtx, kvStore, arc.Manifest.ID, instID); err != nil {
		cleanupInit()
		return nil, err
	}

	if len(policy.Collections) > 0 {
		colStore := cfg.CollectionStore
		if colStore == nil {
			colStore = host.NewMemoryCollectionStore()
		}
		if err := host.RegisterCollectionsModule(loop, instCtx, colStore, arc.Manifest.ID, instID, policy.Collections); err != nil {
			cleanupInit()
			return nil, err
		}
	}

	if len(policy.AllowedHostAPI) > 0 {
		if err := host.RegisterHostAPIModule(loop, instCtx, policy.AllowedHostAPI, cfg.HostAPIHandler); err != nil {
			cleanupInit()
			return nil, err
		}
	}

	// Evaluate top-level plugin entrypoint under a strict startup timeout context.
	loadCtx, loadCancel := context.WithTimeout(instCtx, DefaultLoadTimeout)
	state.SetContext(loadCtx)
	entryChunk := mod.Chunks[mod.Main]
	entryFn, loadErr := state.Load(entryChunk)
	var exportsVal moelua.Value
	if loadErr == nil {
		exportsVal, loadErr = state.Call1(entryFn)
	}
	loadCancel()
	if loadErr != nil {
		cleanupInit()
		return nil, fmt.Errorf("plugin: load module %q: %w", arc.Manifest.ID, luatask.WrapError(loadErr))
	}

	if _, err := VerifyRuntimeExports(state, arc.Manifest, exportsVal); err != nil {
		cleanupInit()
		return nil, err
	}
	inst.exportsVal = exportsVal
	inst.exportsPin = state.Pin(exportsVal)

	if err := loop.Start(); err != nil {
		cleanupInit()
		return nil, fmt.Errorf("plugin: start event loop: %w", err)
	}

	return inst, nil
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
		// Give cooperative/async cancellation a brief grace window to close the coroutine cleanly
		// without disrupting sibling background tasks (e.g. connect() loops). If the loop goroutine
		// remains wedged (e.g. CPU-bound infinite Lua loop), terminate the instance so execution stops.
		grace := time.NewTimer(150 * time.Millisecond)
		defer grace.Stop()
		select {
		case <-resCh:
		case <-i.ctx.Done():
		case <-grace.C:
			_ = i.Stop()
		}
		return nil, ctx.Err()
	case <-i.ctx.Done():
		return nil, ErrInstanceClosed
	}
}

// CallWithCallback invokes an exported Lua function passing a Go event callback as the final
// Lua function argument (used for connect(ctx, config, emit), openSession(..., emit), watch(..., emit)).
func (i *Instance) CallWithCallback(ctx context.Context, exportName string, onEvent func(event any), goArgs ...any) (any, error) {
	if i.closed.Load() {
		return nil, ErrInstanceClosed
	}
	emitFn := moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		if onEvent != nil {
			val, err := luatask.ToGo(s, luatask.Arg(args, 0))
			if err != nil {
				return moelua.Nil(), err
			}
			onEvent(val)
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
// and terminates the event loop (which closes the Lua State).
func (i *Instance) Stop() error {
	i.closeOnce.Do(func() {
		i.closed.Store(true)
		i.cancel()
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
		i.loop.Terminate()
	})
	i.stopErrMu.Lock()
	defer i.stopErrMu.Unlock()
	return i.stopErr
}

// Interrupt halts runaway Lua execution and wakes the event loop with cause.
func (i *Instance) Interrupt(cause any) {
	i.loop.Interrupt(cause)
}

// LoopError waits for a stopped/failed loop's terminal error via Stop.
func (i *Instance) LoopError() error {
	return i.loop.Stop()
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
