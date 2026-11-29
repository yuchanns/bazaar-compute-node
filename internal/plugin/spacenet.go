package plugin

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet"
	spnrt "github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin/luatask"
)

const (
	// SpaceNetServiceName is the statically registered SpaceNet service name for
	// sandboxed BCN Lua plugin actors.
	SpaceNetServiceName = "bcn_plugin"

	pluginHostExtKey = "bcn.plugin.spacenet_host"
)

var (
	baseTemplateOnce sync.Once
	baseTemplate     *moelua.Template
	baseTemplateErr  error

	defaultNodeOnce sync.Once
	defaultNode     *spacenet.Node
	defaultNodeErr  error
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

// SpaceNetContrib returns a SpaceNet contrib that statically registers the
// sandboxed "bcn_plugin" ServiceHandler alongside SpaceNet's built-in services.
// Plugin VMs bypass snlua completely so skynet.core is never exposed to plugins
// while still sharing the Node's bounded worker pool, mailboxes, monitor, and
// memory accounting.
func SpaceNetContrib() *spacenet.Contrib {
	h := &spaceNetPluginHost{}
	return contrib.New(
		SpaceNetServiceName,
		contrib.WithService(SpaceNetServiceName, h.newService),
		contrib.WithInit(func(rt *spnrt.Node) (io.Closer, error) {
			if _, err := getPluginTemplate(); err != nil {
				return nil, fmt.Errorf("plugin: init moelua template: %w", err)
			}
			rt.SetExt(pluginHostExtKey, h)
			return nil, nil
		}),
	)
}

// NewSpaceNetNode constructs a SpaceNet runtime pre-configured with SpaceNetContrib
// for hosting sandboxed BCN plugin actors (plus any caller-provided options/contribs).
// When threads <= 0, SpaceNet chooses max(GOMAXPROCS, 4).
func NewSpaceNetNode(threads int, extra ...spacenet.Option) (*spacenet.Node, error) {
	opts := []spacenet.Option{
		spacenet.WithDisableOSFS(),
		spacenet.WithLogOutput(io.Discard),
		spacenet.WithContrib(SpaceNetContrib()),
	}
	if threads > 0 {
		opts = append(opts, spacenet.WithThreads(threads))
	}
	opts = append(opts, extra...)
	return spacenet.New(opts...)
}

func getDefaultSpaceNetNode() (*spacenet.Node, error) {
	defaultNodeOnce.Do(func() {
		defaultNode, defaultNodeErr = NewSpaceNetNode(0)
	})
	return defaultNode, defaultNodeErr
}

func lookupPluginHost(node *spacenet.Node) (*spaceNetPluginHost, error) {
	if node == nil {
		return nil, errors.New("plugin: nil spacenet.Node")
	}
	h, ok := node.Runtime().Ext[*spaceNetPluginHost](pluginHostExtKey)
	if !ok || h == nil {
		return nil, errors.New("plugin: spacenet.Node was not initialized with plugin.SpaceNetContrib()")
	}
	return h, nil
}

type pluginLaunchSpec struct {
	arc           *Archive
	mod           *CompiledModule
	checker       host.AccessChecker
	execOverrides map[string]string
	cfg           InstanceConfig
	hostModules   map[string]HostModule
	pluginInfo    PluginInfo
	memLimit      int64
	instID        string
	instCtx       context.Context
	cancel        context.CancelFunc

	// Populated synchronously by pluginActorService.Init on success.
	inst *Instance
}

type spaceNetPluginHost struct {
	seq     atomic.Uint64
	pending sync.Map // launchToken string -> *pluginLaunchSpec
}

func (h *spaceNetPluginHost) newService() spnrt.ServiceHandler {
	return &pluginActorService{host: h}
}

func (h *spaceNetPluginHost) nextToken() string {
	return strconv.FormatUint(h.seq.Add(1), 10)
}

// pluginActorService is a native SpaceNet ServiceHandler that hosts one
// sandboxed moelua plugin State and its cooperative luatask coroutine loop
// directly on SpaceNet's Actor scheduler (without snlua or skynet.core).
type pluginActorService struct {
	host *spaceNetPluginHost

	state         *moelua.State
	inst          *Instance
	cancelFn      atomic.Pointer[context.CancelFunc]
	stopInstWatch func() bool
	closeOnce     sync.Once
}

func (s *pluginActorService) Init(actor *spnrt.Actor, launchToken string) error {
	rawSpec, ok := s.host.pending.LoadAndDelete(launchToken)
	if !ok {
		return fmt.Errorf("plugin: missing launch spec %q", launchToken)
	}
	spec := rawSpec.(*pluginLaunchSpec)
	if spec.cancel != nil {
		cancel := spec.cancel
		s.cancelFn.Store(&cancel)
	}

	tmpl, err := getPluginTemplate()
	if err != nil {
		spec.cancel()
		return fmt.Errorf("plugin: init moelua template: %w", err)
	}

	state := tmpl.NewState(
		moelua.WithJIT(),
		moelua.WithMemoryLimit(spec.memLimit),
		moelua.WithNoEnv(),
		moelua.WithOutput(io.Discard),
		moelua.WithErrorOutput(io.Discard),
	)
	s.state = state

	// Install archive-only Lua require() searcher using precompiled chunks (zero disk access).
	state.AddSearcher("bazaar_archive", func(st *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
		modSpec, err := luatask.ArgString(st, args, 0)
		if err != nil {
			return nil, err
		}
		if IsBuiltinHostModule(modSpec) {
			msg, _ := st.TryString(fmt.Sprintf("\n\thost module %q is not permitted for this plugin", modSpec))
			return []moelua.Value{msg}, nil
		}
		if _, knownCustom := spec.cfg.HostModules[modSpec]; knownCustom {
			msg, _ := st.TryString(fmt.Sprintf("\n\thost module %q is not permitted for this plugin", modSpec))
			return []moelua.Value{msg}, nil
		}
		target, err := ResolveArchiveLuaModule(spec.arc.Files, modSpec)
		if err != nil {
			msg, _ := st.TryString("\n\t" + err.Error())
			return []moelua.Value{msg}, nil
		}
		ch, ok := spec.mod.Chunks[target]
		if !ok {
			msg, _ := st.TryString(fmt.Sprintf("\n\tno compiled chunk for %q", target))
			return []moelua.Value{msg}, nil
		}
		fn, err := st.Load(ch)
		if err != nil {
			return nil, err
		}
		fnPin := st.Pin(fn)
		defer fnPin.Release()
		pathVal, err := st.TryString(target)
		if err != nil {
			return nil, err
		}
		return []moelua.Value{fn, pathVal}, nil
	})

	inst := &Instance{
		ID:          spec.arc.Manifest.ID,
		InstanceID:  spec.instID,
		Manifest:    spec.arc.Manifest,
		actorHandle: actor.Handle(),
		mod:         spec.mod,
		ctx:         spec.instCtx,
		cancel:      spec.cancel,
		redactor:    host.NewRedactor(),
		onError:     spec.cfg.OnError,
	}
	s.inst = inst

	loop, err := luatask.New(actor, state, luatask.Options{
		Context: spec.instCtx,
		OnError: func(e error) {
			if inst.onError != nil {
				inst.onError(e)
			}
		},
		OnIdle: spec.cfg.OnIdle,
		OnWake: spec.cfg.OnWake,
		OnClose: func(*moelua.State) {
			if inst.exportsPin != nil {
				inst.exportsPin.Release()
				inst.exportsPin = nil
			}
		},
	})
	if err != nil {
		return fmt.Errorf("plugin: init luatask: %w", err)
	}
	inst.loop = loop

	checker := spec.checker
	if checker == nil {
		checker = host.AllowAllAccessChecker
	}
	allowModule := func(modName string) bool {
		return checker(host.AccessRequest{
			PluginID:   spec.arc.Manifest.ID,
			PluginKind: string(spec.arc.Manifest.Kind),
			InstanceID: spec.instID,
			Action:     host.AccessModule,
			Target:     modName,
			Workspace:  spec.cfg.WorkspaceDir,
		}) == nil
	}

	var cols map[string]map[string]string
	if len(spec.arc.Manifest.Collections) > 0 {
		cols = make(map[string]map[string]string, len(spec.arc.Manifest.Collections))
		for colName, cs := range spec.arc.Manifest.Collections {
			idx := make(map[string]string, len(cs.Indexes))
			for k, v := range cs.Indexes {
				idx[k] = v
			}
			cols[colName] = idx
		}
	}
	policy := host.Policy{
		PluginID:      spec.arc.Manifest.ID,
		InstanceID:    spec.instID,
		Kind:          string(spec.arc.Manifest.Kind),
		Checker:       checker,
		ExecOverrides: spec.execOverrides,
		WorkspaceDir:  spec.cfg.WorkspaceDir,
		Collections:   cols,
	}
	netGuard := host.NewNetworkGuard(policy)
	inst.netGuard = netGuard

	preloadMap := func(modName string, ns map[string]any) error {
		return luatask.WrapError(state.Preload(modName, func(st *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
			val, err := luatask.FromGo(st, ns)
			if err != nil {
				return nil, fmt.Errorf("plugin: build %s: %w", modName, luatask.WrapError(err))
			}
			return []moelua.Value{val}, nil
		}))
	}

	for _, v := range spec.cfg.Secrets {
		inst.redactor.Add(v)
	}

	if err := loop.RegisterTaskModule(); err != nil {
		return err
	}
	inst.timerMgr = host.NewTimerManager(loop, spec.instCtx, spec.cfg.TimerWheel)
	if allowModule("bazaar.timers") {
		if err := inst.timerMgr.RegisterModule(); err != nil {
			return err
		}
	}
	if allowModule("bazaar.log") {
		if err := preloadMap("bazaar.log", host.NewLogNamespace(state, spec.arc.Manifest.ID, spec.instID, inst.redactor, spec.cfg.LogSink)); err != nil {
			return err
		}
	}
	if allowModule("bazaar.audit") {
		if err := host.RegisterAuditModule(loop, spec.instCtx, spec.arc.Manifest.ID, spec.instID, inst.redactor, spec.cfg.AuditSink, spec.cfg.AuditHold); err != nil {
			return err
		}
	}
	if allowModule("bazaar.secrets") {
		if err := preloadMap("bazaar.secrets", host.NewSecretsNamespace(spec.cfg.Secrets, inst.redactor)); err != nil {
			return err
		}
	}

	if allowModule("bazaar.http") {
		if err := host.RegisterHTTPModule(loop, spec.instCtx, netGuard); err != nil {
			return err
		}
	}
	if allowModule("bazaar.ws") {
		inst.wsMgr = host.NewWebSocketManager(loop, spec.instCtx, netGuard)
		inst.wsMgr.SetTimerWheel(inst.timerMgr.Wheel())
		if err := inst.wsMgr.RegisterModule(); err != nil {
			return err
		}
	}

	if allowModule("bazaar.attachments") && spec.cfg.AttachmentStore != nil {
		attBridge := host.NewAttachmentBridge(loop, spec.instCtx, netGuard, spec.cfg.AttachmentStore, 0)
		if err := attBridge.RegisterModule(); err != nil {
			return err
		}
	}

	if allowModule("bazaar.process") {
		inst.procMgr = host.NewProcessManager(loop, spec.instCtx, policy)
		inst.procMgr.SetTimerWheel(inst.timerMgr.Wheel())
		if err := inst.procMgr.RegisterModule(); err != nil {
			return err
		}
	}
	if allowModule("bazaar.fs") {
		pathGuard, err := host.NewPathGuardWithChecker(policy.WorkspaceDir, policy.PluginID, policy.Kind, policy.InstanceID, checker)
		if err != nil {
			return err
		}
		fsBridge := host.NewFSBridge(loop, spec.instCtx, pathGuard)
		if err := fsBridge.RegisterFSModule(); err != nil {
			return err
		}
	}

	if allowModule("bazaar.kv") {
		kvStore := spec.cfg.KVStore
		if kvStore == nil {
			kvStore = host.NewMemoryKVStore()
		}
		if err := host.RegisterKVModule(loop, spec.instCtx, kvStore, spec.arc.Manifest.ID, spec.instID); err != nil {
			return err
		}
	}

	if len(policy.Collections) > 0 && allowModule("bazaar.collections") {
		colStore := spec.cfg.CollectionStore
		if colStore == nil {
			colStore = host.NewMemoryCollectionStore()
		}
		if err := host.RegisterCollectionsModule(loop, spec.instCtx, colStore, spec.arc.Manifest.ID, spec.instID, policy.Collections); err != nil {
			return err
		}
	}

	if allowModule("bazaar.api") && spec.cfg.HostAPIHandler != nil {
		if err := host.RegisterHostAPIModuleWithChecker(loop, spec.instCtx, policy.PluginID, policy.Kind, policy.InstanceID, checker, spec.cfg.HostAPIHandler); err != nil {
			return err
		}
	}
	if allowModule("bazaar.review") && spec.cfg.ReviewStatusLookup != nil {
		if err := host.RegisterReviewModule(loop, spec.instCtx, spec.cfg.ReviewStatusLookup); err != nil {
			return err
		}
	}

	if len(spec.hostModules) > 0 {
		modNames := make([]string, 0, len(spec.hostModules))
		for name := range spec.hostModules {
			modNames = append(modNames, name)
		}
		slices.Sort(modNames)
		for _, name := range modNames {
			if err := registerHostModule(loop, state, spec.pluginInfo, name, spec.hostModules[name]); err != nil {
				return err
			}
		}
	}

	// Evaluate top-level plugin entrypoint under a strict startup timeout context.
	loadCtx, loadCancel := context.WithTimeout(spec.instCtx, DefaultLoadTimeout)
	state.SetContext(loadCtx)
	entryChunk := spec.mod.Chunks[spec.mod.Main]
	entryFn, loadErr := state.Load(entryChunk)
	var exportsVal moelua.Value
	if loadErr == nil {
		exportsVal, loadErr = state.Call1(entryFn)
	}
	loadCancel()
	if loadErr != nil {
		return fmt.Errorf("plugin: load module %q: %w", spec.arc.Manifest.ID, luatask.WrapError(loadErr))
	}

	if _, err := VerifyRuntimeExports(state, spec.arc.Manifest, exportsVal); err != nil {
		return err
	}
	inst.exportsVal = exportsVal
	inst.exportsPin = state.Pin(exportsVal)

	if err := loop.Start(); err != nil {
		return fmt.Errorf("plugin: start event loop: %w", err)
	}
	if err := spec.instCtx.Err(); err != nil {
		return err
	}

	// Automatically retire the SpaceNet actor if the caller cancels the parent
	// context without invoking Instance.Stop directly.
	handle := actor.Handle()
	node := actor.Node()
	s.stopInstWatch = context.AfterFunc(spec.instCtx, func() {
		actor.InterruptFlag().Store(true)
		node.Kill(nil, handle)
	})

	actor.SetMemoryUsage(state.MemoryUsage())
	spec.inst = inst
	return nil
}

func (s *pluginActorService) Dispatch(actor *spnrt.Actor, msg *spnrt.Message) error {
	if s.inst == nil || s.inst.loop == nil || s.state == nil {
		return nil
	}
	err := s.inst.loop.DispatchActorMessage(s.state, msg)
	actor.SetMemoryUsage(s.state.MemoryUsage())
	return err
}

func (s *pluginActorService) Signal(actor *spnrt.Actor, sig int) {
	if sig == 0 {
		actor.InterruptFlag().Store(true)
	}
	if fn := s.cancelFn.Load(); fn != nil && *fn != nil {
		(*fn)()
	}
}

func (s *pluginActorService) Close(actor *spnrt.Actor) {
	s.closeOnce.Do(func() {
		if s.stopInstWatch != nil {
			s.stopInstWatch()
			s.stopInstWatch = nil
		}
		closedByLoop := false
		if s.inst != nil {
			s.inst.closed.Store(true)
			if s.inst.cancel != nil {
				s.inst.cancel()
			}
			s.inst.closeResources()
			if s.inst.loop != nil {
				s.inst.loop.CloseOnActor(s.state)
				closedByLoop = true
			}
		}
		if !closedByLoop && s.state != nil {
			s.state.Close()
		}
		s.state = nil
		actor.SetMemoryUsage(0)
	})
}
