package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"
	"uuid"

	"github.com/yuchanns/spacenet"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bcc"
	"github.com/yuchanns/bazaar-compute-node/internal/node/bootstrap"
	"github.com/yuchanns/bazaar-compute-node/internal/node/bridge"
	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/node/harness"
	"github.com/yuchanns/bazaar-compute-node/internal/node/ipc"
	"github.com/yuchanns/bazaar-compute-node/internal/node/reminder"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

// New constructs a Node Orchestrator with all core stores, watchers, IPC server, and dispatchers.
func New(opts Options) (*Orchestrator, error) {
	if strings.TrimSpace(opts.HomeDir) == "" {
		return nil, errors.New("orchestrator: HomeDir is required")
	}
	if opts.DBSource == nil {
		return nil, errors.New("orchestrator: DBSource is required")
	}
	if opts.ConfigSource == nil {
		opts.ConfigSource = &bootstrap.FileConfigSource{
			Store: config.NewFileStore(opts.HomeDir),
			Wheel: opts.Wheel,
		}
	}
	if opts.PluginSource == nil {
		opts.PluginSource, _ = plugin.NewMemorySource()
	}
	if err := os.MkdirAll(opts.HomeDir, 0o700); err != nil {
		return nil, fmt.Errorf("orchestrator: mkdir home: %w", err)
	}

	wheel := opts.Wheel
	ownWheel := false
	if wheel == nil {
		wheel = timerwheel.StartNew()
		ownWheel = true
	}

	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	events := bridge.NewEventBus(opts.DBSource)
	events.SetLogger(logger)

	o := &Orchestrator{
		opts:          opts,
		logger:        logger,
		wheel:         wheel,
		ownWheel:      ownWheel,
		dbSrc:         opts.DBSource,
		convStore:     conversation.NewStore(opts.DBSource),
		events:        events,
		activity:      NewActivityTracker(),
		webhookDisp:   host.NewWebhookDispatcher(),
		kvStore:       storage.NewPluginKVStore(opts.DBSource),
		agents:        make(map[string]*agentRuntime),
		bridges:       make(map[string]*bridgeSlot),
		sendAccepting: true,
		approvals:     make(map[string]*pendingApproval),
	}
	o.kernel = newKernelState(o)

	snNode := opts.SpaceNet
	ownSpaceNet := false
	if snNode == nil {
		kernelContrib, err := KernelSpaceNetContrib()
		if err != nil {
			if ownWheel {
				wheel.Close()
			}
			return nil, err
		}
		snOpts := make([]spacenet.Option, 0, 1+len(opts.SpaceNetOptions))
		snOpts = append(snOpts, spacenet.WithContrib(kernelContrib))
		snOpts = append(snOpts, opts.SpaceNetOptions...)
		snNode, err = plugin.NewSpaceNetNode(0, snOpts...)
		if err != nil {
			if ownWheel {
				wheel.Close()
			}
			return nil, fmt.Errorf("orchestrator: init spacenet node: %w", err)
		}
		ownSpaceNet = true
	}
	o.spaceNet = snNode
	o.ownSpaceNet = ownSpaceNet

	cleanupOwned := func() {
		if o.ipcServer != nil {
			_ = o.ipcServer.Close()
		}
		if ownSpaceNet && snNode != nil {
			_ = snNode.Close()
		}
		if ownWheel && wheel != nil {
			wheel.Close()
		}
	}

	attStore, err := host.NewDiskAttachmentStore(filepath.Join(opts.HomeDir, "attachments"))
	if err != nil {
		cleanupOwned()
		return nil, fmt.Errorf("orchestrator: attachment store: %w", err)
	}
	o.attStore = attStore

	ipcSrv, err := ipc.NewServer(opts.HomeDir)
	if err != nil {
		cleanupOwned()
		return nil, fmt.Errorf("orchestrator: ipc server: %w", err)
	}
	o.ipcServer = ipcSrv

	if err := o.startKernel(); err != nil {
		cleanupOwned()
		return nil, err
	}
	if opts.NowFunc != nil {
		o.activity.nowFunc = opts.NowFunc
		o.convStore.SetClock(func() int64 { return opts.NowFunc().UnixMilli() })
	}

	o.remStore = reminder.NewStore(opts.DBSource, o.convStore)
	if opts.NowFunc != nil {
		o.remStore.SetClock(func() int64 { return opts.NowFunc().UnixMilli() })
	}
	o.remScheduler = reminder.NewScheduler(o.remStore, o.wheel, o.handleReminderWake)
	if opts.RouteEnumerator != nil {
		o.remScheduler.SetRouteEnumerator(opts.RouteEnumerator)
	}

	quotaInterval := opts.QuotaPollInterval
	if quotaInterval == 0 {
		quotaInterval = defaultQuotaPollInterval
	}
	o.quotaWatcher = NewQuotaWatcher(o, o.wheel, quotaInterval)

	verInterval := opts.VersionCheckInterval
	if verInterval == 0 {
		verInterval = defaultVersionCheckInterval
	}
	o.versionWatcher = NewVersionWatcher(o.wheel, o.hostVersion(), verInterval, opts.VersionCheckFn)

	o.bccDispatcher = bcc.NewDispatcher(o.convStore, &orchestratorTransport{orch: o}, bcc.DispatcherOptions{
		AgentName: o.agentName,
		OnSend: func(agentID string, outcome *conversation.SendOutcome) {
			if outcome == nil || outcome.Status == "freshness_hold" {
				return
			}
			_, _ = o.events.Publish(context.Background(), "message.sent", agentID, "", "", map[string]any{
				"target":    outcome.Target,
				"status":    outcome.Status,
				"messageId": outcome.MessageID,
			})
		},
	})
	o.bccDispatcher.Register(o.ipcServer)
	// Override message.send so outbound transport is strictly scoped to claims.AgentID
	// (preventing cross-agent channel collisions when multiple agents share default channel IDs like "telegram-1").
	o.ipcServer.Register(bcc.MethodMessageSend, o.handleIPCMessageSend)
	reminder.RegisterIPC(o.ipcServer, o.remStore)
	o.registerNodeIPC()

	o.adminToken = o.ipcServer.IssueToken(ipc.SessionClaims{IsAdmin: true})
	return o, nil
}

func (o *Orchestrator) hostVersion() string {
	if v := strings.TrimSpace(o.opts.HostVersion); v != "" {
		return v
	}
	return "0.4.0-dev"
}

// IPCEndpoint returns the local IPC socket/pipe endpoint.
func (o *Orchestrator) IPCEndpoint() string {
	if o == nil || o.ipcServer == nil {
		return ""
	}
	return o.ipcServer.Endpoint()
}

// AdminToken returns the local admin IPC capability token.
func (o *Orchestrator) AdminToken() string {
	if o == nil {
		return ""
	}
	return o.adminToken
}

// WebhookHandler returns the HTTP handler for /webhooks/<routeKey>.
func (o *Orchestrator) WebhookHandler() http.Handler {
	return o.webhookDisp
}

// ConversationStore exposes the orchestrator's conversation.Store.
func (o *Orchestrator) ConversationStore() *conversation.Store { return o.convStore }

// ReminderStore exposes the orchestrator's reminder.Store.
func (o *Orchestrator) ReminderStore() *reminder.Store { return o.remStore }

// EventBus exposes the orchestrator's audit EventBus.
func (o *Orchestrator) EventBus() *bridge.EventBus { return o.events }

// SpaceNet exposes the orchestrator's shared SpaceNet actor runtime.
func (o *Orchestrator) SpaceNet() *spacenet.Node { return o.spaceNet }

// Start runs schema migration, starts IPC/webhooks/config watcher/schedulers,
// reconciles initial agents & bridges, and recovers unread messages.
func (o *Orchestrator) Start(ctx context.Context) error {
	if err := o.wheel.Start(); err != nil {
		return fmt.Errorf("orchestrator: start timerwheel: %w", err)
	}
	dbCtx := storage.WithDBScope(ctx, storage.DBScopeNode)
	db, err := o.dbSrc.DB(dbCtx)
	if err != nil {
		if !errors.Is(err, storage.ErrRouteRequired) {
			return fmt.Errorf("orchestrator: open db: %w", err)
		}
	} else {
		if err := db.Migrate(dbCtx); err != nil {
			return fmt.Errorf("orchestrator: migrate db: %w", err)
		}
	}

	shimDir, err := o.ensureBCCShim()
	if err != nil {
		return fmt.Errorf("orchestrator: prepare bcc shim: %w", err)
	}
	o.bccShimDir = shimDir

	runCtx, cancel := context.WithCancel(ctx)
	o.mu.Lock()
	o.ctx = runCtx
	o.cancel = cancel
	o.startedAtMs = o.now().UnixMilli()
	o.mu.Unlock()

	o.ipcServer.Start(runCtx)
	if err := ipc.WriteAdminEndpoint(o.opts.HomeDir, o.ipcServer.Endpoint(), o.adminToken); err != nil {
		o.Stop(context.Background())
		return fmt.Errorf("orchestrator: write admin ipc endpoint: %w", err)
	}

	if addr := strings.TrimSpace(o.opts.WebhookAddr); addr != "" {
		srv := &http.Server{
			Addr:              addr,
			Handler:           o.webhookDisp,
			ReadHeaderTimeout: 10 * time.Second,
		}
		o.webhookSrv = srv
		go func() {
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				o.logger.Error("webhook server exited with error",
					slog.String("source", "orchestrator"),
					slog.String("addr", addr),
					slog.String("error", err.Error()),
				)
			}
		}()
	}

	initialCfg, err := o.opts.ConfigSource.Load(runCtx)
	if err != nil {
		o.Stop(context.Background())
		return fmt.Errorf("orchestrator: load config: %w", err)
	}
	if err := o.ApplyConfig(runCtx, initialCfg); err != nil {
		o.Stop(context.Background())
		return fmt.Errorf("orchestrator: apply initial config: %w", err)
	}

	_ = o.opts.ConfigSource.Watch(runCtx, func(updated config.Config) {
		if err := o.ApplyConfig(runCtx, updated); err != nil {
			o.logger.Error("live config reload failed",
				slog.String("source", "orchestrator"),
				slog.String("error", err.Error()),
			)
		}
	})

	if err := o.remScheduler.Start(runCtx); err != nil {
		o.Stop(context.Background())
		return fmt.Errorf("orchestrator: start reminder scheduler: %w", err)
	}
	o.quotaWatcher.Start(runCtx)
	o.versionWatcher.Start(runCtx)

	o.mu.Lock()
	o.ready = true
	o.mu.Unlock()

	o.recoverAllUnread(runCtx)

	_, _ = o.events.Publish(runCtx, "node.started", "", "", "", map[string]any{
		"version": o.hostVersion(),
		"runId":   o.events.RunID(),
	})
	return nil
}

// Stop gracefully drains in-flight commands, stops watchers/bridges/agents, and releases all resources.
func (o *Orchestrator) Stop(ctx context.Context) error {
	o.mu.Lock()
	o.ready = false
	cancel := o.cancel
	o.cancel = nil
	o.mu.Unlock()

	// Stop admitting new sends/commands FIRST while keeping o.agents routing available
	// so already-admitted in-flight message sends can resolve their channel adapters and drain.
	o.sendMu.Lock()
	o.sendAccepting = false
	o.sendMu.Unlock()
	if o.bccDispatcher != nil {
		o.bccDispatcher.StopAccepting()
	}

	if o.versionWatcher != nil {
		o.versionWatcher.Stop()
	}
	if o.quotaWatcher != nil {
		o.quotaWatcher.Stop()
	}
	if o.remScheduler != nil {
		o.remScheduler.Stop()
	}

	drainCtx, drainCancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	_ = o.drainMessageSends(drainCtx)
	_ = o.bccDispatcher.Drain(drainCtx)
	drainCancel()

	// Remove agent and bridge routing ONLY after in-flight sends have finished draining.
	o.mu.Lock()
	agents := make([]*agentRuntime, 0, len(o.agents))
	for id, ar := range o.agents {
		agents = append(agents, ar)
		delete(o.agents, id)
	}
	bridges := make([]*bridgeSlot, 0, len(o.bridges))
	for id, bs := range o.bridges {
		bridges = append(bridges, bs)
		delete(o.bridges, id)
	}
	o.mu.Unlock()

	if cancel != nil {
		cancel()
	}

	stopCtx, stopCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer stopCancel()

	for _, bs := range bridges {
		if bs != nil && bs.adapter != nil {
			_ = bs.adapter.Stop(stopCtx)
		}
	}
	for _, ar := range agents {
		o.stopAgentRuntime(stopCtx, ar)
	}

	if o.webhookSrv != nil {
		_ = o.webhookSrv.Shutdown(stopCtx)
		o.webhookSrv = nil
	}

	ipc.RemoveAdminEndpoint(o.opts.HomeDir)
	var firstErr error
	if o.ipcServer != nil {
		if err := o.ipcServer.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if o.opts.ConfigSource != nil {
		_ = o.opts.ConfigSource.Close()
	}
	if o.ownSpaceNet && o.spaceNet != nil {
		_ = o.spaceNet.Close()
	}
	if o.ownWheel && o.wheel != nil {
		o.wheel.Close()
	}
	_, _ = o.events.Publish(context.Background(), "node.stopped", "", "", "", map[string]any{
		"runId": o.events.RunID(),
	})
	return firstErr
}

// ApplyConfig diffs nextCfg against currently running agents and bridges and reconciles live
// without restarting unchanged plugin instances. Removed/reconfigured channels and harnesses
// drain active turns before teardown.
func (o *Orchestrator) ApplyConfig(ctx context.Context, nextCfg config.Config) error {
	migrated, err := config.Migrate(nextCfg)
	if err != nil {
		return err
	}
	if err := migrated.Validate(); err != nil {
		return err
	}

	o.reloadMu.Lock()
	defer o.reloadMu.Unlock()

	o.mu.RLock()
	runCtx := o.ctx
	o.mu.RUnlock()
	if runCtx == nil {
		runCtx = ctx
	}

	// 1. Reconcile agents.
	desiredAgents := make(map[string]config.AgentConfig, len(migrated.Agents))
	for _, ac := range migrated.Agents {
		desiredAgents[ac.ID] = ac
	}

	var toRemoveAgents []*agentRuntime
	o.mu.Lock()
	o.cfg = migrated
	for id, ar := range o.agents {
		if _, keep := desiredAgents[id]; !keep {
			toRemoveAgents = append(toRemoveAgents, ar)
			delete(o.agents, id)
		}
	}
	o.mu.Unlock()

	for _, ar := range toRemoveAgents {
		o.stopAgentRuntime(ctx, ar)
		o.quotaWatcher.InvalidateAgent(ar.id)
	}

	for _, ac := range migrated.Agents {
		o.mu.RLock()
		ar := o.agents[ac.ID]
		o.mu.RUnlock()
		if ar != nil {
			ar.mu.Lock()
			restartRequired := ar.cfg.Mode != ac.Mode || ar.cfg.Sandbox != ac.Sandbox
			ar.mu.Unlock()
			if restartRequired {
				o.mu.Lock()
				delete(o.agents, ac.ID)
				o.mu.Unlock()
				o.stopAgentRuntime(ctx, ar)
				ar = nil
			}
		}
		if ar == nil {
			newAR, err := o.startAgentRuntime(runCtx, ac)
			if err != nil {
				return fmt.Errorf("orchestrator: start agent %q: %w", ac.Name, err)
			}
			o.mu.Lock()
			o.agents[ac.ID] = newAR
			ready := o.ready
			o.mu.Unlock()
			newAR.published.Store(true)
			if ready {
				o.recoverUnreadForAgent(runCtx, newAR)
			}
		} else {
			if err := o.reconcileAgentRuntime(runCtx, ar, ac); err != nil {
				return fmt.Errorf("orchestrator: reconcile agent %q: %w", ac.Name, err)
			}
		}
	}

	// 2. Reconcile bridges.
	if err := o.reconcileBridges(runCtx, migrated.Bridges); err != nil {
		return err
	}

	_, _ = o.events.Publish(context.Background(), "config.applied", "", "", "", map[string]any{
		"revision": migrated.Revision,
		"agents":   len(migrated.Agents),
		"bridges":  len(migrated.Bridges),
	})
	return nil
}

func (o *Orchestrator) startAgentRuntime(ctx context.Context, ac config.AgentConfig) (*agentRuntime, error) {
	wsDir := filepath.Join(o.opts.HomeDir, "workspaces", ac.ID)
	if err := os.MkdirAll(wsDir, 0o700); err != nil {
		return nil, err
	}
	arCtx, cancel := context.WithCancel(ctx)
	ar := &agentRuntime{
		orch:         o,
		id:           ac.ID,
		workspaceDir: wsDir,
		startedAtMs:  o.now().UnixMilli(),
		ctx:          arCtx,
		cancel:       cancel,
		cfg:          ac,
		channels:     make(map[string]*channelSlot),
		notified:     make(map[string]int64),
	}
	if err := o.reconcileAgentRuntime(arCtx, ar, ac); err != nil {
		o.stopAgentRuntime(context.Background(), ar)
		return nil, err
	}
	return ar, nil
}

func (o *Orchestrator) reconcileAgentRuntime(ctx context.Context, ar *agentRuntime, ac config.AgentConfig) error {
	// 1. Reconcile harnesses first so inbound channel messages always have a harness available.
	ar.mu.Lock()
	existingHarnesses := make(map[string]*harnessSlot, len(ar.harnesses))
	for _, s := range ar.harnesses {
		existingHarnesses[s.cfg.ID] = s
	}
	existingChannels := make(map[string]*channelSlot, len(ar.channels))
	for id, c := range ar.channels {
		existingChannels[id] = c
	}
	ar.mu.Unlock()

	type stagedHarness struct {
		slot     *harnessSlot
		priority int
	}
	var (
		stagedHarnesses   []stagedHarness
		startedHarnesses  []*harnessSlot
		retiringHarnesses []*harnessSlot
		keptHarnesses     = make(map[string]bool)
		startedNewHarness bool
	)
	for idx, hcfg := range ac.Harnesses {
		if !hcfg.IsEnabled() {
			continue
		}
		if cur, ok := existingHarnesses[hcfg.ID]; ok && pluginConfigsEqual(cur.cfg, hcfg) && !cur.stopping.Load() {
			stagedHarnesses = append(stagedHarnesses, stagedHarness{slot: cur, priority: idx})
			keptHarnesses[hcfg.ID] = true
			continue
		}
		if cur, ok := existingHarnesses[hcfg.ID]; ok {
			retiringHarnesses = append(retiringHarnesses, cur)
		}
		ad, err := o.startHarnessPlugin(ar.ctx, ar, hcfg)
		if err != nil {
			// Roll back any newly started harness instances before returning so failed reloads
			// never leak orphan plugin instances or leave existing slots marked stopping.
			for _, started := range startedHarnesses {
				o.kernel.unregisterSlot(started)
				if started.adapter != nil {
					_ = started.adapter.Stop()
				}
			}
			return fmt.Errorf("harness %q (%s): %w", hcfg.ID, hcfg.PluginID, err)
		}
		slot := &harnessSlot{
			cfg:      hcfg,
			adapter:  ad,
			priority: idx,
		}
		o.kernel.registerSlot(slot)
		startedHarnesses = append(startedHarnesses, slot)
		stagedHarnesses = append(stagedHarnesses, stagedHarness{slot: slot, priority: idx})
		keptHarnesses[hcfg.ID] = true
		startedNewHarness = true
	}
	for id, old := range existingHarnesses {
		if !keptHarnesses[id] {
			retiringHarnesses = append(retiringHarnesses, old)
		}
	}

	nextHarnesses := make([]*harnessSlot, 0, len(stagedHarnesses))
	ar.mu.Lock()
	for _, st := range stagedHarnesses {
		st.slot.priority = st.priority
		nextHarnesses = append(nextHarnesses, st.slot)
	}
	for _, old := range retiringHarnesses {
		old.stopping.Store(true)
	}
	ar.harnesses = nextHarnesses
	ar.cfg.Harnesses = slices.Clone(ac.Harnesses)
	ar.mu.Unlock()

	// Drain active turns referencing retiring harnesses before stopping them.
	for _, old := range retiringHarnesses {
		o.drainHarnessSlot(ctx, ar, old)
		o.quotaWatcher.InvalidateAdapter(ar.id, old.cfg.ID, old.adapter)
		o.kernel.unregisterSlot(old)
		if old.adapter != nil {
			_ = old.adapter.Stop()
		}
	}

	// 2. Reconcile channels. Stage all newly started channels before committing so a later
	// channel startup failure rolls back cleanly without leaking instances or mutating live routes.
	var (
		stagedChannels   []*channelSlot
		retiringChannels []*channelSlot
		keptChannels     = make(map[string]bool)
		startedNewChan   bool
	)
	for _, ccfg := range ac.Channels {
		if !ccfg.IsEnabled() {
			continue
		}
		if cur, ok := existingChannels[ccfg.ID]; ok && pluginConfigsEqual(cur.cfg, ccfg) && !cur.stopping.Load() && !cur.draining.Load() {
			keptChannels[ccfg.ID] = true
			continue
		}
		if cur, ok := existingChannels[ccfg.ID]; ok {
			retiringChannels = append(retiringChannels, cur)
		}
		cs, err := o.startChannelPlugin(ar.ctx, ar, ccfg)
		if err != nil {
			for _, started := range stagedChannels {
				started.stopping.Store(true)
				if started.adapter != nil {
					dctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					_ = started.adapter.Disconnect(dctx)
					cancel()
				}
			}
			return fmt.Errorf("channel %q (%s): %w", ccfg.ID, ccfg.PluginID, err)
		}
		stagedChannels = append(stagedChannels, cs)
		keptChannels[ccfg.ID] = true
		startedNewChan = true
	}
	for id, old := range existingChannels {
		if !keptChannels[id] {
			retiringChannels = append(retiringChannels, old)
		}
	}

	// Commit newly started channels and mark retiring channels draining BEFORE draining active turns.
	// Removed/disabled channels remain in ar.channels with draining=true (stopping=false) so in-flight
	// turns can still deliver outbound sends until drainChannelSlot finishes, while handleChannelEvent
	// and wakeMessage reject new inbound work on draining channels.
	ar.mu.Lock()
	for _, cs := range stagedChannels {
		ar.channels[cs.cfg.ID] = cs
	}
	for _, old := range retiringChannels {
		old.draining.Store(true)
	}
	ar.cfg = ac
	ar.mu.Unlock()

	for _, cs := range stagedChannels {
		o.syncChannelWebhook(ar, cs)
	}

	// Drain active turns referencing retiring channels before tearing down outbound routing and disconnecting them.
	for _, old := range retiringChannels {
		o.drainChannelSlot(ctx, ar, old)
		ar.mu.Lock()
		old.stopping.Store(true)
		if ar.channels[old.cfg.ID] == old {
			delete(ar.channels, old.cfg.ID)
		}
		ar.mu.Unlock()
		// Only unregister the webhook route when the channel was removed/disabled;
		// reconfigured same-ID channels already registered/updated their replacement route.
		if !keptChannels[old.cfg.ID] {
			routeKey := ar.id + "-" + old.cfg.ID
			o.webhookDisp.Unregister(routeKey)
		}
		if old.adapter != nil {
			dctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			_ = old.adapter.Disconnect(dctx)
			cancel()
		}
	}

	if startedNewChan || startedNewHarness {
		o.mu.RLock()
		ready := o.ready
		o.mu.RUnlock()
		if ready && ar.published.Load() {
			o.recoverUnreadForAgent(ctx, ar)
		}
	}
	return nil
}

func (o *Orchestrator) drainHarnessSlot(ctx context.Context, ar *agentRuntime, slot *harnessSlot) {
	deadline := time.NewTimer(defaultHotReloadDrainTimeout)
	defer deadline.Stop()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		if !o.isHarnessBusy(ctx, ar.id, slot.gen) {
			return
		}
		select {
		case <-deadline.C:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (o *Orchestrator) drainChannelSlot(ctx context.Context, ar *agentRuntime, slot *channelSlot) {
	deadline := time.NewTimer(defaultHotReloadDrainTimeout)
	defer deadline.Stop()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		if !o.isChannelBusy(ctx, ar.id, slot.cfg.ID, slot.gen) {
			return
		}
		select {
		case <-deadline.C:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (o *Orchestrator) stopAgentRuntime(ctx context.Context, ar *agentRuntime) {
	if ar == nil {
		return
	}
	ar.cancel()
	o.stopAgentActors(ctx, ar.id)
	ar.wg.Wait()

	ar.mu.Lock()
	chans := make([]*channelSlot, 0, len(ar.channels))
	for id, cs := range ar.channels {
		chans = append(chans, cs)
		delete(ar.channels, id)
	}
	harns := ar.harnesses
	ar.harnesses = nil
	ar.mu.Unlock()

	for _, cs := range chans {
		o.webhookDisp.Unregister(ar.id + "-" + cs.cfg.ID)
		if cs != nil && cs.adapter != nil {
			dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			_ = cs.adapter.Disconnect(dctx)
			cancel()
		}
	}
	for _, hs := range harns {
		o.quotaWatcher.InvalidateAdapter(ar.id, hs.cfg.ID, hs.adapter)
		o.kernel.unregisterSlot(hs)
		if hs != nil && hs.adapter != nil {
			_ = hs.adapter.Stop()
		}
	}
}

func (o *Orchestrator) pluginLogSink(entry host.LogEntry) {
	lvl := parseSlogLevel(entry.Level)
	if !o.logger.Enabled(context.Background(), lvl) {
		return
	}
	attrs := make([]slog.Attr, 0, 4)
	attrs = append(attrs,
		slog.String("source", "plugin"),
		slog.String("plugin_id", entry.PluginID),
	)
	if entry.InstanceID != "" {
		attrs = append(attrs, slog.String("instance_id", entry.InstanceID))
	}
	if len(entry.Fields) > 0 {
		attrs = append(attrs, slog.Any("fields", entry.Fields))
	}
	o.logger.LogAttrs(context.Background(), lvl, entry.Message, attrs...)
}

func parseSlogLevel(raw string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

func (o *Orchestrator) startHarnessPlugin(ctx context.Context, ar *agentRuntime, cfg config.PluginConfig) (*harness.Adapter, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	loaded, err := o.opts.PluginSource.LoadPlugin(ctx, cfg.PluginID)
	if err != nil {
		return nil, err
	}
	if loaded == nil || loaded.Archive == nil {
		return nil, fmt.Errorf("plugin %q returned empty archive", cfg.PluginID)
	}
	instID := fmt.Sprintf("agent-%s-harness-%s", ar.id, cfg.ID)
	colStore := o.buildCollectionStoreFromArchive(loaded.Archive)
	// Preserve startup cancellation for loading/compilation, while decoupling post-startup
	// VM lifetime from ar.ctx so graceful teardown calls (closeSession) can complete before
	// stopAgentRuntime explicitly terminates the instance via adapter.Stop().
	inst, err := plugin.StartLoaded(ctx, loaded, plugin.InstanceConfig{
		InstanceID:       instID,
		HostVersion:      o.hostVersion(),
		LifecycleContext: context.WithoutCancel(ctx),
		WorkspaceDir:     ar.workspaceDir,
		Secrets:          plugin.ExtractWriteOnlySecretsFromArchive(loaded.Archive, o.opts.AccessChecker, cfg.PluginID, instID, cfg.Options),
		KVStore:          o.kvStore,
		CollectionStore:  colStore,
		HostModules:      o.opts.HostModules,
		AccessChecker:    o.opts.AccessChecker,
		LogSink:          o.pluginLogSink,
		TimerWheel:       o.wheel,
		SpaceNet:         o.spaceNet,
	})
	if err != nil {
		return nil, err
	}
	ad, err := harness.NewAdapter(cfg.ID, inst, cfg.Options)
	if err != nil {
		_ = inst.Stop()
		return nil, err
	}
	return ad, nil
}

func (o *Orchestrator) startChannelPlugin(ctx context.Context, ar *agentRuntime, cfg config.PluginConfig) (*channelSlot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	loaded, err := o.opts.PluginSource.LoadPlugin(ctx, cfg.PluginID)
	if err != nil {
		return nil, err
	}
	if loaded == nil || loaded.Archive == nil {
		return nil, fmt.Errorf("plugin %q returned empty archive", cfg.PluginID)
	}
	instID := fmt.Sprintf("agent-%s-channel-%s", ar.id, cfg.ID)
	colStore := o.buildCollectionStoreFromArchive(loaded.Archive)
	// Preserve startup cancellation for loading/compilation, while decoupling post-startup
	// VM lifetime from ar.ctx so Disconnect() can invoke Lua disconnect() before teardown.
	inst, err := plugin.StartLoaded(ctx, loaded, plugin.InstanceConfig{
		InstanceID:       instID,
		HostVersion:      o.hostVersion(),
		LifecycleContext: context.WithoutCancel(ctx),
		Secrets:          plugin.ExtractWriteOnlySecretsFromArchive(loaded.Archive, o.opts.AccessChecker, cfg.PluginID, instID, cfg.Options),
		AttachmentStore:  o.attStore,
		KVStore:          o.kvStore,
		CollectionStore:  colStore,
		HostModules:      o.opts.HostModules,
		AccessChecker:    o.opts.AccessChecker,
		LogSink:          o.pluginLogSink,
		TimerWheel:       o.wheel,
		SpaceNet:         o.spaceNet,
	})
	if err != nil {
		return nil, err
	}
	ad, err := channel.NewAdapter(cfg.ID, inst, cfg.Options)
	if err != nil {
		_ = inst.Stop()
		return nil, err
	}
	slot := &channelSlot{
		gen:     o.kernel.nextID(),
		cfg:     cfg,
		adapter: ad,
	}
	if err := ad.Connect(ctx, func(ev channel.InboundEvent) {
		o.handleChannelEvent(ar, slot, ev)
	}); err != nil {
		_ = ad.Disconnect(context.Background())
		return nil, err
	}
	return slot, nil
}

func (o *Orchestrator) syncChannelWebhook(ar *agentRuntime, slot *channelSlot) {
	if slot == nil || slot.adapter == nil {
		return
	}
	routeKey := ar.id + "-" + slot.cfg.ID
	if slot.adapter.HasCapability("webhook") {
		if o.opts.AccessChecker != nil {
			instID := fmt.Sprintf("agent-%s-channel-%s", ar.id, slot.cfg.ID)
			if err := o.opts.AccessChecker(host.AccessRequest{
				PluginID:   slot.cfg.PluginID,
				PluginKind: string(plugin.KindChannel),
				InstanceID: instID,
				Action:     host.AccessWebhook,
				Target:     routeKey,
				Workspace:  ar.workspaceDir,
			}); err != nil {
				o.webhookDisp.Unregister(routeKey)
				return
			}
		}
		ad := slot.adapter
		o.webhookDisp.Register(routeKey, func(wctx context.Context, req host.WebhookRequest) (host.WebhookResponse, error) {
			return ad.HandleWebhook(wctx, req)
		})
	} else {
		o.webhookDisp.Unregister(routeKey)
	}
}

func (o *Orchestrator) reconcileBridges(ctx context.Context, desired []config.PluginConfig) error {
	o.mu.Lock()
	existing := make(map[string]*bridgeSlot, len(o.bridges))
	for id, bs := range o.bridges {
		existing[id] = bs
	}
	o.mu.Unlock()

	kept := make(map[string]bool)
	for _, bcfg := range desired {
		if !bcfg.IsEnabled() {
			continue
		}
		if cur, ok := existing[bcfg.ID]; ok && pluginConfigsEqual(cur.cfg, bcfg) && cur.adapter != nil {
			kept[bcfg.ID] = true
			continue
		}
		if cur, ok := existing[bcfg.ID]; ok && cur.adapter != nil {
			_ = cur.adapter.Stop(ctx)
		}
		slot, err := o.startBridgePlugin(ctx, bcfg)
		if err != nil {
			// Record degraded bridge status rather than aborting the entire node boot.
			o.logger.Error("bridge plugin failed to start",
				slog.String("source", "orchestrator"),
				slog.String("bridge_id", bcfg.ID),
				slog.String("plugin_id", bcfg.PluginID),
				slog.String("error", err.Error()),
			)
			slot = &bridgeSlot{cfg: bcfg, errMsg: err.Error()}
		}
		o.mu.Lock()
		o.bridges[bcfg.ID] = slot
		o.mu.Unlock()
		kept[bcfg.ID] = true
	}

	var toStop []*bridgeSlot
	o.mu.Lock()
	for id, bs := range o.bridges {
		if !kept[id] {
			toStop = append(toStop, bs)
			delete(o.bridges, id)
		}
	}
	o.mu.Unlock()

	for _, bs := range toStop {
		if bs != nil && bs.adapter != nil {
			_ = bs.adapter.Stop(ctx)
		}
	}
	return nil
}

func (o *Orchestrator) startBridgePlugin(ctx context.Context, cfg config.PluginConfig) (*bridgeSlot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	loaded, err := o.opts.PluginSource.LoadPlugin(ctx, cfg.PluginID)
	if err != nil {
		return nil, err
	}
	if loaded == nil || loaded.Archive == nil {
		return nil, fmt.Errorf("plugin %q returned empty archive", cfg.PluginID)
	}
	instID := "bridge-" + cfg.ID
	colStore := o.buildCollectionStoreFromArchive(loaded.Archive)
	// Preserve startup cancellation for loading/compilation, while decoupling post-startup
	// VM lifetime from o.ctx so bridge.Adapter.Stop() can invoke Lua stop() before teardown.
	inst, err := plugin.StartLoaded(ctx, loaded, plugin.InstanceConfig{
		InstanceID:       instID,
		HostVersion:      o.hostVersion(),
		LifecycleContext: context.WithoutCancel(ctx),
		Secrets:          plugin.ExtractWriteOnlySecretsFromArchive(loaded.Archive, o.opts.AccessChecker, cfg.PluginID, instID, cfg.Options),
		KVStore:          o.kvStore,
		CollectionStore:  colStore,
		HostAPIHandler:   o.HandleControl,
		HostModules:      o.opts.HostModules,
		AccessChecker:    o.opts.AccessChecker,
		LogSink:          o.pluginLogSink,
		TimerWheel:       o.wheel,
		SpaceNet:         o.spaceNet,
	})
	if err != nil {
		return nil, err
	}
	ad, err := bridge.NewAdapter(cfg.ID, inst, cfg.Options)
	if err != nil {
		_ = inst.Stop()
		return nil, err
	}
	if err := ad.Start(ctx); err != nil {
		_ = ad.Stop(context.Background())
		return nil, err
	}
	return &bridgeSlot{cfg: cfg, adapter: ad}, nil
}

func (o *Orchestrator) buildCollectionStoreFromArchive(arc *plugin.Archive) host.CollectionStore {
	if arc == nil || arc.Manifest == nil || len(arc.Manifest.Collections) == 0 {
		return nil
	}
	schemas := make(map[string]map[string]string, len(arc.Manifest.Collections))
	for name, spec := range arc.Manifest.Collections {
		schemas[name] = spec.Indexes
	}
	return storage.NewPluginCollectionStore(o.dbSrc, schemas)
}

func (o *Orchestrator) handleChannelEvent(ar *agentRuntime, slot *channelSlot, ev channel.InboundEvent) {
	if slot == nil || slot.stopping.Load() {
		return
	}
	// While a channel is draining during hot reload, ignore new inbound messages/reconnects
	// but still accept interaction_response callbacks for open approval prompts on in-flight turns.
	if slot.draining.Load() && ev.Type != "interaction_response" {
		return
	}
	routeMeta := storage.CloneMeta(ev.Meta)
	ctx := storage.WithRouteMeta(ar.ctx, routeMeta)
	switch ev.Type {
	case "connected":
		ar.mu.Lock()
		if ev.Identity != nil {
			cp := *ev.Identity
			slot.identity = &cp
		}
		ar.mu.Unlock()
		o.activity.ObserveChannelConnected(ar.id, slot.cfg.ID, ev.Identity)
		_, _ = o.events.Publish(ctx, "channel.connected", ar.id, "", slot.cfg.PluginID, map[string]any{
			"channelId": slot.cfg.ID,
			"identity":  ev.Identity,
		})
		o.mu.RLock()
		ready := o.ready
		o.mu.RUnlock()
		if ready && ar.published.Load() {
			o.recoverUnreadForAgent(ctx, ar)
		}

	case "disconnected", "error":
		o.activity.ObserveChannelFailed(ar.id, slot.cfg.ID, "channel."+ev.Type, ev.Error)
		_, _ = o.events.Publish(ctx, "channel."+ev.Type, ar.id, "", slot.cfg.PluginID, map[string]any{
			"channelId": slot.cfg.ID,
			"error":     ev.Error,
		})

	case "interaction_response":
		o.handleInteractionResponse(ar.id, slot.cfg.ID, ev)

	case "message":
		o.activity.ObserveChannelMessage(ar.id, slot.cfg.ID)
		_, _ = o.events.Publish(ctx, "channel.received", ar.id, "", slot.cfg.PluginID, map[string]any{
			"channelId":     slot.cfg.ID,
			"target":        ev.Target,
			"senderId":      ev.SenderID,
			"senderHandle":  ev.SenderHandle,
			"providerMsgId": ev.ProviderMsgID,
		})

		ar.mu.Lock()
		identityID := ""
		if slot.identity != nil {
			identityID = slot.identity.ID
		}
		reviewReplyCfg := ar.cfg.ReviewReply
		ar.mu.Unlock()

		rec, err := o.convStore.RecordInbound(ctx, ar.id, slot.cfg.ID, identityID, ev, conversation.ReviewPending)
		if err != nil {
			o.logger.Error("failed to persist inbound message",
				slog.String("source", "orchestrator"),
				slog.String("agent_id", ar.id),
				slog.String("channel_id", slot.cfg.ID),
				slog.String("target", ev.Target),
				slog.String("error", err.Error()),
			)
			return
		}
		if rec == nil || !rec.MessageCreated || rec.Deduplicated {
			return
		}

		if rec.Conversation.ReviewStatus != conversation.ReviewApproved {
			for _, att := range rec.Message.Attachments {
				if att.Status == "pending" || att.Status == "downloading" {
					_ = o.convStore.UpdateAttachment(ctx, att.ID, "failed", "", att.SizeBytes, att.SHA256, "Attachment download requires an approved conversation.")
				}
			}
			if rec.ShouldReviewReply {
				replyText := reviewReplyCfg
				if val, ok, gerr := o.convStore.GetSetting(ctx, ar.id, "review.reply"); gerr == nil && ok {
					replyText = val
				}
				if strings.TrimSpace(replyText) != "" {
					ar.wg.Go(func() {
						o.sendReviewReplyWithRetry(ctx, ar, slot, rec.Conversation.DeliveryTarget(), rec.Message.ProviderMsgID, replyText)
					})
				}
			}
			return
		}

		// Approved conversation: materialize any opaque host attachments into agent workspace.
		o.materializeAttachments(ctx, ar, &rec.Message)

		if !ar.published.Load() {
			// Agent runtime is still being registered into o.agents; ApplyConfig will
			// run recoverUnreadForAgent immediately after publishing it.
			return
		}
		if rec.NotifiesRuntime {
			ar.wakeMessage(ctx, rec.Conversation, rec.Message, slot.cfg.ID, "")
		} else if rec.ActivatedCount > 0 {
			o.recoverUnreadForConversation(ctx, ar.id, rec.Conversation.ID)
		}
	}
}

func (o *Orchestrator) materializeAttachments(ctx context.Context, ar *agentRuntime, msg *conversation.Message) {
	if msg == nil || len(msg.Attachments) == 0 || o.attStore == nil {
		return
	}
	o.attMatMu.Lock()
	defer o.attMatMu.Unlock()
	for i := range msg.Attachments {
		att := &msg.Attachments[i]
		if att.Status == "ready" && att.LocalPath != "" {
			continue
		}
		if att.Status != "" && att.Status != "pending" && att.Status != "downloading" {
			continue
		}
		if att.AttachmentID == "" {
			continue
		}
		rc, meta, err := o.attStore.Open(att.AttachmentID)
		if err != nil {
			att.Status = "failed"
			att.ErrorReason = err.Error()
			_ = o.convStore.UpdateAttachment(ctx, att.ID, "failed", "", att.SizeBytes, att.SHA256, att.ErrorReason)
			continue
		}
		// Isolate each attachment under its own attachment ID directory so multiple attachments
		// sharing the same filename in one message never overwrite one another.
		relDir := filepath.Join(".bcn", "attachments", msg.ID, att.ID)
		dstDir := filepath.Join(ar.workspaceDir, relDir)
		if err := os.MkdirAll(dstDir, 0o700); err != nil {
			rc.Close()
			att.Status = "failed"
			att.ErrorReason = err.Error()
			_ = o.convStore.UpdateAttachment(ctx, att.ID, "failed", "", att.SizeBytes, att.SHA256, att.ErrorReason)
			continue
		}
		name := filepath.Base(strings.TrimSpace(att.Filename))
		if name == "" || name == "." || name == "/" {
			name = filepath.Base(meta.Filename)
		}
		if name == "" || name == "." || name == "/" {
			name = att.AttachmentID
		}
		dstPath := filepath.Join(dstDir, name)
		f, err := os.OpenFile(dstPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
		if err != nil {
			rc.Close()
			att.Status = "failed"
			att.ErrorReason = err.Error()
			_ = o.convStore.UpdateAttachment(ctx, att.ID, "failed", "", att.SizeBytes, att.SHA256, att.ErrorReason)
			continue
		}
		written, copyErr := io.Copy(f, rc)
		closeErr := f.Close()
		rc.Close()
		if copyErr != nil || closeErr != nil {
			_ = os.Remove(dstPath)
			errMsg := ""
			if copyErr != nil {
				errMsg = copyErr.Error()
			} else {
				errMsg = closeErr.Error()
			}
			att.Status = "failed"
			att.ErrorReason = errMsg
			_ = o.convStore.UpdateAttachment(ctx, att.ID, "failed", "", att.SizeBytes, att.SHA256, errMsg)
			continue
		}
		relPath := filepath.ToSlash(filepath.Join(relDir, name))
		att.Status = "ready"
		att.LocalPath = relPath
		att.SizeBytes = written
		if meta.SHA256 != "" {
			att.SHA256 = meta.SHA256
		}
		att.ErrorReason = ""
		_ = o.convStore.UpdateAttachment(ctx, att.ID, "ready", relPath, written, att.SHA256, "")
	}
}

func (o *Orchestrator) sendReviewReplyWithRetry(ctx context.Context, ar *agentRuntime, slot *channelSlot, target, replyToID, body string) {
	delay := 500 * time.Millisecond
	for attempt := 0; attempt < defaultReviewReplyAttempts; attempt++ {
		if ctx.Err() != nil {
			return
		}
		ar.mu.Lock()
		ad := slot.adapter
		stopping := slot.stopping.Load()
		ar.mu.Unlock()
		if ad == nil || stopping {
			return
		}
		sctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		_, err := ad.Send(sctx, channel.SendRequest{
			Target:    target,
			Body:      body,
			ReplyToID: replyToID,
			Meta:      storage.RouteMetaFromContext(ctx),
		})
		cancel()
		if err == nil {
			return
		}
		// Never retry ambiguous/partial delivery outcomes (channel.SendOutcomeError contract).
		var outcomeErr *channel.SendOutcomeError
		if errors.As(err, &outcomeErr) {
			return
		}
		if attempt+1 < defaultReviewReplyAttempts {
			if err := o.wheel.Sleep(ctx, delay); err != nil {
				return
			}
			delay *= 2
		}
	}
}

func (o *Orchestrator) handleInteractionResponse(agentID, channelID string, ev channel.InboundEvent) {
	if strings.TrimSpace(ev.PromptID) == "" {
		return
	}
	o.approvalsMu.Lock()
	pa := o.approvals[ev.PromptID]
	if pa == nil {
		o.approvalsMu.Unlock()
		return
	}
	// Strictly validate prompt ownership (agentID, channelID) and authorized human responder!
	if pa.agentID != agentID || pa.channelID != channelID {
		o.approvalsMu.Unlock()
		return
	}
	if pa.allowedActorID != "" && strings.TrimSpace(ev.ResponderID) != pa.allowedActorID {
		o.approvalsMu.Unlock()
		return
	}
	delete(o.approvals, ev.PromptID)
	o.approvalsMu.Unlock()

	action := strings.ToLower(strings.TrimSpace(ev.ActionID))
	switch {
	case strings.HasPrefix(action, "approve:"):
		scope := strings.TrimPrefix(action, "approve:")
		if slices.Contains(pa.allowedScopes, scope) {
			pa.resolve(approvalDecision{approved: true, scope: scope})
			return
		}
		pa.resolve(approvalDecision{approved: false, reason: "The approval scope is not supported for this operation."})
	case action == "approve":
		// Reject bare approve unless explicitly mapped; keep strict scope validation.
		pa.resolve(approvalDecision{approved: false, reason: "The approval scope is not supported for this operation."})
	default:
		pa.resolve(approvalDecision{approved: false, reason: "Denied by user."})
	}
}

func (o *Orchestrator) handleReminderWake(ctx context.Context, agentID, convID string, msg conversation.Message) {
	o.mu.RLock()
	ar := o.agents[agentID]
	o.mu.RUnlock()
	if ar == nil {
		return
	}
	conv, err := o.convStore.GetConversation(ctx, agentID, convID)
	if err != nil || conv == nil || conv.ReviewStatus != conversation.ReviewApproved {
		return
	}
	o.materializePendingUnreadAttachments(ctx, ar, convID)
	ar.wakeMessage(ctx, *conv, msg, conv.ChannelID, uuid.NewV7().String())
}

func (o *Orchestrator) recoverAllUnread(ctx context.Context) {
	o.mu.RLock()
	agents := make([]*agentRuntime, 0, len(o.agents))
	for _, ar := range o.agents {
		agents = append(agents, ar)
	}
	o.mu.RUnlock()
	for _, ar := range agents {
		o.recoverUnreadForAgent(ctx, ar)
	}
}

func (o *Orchestrator) materializePendingUnreadAttachments(ctx context.Context, ar *agentRuntime, convID string) {
	if ar == nil || o.attStore == nil || o.convStore == nil {
		return
	}
	msgs, err := o.convStore.ListUnreadMessagesWithPendingAttachments(ctx, ar.id, convID)
	if err != nil {
		return
	}
	for i := range msgs {
		o.materializeAttachments(ctx, ar, &msgs[i])
	}
}

func (o *Orchestrator) recoverUnreadForAgent(ctx context.Context, ar *agentRuntime) {
	if ar == nil {
		return
	}
	if o.opts.RouteEnumerator != nil && len(storage.RouteMetaFromContext(ctx)) == 0 {
		routes, err := o.opts.RouteEnumerator(ctx)
		if err != nil {
			return
		}
		for _, meta := range routes {
			o.recoverUnreadForAgentRoute(storage.WithRouteMeta(ctx, meta), ar)
		}
		return
	}
	o.recoverUnreadForAgentRoute(ctx, ar)
}

func (o *Orchestrator) recoverUnreadForAgentRoute(ctx context.Context, ar *agentRuntime) {
	owners, err := o.convStore.ListUnreadOwners(ctx, ar.id)
	if err != nil {
		return
	}
	for _, owner := range owners {
		ar.mu.Lock()
		alreadyNotified := owner.TriggerMessage.Seq <= ar.notified[owner.ConversationID]
		ar.mu.Unlock()
		if alreadyNotified {
			continue
		}
		conv, err := o.convStore.GetConversation(ctx, ar.id, owner.ConversationID)
		if err != nil || conv == nil {
			continue
		}
		o.materializePendingUnreadAttachments(ctx, ar, owner.ConversationID)
		ar.wakeMessage(ctx, *conv, owner.TriggerMessage, conv.ChannelID, uuid.NewV7().String())
	}
}

func (o *Orchestrator) recoverUnreadForConversation(ctx context.Context, agentID, convID string) {
	o.mu.RLock()
	ar := o.agents[agentID]
	o.mu.RUnlock()
	if ar == nil {
		return
	}
	owners, err := o.convStore.ListUnreadOwners(ctx, agentID)
	if err != nil {
		return
	}
	for _, owner := range owners {
		conv, err := o.convStore.GetConversation(ctx, agentID, owner.ConversationID)
		if err != nil || conv == nil {
			continue
		}
		if conv.ID != convID && conv.ParentConversationID != convID {
			continue
		}
		o.materializePendingUnreadAttachments(ctx, ar, owner.ConversationID)
		ar.wakeMessage(ctx, *conv, owner.TriggerMessage, conv.ChannelID, uuid.NewV7().String())
	}
}

func (o *Orchestrator) agentName(agentID string) string {
	o.mu.RLock()
	ar := o.agents[agentID]
	o.mu.RUnlock()
	if ar == nil {
		return ""
	}
	ar.mu.Lock()
	name := ar.cfg.Name
	ar.mu.Unlock()
	return name
}

// orchestratorTransport implements conversation.ChannelTransport scoped strictly to agentID when set.
type orchestratorTransport struct {
	orch    *Orchestrator
	agentID string
}

func (t *orchestratorTransport) findChannelAdapter(channelID string) *channel.Adapter {
	t.orch.mu.RLock()
	defer t.orch.mu.RUnlock()
	if t.agentID != "" {
		ar := t.orch.agents[t.agentID]
		if ar == nil {
			return nil
		}
		ar.mu.Lock()
		cs := ar.channels[channelID]
		var ad *channel.Adapter
		if cs != nil && !cs.stopping.Load() {
			ad = cs.adapter
		}
		ar.mu.Unlock()
		return ad
	}
	for _, ar := range t.orch.agents {
		ar.mu.Lock()
		cs := ar.channels[channelID]
		var ad *channel.Adapter
		if cs != nil && !cs.stopping.Load() {
			ad = cs.adapter
		}
		ar.mu.Unlock()
		if ad != nil {
			return ad
		}
	}
	return nil
}

func (o *Orchestrator) drainMessageSends(ctx context.Context) error {
	o.sendMu.Lock()
	o.sendAccepting = false
	if o.sendInFlight == 0 {
		o.sendMu.Unlock()
		return nil
	}
	if o.sendDrainedCh == nil {
		o.sendDrainedCh = make(chan struct{})
	}
	ch := o.sendDrainedCh
	o.sendMu.Unlock()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (o *Orchestrator) handleIPCMessageSend(ctx context.Context, claims ipc.SessionClaims, raw json.RawMessage) (any, error) {
	o.sendMu.Lock()
	if !o.sendAccepting {
		o.sendMu.Unlock()
		return nil, &ipc.RPCError{Code: "SERVICE_NOT_READY", Message: "command service is not accepting requests"}
	}
	if strings.TrimSpace(claims.AgentID) == "" {
		o.sendMu.Unlock()
		return nil, &ipc.RPCError{Code: "SESSION_REQUIRED", Message: "authenticated agent session is required"}
	}
	o.sendInFlight++
	o.sendMu.Unlock()
	defer func() {
		o.sendMu.Lock()
		o.sendInFlight--
		if o.sendInFlight == 0 && o.sendDrainedCh != nil {
			close(o.sendDrainedCh)
			o.sendDrainedCh = nil
		}
		o.sendMu.Unlock()
	}()
	var p bcc.MessageSendParams
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &p); err != nil {
			return nil, &ipc.RPCError{Code: "INVALID_COMMAND", Message: err.Error()}
		}
	}
	if strings.TrimSpace(p.Target) == "" {
		return nil, &ipc.RPCError{Code: "TARGET_REQUIRED", Message: "target must be a non-empty string"}
	}
	scopeConv := strings.TrimSpace(claims.ConversationID)
	if claims.Mode == config.ModeDangerousIndividual {
		scopeConv = ""
	}
	outcome, err := o.convStore.SendMessage(ctx, conversation.SendInput{
		AgentID:             claims.AgentID,
		AgentName:           o.agentName(claims.AgentID),
		ScopeConversationID: scopeConv,
		WorkspaceDir:        claims.WorkspaceDir,
		RawTarget:           p.Target,
		Body:                p.Body,
		ReplyToID:           p.ReplyToID,
		AttachmentPaths:     p.AttachmentPaths,
		SendDraft:           p.SendDraft,
		CreatedAtMs:         p.CreatedAtMs,
	}, &orchestratorTransport{orch: o, agentID: claims.AgentID})
	if err != nil {
		if rpcErr, ok := errors.AsType[*ipc.RPCError](err); ok {
			return nil, rpcErr
		}
		if cmdErr, ok := errors.AsType[*conversation.CommandError](err); ok {
			return nil, &ipc.RPCError{
				Code:       cmdErr.Code,
				Message:    cmdErr.Message,
				DraftSaved: cmdErr.DraftSaved,
				NextAction: cmdErr.NextAction,
			}
		}
		return nil, &ipc.RPCError{Code: "COMMAND_FAILED", Message: err.Error()}
	}
	if outcome != nil && outcome.Status != "freshness_hold" {
		_, _ = o.events.Publish(ctx, "message.sent", claims.AgentID, claims.ActorID, "", map[string]any{
			"target":    outcome.Target,
			"status":    outcome.Status,
			"messageId": outcome.MessageID,
		})
	}
	return bcc.MessageSendResult{
		Text:    bcc.FormatSendOutcome(outcome),
		Outcome: *outcome,
	}, nil
}

func (t *orchestratorTransport) Send(ctx context.Context, channelID string, req channel.SendRequest) (channel.SendResult, error) {
	ad := t.findChannelAdapter(channelID)
	if ad == nil {
		return channel.SendResult{Status: "failed", Error: fmt.Sprintf("channel %q is not connected", channelID)},
			fmt.Errorf("channel %q is not connected", channelID)
	}
	if len(req.Meta) == 0 {
		if meta := storage.RouteMetaFromContext(ctx); len(meta) > 0 {
			req.Meta = meta
		}
	}
	// Stream any workspace attachments through DiskAttachmentStore so Lua channel plugins upload via opaque attachmentIds!
	if len(req.AttachmentPaths) > 0 && t.orch.attStore != nil {
		ids := make([]string, 0, len(req.AttachmentPaths))
		for _, p := range req.AttachmentPaths {
			f, err := os.Open(p)
			if err != nil {
				return channel.SendResult{Status: "failed", Error: err.Error()}, err
			}
			meta, putErr := t.orch.attStore.PutStream(ctx, filepath.Base(p), "", f, host.DefaultMaxAttachmentBytes)
			f.Close()
			if putErr != nil {
				return channel.SendResult{Status: "failed", Error: putErr.Error()}, putErr
			}
			ids = append(ids, meta.ID)
		}
		req.AttachmentIDs = append(req.AttachmentIDs, ids...)
	}
	return ad.Send(ctx, req)
}

func (t *orchestratorTransport) ResolveDM(ctx context.Context, channelID, query string, contact channel.DMResolveContact) (string, string, error) {
	ad := t.findChannelAdapter(channelID)
	if ad == nil {
		return "", "", fmt.Errorf("channel %q is not connected", channelID)
	}
	resolved, err := ad.ResolveDM(ctx, query, contact)
	if err != nil {
		return "", "", err
	}
	convKey := ad.ConversationKey(ctx, resolved)
	return resolved, convKey, nil
}

func (o *Orchestrator) registerNodeIPC() {
	o.ipcServer.Register("node.version", func(_ context.Context, _ ipc.SessionClaims, _ json.RawMessage) (any, error) {
		return map[string]any{"version": o.hostVersion()}, nil
	})
	o.ipcServer.Register("node.available", func(_ context.Context, _ ipc.SessionClaims, _ json.RawMessage) (any, error) {
		return map[string]any{"available": o.versionWatcher.AvailableVersion()}, nil
	})
	o.ipcServer.RegisterWithTimeout("node.upgrade", ipc.UpgradeCallTimeout, func(ctx context.Context, _ ipc.SessionClaims, raw json.RawMessage) (any, error) {
		var p struct {
			Version string `json:"version"`
		}
		if len(raw) > 0 {
			_ = json.Unmarshal(raw, &p)
		}
		return o.performNodeUpgrade(ctx, p.Version)
	})
	o.ipcServer.Register("control.call", func(ctx context.Context, claims ipc.SessionClaims, raw json.RawMessage) (any, error) {
		if !claims.IsAdmin {
			return nil, &ipc.RPCError{Code: "FORBIDDEN", Message: "admin token is required for control.call"}
		}
		var req struct {
			Method string         `json:"method"`
			Params map[string]any `json:"params"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, &ipc.RPCError{Code: "INVALID_REQUEST", Message: err.Error()}
		}
		res, err := o.HandleControl(ctx, req.Method, req.Params)
		if err != nil {
			if rpcErr, ok := errors.AsType[*ipc.RPCError](err); ok {
				return nil, rpcErr
			}
			return nil, &ipc.RPCError{Code: "CONTROL_ERROR", Message: err.Error()}
		}
		return res, nil
	})
}

func (o *Orchestrator) performNodeUpgrade(ctx context.Context, targetVersion string) (map[string]any, error) {
	if o.opts.UpgradeRestartFn == nil {
		return nil, &ipc.RPCError{
			Code:    "UPGRADE_UNSUPPORTED",
			Message: "host self-upgrade is not configured; provide WithUpgradeRestartFunc",
		}
	}
	if !o.upgrading.CompareAndSwap(false, true) {
		return nil, &ipc.RPCError{Code: "UPGRADE_IN_PROGRESS", Message: "a host upgrade is already in progress"}
	}
	defer o.upgrading.Store(false)

	target := strings.TrimSpace(targetVersion)
	if target == "" {
		target = o.versionWatcher.AvailableVersion()
	}
	if target == "" {
		avail, err := o.versionWatcher.CheckNow(ctx)
		if err != nil {
			return nil, err
		}
		target = avail
	}
	if target == "" {
		return map[string]any{
			"currentVersion": o.hostVersion(),
			"upToDate":       true,
			"applied":        false,
		}, nil
	}

	_, _ = o.events.Publish(ctx, "node.upgrade", "", "", "", map[string]any{
		"phase":   "started",
		"version": target,
	})

	if err := o.opts.UpgradeRestartFn(ctx, target); err != nil {
		_, _ = o.events.Publish(ctx, "node.upgrade", "", "", "", map[string]any{
			"phase":   "failed",
			"version": target,
			"error":   err.Error(),
		})
		return nil, err
	}
	_, _ = o.events.Publish(ctx, "node.upgrade", "", "", "", map[string]any{
		"phase":   "installed",
		"version": target,
	})
	return map[string]any{
		"currentVersion": o.hostVersion(),
		"targetVersion":  target,
		"applied":        true,
	}, nil
}

// SnapshotBridges returns a deterministic status snapshot of all configured bridges.
func (o *Orchestrator) SnapshotBridges() []BridgeStatus {
	o.mu.RLock()
	out := make([]BridgeStatus, 0, len(o.bridges))
	for _, slot := range o.bridges {
		state := "running"
		if slot.errMsg != "" {
			state = "error"
		} else if slot.adapter == nil {
			state = "stopped"
		}
		out = append(out, BridgeStatus{
			ID:       slot.cfg.ID,
			PluginID: slot.cfg.PluginID,
			State:    state,
			Error:    slot.errMsg,
		})
	}
	o.mu.RUnlock()
	slices.SortFunc(out, func(a, b BridgeStatus) int {
		return strings.Compare(a.ID, b.ID)
	})
	return out
}

// HandleControl executes local admin CLI and bridge (Starlink) HostAPI control methods.
func (o *Orchestrator) HandleControl(ctx context.Context, method string, params map[string]any) (any, error) {
	if params == nil {
		params = map[string]any{}
	}
	switch method {
	case "node.info":
		hostname, _ := os.Hostname()
		o.mu.RLock()
		ready := o.ready
		startedAt := o.startedAtMs
		agentCount := len(o.agents)
		o.mu.RUnlock()
		bridges := o.SnapshotBridges()
		return map[string]any{
			"version":          o.hostVersion(),
			"availableVersion": o.versionWatcher.AvailableVersion(),
			"runId":            o.events.RunID(),
			"homeDir":          o.opts.HomeDir,
			"endpoint":         o.IPCEndpoint(),
			"ready":            ready,
			"startedAtMs":      startedAt,
			"goos":             runtime.GOOS,
			"goarch":           runtime.GOARCH,
			"hostname":         hostname,
			"cpuCount":         runtime.NumCPU(),
			"agents":           agentCount,
			"agentCount":       agentCount,
			"bridgeCount":      len(bridges),
			"bridges":          bridges,
		}, nil

	case "node.check_updates":
		avail, err := o.versionWatcher.CheckNow(ctx)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"currentVersion":   o.hostVersion(),
			"availableVersion": avail,
			"upToDate":         avail == "",
		}, nil

	case "node.upgrade":
		target, _ := params["version"].(string)
		return o.performNodeUpgrade(ctx, target)

	case "plugins.list":
		receipts, err := o.opts.PluginSource.ListPlugins(ctx)
		if err != nil {
			return nil, err
		}
		return map[string]any{"plugins": receipts}, nil

	case "plugins.check_updates":
		if uc, ok := o.opts.PluginSource.(plugin.UpdateChecker); ok {
			updates, err := uc.CheckPluginUpdates(ctx)
			if err != nil {
				return nil, err
			}
			return map[string]any{"updates": updates}, nil
		}
		return map[string]any{"updates": []any{}}, nil

	case "agents.list":
		return map[string]any{"agents": o.SnapshotActivity(ctx, false)}, nil

	case "agents.activity":
		refresh, _ := params["refreshQuota"].(bool)
		return map[string]any{"agents": o.SnapshotActivity(ctx, refresh)}, nil

	case "agents.quota":
		agentFilter, _ := params["agent"].(string)
		refresh, _ := params["refresh"].(bool)
		return map[string]any{"quotas": o.SnapshotQuotas(ctx, agentFilter, refresh)}, nil

	case "agents.inspect":
		agentFilter, _ := params["agent"].(string)
		refresh, _ := params["refresh"].(bool)
		reports, err := o.InspectAgentHarnesses(ctx, agentFilter, refresh)
		if err != nil {
			return nil, err
		}
		return map[string]any{"inspections": reports}, nil

	case "reviews.list":
		agentFilter, _ := params["agent"].(string)
		status, _ := params["status"].(string)
		if strings.TrimSpace(status) == "" {
			status = conversation.ReviewPending
		}
		return o.handleReviewsList(ctx, agentFilter, status)

	case "reviews.decide":
		agentID, _ := params["agentId"].(string)
		convID, _ := params["conversationId"].(string)
		decision, _ := params["decision"].(string)
		if convID == "" || decision == "" {
			return nil, errors.New("reviews.decide requires conversationId and decision")
		}
		conv, changed, activated, err := o.convStore.SetReviewStatus(ctx, agentID, convID, decision)
		if err != nil {
			return nil, err
		}
		if conv != nil && conv.ReviewStatus == conversation.ReviewApproved && activated > 0 {
			o.mu.RLock()
			runCtx := o.ctx
			o.mu.RUnlock()
			if runCtx == nil {
				runCtx = context.Background()
			}
			if meta := storage.RouteMetaFromContext(ctx); len(meta) > 0 {
				runCtx = storage.WithRouteMeta(runCtx, meta)
			}
			go o.recoverUnreadForConversation(runCtx, conv.AgentID, conv.ID)
		}
		return map[string]any{
			"conversation": conv,
			"changed":      changed,
			"activated":    activated,
		}, nil

	case "config.get":
		o.mu.RLock()
		cfg := o.cfg
		o.mu.RUnlock()
		masked, err := o.maskConfigSecrets(ctx, cfg)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"config":   masked,
			"revision": cfg.Revision,
		}, nil

	case "config.save":
		return o.handleConfigSave(ctx, params)

	case "config.reload":
		loaded, err := o.opts.ConfigSource.Load(ctx)
		if err != nil {
			return nil, err
		}
		if err := o.ApplyConfig(ctx, loaded); err != nil {
			return nil, err
		}
		return map[string]any{"revision": loaded.Revision}, nil

	case "events.since":
		var afterSeq int64
		if v, ok := asInt64Param(params["afterSeq"]); ok {
			afterSeq = v
		}
		limit := 200
		if v, ok := asInt64Param(params["limit"]); ok && v > 0 {
			limit = int(v)
		}
		evs, err := o.events.Since(ctx, afterSeq, limit)
		if err != nil {
			return nil, err
		}
		if evs == nil {
			evs = []bridge.AuditEvent{}
		}
		return map[string]any{"events": evs}, nil

	default:
		return nil, &ipc.RPCError{Code: "METHOD_NOT_FOUND", Message: fmt.Sprintf("unknown control method %q", method)}
	}
}

func (o *Orchestrator) handleReviewsList(ctx context.Context, agentFilter, status string) (any, error) {
	o.mu.RLock()
	cfg := o.cfg
	o.mu.RUnlock()

	var all []conversation.Conversation
	for _, ac := range cfg.Agents {
		if agentFilter != "" && ac.ID != agentFilter && !strings.EqualFold(ac.Name, agentFilter) {
			continue
		}
		list, err := o.convStore.ListConversations(ctx, ac.ID, status)
		if err != nil {
			return nil, err
		}
		all = append(all, list...)
	}
	if all == nil {
		all = []conversation.Conversation{}
	}
	return map[string]any{"reviews": all}, nil
}

func (o *Orchestrator) handleConfigSave(ctx context.Context, params map[string]any) (any, error) {
	o.saveMu.Lock()
	defer o.saveMu.Unlock()

	rawCfg, ok := params["config"]
	if !ok {
		return nil, errors.New("config.save requires config payload")
	}
	b, err := json.Marshal(rawCfg)
	if err != nil {
		return nil, err
	}
	var incoming config.Config
	if err := json.Unmarshal(b, &incoming); err != nil {
		return nil, err
	}
	expectedRev := int64(-1)
	if rawRev, hasRev := params["expectedRevision"]; hasRev && rawRev != nil {
		v, ok := asInt64Param(rawRev)
		if !ok {
			return nil, errors.New("config.save: expectedRevision must be an integer")
		}
		expectedRev = v
	}

	o.mu.RLock()
	cur := o.cfg
	o.mu.RUnlock()

	merged, err := o.mergeConfigSecrets(ctx, cur, incoming)
	if err != nil {
		return nil, err
	}
	saved, err := o.opts.ConfigSource.Save(ctx, merged, expectedRev)
	if err != nil {
		return nil, err
	}
	if err := o.ApplyConfig(ctx, saved); err != nil {
		return nil, err
	}
	masked, err := o.maskConfigSecrets(ctx, saved)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"config":   masked,
		"revision": saved.Revision,
	}, nil
}

func asInt64Param(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int64:
		return n, true
	case int32:
		return int64(n), true
	case int16:
		return int64(n), true
	case int8:
		return int64(n), true
	case uint:
		if uint64(n) > math.MaxInt64 {
			return 0, false
		}
		return int64(n), true
	case uint64:
		if n > math.MaxInt64 {
			return 0, false
		}
		return int64(n), true
	case uint32:
		return int64(n), true
	case uint16:
		return int64(n), true
	case uint8:
		return int64(n), true
	case float64:
		if math.IsNaN(n) || math.IsInf(n, 0) || math.Trunc(n) != n || n < math.MinInt64 || n >= math.MaxInt64 {
			return 0, false
		}
		return int64(n), true
	case float32:
		f := float64(n)
		if math.IsNaN(f) || math.IsInf(f, 0) || math.Trunc(f) != f || f < math.MinInt64 || f >= math.MaxInt64 {
			return 0, false
		}
		return int64(f), true
	case json.Number:
		parsed, err := n.Int64()
		return parsed, err == nil
	default:
		return 0, false
	}
}

type writeOnlyFieldCache struct {
	src     plugin.Source
	listed  bool
	summary map[string][]string
	loaded  map[string][]string
}

func (c *writeOnlyFieldCache) fieldsFor(ctx context.Context, pluginID string) ([]string, error) {
	if fields, ok := c.loaded[pluginID]; ok {
		return fields, nil
	}
	if c.src == nil {
		return nil, errors.New("orchestrator: nil plugin source")
	}
	if !c.listed {
		recs, err := c.src.ListPlugins(ctx)
		if err != nil {
			return nil, fmt.Errorf("resolve plugin secret metadata: %w", err)
		}
		c.summary = make(map[string][]string, len(recs))
		for _, r := range recs {
			if len(r.WriteOnlyFields) > 0 {
				c.summary[r.ID] = slices.Clone(r.WriteOnlyFields)
			}
		}
		c.listed = true
	}
	if fields, ok := c.summary[pluginID]; ok {
		if c.loaded == nil {
			c.loaded = make(map[string][]string)
		}
		c.loaded[pluginID] = fields
		return fields, nil
	}
	lp, err := c.src.LoadPlugin(ctx, pluginID)
	if err != nil {
		return nil, fmt.Errorf("resolve secret metadata for plugin %q: %w", pluginID, err)
	}
	if lp == nil || lp.Archive == nil || lp.Archive.Manifest == nil {
		return nil, fmt.Errorf("resolve secret metadata for plugin %q: empty manifest", pluginID)
	}
	fields := lp.Archive.Manifest.WriteOnlyFields()
	if c.loaded == nil {
		c.loaded = make(map[string][]string)
	}
	c.loaded[pluginID] = fields
	return fields, nil
}

func (o *Orchestrator) maskConfigSecrets(ctx context.Context, cfg config.Config) (config.Config, error) {
	cache := &writeOnlyFieldCache{src: o.opts.PluginSource}
	out := cfg
	out.Agents = slices.Clone(cfg.Agents)
	for i := range out.Agents {
		out.Agents[i].Channels = slices.Clone(out.Agents[i].Channels)
		for j := range out.Agents[i].Channels {
			p := &out.Agents[i].Channels[j]
			if len(p.Options) == 0 {
				continue
			}
			fields, err := cache.fieldsFor(ctx, p.PluginID)
			if err != nil {
				return config.Config{}, err
			}
			p.Options = config.MaskSecrets(p.Options, fields)
		}
		out.Agents[i].Harnesses = slices.Clone(out.Agents[i].Harnesses)
		for j := range out.Agents[i].Harnesses {
			p := &out.Agents[i].Harnesses[j]
			if len(p.Options) == 0 {
				continue
			}
			fields, err := cache.fieldsFor(ctx, p.PluginID)
			if err != nil {
				return config.Config{}, err
			}
			p.Options = config.MaskSecrets(p.Options, fields)
		}
	}
	out.Bridges = slices.Clone(cfg.Bridges)
	for i := range out.Bridges {
		p := &out.Bridges[i]
		if len(p.Options) == 0 {
			continue
		}
		fields, err := cache.fieldsFor(ctx, p.PluginID)
		if err != nil {
			return config.Config{}, err
		}
		p.Options = config.MaskSecrets(p.Options, fields)
	}
	return out, nil
}

func (o *Orchestrator) mergeConfigSecrets(ctx context.Context, cur, incoming config.Config) (config.Config, error) {
	cache := &writeOnlyFieldCache{src: o.opts.PluginSource}
	curAgents := make(map[string]config.AgentConfig, len(cur.Agents))
	for _, a := range cur.Agents {
		curAgents[a.ID] = a
	}
	curBridges := make(map[string]config.PluginConfig, len(cur.Bridges))
	for _, b := range cur.Bridges {
		curBridges[b.ID] = b
	}

	out := incoming
	out.Agents = slices.Clone(incoming.Agents)
	for i := range out.Agents {
		oldAgent, hasOld := curAgents[out.Agents[i].ID]
		oldChans := make(map[string]config.PluginConfig)
		oldHarns := make(map[string]config.PluginConfig)
		if hasOld {
			for _, c := range oldAgent.Channels {
				oldChans[c.ID] = c
			}
			for _, h := range oldAgent.Harnesses {
				oldHarns[h.ID] = h
			}
		}
		out.Agents[i].Channels = slices.Clone(out.Agents[i].Channels)
		for j := range out.Agents[i].Channels {
			p := &out.Agents[i].Channels[j]
			if prev, ok := oldChans[p.ID]; ok && prev.PluginID == p.PluginID && len(prev.Options) > 0 {
				fields, err := cache.fieldsFor(ctx, p.PluginID)
				if err != nil {
					return config.Config{}, err
				}
				p.Options = config.MergePreservingSecrets(prev.Options, p.Options, fields)
			}
		}
		out.Agents[i].Harnesses = slices.Clone(out.Agents[i].Harnesses)
		for j := range out.Agents[i].Harnesses {
			p := &out.Agents[i].Harnesses[j]
			if prev, ok := oldHarns[p.ID]; ok && prev.PluginID == p.PluginID && len(prev.Options) > 0 {
				fields, err := cache.fieldsFor(ctx, p.PluginID)
				if err != nil {
					return config.Config{}, err
				}
				p.Options = config.MergePreservingSecrets(prev.Options, p.Options, fields)
			}
		}
	}
	out.Bridges = slices.Clone(incoming.Bridges)
	for i := range out.Bridges {
		p := &out.Bridges[i]
		if prev, ok := curBridges[p.ID]; ok && prev.PluginID == p.PluginID && len(prev.Options) > 0 {
			fields, err := cache.fieldsFor(ctx, p.PluginID)
			if err != nil {
				return config.Config{}, err
			}
			p.Options = config.MergePreservingSecrets(prev.Options, p.Options, fields)
		}
	}
	return out, nil
}

func (o *Orchestrator) ensureBCCShim() (string, error) {
	binDir := filepath.Join(o.opts.HomeDir, "runtime", "bin")
	if err := os.MkdirAll(binDir, 0o700); err != nil {
		return "", err
	}
	bcnBin := strings.TrimSpace(o.opts.BCCBinaryPath)
	if bcnBin == "" {
		if exe, err := os.Executable(); err == nil {
			bcnBin = exe
		}
	}
	if bcnBin == "" {
		return binDir, nil
	}
	if runtime.GOOS == "windows" {
		shimPath := filepath.Join(binDir, "bcc.cmd")
		content := fmt.Sprintf("@echo off\r\n\"%s\" bcc %%*\r\n", bcnBin)
		if err := os.WriteFile(shimPath, []byte(content), 0o700); err != nil {
			return "", err
		}
		return binDir, nil
	}
	shimPath := filepath.Join(binDir, "bcc")
	escaped := strings.ReplaceAll(bcnBin, "'", `'\''`)
	content := fmt.Sprintf("#!/bin/sh\nexec '%s' bcc \"$@\"\n", escaped)
	if err := os.WriteFile(shimPath, []byte(content), 0o700); err != nil {
		return "", err
	}
	return binDir, nil
}

func pluginConfigsEqual(a, b config.PluginConfig) bool {
	if a.ID != b.ID || a.PluginID != b.PluginID || a.IsEnabled() != b.IsEnabled() {
		return false
	}
	ab, errA := json.Marshal(a.Options)
	bb, errB := json.Marshal(b.Options)
	if errA != nil || errB != nil {
		return false
	}
	return string(ab) == string(bb)
}
