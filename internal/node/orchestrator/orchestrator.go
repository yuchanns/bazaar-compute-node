package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"mime"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"
	"uuid"

	"github.com/yuchanns/spacenet"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bcc"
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
		opts.ConfigSource = &config.FileConfigSource{
			Store: config.NewFileStore(opts.HomeDir),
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

	events := bridge.NewEventBus()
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
		kvStore:       storage.NewPluginKVStore(opts.DBSource),
		agents:        make(map[string]*agentRuntime),
		bridges:       make(map[string]*bridgeSlot),
		notices:       make(map[string]string),
		shutdownCh:    make(chan struct{}),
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
	o.convStore.SetTimerWheel(o.wheel)

	o.remStore = reminder.NewStore(opts.DBSource, o.convStore)
	if opts.NowFunc != nil {
		o.remStore.SetClock(func() int64 { return opts.NowFunc().UnixMilli() })
	}
	o.remStore.SetAuditFunc(func(ctx context.Context, eventName, agentID, convID string, payload map[string]any) {
		_, _ = o.events.Publish(ctx, eventName, agentID, convID, "", payload)
	})
	o.remScheduler = reminder.NewScheduler(o.remStore, o.wheel, o.handleReminderWake)
	o.remScheduler.SetLogger(o.logger)
	if opts.RouteEnumerator != nil {
		o.remScheduler.SetRouteEnumerator(opts.RouteEnumerator)
	}

	o.quotaWatcher = NewQuotaWatcher(o)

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
	o.ipcServer.RegisterNoTimeout(bcc.MethodMessageSend, o.handleIPCMessageSend)
	o.remDispatcher = reminder.RegisterIPC(o.ipcServer, o.remStore)
	o.registerNodeIPC()
	o.registerBCCHTTP()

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

// ConversationStore exposes the orchestrator's conversation.Store.
func (o *Orchestrator) ConversationStore() *conversation.Store { return o.convStore }

// ReminderStore exposes the orchestrator's reminder.Store.
func (o *Orchestrator) ReminderStore() *reminder.Store { return o.remStore }

// EventBus exposes the orchestrator's audit EventBus.
func (o *Orchestrator) EventBus() *bridge.EventBus { return o.events }

// SpaceNet exposes the orchestrator's shared SpaceNet actor runtime.
func (o *Orchestrator) SpaceNet() *spacenet.Node { return o.spaceNet }

// ShutdownChan is closed when a graceful shutdown is requested via node.shutdown control RPC.
func (o *Orchestrator) ShutdownChan() <-chan struct{} { return o.shutdownCh }

// RequestShutdown signals the hosting process loop to perform a graceful shutdown.
func (o *Orchestrator) RequestShutdown() {
	if o == nil || o.shutdownCh == nil {
		return
	}
	o.shutdownOnce.Do(func() {
		close(o.shutdownCh)
	})
}

// Start starts IPC and schedulers, reconciles initial agents & bridges,
// and recovers unread messages.
func (o *Orchestrator) Start(ctx context.Context) error {
	if err := o.wheel.Start(); err != nil {
		return fmt.Errorf("orchestrator: start timerwheel: %w", err)
	}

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

	initialCfg, err := o.opts.ConfigSource.Load(runCtx)
	if err != nil {
		o.Stop(context.Background())
		return fmt.Errorf("orchestrator: load config: %w", err)
	}
	// Initial node startup isolates per-agent/channel/harness/bridge plugin failures so one broken
	// plugin degrades cleanly instead of aborting the whole node (0.3 test_isolation.py:41 parity).
	if err := o.applyConfig(runCtx, initialCfg, true); err != nil {
		o.Stop(context.Background())
		return fmt.Errorf("orchestrator: apply initial config: %w", err)
	}

	if err := o.remScheduler.Start(runCtx); err != nil {
		o.Stop(context.Background())
		return fmt.Errorf("orchestrator: start reminder scheduler: %w", err)
	}

	o.mu.Lock()
	o.ready = true
	o.mu.Unlock()

	o.recoverAllUnread(runCtx)

	_, _ = o.events.Publish(runCtx, "node.started", "", "", "", map[string]any{
		"version": o.hostVersion(),
		"runId":   o.events.RunID(),
	})
	o.healthWg.Go(func() {
		o.runNodeHealthLoop(runCtx)
	})
	return nil
}

func (o *Orchestrator) runNodeHealthLoop(ctx context.Context) {
	for {
		if err := o.wheel.Sleep(ctx, defaultNodeHealthInterval); err != nil {
			return
		}
		if ctx.Err() != nil {
			return
		}
		o.mu.RLock()
		ready := o.ready
		agentCount := len(o.agents)
		bridgeCount := len(o.bridges)
		o.mu.RUnlock()
		_, _ = o.events.Publish(ctx, "node.health", "", "", "", map[string]any{
			"version":     o.hostVersion(),
			"runId":       o.events.RunID(),
			"ready":       ready,
			"agentCount":  agentCount,
			"bridgeCount": bridgeCount,
		})
	}
}

// Stop gracefully drains in-flight commands, stops watchers/bridges/agents, and releases all resources.
func (o *Orchestrator) Stop(ctx context.Context) error {
	o.stopping.Store(true)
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

	if o.remScheduler != nil {
		o.remScheduler.Stop()
	}

	drainCtx, drainCancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	_ = o.drainMessageSends(drainCtx)
	_ = o.bccDispatcher.Drain(drainCtx)
	if o.remDispatcher != nil {
		_ = o.remDispatcher.Drain(drainCtx)
	}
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

	// Publish node.stopped BEFORE stopping bridges so Starlink/bridge plugins can flush the
	// shutdown event before their stop() hook executes (0.3 SL-H2 parity).
	_, _ = o.events.Publish(context.Background(), "node.stopped", "", "", "", map[string]any{
		"runId": o.events.RunID(),
	})

	if cancel != nil {
		cancel()
	}
	o.healthWg.Wait()

	stopCtx, stopCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer stopCancel()

	for _, bs := range bridges {
		if bs != nil && bs.adapter != nil {
			_ = bs.adapter.Stop(stopCtx)
		}
	}
	var firstErr error
	for _, ar := range agents {
		if err := o.stopAgentRuntime(stopCtx, ar); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	ipc.RemoveAdminEndpoint(o.opts.HomeDir)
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
	return firstErr
}

// ApplyConfig diffs nextCfg against currently running agents and bridges and reconciles live
// without restarting unchanged plugin instances. Removed/reconfigured channels and harnesses
// drain active turns before teardown.
func (o *Orchestrator) ApplyConfig(ctx context.Context, nextCfg config.Config) error {
	return o.applyConfig(ctx, nextCfg, false)
}

func (o *Orchestrator) applyConfig(ctx context.Context, nextCfg config.Config, isolateFaults bool) error {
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
	for id, ar := range o.agents {
		if _, keep := desiredAgents[id]; !keep {
			toRemoveAgents = append(toRemoveAgents, ar)
			delete(o.agents, id)
		}
	}
	o.mu.Unlock()

	var removeErrs []error
	for _, ar := range toRemoveAgents {
		if err := o.stopAgentRuntime(ctx, ar); err != nil {
			removeErrs = append(removeErrs, fmt.Errorf("stop agent %q: %w", ar.id, err))
		}
		o.quotaWatcher.InvalidateAgent(ar.id)
	}
	if err := errors.Join(removeErrs...); err != nil {
		return fmt.Errorf("orchestrator: remove agents: %w", err)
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
				// 0.3 parity (agent/registry.py restart): drain active turns/queues BEFORE tearing down
				// an agent on Mode/Sandbox hot-reload, keeping outbound routing intact until drain completes.
				ar.mu.Lock()
				for _, cs := range ar.channels {
					if cs != nil {
						cs.draining.Store(true)
					}
				}
				ar.mu.Unlock()
				o.drainAgentRuntime(ctx, ar)
				o.mu.Lock()
				delete(o.agents, ac.ID)
				o.mu.Unlock()
				if err := o.stopAgentRuntime(ctx, ar); err != nil {
					return fmt.Errorf("orchestrator: stop agent %q for restart: %w", ac.Name, err)
				}
				ar = nil
			}
		}
		if ar == nil {
			newAR, err := o.startAgentRuntime(runCtx, ac, isolateFaults)
			if err != nil {
				if isolateFaults && ctx.Err() == nil && runCtx.Err() == nil {
					o.logger.Error("agent failed to start during boot; isolating fault",
						slog.String("source", "orchestrator"),
						slog.String("agent_id", ac.ID),
						slog.String("agent_name", ac.Name),
						slog.String("error", err.Error()),
					)
					_, _ = o.events.Publish(runCtx, "agent.start.failed", ac.ID, "", "", map[string]any{
						"agentName": ac.Name,
						"error":     err.Error(),
					})
					continue
				}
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
			if err := o.reconcileAgentRuntime(runCtx, ar, ac, isolateFaults); err != nil {
				if isolateFaults && ctx.Err() == nil && runCtx.Err() == nil {
					o.logger.Error("agent reconcile failed during boot; isolating fault",
						slog.String("source", "orchestrator"),
						slog.String("agent_id", ac.ID),
						slog.String("agent_name", ac.Name),
						slog.String("error", err.Error()),
					)
					continue
				}
				return fmt.Errorf("orchestrator: reconcile agent %q: %w", ac.Name, err)
			}
		}
	}

	// 2. Reconcile bridges.
	if err := o.reconcileBridges(runCtx, migrated.Bridges); err != nil {
		return err
	}

	// Commit o.cfg only after reconciliation succeeds so a failed hot-reload never leaves
	// in-memory config out of sync with running plugin instances.
	o.mu.Lock()
	o.cfg = migrated
	o.mu.Unlock()

	_, _ = o.events.Publish(context.Background(), "config.applied", "", "", "", map[string]any{
		"revision": migrated.Revision,
		"agents":   len(migrated.Agents),
		"bridges":  len(migrated.Bridges),
	})
	return nil
}

func (o *Orchestrator) startAgentRuntime(ctx context.Context, ac config.AgentConfig, isolateFaults bool) (*agentRuntime, error) {
	wsDir := filepath.Join(o.opts.HomeDir, "workspaces", ac.ID)
	if err := os.MkdirAll(wsDir, 0o700); err != nil {
		return nil, err
	}
	if runtime.GOOS != "windows" {
		if err := os.Chmod(wsDir, 0o700); err != nil {
			return nil, err
		}
	}
	bccCommand, err := installAgentBCCWrapper(ac.ID, ac.Mode, wsDir)
	if err != nil {
		return nil, fmt.Errorf("install agent bcc wrapper: %w", err)
	}
	arCtx, cancel := context.WithCancel(ctx)
	ar := &agentRuntime{
		orch:            o,
		id:              ac.ID,
		workspaceDir:    wsDir,
		bccCommand:      bccCommand,
		startedAtMs:     o.now().UnixMilli(),
		ctx:             arCtx,
		cancel:          cancel,
		cfg:             ac,
		channels:        make(map[string]*channelSlot),
		failedChannels:  make(map[string]string),
		failedHarnesses: make(map[string]string),
		notified:        make(map[string]int64),
	}
	if err := o.reconcileWorkspaceAttachments(arCtx, ar); err != nil {
		if stopErr := o.stopAgentRuntime(context.Background(), ar); stopErr != nil {
			return nil, errors.Join(err, fmt.Errorf("cleanup after attachment reconcile failure: %w", stopErr))
		}
		return nil, fmt.Errorf("reconcile workspace attachments: %w", err)
	}
	if err := o.reconcileAgentRuntime(arCtx, ar, ac, isolateFaults); err != nil {
		if stopErr := o.stopAgentRuntime(context.Background(), ar); stopErr != nil {
			return nil, errors.Join(err, fmt.Errorf("cleanup after start failure: %w", stopErr))
		}
		return nil, err
	}
	return ar, nil
}

func (o *Orchestrator) reconcileAgentRuntime(ctx context.Context, ar *agentRuntime, ac config.AgentConfig, isolateFaults bool) error {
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
		failedHarnesses   = make(map[string]string)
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
			if isolateFaults && ctx.Err() == nil && ar.ctx.Err() == nil {
				o.logger.Error("harness plugin failed to start; isolating fault",
					slog.String("source", "orchestrator"),
					slog.String("agent_id", ar.id),
					slog.String("harness_id", hcfg.ID),
					slog.String("plugin_id", hcfg.PluginID),
					slog.String("error", err.Error()),
				)
				failedHarnesses[hcfg.ID] = err.Error()
				_, _ = o.events.Publish(ar.ctx, "harness.start.failed", ar.id, "", hcfg.PluginID, map[string]any{
					"harnessId": hcfg.ID,
					"error":     err.Error(),
				})
				continue
			}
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
	ar.failedHarnesses = failedHarnesses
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
		failedChannels   = make(map[string]string)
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
			if isolateFaults && ctx.Err() == nil && ar.ctx.Err() == nil {
				o.logger.Error("channel plugin failed to start; isolating fault",
					slog.String("source", "orchestrator"),
					slog.String("agent_id", ar.id),
					slog.String("channel_id", ccfg.ID),
					slog.String("plugin_id", ccfg.PluginID),
					slog.String("error", err.Error()),
				)
				failedChannels[ccfg.ID] = err.Error()
				_, _ = o.events.Publish(ar.ctx, "channel.start.failed", ar.id, "", ccfg.PluginID, map[string]any{
					"channelId": ccfg.ID,
					"error":     err.Error(),
				})
				continue
			}
			for _, started := range stagedChannels {
				started.stopping.Store(true)
				started.turnEvents.Close()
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
	type dupIdentityNotice struct {
		channelID   string
		duplicateID string
		pluginID    string
		identityID  string
	}
	var dupNotices []dupIdentityNotice
	ar.mu.Lock()
	for _, old := range retiringChannels {
		old.draining.Store(true)
	}
	for _, cs := range stagedChannels {
		ar.channels[cs.cfg.ID] = cs
	}
	// Check duplicate bot identities across all live channels after staging completes, since
	// plugins commonly emit "connected" synchronously during Connect() before entering ar.channels.
	seenIdentities := make(map[string]string, len(ar.channels))
	liveIDs := make([]string, 0, len(ar.channels))
	for id, cs := range ar.channels {
		if cs != nil && !cs.stopping.Load() && !cs.draining.Load() {
			liveIDs = append(liveIDs, id)
		}
	}
	slices.Sort(liveIDs)
	for _, id := range liveIDs {
		cs := ar.channels[id]
		if cs.identity == nil || strings.TrimSpace(cs.identity.ID) == "" {
			continue
		}
		key := cs.cfg.PluginID + "\x00" + strings.TrimSpace(cs.identity.ID)
		if firstID, dup := seenIdentities[key]; dup {
			dupNotices = append(dupNotices, dupIdentityNotice{
				channelID:   cs.cfg.ID,
				duplicateID: firstID,
				pluginID:    cs.cfg.PluginID,
				identityID:  strings.TrimSpace(cs.identity.ID),
			})
		} else {
			seenIdentities[key] = cs.cfg.ID
		}
	}
	ar.failedChannels = failedChannels
	ar.cfg = ac
	ar.mu.Unlock()
	o.updateAgentActorConfig(ctx, ar.id, ac.IdleTimeoutSeconds)
	for _, dn := range dupNotices {
		dupErr := fmt.Sprintf("duplicate bot identity %q already connected on channel %q", dn.identityID, dn.duplicateID)
		o.logger.Warn("duplicate channel bot identity detected for agent",
			slog.String("source", "orchestrator"),
			slog.String("agent_id", ar.id),
			slog.String("channel_id", dn.channelID),
			slog.String("duplicate_channel_id", dn.duplicateID),
			slog.String("plugin_id", dn.pluginID),
			slog.String("identity_id", dn.identityID),
		)
		o.activity.ObserveChannelFailed(ar.id, dn.channelID, "channel.duplicate_identity", dupErr)
		_, _ = o.events.Publish(ctx, "channel.error", ar.id, "", dn.pluginID, map[string]any{
			"channelId":          dn.channelID,
			"duplicateChannelId": dn.duplicateID,
			"identityId":         dn.identityID,
			"error":              dupErr,
		})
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
		o.cancelPendingApprovalsForChannel(ar.id, old.cfg.ID, old.gen, "channel_stopped")
		old.turnEvents.Close()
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

func (o *Orchestrator) drainAgentRuntime(ctx context.Context, ar *agentRuntime) {
	if ar == nil {
		return
	}
	deadline := time.NewTimer(defaultHotReloadDrainTimeout)
	defer deadline.Stop()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		snap := o.snapshotAgentActors(ctx, ar.id)
		if !snap.busy && len(snap.turns) == 0 {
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

func (o *Orchestrator) cancelPendingApprovalsForChannel(agentID, channelID string, channelGen uint64, reason string) {
	o.approvalsMu.Lock()
	var toCancel []*pendingApproval
	for id, pa := range o.approvals {
		if pa.agentID == agentID && (channelID == "" || pa.channelID == channelID) && (channelGen == 0 || pa.channelGen == channelGen) {
			toCancel = append(toCancel, pa)
			delete(o.approvals, id)
		}
	}
	o.approvalsMu.Unlock()
	for _, pa := range toCancel {
		pa.resolve(approvalDecision{approved: false, reason: reason})
	}
}

func (o *Orchestrator) cancelPendingApprovalsForSession(agentID, sessionID, reason string) {
	if strings.TrimSpace(sessionID) == "" {
		return
	}
	o.approvalsMu.Lock()
	var toCancel []*pendingApproval
	for id, pa := range o.approvals {
		if pa.agentID == agentID && pa.sessionID == sessionID {
			toCancel = append(toCancel, pa)
			delete(o.approvals, id)
		}
	}
	o.approvalsMu.Unlock()
	for _, pa := range toCancel {
		pa.resolve(approvalDecision{approved: false, reason: reason})
	}
}

func (o *Orchestrator) stopAgentRuntime(ctx context.Context, ar *agentRuntime) error {
	if ar == nil {
		return nil
	}
	o.cancelPendingApprovalsForChannel(ar.id, "", 0, "channel_stopped")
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

	var errs []error
	for _, cs := range chans {
		if cs != nil {
			cs.turnEvents.Close()
		}
		if cs != nil && cs.adapter != nil {
			dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			if err := cs.adapter.Disconnect(dctx); err != nil {
				errs = append(errs, fmt.Errorf("disconnect channel %q: %w", cs.cfg.ID, err))
			}
			cancel()
		}
	}
	for _, hs := range harns {
		o.quotaWatcher.InvalidateAdapter(ar.id, hs.cfg.ID, hs.adapter)
		o.kernel.unregisterSlot(hs)
		if hs != nil && hs.adapter != nil {
			if err := hs.adapter.Stop(); err != nil {
				errs = append(errs, fmt.Errorf("stop harness %q: %w", hs.cfg.ID, err))
			}
		}
	}
	if err := removeAgentBCCWrapper(ar.bccCommand); err != nil {
		o.logger.Error("failed to remove agent bcc wrapper",
			slog.String("source", "orchestrator"),
			slog.String("agent_id", ar.id),
			slog.String("path", ar.bccCommand),
			slog.String("error", err.Error()),
		)
		errs = append(errs, err)
	}
	return errors.Join(errs...)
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
	if ar.bccCommand != "" {
		overrides := make(map[string]string, len(loaded.ExecOverrides)+1)
		maps.Copy(overrides, loaded.ExecOverrides)
		if strings.TrimSpace(overrides["bcc"]) == "" {
			bccTarget := ar.bccCommand
			if runtime.GOOS == "windows" && strings.HasSuffix(strings.ToLower(bccTarget), ".cmd") {
				bccTarget = strings.TrimSuffix(bccTarget, filepath.Ext(bccTarget)) + ".ps1"
			}
			overrides["bcc"] = bccTarget
		}
		cloned := *loaded
		cloned.ExecOverrides = overrides
		loaded = &cloned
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
		OnError: func(err error) {
			if err == nil {
				return
			}
			o.logger.Error("harness plugin background task error",
				slog.String("source", "orchestrator"),
				slog.String("agent_id", ar.id),
				slog.String("harness_id", cfg.ID),
				slog.String("plugin_id", cfg.PluginID),
				slog.String("error", err.Error()),
			)
			_, _ = o.events.Publish(context.Background(), "plugin.task.error", ar.id, "", cfg.PluginID, map[string]any{
				"kind":       "harness",
				"instanceId": instID,
				"slotId":     cfg.ID,
				"error":      err.Error(),
			})
		},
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
		OnError: func(err error) {
			if err == nil {
				return
			}
			o.logger.Error("channel plugin background task error",
				slog.String("source", "orchestrator"),
				slog.String("agent_id", ar.id),
				slog.String("channel_id", cfg.ID),
				slog.String("plugin_id", cfg.PluginID),
				slog.String("error", err.Error()),
			)
			o.activity.ObserveChannelFailed(ar.id, cfg.ID, "plugin.task.error", err.Error())
			_, _ = o.events.Publish(context.Background(), "plugin.task.error", ar.id, "", cfg.PluginID, map[string]any{
				"kind":       "channel",
				"instanceId": instID,
				"slotId":     cfg.ID,
				"error":      err.Error(),
			})
		},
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
		gen:        o.kernel.nextID(),
		cfg:        cfg,
		adapter:    ad,
		turnEvents: newTurnEventDispatcher(ad),
	}
	if err := ad.Connect(ctx, func(ev channel.InboundEvent) {
		o.handleChannelEvent(ar, slot, ev)
	}); err != nil {
		slot.turnEvents.Close()
		_ = ad.Disconnect(context.Background())
		return nil, err
	}
	return slot, nil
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
		OnError: func(err error) {
			if err == nil {
				return
			}
			o.logger.Error("bridge plugin background task error",
				slog.String("source", "orchestrator"),
				slog.String("bridge_id", cfg.ID),
				slog.String("plugin_id", cfg.PluginID),
				slog.String("error", err.Error()),
			)
			_, _ = o.events.Publish(context.Background(), "plugin.task.error", "", "", cfg.PluginID, map[string]any{
				"kind":       "bridge",
				"instanceId": instID,
				"slotId":     cfg.ID,
				"error":      err.Error(),
			})
		},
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
	// While a channel is draining during hot reload or the node is stopping, ignore new
	// inbound messages/reconnects but still accept interaction_response callbacks for open
	// approval prompts on in-flight turns.
	if (slot.draining.Load() || o.stopping.Load()) && ev.Type != "interaction_response" {
		return
	}
	routeMeta := storage.RouteMetaFromAnyMap(ev.Meta)
	ctx := storage.WithRouteMeta(ar.ctx, routeMeta)
	switch ev.Type {
	case "connected":
		var duplicateWith string
		ar.mu.Lock()
		if ev.Identity != nil {
			cp := *ev.Identity
			slot.identity = &cp
			if id := strings.TrimSpace(cp.ID); id != "" {
				for otherID, other := range ar.channels {
					if other == nil || other == slot || otherID == slot.cfg.ID || other.stopping.Load() || other.draining.Load() || other.cfg.PluginID != slot.cfg.PluginID {
						continue
					}
					if other.identity != nil && strings.TrimSpace(other.identity.ID) == id {
						duplicateWith = otherID
						break
					}
				}
			}
		}
		ar.mu.Unlock()
		if duplicateWith != "" {
			dupErr := fmt.Sprintf("duplicate bot identity %q already connected on channel %q", strings.TrimSpace(ev.Identity.ID), duplicateWith)
			o.logger.Warn("duplicate channel bot identity detected for agent",
				slog.String("source", "orchestrator"),
				slog.String("agent_id", ar.id),
				slog.String("channel_id", slot.cfg.ID),
				slog.String("duplicate_channel_id", duplicateWith),
				slog.String("plugin_id", slot.cfg.PluginID),
				slog.String("identity_id", strings.TrimSpace(ev.Identity.ID)),
			)
			o.activity.ObserveChannelFailed(ar.id, slot.cfg.ID, "channel.duplicate_identity", dupErr)
			_, _ = o.events.Publish(ctx, "channel.error", ar.id, "", slot.cfg.PluginID, map[string]any{
				"channelId":          slot.cfg.ID,
				"duplicateChannelId": duplicateWith,
				"identityId":         strings.TrimSpace(ev.Identity.ID),
				"error":              dupErr,
			})
			return
		}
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
		_, _ = o.events.Publish(ctx, "channel.inbound.persisted", ar.id, rec.Conversation.ID, slot.cfg.PluginID, map[string]any{
			"channelId":      slot.cfg.ID,
			"conversationId": rec.Conversation.ID,
			"messageId":      rec.Message.ID,
			"target":         rec.Conversation.Target,
			"reviewStatus":   rec.Conversation.ReviewStatus,
			"senderId":       rec.Message.SenderID,
			"senderHandle":   rec.Message.SenderHandle,
		})

		if rec.Conversation.ReviewStatus != conversation.ReviewApproved {
			for _, att := range rec.Message.Attachments {
				if att.Status == "downloading" {
					_ = o.convStore.UpdateAttachment(ctx, att.ID, "failed", "", att.SizeBytes, att.SHA256, "Attachment download requires an approved conversation.")
					if o.attStore != nil && att.AttachmentID != "" {
						_ = o.attStore.Delete(att.AttachmentID)
					}
				}
			}
			if rec.ShouldReviewReply {
				replyText := reviewReplyCfg
				if val, ok, gerr := o.convStore.GetSetting(ctx, ar.id, "review.reply"); gerr == nil && ok {
					replyText = val
				}
				if strings.TrimSpace(replyText) != "" {
					ar.wg.Go(func() {
						o.sendReviewReplyWithRetry(ctx, ar, slot, rec.Conversation.DeliveryTarget(), rec.Conversation.Kind, rec.Message.ProviderMsgID, replyText)
					})
				}
			}
			return
		}

		// Approved conversation: download (F17) and materialize attachments into agent workspace (F18).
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

var reSafeAttachmentSuffix = regexp.MustCompile(`^\.[A-Za-z0-9]{1,10}$`)

// reconcileWorkspaceAttachments removes unreferenced UUID-named attachments and interrupted
// `.bcn-*.part` temp files under `<workspace>/attachments` on agent bind (0.3 parity, F18).
func (o *Orchestrator) reconcileWorkspaceAttachments(ctx context.Context, ar *agentRuntime) error {
	if ar == nil || o.convStore == nil {
		return nil
	}
	root := filepath.Join(ar.workspaceDir, "attachments")
	if err := os.MkdirAll(root, 0o700); err != nil {
		return err
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	referenced := make(map[string]struct{})
	if o.opts.RouteEnumerator != nil && len(storage.RouteMetaFromContext(ctx)) == 0 {
		routes, err := o.opts.RouteEnumerator(ctx)
		if err != nil {
			return err
		}
		for _, meta := range routes {
			refs, err := o.convStore.ListReferencedAttachmentPaths(storage.WithRouteMeta(ctx, meta), ar.id)
			if err != nil {
				return err
			}
			for _, p := range refs {
				referenced[p] = struct{}{}
			}
		}
	} else {
		refs, err := o.convStore.ListReferencedAttachmentPaths(ctx, ar.id)
		if err != nil {
			return err
		}
		for _, p := range refs {
			referenced[p] = struct{}{}
		}
	}
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			continue
		}
		name := entry.Name()
		isTempPart := strings.HasPrefix(name, ".bcn-") && strings.HasSuffix(name, ".part")
		if !isTempPart {
			stem := strings.TrimSuffix(name, filepath.Ext(name))
			if _, parseErr := uuid.Parse(stem); parseErr != nil {
				continue
			}
		}
		if _, ok := referenced["attachments/"+name]; ok {
			continue
		}
		if err := os.Remove(filepath.Join(root, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

func attachmentSuffix(name, mediaType string) string {
	ext := filepath.Ext(name)
	if reSafeAttachmentSuffix.MatchString(ext) {
		return strings.ToLower(ext)
	}
	mt := strings.ToLower(strings.TrimSpace(strings.Split(mediaType, ";")[0]))
	if mt == "" || strings.HasSuffix(mt, "/octet-stream") {
		return ""
	}
	if exts, err := mime.ExtensionsByType(mt); err == nil {
		for _, guessed := range exts {
			if reSafeAttachmentSuffix.MatchString(guessed) {
				return strings.ToLower(guessed)
			}
		}
	}
	return ""
}

func (o *Orchestrator) materializeAttachments(ctx context.Context, ar *agentRuntime, msg *conversation.Message) {
	if msg == nil || len(msg.Attachments) == 0 || o.attStore == nil {
		return
	}
	// 0.3 parity (loop.py:573-576, F17/F18): download/materialize multiple attachments on the same
	// message concurrently after approval, writing to workspace/attachments/<attachment_id><suffix>.
	var wg sync.WaitGroup
	for i := range msg.Attachments {
		att := &msg.Attachments[i]
		if att.Status == "ready" && att.LocalPath != "" {
			continue
		}
		if att.Status != "" && att.Status != "downloading" {
			continue
		}
		if att.AttachmentID == "" && len(att.RemoteRef) == 0 {
			continue
		}
		wg.Go(func() {
			o.materializeSingleAttachment(ctx, ar, msg, att)
		})
	}
	wg.Wait()
}

func (o *Orchestrator) materializeSingleAttachment(ctx context.Context, ar *agentRuntime, msg *conversation.Message, att *conversation.Attachment) {
	attKey := att.ID
	if attKey == "" {
		attKey = att.AttachmentID
	}
	// Deduplicate concurrent materialization of the same attachment (e.g. live inbound
	// overlapping reconnect unread recovery) while preserving parallelism across distinct attachments.
	for {
		done := make(chan struct{})
		if existing, loaded := o.attInFlight.LoadOrStore(attKey, done); loaded {
			select {
			case <-existing.(chan struct{}):
			case <-ctx.Done():
				return
			}
			if cur, ok, gerr := o.convStore.GetAttachment(ctx, attKey); gerr == nil && ok {
				*att = cur
				if cur.Status == "ready" && cur.LocalPath != "" {
					return
				}
				if cur.Status != "" && cur.Status != "downloading" {
					return
				}
			}
			continue
		}
		defer func() {
			o.attInFlight.Delete(attKey)
			close(done)
		}()
		break
	}

	// Recheck durable state after acquiring the per-attachment slot in case another worker
	// already materialized and deleted the opaque source before we entered.
	if cur, ok, gerr := o.convStore.GetAttachment(ctx, attKey); gerr == nil && ok {
		*att = cur
		if cur.Status == "ready" && cur.LocalPath != "" {
			return
		}
		if cur.Status != "" && cur.Status != "downloading" {
			return
		}
	}

	// Lazy download after conversation approval (0.3 parity, F17).
	if att.AttachmentID == "" && len(att.RemoteRef) > 0 {
		conv, gerr := o.convStore.GetConversation(ctx, ar.id, msg.ConversationID)
		if gerr != nil || conv == nil {
			errMsg := "conversation not found for attachment download"
			if gerr != nil {
				errMsg = gerr.Error()
			}
			att.Status = "failed"
			att.ErrorReason = errMsg
			_ = o.convStore.UpdateAttachment(ctx, att.ID, "failed", "", att.SizeBytes, att.SHA256, att.ErrorReason)
			return
		}
		var ad *channel.Adapter
		ar.mu.Lock()
		if slot, ok := ar.channels[conv.ChannelID]; ok && slot != nil {
			ad = slot.adapter
		}
		ar.mu.Unlock()
		if ad == nil {
			att.Status = "failed"
			att.ErrorReason = fmt.Sprintf("channel %q is not connected", conv.ChannelID)
			_ = o.convStore.UpdateAttachment(ctx, att.ID, "failed", "", att.SizeBytes, att.SHA256, att.ErrorReason)
			return
		}
		dlRes, dlErr := ad.DownloadAttachment(ctx, channel.InboundAttachment{
			AttachmentID: att.ID,
			Ordinal:      att.Ordinal,
			Kind:         att.Kind,
			Filename:     att.Filename,
			ContentType:  att.ContentType,
			RemoteRef:    att.RemoteRef,
		}, conv.DeliveryTarget())
		if dlErr != nil || strings.TrimSpace(dlRes.AttachmentID) == "" {
			errMsg := "attachment download failed"
			if dlErr != nil {
				errMsg = dlErr.Error()
			} else if dlRes.ErrorReason != "" {
				errMsg = dlRes.ErrorReason
			}
			att.Status = "failed"
			att.ErrorReason = errMsg
			_ = o.convStore.UpdateAttachment(ctx, att.ID, "failed", "", att.SizeBytes, att.SHA256, errMsg)
			return
		}
		att.AttachmentID = dlRes.AttachmentID
		if att.Filename == "" && dlRes.Filename != "" {
			att.Filename = dlRes.Filename
		}
		if att.ContentType == "" && dlRes.ContentType != "" {
			att.ContentType = dlRes.ContentType
		}
	}

	rc, meta, err := o.attStore.Open(att.AttachmentID)
	if err != nil {
		if cur, ok, gerr := o.convStore.GetAttachment(ctx, attKey); gerr == nil && ok && cur.Status == "ready" && cur.LocalPath != "" {
			*att = cur
			return
		}
		att.Status = "failed"
		att.ErrorReason = err.Error()
		_ = o.convStore.UpdateAttachment(ctx, att.ID, "failed", "", att.SizeBytes, att.SHA256, att.ErrorReason)
		return
	}
	// Match 0.3 messages/node/attachments.py (F18): write `<workspace>/attachments/<attachment_id><suffix>`
	// via `.bcn-*.part` temp file + fsync + fstat size verification + atomic rename + 0600 chmod.
	rootDir := filepath.Join(ar.workspaceDir, "attachments")
	if err := os.MkdirAll(rootDir, 0o700); err != nil {
		rc.Close()
		att.Status = "failed"
		att.ErrorReason = err.Error()
		_ = o.convStore.UpdateAttachment(ctx, att.ID, "failed", "", att.SizeBytes, att.SHA256, att.ErrorReason)
		return
	}
	nameForExt := att.Filename
	if strings.TrimSpace(nameForExt) == "" {
		nameForExt = meta.Filename
	}
	mediaType := att.ContentType
	if strings.TrimSpace(mediaType) == "" {
		mediaType = meta.ContentType
	}
	stem := att.ID
	if strings.TrimSpace(stem) == "" {
		stem = att.AttachmentID
	}
	fileName := stem + attachmentSuffix(nameForExt, mediaType)
	dstPath := filepath.Join(rootDir, fileName)
	tmpFile, err := os.CreateTemp(rootDir, ".bcn-*.part")
	if err != nil {
		rc.Close()
		att.Status = "failed"
		att.ErrorReason = err.Error()
		_ = o.convStore.UpdateAttachment(ctx, att.ID, "failed", "", att.SizeBytes, att.SHA256, att.ErrorReason)
		return
	}
	tmpPath := tmpFile.Name()
	written, stageErr := io.Copy(tmpFile, rc)
	rc.Close()
	if stageErr == nil {
		stageErr = tmpFile.Sync()
	}
	if stageErr == nil {
		if st, statErr := tmpFile.Stat(); statErr != nil {
			stageErr = statErr
		} else if st.Size() != written {
			stageErr = fmt.Errorf("attachment write size mismatch: expected %d, got %d", written, st.Size())
		}
	}
	closeErr := tmpFile.Close()
	if stageErr == nil {
		stageErr = closeErr
	}
	if stageErr != nil {
		_ = os.Remove(tmpPath)
		att.Status = "failed"
		att.ErrorReason = stageErr.Error()
		_ = o.convStore.UpdateAttachment(ctx, att.ID, "failed", "", att.SizeBytes, att.SHA256, att.ErrorReason)
		return
	}
	if renameErr := os.Rename(tmpPath, dstPath); renameErr != nil {
		_ = os.Remove(tmpPath)
		att.Status = "failed"
		att.ErrorReason = renameErr.Error()
		_ = o.convStore.UpdateAttachment(ctx, att.ID, "failed", "", att.SizeBytes, att.SHA256, att.ErrorReason)
		return
	}
	if runtime.GOOS != "windows" {
		if chmodErr := os.Chmod(dstPath, 0o600); chmodErr != nil {
			_ = os.Remove(dstPath)
			att.Status = "failed"
			att.ErrorReason = chmodErr.Error()
			_ = o.convStore.UpdateAttachment(ctx, att.ID, "failed", "", att.SizeBytes, att.SHA256, att.ErrorReason)
			return
		}
	}
	relPath := "attachments/" + fileName
	att.Status = "ready"
	att.LocalPath = relPath
	att.SizeBytes = written
	if meta.SHA256 != "" {
		att.SHA256 = meta.SHA256
	}
	att.ErrorReason = ""
	if updErr := o.convStore.UpdateAttachment(ctx, att.ID, "ready", relPath, written, att.SHA256, ""); updErr == nil {
		_ = o.attStore.Delete(att.AttachmentID)
	}
}

func (o *Orchestrator) sendReviewReplyWithRetry(ctx context.Context, ar *agentRuntime, slot *channelSlot, target, targetKind, replyToID, body string) {
	meta := storage.RouteMetaToAnyMap(storage.RouteMetaFromContext(ctx))
	if meta == nil {
		meta = make(map[string]any, 1)
	}
	meta["reviewReply"] = true
	req := channel.SendRequest{
		Target:     target,
		TargetKind: targetKind,
		Body:       body,
		ReplyToID:  replyToID,
		Meta:       meta,
	}
	res, err := channel.SendWithRetry(ctx, o.wheel, channel.LongRetryPolicy(), req, func(aCtx context.Context, aReq channel.SendRequest) (channel.SendResult, error) {
		ar.mu.Lock()
		ad := slot.adapter
		stopping := slot.stopping.Load()
		ar.mu.Unlock()
		if ad == nil || stopping {
			return channel.SendResult{Status: "failed", Error: "channel stopping"}, &channel.SendFailedError{
				Message:   "channel stopping",
				Retryable: false,
			}
		}
		return ad.Send(aCtx, aReq)
	})
	payload := map[string]any{
		"channelId": slot.cfg.ID,
		"target":    target,
		"status":    res.Status,
	}
	if err != nil {
		payload["error"] = err.Error()
	}
	_, _ = o.events.Publish(ctx, "channel.review.replied", ar.id, "", slot.cfg.PluginID, payload)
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
	publishDeliveryAudit := func(d conversation.TargetDeliveryOutcome) {
		deliveryState := strings.TrimSpace(d.Status)
		if deliveryState == "" {
			deliveryState = conversation.DeliveryFailed
		}
		actorScope := d.ConversationID
		if actorScope == "" {
			actorScope = claims.ActorID
		}
		auditBody := d.Body
		if auditBody == "" && !p.SendDraft {
			auditBody = p.Body
		}
		auditReplyTo := d.ReplyToID
		if auditReplyTo == "" && !p.SendDraft {
			auditReplyTo = p.ReplyToID
		}
		payload := map[string]any{
			"conversationId": d.ConversationID,
			"channelId":      d.ChannelID,
			"target":         d.Target,
			"deliveryState":  deliveryState,
			"messageId":      d.MessageID,
			"providerIds":    d.ProviderIDs,
			"replyToId":      auditReplyTo,
			"body":           auditBody,
		}
		if len(d.Attachments) > 0 {
			attMeta := make([]map[string]any, 0, len(d.Attachments))
			for _, a := range d.Attachments {
				attMeta = append(attMeta, map[string]any{
					"filename":     a.Filename,
					"contentType":  a.ContentType,
					"sizeBytes":    a.SizeBytes,
					"relativePath": a.RelativePath,
					"sha256":       a.SHA256,
				})
			}
			payload["attachments"] = attMeta
			payload["attachmentCount"] = len(d.Attachments)
		} else if len(p.AttachmentPaths) > 0 {
			payload["attachmentCount"] = len(p.AttachmentPaths)
		}
		if d.ErrorCode != "" {
			payload["code"] = d.ErrorCode
		}
		if d.ErrorMessage != "" {
			payload["error"] = d.ErrorMessage
		}
		_, _ = o.events.Publish(ctx, "channel.outbound."+deliveryState, claims.AgentID, actorScope, "", payload)
		toolPayload := map[string]any{
			"kind":      "tool_call",
			"operation": "bcc.message.send",
			"status":    deliveryState,
			"arguments": map[string]any{
				"conversationId": d.ConversationID,
				"channelId":      d.ChannelID,
				"target":         d.Target,
				"messageId":      d.MessageID,
				"delivery_state": deliveryState,
			},
		}
		if d.ErrorCode != "" {
			toolPayload["code"] = d.ErrorCode
		}
		if d.ErrorMessage != "" {
			toolPayload["error"] = d.ErrorMessage
		}
		_, _ = o.events.Publish(ctx, "tool.bcc.message.send."+deliveryState, claims.AgentID, actorScope, "", toolPayload)
		if deliveryState == conversation.DeliverySent || deliveryState == conversation.DeliveryQueued {
			_, _ = o.events.Publish(ctx, "message.sent", claims.AgentID, actorScope, "", map[string]any{
				"conversationId": d.ConversationID,
				"channelId":      d.ChannelID,
				"target":         d.Target,
				"status":         deliveryState,
				"messageId":      d.MessageID,
			})
		}
	}

	if err != nil {
		// 0.3 I03 / R04 parity (service.py:842-899, 936-977): publish one correlated audit pair per
		// attempted target delivery (and do not misclassify pre-send parameter validation errors as
		// channel delivery failures when no target transport was attempted).
		if cmdErr, ok := errors.AsType[*conversation.CommandError](err); ok {
			if len(cmdErr.Deliveries) > 0 {
				for _, d := range cmdErr.Deliveries {
					publishDeliveryAudit(d)
				}
			} else if cmdErr.Code == "SEND_FAILED" || cmdErr.Code == "SEND_PARTIAL" || cmdErr.Code == "SEND_UNKNOWN" {
				deliveryState := conversation.DeliveryFailed
				switch cmdErr.Code {
				case "SEND_PARTIAL":
					deliveryState = conversation.DeliveryPartial
				case "SEND_UNKNOWN":
					deliveryState = conversation.DeliveryUnknown
				}
				publishDeliveryAudit(conversation.TargetDeliveryOutcome{
					Target:       p.Target,
					Status:       deliveryState,
					ErrorCode:    cmdErr.Code,
					ErrorMessage: cmdErr.Message,
				})
			}
			return nil, &ipc.RPCError{
				Code:       cmdErr.Code,
				Message:    cmdErr.Message,
				DraftSaved: cmdErr.DraftSaved,
				NextAction: cmdErr.NextAction,
			}
		}
		if rpcErr, ok := errors.AsType[*ipc.RPCError](err); ok {
			return nil, rpcErr
		}
		return nil, &ipc.RPCError{Code: "COMMAND_FAILED", Message: err.Error()}
	}
	if outcome != nil {
		if outcome.Status == "freshness_hold" && outcome.FreshnessHold != nil {
			hold := outcome.FreshnessHold
			_, _ = o.events.Publish(ctx, "bcc.send.freshness_hold", claims.AgentID, hold.ConversationID, "", map[string]any{
				"target":              hold.Target,
				"snapshot_seq":        hold.SnapshotSeq,
				"current_inbound_seq": hold.CurrentInboundSeq,
				"shown":               len(hold.Messages),
				"total":               hold.NewerTotal,
				"draft_replaced":      hold.DraftReplaced,
			})
			_, _ = o.events.Publish(ctx, "tool.bcc.message.send.freshness_hold", claims.AgentID, hold.ConversationID, "", map[string]any{
				"kind":      "tool_call",
				"operation": "bcc.message.send",
				"status":    "freshness_hold",
				"arguments": map[string]any{
					"target":         hold.Target,
					"shown":          len(hold.Messages),
					"total":          hold.NewerTotal,
					"draft_replaced": hold.DraftReplaced,
				},
			})
		} else if len(outcome.Deliveries) > 0 {
			for _, d := range outcome.Deliveries {
				publishDeliveryAudit(d)
			}
		} else {
			deliveryState := strings.TrimSpace(outcome.Status)
			if deliveryState == "" {
				deliveryState = conversation.DeliverySent
			}
			publishDeliveryAudit(conversation.TargetDeliveryOutcome{
				Target:      outcome.Target,
				Status:      deliveryState,
				MessageID:   outcome.MessageID,
				ProviderIDs: outcome.ProviderIDs,
			})
		}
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
			req.Meta = storage.RouteMetaToAnyMap(meta)
		}
	}
	// Stream any workspace attachments through DiskAttachmentStore so Lua channel plugins upload via opaque attachmentIds,
	// verifying original validated SizeBytes/SHA256 (0.3 parity, F19) without an artificial 64 MiB cap,
	// and remove temporary staged copies once the send attempt finishes.
	var stagedIDs []string
	if t.orch.attStore != nil && (len(req.Attachments) > 0 || len(req.AttachmentPaths) > 0) {
		defer func() {
			for _, id := range stagedIDs {
				_ = t.orch.attStore.Delete(id)
			}
		}()
		if len(req.Attachments) > 0 {
			staged := make([]channel.OutboundAttachment, len(req.Attachments))
			copy(staged, req.Attachments)
			stagedIDs = make([]string, 0, len(staged))
			for i := range staged {
				att := &staged[i]
				f, err := os.Open(att.AbsPath)
				if err != nil {
					return channel.SendResult{Status: "failed", Error: err.Error()}, err
				}
				name := att.Filename
				if strings.TrimSpace(name) == "" {
					name = filepath.Base(att.AbsPath)
				}
				meta, putErr := t.orch.attStore.PutStream(ctx, name, att.ContentType, f, 0)
				f.Close()
				if putErr != nil {
					return channel.SendResult{Status: "failed", Error: putErr.Error()}, putErr
				}
				stagedIDs = append(stagedIDs, meta.ID)
				if att.SizeBytes >= 0 && meta.Size != att.SizeBytes {
					err := fmt.Errorf("attachment %q size changed before upload: expected %d, got %d", name, att.SizeBytes, meta.Size)
					return channel.SendResult{Status: "failed", Error: err.Error()}, err
				}
				if att.SHA256 != "" && !strings.EqualFold(meta.SHA256, att.SHA256) {
					err := fmt.Errorf("attachment %q sha256 changed before upload: expected %s, got %s", name, att.SHA256, meta.SHA256)
					return channel.SendResult{Status: "failed", Error: err.Error()}, err
				}
				att.AttachmentID = meta.ID
			}
			req.Attachments = staged
			req.AttachmentIDs = append(req.AttachmentIDs, stagedIDs...)
		} else {
			stagedIDs = make([]string, 0, len(req.AttachmentPaths))
			for _, p := range req.AttachmentPaths {
				f, err := os.Open(p)
				if err != nil {
					return channel.SendResult{Status: "failed", Error: err.Error()}, err
				}
				meta, putErr := t.orch.attStore.PutStream(ctx, filepath.Base(p), "", f, 0)
				f.Close()
				if putErr != nil {
					return channel.SendResult{Status: "failed", Error: putErr.Error()}, putErr
				}
				stagedIDs = append(stagedIDs, meta.ID)
			}
			req.AttachmentIDs = append(req.AttachmentIDs, stagedIDs...)
		}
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
	o.ipcServer.RegisterNoTimeout("node.version", func(_ context.Context, _ ipc.SessionClaims, _ json.RawMessage) (any, error) {
		return map[string]any{"version": o.hostVersion()}, nil
	})
	o.ipcServer.RegisterNoTimeout("control.call", func(ctx context.Context, claims ipc.SessionClaims, raw json.RawMessage) (any, error) {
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

// SetNotice sets or updates an in-memory host notice piggybacked onto the next inbox notice
// delivered to each agent session. Each distinct non-empty text for key is shown at most once
// per session; setting an empty text clears any active notice for key.
func (o *Orchestrator) SetNotice(key, text string) {
	k := strings.TrimSpace(key)
	if k == "" {
		return
	}
	t := strings.TrimSpace(text)
	o.noticeMu.Lock()
	if t == "" {
		delete(o.notices, k)
	} else {
		if o.notices == nil {
			o.notices = make(map[string]string)
		}
		o.notices[k] = t
	}
	o.noticeMu.Unlock()
}

// pendingNotices returns newly active host notice texts not yet seen in prev,
// along with the updated announced-notice map matching currently active keys.
func (o *Orchestrator) pendingNotices(prev map[string]string) ([]string, map[string]string) {
	o.noticeMu.RLock()
	if len(o.notices) == 0 {
		o.noticeMu.RUnlock()
		return nil, map[string]string{}
	}
	keys := make([]string, 0, len(o.notices))
	for k := range o.notices {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	var pending []string
	next := make(map[string]string, len(keys))
	for _, k := range keys {
		text := o.notices[k]
		next[k] = text
		if prev[k] != text {
			pending = append(pending, text)
		}
	}
	o.noticeMu.RUnlock()
	return pending, next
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
			"version":     o.hostVersion(),
			"runId":       o.events.RunID(),
			"homeDir":     o.opts.HomeDir,
			"endpoint":    o.IPCEndpoint(),
			"ready":       ready,
			"startedAtMs": startedAt,
			"goos":        runtime.GOOS,
			"goarch":      runtime.GOARCH,
			"hostname":    hostname,
			"cpuCount":    runtime.NumCPU(),
			"agents":      agentCount,
			"agentCount":  agentCount,
			"bridgeCount": len(bridges),
			"bridges":     bridges,
		}, nil

	case "node.shutdown":
		o.RequestShutdown()
		return map[string]any{"ok": true}, nil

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
		if conv != nil {
			_, _ = o.events.Publish(ctx, "channel.session.reviewed", conv.AgentID, conv.ID, "", map[string]any{
				"conversationId": conv.ID,
				"target":         conv.Target,
				"decision":       decision,
				"reviewStatus":   conv.ReviewStatus,
				"changed":        changed,
				"activated":      activated,
			})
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
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&incoming); err != nil {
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
		o.mu.Lock()
		o.cfg.Revision = saved.Revision
		o.mu.Unlock()
		return nil, fmt.Errorf("configuration saved but not applied: %w", err)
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
