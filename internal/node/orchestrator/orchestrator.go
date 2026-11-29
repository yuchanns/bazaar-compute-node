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
		opts:       opts,
		logger:     logger,
		wheel:      wheel,
		ownWheel:   ownWheel,
		dbSrc:      opts.DBSource,
		convStore:  conversation.NewStore(opts.DBSource),
		events:     events,
		activity:   NewActivityTracker(),
		kvStore:      storage.NewPluginKVStore(opts.DBSource),
		agents:       make(map[string]*agentRuntime),
		failedAgents: make(map[string]failedAgentState),
		bridges:      make(map[string]*bridgeSlot),
		notices:    make(map[string]string),
		settling:   make(map[string]*agentSettleTask),
		shutdownCh: make(chan struct{}),
		approvals:  make(map[string]*pendingApproval),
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
	o.events.AddObserver(o.activity.ObserveAuditEvent)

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
	// while still participating in bccDispatcher's admission control, per-agent draining,
	// and timeout cancellation (F16, F62).
	o.ipcServer.RegisterNoTimeout(bcc.MethodMessageSend, o.bccDispatcher.Wrap(o.handleIPCMessageSend))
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
	// 0.3 parity (F62): decouple IPC server lifetime from runCtx so normal shutdown
	// drains in-flight bcc/reminder commands for up to 30s BEFORE closing IPC connections.
	ipcCtx, ipcCancel := context.WithCancel(context.Background())
	o.mu.Lock()
	o.ctx = runCtx
	o.cancel = cancel
	o.ipcCancel = ipcCancel
	o.startedAtMs = o.now().UnixMilli()
	o.mu.Unlock()

	o.ipcServer.Start(ipcCtx)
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
	if _, err := o.applyConfigWithResult(runCtx, initialCfg, true); err != nil {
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

func (o *Orchestrator) publishNodeHealth(ctx context.Context) {
	o.mu.RLock()
	ready := o.ready
	agentCount := len(o.agents)
	bridgeCount := len(o.bridges)
	agents := make([]*agentRuntime, 0, len(o.agents))
	for _, ar := range o.agents {
		agents = append(agents, ar)
	}
	o.mu.RUnlock()

	contribs := make([]map[string]any, 0, agentCount*2+bridgeCount)
	for _, ar := range agents {
		ar.mu.Lock()
		agName := ar.cfg.Name
		agState := ar.lifecycleState
		if agState == "" {
			agState = "running"
		}
		contribs = append(contribs, map[string]any{
			"name":  "agents[" + ar.id + "]",
			"state": agState,
			"error": ar.lifecycleReason,
		})
		for _, ccfg := range ar.cfg.Channels {
			if !ccfg.IsEnabled() {
				continue
			}
			st := "stopped"
			errText := ""
			if cs, ok := ar.channels[ccfg.ID]; ok && cs != nil && !cs.stopping.Load() {
				st = "running"
			} else if ferr := ar.failedChannels[ccfg.ID]; ferr != "" {
				st = "failed"
				errText = ferr
			}
			contribs = append(contribs, map[string]any{
				"name":  agName + "/channel:" + ccfg.ID,
				"state": st,
				"error": errText,
			})
		}
		activeH := make(map[string]*harnessSlot, len(ar.harnesses))
		for _, hs := range ar.harnesses {
			activeH[hs.cfg.ID] = hs
		}
		for _, hcfg := range ar.cfg.Harnesses {
			if !hcfg.IsEnabled() {
				continue
			}
			st := "stopped"
			errText := ""
			if _, ok := activeH[hcfg.ID]; ok {
				st = "running"
			} else if ferr := ar.failedHarnesses[hcfg.ID]; ferr != "" {
				st = "failed"
				errText = ferr
			}
			contribs = append(contribs, map[string]any{
				"name":  agName + "/harness:" + hcfg.ID,
				"state": st,
				"error": errText,
			})
		}
		ar.mu.Unlock()
	}
	for _, br := range o.SnapshotBridges() {
		contribs = append(contribs, map[string]any{
			"name":  "bridge:" + br.ID,
			"state": br.State,
			"error": br.Error,
		})
	}
	metrics := collectHostMetrics()
	_, _ = o.events.Publish(ctx, "node.health", "", "", "", map[string]any{
		"version":     o.hostVersion(),
		"runId":       o.events.RunID(),
		"ready":       ready,
		"agentCount":  agentCount,
		"bridgeCount": bridgeCount,
		"system":      metrics.System,
		"interval_ms": defaultNodeHealthInterval.Milliseconds(),
		"contribs":    contribs,
	})
}

func (o *Orchestrator) runNodeHealthLoop(ctx context.Context) {
	// 0.3 parity (node-management/__init__.py:51-68, F71): publish the first node.health
	// beat immediately upon ready BEFORE waiting the 60s interval.
	for {
		if ctx.Err() != nil {
			return
		}
		o.publishNodeHealth(ctx)
		if err := o.wheel.Sleep(ctx, defaultNodeHealthInterval); err != nil {
			return
		}
	}
}

// Stop gracefully drains in-flight commands, stops watchers/bridges/agents, and releases all resources.
func (o *Orchestrator) Stop(ctx context.Context) error {
	o.stopping.Store(true)
	o.cancelAllSettling()

	o.mu.Lock()
	o.ready = false
	cancel := o.cancel
	o.cancel = nil
	ipcCancel := o.ipcCancel
	o.ipcCancel = nil
	o.mu.Unlock()

	// Stop admitting new bcc & reminder commands FIRST while keeping IPC connections and
	// o.agents routing available so already-admitted in-flight commands can drain (0.3 parity F62).
	if o.bccDispatcher != nil {
		o.bccDispatcher.StopAccepting()
	}
	if o.remDispatcher != nil {
		o.remDispatcher.StopAccepting()
	}
	if o.remScheduler != nil {
		o.remScheduler.Stop()
	}

	drainCtx, drainCancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	if o.bccDispatcher != nil {
		_ = o.bccDispatcher.Drain(drainCtx)
	}
	if o.remDispatcher != nil {
		_ = o.remDispatcher.Drain(drainCtx)
	}
	drainCancel()

	// Remove agent and bridge routing ONLY after in-flight sends/commands have finished draining.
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

	// 0.3 parity (core/bazaar.py:929-1025, F76): attempt ALL cleanups and join every teardown error.
	var errs []error
	for _, bs := range bridges {
		if bs != nil && bs.adapter != nil {
			if err := bs.adapter.Stop(stopCtx); err != nil {
				errs = append(errs, fmt.Errorf("stop bridge %q: %w", bs.cfg.ID, err))
			}
		}
	}
	for _, ar := range agents {
		if err := o.stopAgentRuntime(stopCtx, ar); err != nil {
			errs = append(errs, fmt.Errorf("stop agent %q: %w", ar.id, err))
		}
	}
	o.failedTeardownWg.Wait()

	ipc.RemoveAdminEndpoint(o.opts.HomeDir)
	if ipcCancel != nil {
		ipcCancel()
	}
	if o.ipcServer != nil {
		if err := o.ipcServer.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close ipc server: %w", err))
		}
	}
	if o.opts.ConfigSource != nil {
		if err := o.opts.ConfigSource.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close config source: %w", err))
		}
	}
	if o.ownSpaceNet && o.spaceNet != nil {
		if err := o.spaceNet.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close spacenet: %w", err))
		}
	}
	if o.ownWheel && o.wheel != nil {
		o.wheel.Close()
	}
	return errors.Join(errs...)
}

// ApplyConfig diffs nextCfg against currently running agents and bridges and reconciles live
// without restarting unchanged plugin instances. Removed/reconfigured agents, channels, and
// harnesses wait for active turns, queues, and background jobs without artificial cutoffs
// (0.3 parity F02/F03/F04/F08/F14/F16), and any newer ApplyConfig cancels superseded waits.
func (o *Orchestrator) ApplyConfig(ctx context.Context, nextCfg config.Config) error {
	_, err := o.applyConfigWithResult(ctx, nextCfg, false)
	return err
}

func (o *Orchestrator) recordFailedAgent(ac config.AgentConfig, reason string) {
	o.mu.Lock()
	if o.failedAgents == nil {
		o.failedAgents = make(map[string]failedAgentState)
	}
	o.failedAgents[ac.ID] = failedAgentState{
		cfg:        ac,
		reason:     reason,
		failedAtMs: o.now().UnixMilli(),
	}
	o.mu.Unlock()
}

func (o *Orchestrator) clearFailedAgent(agentID string) {
	o.mu.Lock()
	delete(o.failedAgents, agentID)
	o.mu.Unlock()
}

func (o *Orchestrator) finalizeReloadBatch(batch *pendingReloadBatch) error {
	if batch == nil {
		return nil
	}
	if o.reloadGen.Load() != batch.gen {
		return nil
	}
	batchErr := batch.err()
	if batchErr != nil {
		o.mu.Lock()
		if o.reloadGen.Load() == batch.gen {
			o.cfg.Revision = batch.targetCfg.Revision
		}
		o.mu.Unlock()
		_, _ = o.events.Publish(context.Background(), "config.apply.failed", "", "", "", map[string]any{
			"revision": batch.targetCfg.Revision,
			"error":    batchErr.Error(),
		})
		return batchErr
	}
	o.mu.Lock()
	if o.reloadGen.Load() != batch.gen {
		o.mu.Unlock()
		return nil
	}
	o.cfg = batch.targetCfg
	o.mu.Unlock()
	_, _ = o.events.Publish(context.Background(), "config.applied", "", "", "", map[string]any{
		"revision": batch.targetCfg.Revision,
		"agents":   len(batch.targetCfg.Agents),
		"bridges":  len(batch.targetCfg.Bridges),
	})
	return nil
}

func (o *Orchestrator) cancelAllSettling() {
	o.settleMu.Lock()
	tasks := make([]*agentSettleTask, 0, len(o.settling))
	for id, st := range o.settling {
		if st != nil {
			st.cancel()
			tasks = append(tasks, st)
		}
		delete(o.settling, id)
	}
	o.settleMu.Unlock()
	for _, st := range tasks {
		<-st.done
	}
}

func (o *Orchestrator) startAgentSettle(agentID string, runCtx context.Context, batch *pendingReloadBatch, fn func(settleCtx context.Context) error) {
	if runCtx == nil {
		runCtx = context.Background()
	}
	if batch != nil {
		batch.remaining.Add(1)
	}
	sctx, cancel := context.WithCancel(runCtx)
	st := &agentSettleTask{
		cancel: cancel,
		done:   make(chan struct{}),
	}
	o.settleMu.Lock()
	if prev := o.settling[agentID]; prev != nil {
		prev.cancel()
	}
	o.settling[agentID] = st
	o.settleMu.Unlock()

	go func() {
		var fnErr error
		defer func() {
			cancel()
			o.settleMu.Lock()
			if o.settling[agentID] == st {
				delete(o.settling, agentID)
			}
			o.settleMu.Unlock()
			if batch != nil {
				if fnErr != nil && sctx.Err() == nil {
					batch.recordErr(fnErr)
				}
				if batch.remaining.Add(-1) == 0 && sctx.Err() == nil {
					_ = o.finalizeReloadBatch(batch)
				}
			}
			close(st.done)
		}()
		fnErr = fn(sctx)
	}()
}

// drainAgentCommands drains in-flight bcc and reminder IPC commands for a single agent
// for up to 30s BEFORE removing routing and stopping the agent (0.3 parity loop.py:395-410, F16).
func (o *Orchestrator) drainAgentCommands(ctx context.Context, agentID string) {
	if strings.TrimSpace(agentID) == "" {
		return
	}
	drainCtx, drainCancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer drainCancel()
	if o.bccDispatcher != nil {
		_ = o.bccDispatcher.DrainAgent(drainCtx, agentID)
	}
	if o.remDispatcher != nil {
		_ = o.remDispatcher.DrainAgent(drainCtx, agentID)
	}
}

func (o *Orchestrator) applyConfigWithResult(ctx context.Context, nextCfg config.Config, isolateFaults bool) (bool, error) {
	migrated, err := config.Migrate(nextCfg)
	if err != nil {
		return false, err
	}
	if err := migrated.Validate(); err != nil {
		return false, err
	}

	o.applyMu.Lock()
	defer o.applyMu.Unlock()

	// 0.3 parity (registry.py:117-120, F08): invalidate prior batch and cancel superseded
	// pending settles before acquiring reloadMu so withdrawn changes never execute or commit
	// after a newer ApplyConfig.
	batch := &pendingReloadBatch{
		gen:       o.reloadGen.Add(1),
		targetCfg: migrated,
	}
	batch.remaining.Store(1) // sentinel for applyConfigWithResult itself
	hasDeferred := false
	o.cancelAllSettling()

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
		}
	}
	for id := range o.failedAgents {
		if _, keep := desiredAgents[id]; !keep {
			delete(o.failedAgents, id)
		}
	}
	o.mu.Unlock()

	var removeErrs []error
	for _, ar := range toRemoveAgents {
		if o.isAgentBusy(ctx, ar.id) {
			// Busy agent retires asynchronously without a 30s hot-reload cutoff (F02/F08/F16).
			hasDeferred = true
			remAR := ar
			o.startAgentSettle(remAR.id, runCtx, batch, func(sctx context.Context) error {
				if !o.waitAgentIdle(sctx, remAR) {
					return nil
				}
				o.reloadMu.Lock()
				defer o.reloadMu.Unlock()
				if sctx.Err() != nil {
					return nil
				}
				o.drainAgentCommands(sctx, remAR.id)
				o.mu.Lock()
				if o.agents[remAR.id] == remAR {
					delete(o.agents, remAR.id)
				}
				delete(o.failedAgents, remAR.id)
				o.mu.Unlock()
				err := o.stopAgentRuntime(sctx, remAR)
				if err != nil {
					o.logger.Error("deferred agent retire failed", slog.String("agent_id", remAR.id), slog.String("error", err.Error()))
				}
				o.quotaWatcher.InvalidateAgent(remAR.id)
				return err
			})
			continue
		}
		// 0.3 parity (F16): drain this agent's in-flight bcc/reminder commands BEFORE deleting routing.
		o.drainAgentCommands(ctx, ar.id)
		o.mu.Lock()
		if o.agents[ar.id] == ar {
			delete(o.agents, ar.id)
		}
		delete(o.failedAgents, ar.id)
		o.mu.Unlock()
		if err := o.stopAgentRuntime(ctx, ar); err != nil {
			removeErrs = append(removeErrs, fmt.Errorf("stop agent %q: %w", ar.id, err))
		}
		o.quotaWatcher.InvalidateAgent(ar.id)
	}
	if err := errors.Join(removeErrs...); err != nil {
		o.reloadGen.Add(1)
		return false, fmt.Errorf("orchestrator: remove agents: %w", err)
	}

	for _, ac := range migrated.Agents {
		o.mu.RLock()
		ar := o.agents[ac.ID]
		o.mu.RUnlock()
		if ar != nil {
			ar.mu.Lock()
			// 0.3 parity (registry.py:143-158, F14): changes to Name, Mode, Sandbox, or IdleTimeoutSeconds
			// rebuild the agent runtime once idle so session instructions & identity stay consistent.
			restartRequired := ar.cfg.Name != ac.Name ||
				ar.cfg.Mode != ac.Mode ||
				ar.cfg.Sandbox != ac.Sandbox ||
				ar.cfg.IdleTimeoutSeconds != ac.IdleTimeoutSeconds
			reviewReplyChanged := ar.cfg.ReviewReply != ac.ReviewReply
			ar.mu.Unlock()
			if reviewReplyChanged && o.convStore != nil {
				// 0.3 parity (F84): clear any legacy DB settings["review.reply"] shadow when config edits review_reply.
				_ = o.convStore.DeleteSetting(runCtx, ac.ID, "review.reply")
			}
			if restartRequired {
				if o.isAgentBusy(ctx, ar.id) {
					// 0.3 parity (F02/F03/F08/F14/B3): settle restart asynchronously without a 30s timeout.
					// Like 0.3 registry.py:274-281, channels stay running while waiting so a withdrawn
					// restart leaves the live agent undisturbed. If the deferred restart fails, retain
					// an explicit failed agent entry instead of silently losing the agent.
					hasDeferred = true
					oldAR := ar
					desiredAC := ac
					o.startAgentSettle(oldAR.id, runCtx, batch, func(sctx context.Context) error {
						if !o.waitAgentIdle(sctx, oldAR) {
							return nil
						}
						o.reloadMu.Lock()
						defer o.reloadMu.Unlock()
						if sctx.Err() != nil {
							return nil
						}
						o.drainAgentCommands(sctx, oldAR.id)
						o.mu.Lock()
						if o.agents[oldAR.id] == oldAR {
							delete(o.agents, oldAR.id)
						}
						o.mu.Unlock()
						stopErr := o.stopAgentRuntime(sctx, oldAR)
						if stopErr != nil {
							o.logger.Error("deferred agent restart stop failed", slog.String("agent_id", oldAR.id), slog.String("error", stopErr.Error()))
						}
						if o.bccDispatcher != nil {
							o.bccDispatcher.StartAcceptingAgent(desiredAC.ID)
						}
						if o.remDispatcher != nil {
							o.remDispatcher.StartAcceptingAgent(desiredAC.ID)
						}
						newAR, err := o.startAgentRuntime(runCtx, desiredAC, isolateFaults)
						if err != nil {
							o.logger.Error("deferred agent restart start failed", slog.String("agent_id", desiredAC.ID), slog.String("error", err.Error()))
							o.recordFailedAgent(desiredAC, err.Error())
							_, _ = o.events.Publish(context.Background(), "agent.failed", desiredAC.ID, "", "", map[string]any{
								"agentName": desiredAC.Name,
								"error":     err.Error(),
							})
							return errors.Join(stopErr, fmt.Errorf("restart agent %q: %w", desiredAC.Name, err))
						}
						o.mu.Lock()
						o.agents[desiredAC.ID] = newAR
						delete(o.failedAgents, desiredAC.ID)
						ready := o.ready
						o.mu.Unlock()
						newAR.published.Store(true)
						if ready {
							o.recoverUnreadForAgent(runCtx, newAR)
						}
						return stopErr
					})
					continue
				}
				o.drainAgentCommands(ctx, ar.id)
				o.mu.Lock()
				delete(o.agents, ac.ID)
				o.mu.Unlock()
				if err := o.stopAgentRuntime(ctx, ar); err != nil {
					o.reloadGen.Add(1)
					return false, fmt.Errorf("orchestrator: stop agent %q for restart: %w", ac.Name, err)
				}
				if o.bccDispatcher != nil {
					o.bccDispatcher.StartAcceptingAgent(ac.ID)
				}
				if o.remDispatcher != nil {
					o.remDispatcher.StartAcceptingAgent(ac.ID)
				}
				ar = nil
			}
		}
		if ar == nil {
			if o.bccDispatcher != nil {
				o.bccDispatcher.StartAcceptingAgent(ac.ID)
			}
			if o.remDispatcher != nil {
				o.remDispatcher.StartAcceptingAgent(ac.ID)
			}
			newAR, err := o.startAgentRuntime(runCtx, ac, isolateFaults)
			if err != nil {
				if isolateFaults && ctx.Err() == nil && runCtx.Err() == nil {
					o.logger.Error("agent failed to start during boot; isolating fault",
						slog.String("source", "orchestrator"),
						slog.String("agent_id", ac.ID),
						slog.String("agent_name", ac.Name),
						slog.String("error", err.Error()),
					)
					o.recordFailedAgent(ac, err.Error())
					_, _ = o.events.Publish(runCtx, "agent.start.failed", ac.ID, "", "", map[string]any{
						"agentName": ac.Name,
						"error":     err.Error(),
					})
					_, _ = o.events.Publish(runCtx, "agent.failed", ac.ID, "", "", map[string]any{
						"agentName": ac.Name,
						"error":     err.Error(),
					})
					continue
				}
				o.reloadGen.Add(1)
				return false, fmt.Errorf("orchestrator: start agent %q: %w", ac.Name, err)
			}
			o.mu.Lock()
			o.agents[ac.ID] = newAR
			delete(o.failedAgents, ac.ID)
			ready := o.ready
			o.mu.Unlock()
			newAR.published.Store(true)
			if ready {
				o.recoverUnreadForAgent(runCtx, newAR)
			}
		} else {
			deferred, err := o.reconcileAgentRuntime(runCtx, ar, ac, isolateFaults, batch)
			if deferred {
				hasDeferred = true
			}
			if err != nil {
				if isolateFaults && ctx.Err() == nil && runCtx.Err() == nil {
					o.logger.Error("agent reconcile failed during boot; isolating fault",
						slog.String("source", "orchestrator"),
						slog.String("agent_id", ac.ID),
						slog.String("agent_name", ac.Name),
						slog.String("error", err.Error()),
					)
					o.mu.Lock()
					if o.agents[ac.ID] == ar {
						delete(o.agents, ac.ID)
					}
					o.mu.Unlock()
					_ = o.stopAgentRuntime(context.Background(), ar)
					o.recordFailedAgent(ac, err.Error())
					_, _ = o.events.Publish(runCtx, "agent.failed", ac.ID, "", "", map[string]any{
						"agentName": ac.Name,
						"error":     err.Error(),
					})
					continue
				}
				o.reloadGen.Add(1)
				return false, fmt.Errorf("orchestrator: reconcile agent %q: %w", ac.Name, err)
			}
		}
	}

	// 2. Reconcile bridges.
	if err := o.reconcileBridges(runCtx, migrated.Bridges); err != nil {
		o.reloadGen.Add(1)
		return false, err
	}

	if hasDeferred {
		// 0.3 parity (F08 / F79 / B3): do NOT prematurely commit o.cfg or publish
		// "config.applied" while busy agents/channels/harnesses are still settling.
		// Preserve revision monotonicity for subsequent optimistic-concurrency saves.
		o.mu.Lock()
		o.cfg.Revision = migrated.Revision
		o.mu.Unlock()
		if batch.remaining.Add(-1) == 0 {
			if err := o.finalizeReloadBatch(batch); err != nil {
				return false, err
			}
			return false, nil
		}
		return true, nil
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
	return false, nil
}

func (o *Orchestrator) waitFailedAgentTeardown(ctx context.Context, agentID string) error {
	for {
		o.failedTeardownMu.Lock()
		waiters := slices.Clone(o.failedTeardowns[agentID])
		o.failedTeardownMu.Unlock()
		if len(waiters) == 0 {
			return nil
		}
		for _, ch := range waiters {
			select {
			case <-ch:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
}

func (o *Orchestrator) startAgentRuntime(ctx context.Context, ac config.AgentConfig, isolateFaults bool) (*agentRuntime, error) {
	// Wait for any asynchronous failed-runtime teardown for this same agentID (e.g. from
	// duplicate channel identity) to finish before installing workspace/bcc/actors (B2).
	if err := o.waitFailedAgentTeardown(ctx, ac.ID); err != nil {
		return nil, err
	}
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
		lifecycleState:  "running",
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
	if _, err := o.reconcileAgentRuntime(arCtx, ar, ac, isolateFaults, nil); err != nil {
		if stopErr := o.stopAgentRuntime(context.Background(), ar); stopErr != nil {
			return nil, errors.Join(err, fmt.Errorf("cleanup after start failure: %w", stopErr))
		}
		return nil, err
	}
	return ar, nil
}

func (o *Orchestrator) disconnectChannelSlot(ctx context.Context, ar *agentRuntime, old *channelSlot) error {
	if old == nil {
		return nil
	}
	ar.mu.Lock()
	old.stopping.Store(true)
	if ar.channels[old.cfg.ID] == old {
		delete(ar.channels, old.cfg.ID)
	}
	ar.mu.Unlock()
	o.cancelPendingApprovalsForChannel(ar.id, old.cfg.ID, old.gen, "channel_stopped")
	old.turnEvents.Close()
	if old.adapter != nil {
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		err := old.adapter.Disconnect(dctx)
		cancel()
		return err
	}
	return nil
}

func (o *Orchestrator) removeRetiringHarness(ar *agentRuntime, target *harnessSlot) {
	if ar == nil || target == nil {
		return
	}
	ar.mu.Lock()
	defer ar.mu.Unlock()
	if len(ar.retiringHarnesses) == 0 {
		return
	}
	kept := ar.retiringHarnesses[:0]
	for _, s := range ar.retiringHarnesses {
		if s != target {
			kept = append(kept, s)
		}
	}
	for i := len(kept); i < len(ar.retiringHarnesses); i++ {
		ar.retiringHarnesses[i] = nil
	}
	ar.retiringHarnesses = kept
}

func (o *Orchestrator) stopHarnessSlot(ar *agentRuntime, old *harnessSlot) error {
	if old == nil {
		return nil
	}
	old.teardownWg.Wait()
	o.removeRetiringHarness(ar, old)
	o.quotaWatcher.InvalidateAdapter(ar.id, old.cfg.ID, old.adapter)
	o.kernel.unregisterSlot(old)
	if old.adapter != nil {
		return old.adapter.Stop()
	}
	return nil
}

func (o *Orchestrator) reconcileAgentRuntime(ctx context.Context, ar *agentRuntime, ac config.AgentConfig, isolateFaults bool, batch *pendingReloadBatch) (bool, error) {
	// 1. Reconcile harnesses first so inbound channel messages always have a harness available.
	ar.mu.Lock()
	existingHarnesses := make(map[string]*harnessSlot, len(ar.harnesses))
	for _, s := range ar.harnesses {
		existingHarnesses[s.cfg.ID] = s
	}
	prevRetiringHarnesses := slices.Clone(ar.retiringHarnesses)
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
			var rbErrs []error
			for _, started := range startedHarnesses {
				o.kernel.unregisterSlot(started)
				if started.adapter != nil {
					if sErr := started.adapter.Stop(); sErr != nil {
						rbErrs = append(rbErrs, sErr)
					}
				}
			}
			return false, errors.Join(append([]error{fmt.Errorf("harness %q (%s): %w", hcfg.ID, hcfg.PluginID, err)}, rbErrs...)...)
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

	for _, prev := range prevRetiringHarnesses {
		if prev == nil {
			continue
		}
		dup := false
		for _, cur := range retiringHarnesses {
			if cur == prev {
				dup = true
				break
			}
		}
		if !dup {
			retiringHarnesses = append(retiringHarnesses, prev)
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
	ar.retiringHarnesses = slices.Clone(retiringHarnesses)
	ar.failedHarnesses = failedHarnesses
	ar.cfg.Harnesses = slices.Clone(ac.Harnesses)
	ar.mu.Unlock()

	var (
		busyRetiringHarnesses []*harnessSlot
		teardownErrs          []error
	)
	for _, old := range retiringHarnesses {
		if o.isHarnessBusy(ctx, ar.id, old) {
			busyRetiringHarnesses = append(busyRetiringHarnesses, old)
			continue
		}
		if err := o.stopHarnessSlot(ar, old); err != nil {
			teardownErrs = append(teardownErrs, fmt.Errorf("stop harness %q: %w", old.cfg.ID, err))
		}
	}

	// 2. Reconcile channels with strict 0.3 stop-before-start lifecycle (F04) and
	// duplicate-identity rejection (F05).
	var (
		brandNewConfigs     []config.PluginConfig
		replacementConfigs  []config.PluginConfig
		retiringChannels    []*channelSlot
		keptChannels        = make(map[string]bool)
		failedChannels      = make(map[string]string)
		startedNewChan      bool
	)
	for _, ccfg := range ac.Channels {
		if !ccfg.IsEnabled() {
			continue
		}
		cur, exists := existingChannels[ccfg.ID]
		if exists && pluginConfigsEqual(cur.cfg, ccfg) && !cur.stopping.Load() && !cur.draining.Load() {
			keptChannels[ccfg.ID] = true
			continue
		}
		if exists {
			// Channel changed config or was held draining from an interrupted settle (registry.py:128-139):
			// retiring instance MUST be drained and disconnected BEFORE starting the replacement (F04).
			retiringChannels = append(retiringChannels, cur)
			replacementConfigs = append(replacementConfigs, ccfg)
		} else {
			brandNewConfigs = append(brandNewConfigs, ccfg)
		}
	}
	for id, old := range existingChannels {
		if !keptChannels[id] {
			alreadyListed := false
			for _, r := range retiringChannels {
				if r == old {
					alreadyListed = true
					break
				}
			}
			if !alreadyListed {
				retiringChannels = append(retiringChannels, old)
			}
		}
	}

	// Mark all retiring channels draining immediately so they stop accepting new inbound messages.
	for _, old := range retiringChannels {
		old.draining.Store(true)
	}

	// Start brand-new channels immediately (they do not replace any live slot).
	var stagedChannels []*channelSlot
	startChannels := func(configs []config.PluginConfig) ([]*channelSlot, error) {
		var out []*channelSlot
		for _, ccfg := range configs {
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
				var rbErrs []error
				for _, started := range append(stagedChannels, out...) {
					started.stopping.Store(true)
					started.turnEvents.Close()
					if started.adapter != nil {
						dctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
						if dErr := started.adapter.Disconnect(dctx); dErr != nil {
							rbErrs = append(rbErrs, dErr)
						}
						cancel()
					}
				}
				return nil, errors.Join(append([]error{fmt.Errorf("channel %q (%s): %w", ccfg.ID, ccfg.PluginID, err)}, rbErrs...)...)
			}
			out = append(out, cs)
			startedNewChan = true
		}
		return out, nil
	}

	newStarted, err := startChannels(brandNewConfigs)
	if err != nil {
		return false, err
	}
	stagedChannels = append(stagedChannels, newStarted...)

	// Check whether retiring channels can be stopped immediately or must settle asynchronously (F02/F03/F04/F08).
	channelsBusy := false
	for _, old := range retiringChannels {
		if o.isChannelBusy(ctx, ar.id, old.cfg.ID, old.gen) {
			channelsBusy = true
			break
		}
	}

	var (
		deferredRetiringChans []*channelSlot
		deferredReplaceCfgs   []config.PluginConfig
	)
	if len(retiringChannels) > 0 {
		if channelsBusy {
			deferredRetiringChans = retiringChannels
			deferredReplaceCfgs = replacementConfigs
		} else {
			// 0.3 parity (F04): disconnect EVERY retiring channel BEFORE connecting replacements!
			for _, old := range retiringChannels {
				if dErr := o.disconnectChannelSlot(ctx, ar, old); dErr != nil {
					teardownErrs = append(teardownErrs, fmt.Errorf("disconnect channel %q: %w", old.cfg.ID, dErr))
				}
			}
			replStarted, err := startChannels(replacementConfigs)
			if err != nil {
				return false, err
			}
			stagedChannels = append(stagedChannels, replStarted...)
		}
	}

	// Commit newly started channels and strictly reject duplicate (pluginID, identity.ID) on the same agent (F05).
	type dupIdentitySlot struct {
		slot        *channelSlot
		duplicateID string
		identityID  string
	}
	var dupSlots []dupIdentitySlot
	ar.mu.Lock()
	for _, cs := range stagedChannels {
		ar.channels[cs.cfg.ID] = cs
	}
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
			// 0.3 parity (F05): immediately stop & remove duplicate channel so it never receives messages.
			cs.stopping.Store(true)
			delete(ar.channels, cs.cfg.ID)
			dupErr := fmt.Sprintf("duplicate bot identity %q already connected on channel %q", strings.TrimSpace(cs.identity.ID), firstID)
			failedChannels[cs.cfg.ID] = dupErr
			dupSlots = append(dupSlots, dupIdentitySlot{
				slot:        cs,
				duplicateID: firstID,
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

	var dupErrs []error
	for _, dn := range dupSlots {
		dupErr := fmt.Sprintf("duplicate bot identity %q already connected on channel %q", dn.identityID, dn.duplicateID)
		o.logger.Warn("duplicate channel bot identity detected for agent; stopping duplicate channel",
			slog.String("source", "orchestrator"),
			slog.String("agent_id", ar.id),
			slog.String("channel_id", dn.slot.cfg.ID),
			slog.String("duplicate_channel_id", dn.duplicateID),
			slog.String("plugin_id", dn.slot.cfg.PluginID),
			slog.String("identity_id", dn.identityID),
		)
		o.activity.ObserveChannelFailed(ar.id, dn.slot.cfg.ID, "channel.duplicate_identity", dupErr, false)
		_, _ = o.events.Publish(ctx, "channel.error", ar.id, "", dn.slot.cfg.PluginID, map[string]any{
			"channelId":          dn.slot.cfg.ID,
			"duplicateChannelId": dn.duplicateID,
			"identityId":         dn.identityID,
			"error":              dupErr,
		})
		_ = o.disconnectChannelSlot(ctx, ar, dn.slot)
		dupErrs = append(dupErrs, errors.New(dupErr))
	}
	if len(dupErrs) > 0 {
		// 0.3 parity (F05 / B2): duplicate channel identity ALWAYS fails the agent both
		// during boot and during live hot-reload (never silently degraded).
		return false, errors.Join(dupErrs...)
	}

	// Launch cancellable per-agent settling task when any retiring harness or channel was busy (F02/F03/F04/F08).
	deferred := false
	if len(busyRetiringHarnesses) > 0 || len(deferredRetiringChans) > 0 {
		deferred = true
		o.startAgentSettle(ar.id, ar.ctx, batch, func(sctx context.Context) error {
			var (
				wg        sync.WaitGroup
				errMu     sync.Mutex
				settleErr []error
			)
			addErr := func(err error) {
				if err == nil {
					return
				}
				errMu.Lock()
				settleErr = append(settleErr, err)
				errMu.Unlock()
			}
			for _, oldH := range busyRetiringHarnesses {
				wg.Go(func() {
					if !o.waitHarnessIdle(sctx, ar, oldH) {
						return
					}
					o.reloadMu.Lock()
					defer o.reloadMu.Unlock()
					if sctx.Err() != nil {
						return
					}
					if err := o.stopHarnessSlot(ar, oldH); err != nil {
						o.logger.Error("deferred harness teardown failed", slog.String("agent_id", ar.id), slog.String("harness_id", oldH.cfg.ID), slog.String("error", err.Error()))
						addErr(fmt.Errorf("stop harness %q: %w", oldH.cfg.ID, err))
					}
				})
			}
			if len(deferredRetiringChans) > 0 {
				wg.Go(func() {
					for _, oldC := range deferredRetiringChans {
						if !o.waitChannelIdle(sctx, ar, oldC) {
							return
						}
					}
					o.reloadMu.Lock()
					defer o.reloadMu.Unlock()
					if sctx.Err() != nil {
						return
					}
					// 0.3 parity (F04): stop all retiring channels BEFORE connecting replacements.
					for _, oldC := range deferredRetiringChans {
						if err := o.disconnectChannelSlot(sctx, ar, oldC); err != nil {
							o.logger.Error("deferred channel disconnect failed", slog.String("agent_id", ar.id), slog.String("channel_id", oldC.cfg.ID), slog.String("error", err.Error()))
							addErr(fmt.Errorf("disconnect channel %q: %w", oldC.cfg.ID, err))
						}
					}
					startedAny := false
					for _, ccfg := range deferredReplaceCfgs {
						if sctx.Err() != nil {
							return
						}
						cs, err := o.startChannelPlugin(ar.ctx, ar, ccfg)
						if err != nil {
							o.logger.Error("deferred replacement channel start failed", slog.String("agent_id", ar.id), slog.String("channel_id", ccfg.ID), slog.String("error", err.Error()))
							ar.mu.Lock()
							ar.failedChannels[ccfg.ID] = err.Error()
							ar.mu.Unlock()
							addErr(fmt.Errorf("start replacement channel %q: %w", ccfg.ID, err))
							continue
						}
						ar.mu.Lock()
						ar.channels[cs.cfg.ID] = cs
						delete(ar.failedChannels, cs.cfg.ID)
						ar.mu.Unlock()
						startedAny = true
					}
					if startedAny {
						o.mu.RLock()
						ready := o.ready
						o.mu.RUnlock()
						if ready && ar.published.Load() {
							o.recoverUnreadForAgent(ar.ctx, ar)
						}
					}
				})
			}
			wg.Wait()
			return errors.Join(settleErr...)
		})
	}

	if startedNewChan || startedNewHarness {
		o.mu.RLock()
		ready := o.ready
		o.mu.RUnlock()
		if ready && ar.published.Load() {
			o.recoverUnreadForAgent(ctx, ar)
		}
	}
	return deferred, errors.Join(teardownErrs...)
}

// waitHarnessIdle waits without any fixed 30s cutoff until slot has no active turns,
// queued items, background jobs, or pending teardowns (0.3 parity F02/F03/F11).
func (o *Orchestrator) waitHarnessIdle(ctx context.Context, ar *agentRuntime, slot *harnessSlot) bool {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if ctx.Err() != nil {
			return false
		}
		if !o.isHarnessBusy(ctx, ar.id, slot) {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-ticker.C:
		}
	}
}

// waitChannelIdle waits without any fixed 30s cutoff until the agent/channel has no
// active turns, queues, or background jobs (0.3 parity F02/F03).
func (o *Orchestrator) waitChannelIdle(ctx context.Context, ar *agentRuntime, slot *channelSlot) bool {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if ctx.Err() != nil {
			return false
		}
		if !o.isChannelBusy(ctx, ar.id, slot.cfg.ID, slot.gen) {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-ticker.C:
		}
	}
}

// waitAgentIdle waits without any fixed 30s cutoff until the agent has no active turns,
// queues, or background jobs (0.3 parity F02/F03).
func (o *Orchestrator) waitAgentIdle(ctx context.Context, ar *agentRuntime) bool {
	if ar == nil {
		return true
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if ctx.Err() != nil {
			return false
		}
		if !o.isAgentBusy(ctx, ar.id) {
			return true
		}
		select {
		case <-ctx.Done():
			return false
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
	ar.mu.Lock()
	if ar.lifecycleState != "failed" {
		ar.lifecycleState = "stopping"
	}
	ar.mu.Unlock()
	o.cancelPendingApprovalsForChannel(ar.id, "", 0, "channel_stopped")
	if ar.cancel != nil {
		ar.cancel()
	}
	if o.kernel != nil {
		o.stopAgentActors(ctx, ar.id)
	}
	ar.wg.Wait()

	ar.mu.Lock()
	chans := make([]*channelSlot, 0, len(ar.channels))
	for id, cs := range ar.channels {
		chans = append(chans, cs)
		delete(ar.channels, id)
	}
	harns := append(slices.Clone(ar.harnesses), ar.retiringHarnesses...)
	ar.harnesses = nil
	ar.retiringHarnesses = nil
	ar.mu.Unlock()

	// 0.3 parity (F11): wait for async 600s session teardowns on every harness slot
	// before disconnecting channels or stopping harness VMs.
	for _, hs := range harns {
		if hs != nil {
			hs.teardownWg.Wait()
		}
	}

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
		if o.kernel != nil {
			o.kernel.unregisterSlot(hs)
		}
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

// pluginAuditSink routes bazaar.audit.emit events directly into EventBus with the full 0.3
// audit envelope (F94, F110, F121, F133, F143).
func (o *Orchestrator) pluginAuditSink(agentID, kind, slotID string) host.AuditSink {
	return func(entry host.AuditEntry) {
		if o == nil || o.events == nil || strings.TrimSpace(entry.Type) == "" {
			return
		}
		ctxMap := entry.Context
		strField := func(keys ...string) string {
			for _, k := range keys {
				if v, ok := ctxMap[k].(string); ok && strings.TrimSpace(v) != "" {
					return strings.TrimSpace(v)
				}
			}
			return ""
		}
		auditCtx := bridge.AuditContext{
			AgentID:           agentID,
			Channel:           strField("channel"),
			Connection:        strField("connection"),
			Harness:           strField("harness"),
			TargetKind:        strField("targetKind", "target_kind"),
			ThreadID:          strField("threadId", "thread_id"),
			MessageID:         strField("messageId", "message_id"),
			SenderID:          strField("senderId", "sender_id"),
			SessionID:         strField("sessionId", "session_id"),
			TurnID:            strField("turnId", "turn_id"),
			CallID:            strField("callId", "call_id"),
			ProviderSessionID: strField("providerSessionId", "provider_session_id"),
			ProviderTurnID:    strField("providerTurnId", "provider_turn_id"),
		}
		if auditCtx.AgentID == "" {
			auditCtx.AgentID = strField("agentId", "agent_id")
		}
		if kind == "channel" {
			if auditCtx.Channel == "" {
				auditCtx.Channel = entry.PluginID
			}
			if auditCtx.Connection == "" {
				auditCtx.Connection = slotID
			}
		} else if kind == "harness" {
			if auditCtx.Harness == "" {
				auditCtx.Harness = slotID
			}
		}
		var auditErr *bridge.AuditError
		if len(entry.Error) > 0 {
			errKind, _ := entry.Error["kind"].(string)
			errMsg, _ := entry.Error["message"].(string)
			if errKind == "" {
				errKind = "plugin_error"
			}
			auditErr = &bridge.AuditError{Kind: errKind, Message: errMsg}
		}
		var occPtr, monoPtr *int64
		if entry.OccurredAtMs > 0 {
			occPtr = new(entry.OccurredAtMs)
		}
		if entry.MonotonicNs > 0 {
			monoPtr = new(entry.MonotonicNs)
		}
		_, _ = o.events.PublishEvent(context.Background(), bridge.PublishOptions{
			Type:         entry.Type,
			Level:        entry.Level,
			AgentID:      auditCtx.AgentID,
			PluginID:     entry.PluginID,
			Context:      auditCtx,
			Payload:      entry.Payload,
			OccurredAtMs: occPtr,
			MonotonicNs:  monoPtr,
			Error:        auditErr,
		})
	}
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
		AuditSink:        o.pluginAuditSink(ar.id, "harness", cfg.ID),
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
		AuditSink:        o.pluginAuditSink(ar.id, "channel", cfg.ID),
		ReviewStatusLookup: func(lookupCtx context.Context, conversationKey string) (string, bool, error) {
			if o.convStore == nil {
				return "", false, nil
			}
			return o.convStore.GetReviewStatusByKey(lookupCtx, ar.id, cfg.ID, conversationKey)
		},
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
			o.activity.ObserveChannelFailed(ar.id, cfg.ID, "plugin.task.error", err.Error(), false)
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
	var stopErrs []error
	for _, bcfg := range desired {
		if !bcfg.IsEnabled() {
			continue
		}
		if cur, ok := existing[bcfg.ID]; ok && pluginConfigsEqual(cur.cfg, bcfg) && cur.adapter != nil {
			kept[bcfg.ID] = true
			continue
		}
		if cur, ok := existing[bcfg.ID]; ok && cur.adapter != nil {
			if err := cur.adapter.Stop(ctx); err != nil {
				stopErrs = append(stopErrs, fmt.Errorf("stop replaced bridge %q: %w", bcfg.ID, err))
			}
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
			if err := bs.adapter.Stop(ctx); err != nil {
				stopErrs = append(stopErrs, fmt.Errorf("stop bridge %q: %w", bs.cfg.ID, err))
			}
		}
	}
	return errors.Join(stopErrs...)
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
		AuditSink:        o.pluginAuditSink("", "bridge", cfg.ID),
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

// filterInboundRouteMeta extracts ONLY tenant/database routing keys from an inbound channel
// event's Meta map, stripping per-message and channel-provider metadata (such as lark_event_id,
// provider_reply_to_message_id, review, sender_kind) so channel events never fragment actor IDs
// or leak message metadata into DB routing keys.
func filterInboundRouteMeta(meta map[string]any) map[string]string {
	if len(meta) == 0 {
		return nil
	}
	var out map[string]string
	for k, v := range meta {
		s, ok := v.(string)
		if !ok || strings.TrimSpace(k) == "" {
			continue
		}
		if isNonRoutingInboundMetaKey(k) {
			continue
		}
		if out == nil {
			out = make(map[string]string)
		}
		out[k] = s
	}
	return out
}

func isNonRoutingInboundMetaKey(k string) bool {
	low := strings.ToLower(strings.TrimSpace(k))
	switch low {
	case "review",
		"sender_kind",
		"quoted_backfill",
		"historical",
		"activation_reason",
		"rich_message",
		"attachment_remote_refs",
		"content_parse_failed",
		"reply_fetch_failed",
		"event_id",
		"event_type",
		"message_id",
		"msg_id",
		"root_id",
		"parent_id",
		"chat_id",
		"chat_type",
		"thread_id",
		"reply_to_id",
		"reply_to_message_id",
		"edit_of_id",
		"edit_version":
		return true
	}
	for _, prefix := range []string{"lark_", "telegram_", "wecom_", "provider_", "channel_"} {
		if strings.HasPrefix(low, prefix) {
			return true
		}
	}
	return false
}

func (o *Orchestrator) failAgentRuntimeOnDuplicateIdentity(ctx context.Context, ar *agentRuntime, slot *channelSlot, duplicateWith, identityID, dupErr string) {
	ar.failedOnce.Do(func() {
		ar.mu.Lock()
		ar.lifecycleState = "failed"
		ar.lifecycleReason = dupErr
		if ar.failedChannels == nil {
			ar.failedChannels = make(map[string]string)
		}
		ar.failedChannels[slot.cfg.ID] = dupErr
		for _, ch := range ar.channels {
			if ch != nil {
				ch.stopping.Store(true)
			}
		}
		for _, h := range ar.harnesses {
			if h != nil {
				h.stopping.Store(true)
			}
		}
		for _, h := range ar.retiringHarnesses {
			if h != nil {
				h.stopping.Store(true)
			}
		}
		cfg := ar.cfg
		ar.mu.Unlock()

		// Register failed-runtime teardown tracking BEFORE removing o.agents[ar.id] and
		// publishing agent.failed so any immediate ApplyConfig recreating this agentID or
		// Orchestrator.Stop() strictly waits for this teardown to finish first (B2).
		teardownDone := make(chan struct{})
		o.failedTeardownMu.Lock()
		if o.failedTeardowns == nil {
			o.failedTeardowns = make(map[string][]chan struct{})
		}
		o.failedTeardowns[ar.id] = append(o.failedTeardowns[ar.id], teardownDone)
		o.failedTeardownWg.Add(1)
		o.failedTeardownMu.Unlock()

		o.mu.Lock()
		if o.agents[ar.id] == ar {
			delete(o.agents, ar.id)
		}
		if o.failedAgents == nil {
			o.failedAgents = make(map[string]failedAgentState)
		}
		o.failedAgents[ar.id] = failedAgentState{
			cfg:        cfg,
			reason:     dupErr,
			failedAtMs: o.now().UnixMilli(),
		}
		o.mu.Unlock()

		o.logger.Warn("duplicate channel bot identity detected for agent; failing agent runtime",
			slog.String("source", "orchestrator"),
			slog.String("agent_id", ar.id),
			slog.String("channel_id", slot.cfg.ID),
			slog.String("duplicate_channel_id", duplicateWith),
			slog.String("plugin_id", slot.cfg.PluginID),
			slog.String("identity_id", identityID),
		)
		o.activity.ObserveChannelFailed(ar.id, slot.cfg.ID, "channel.duplicate_identity", dupErr, false)
		_, _ = o.events.Publish(context.Background(), "channel.error", ar.id, "", slot.cfg.PluginID, map[string]any{
			"channelId":          slot.cfg.ID,
			"duplicateChannelId": duplicateWith,
			"identityId":         identityID,
			"error":              dupErr,
		})
		_, _ = o.events.Publish(context.Background(), "agent.failed", ar.id, "", slot.cfg.PluginID, map[string]any{
			"agentName":          cfg.Name,
			"channelId":          slot.cfg.ID,
			"duplicateChannelId": duplicateWith,
			"identityId":         identityID,
			"error":              dupErr,
		})
		if ar.cancel != nil {
			ar.cancel()
		}
		go func() {
			defer o.failedTeardownWg.Done()
			defer func() {
				o.failedTeardownMu.Lock()
				list := o.failedTeardowns[ar.id]
				kept := list[:0]
				for _, ch := range list {
					if ch != teardownDone {
						kept = append(kept, ch)
					}
				}
				if len(kept) == 0 {
					delete(o.failedTeardowns, ar.id)
				} else {
					o.failedTeardowns[ar.id] = kept
				}
				o.failedTeardownMu.Unlock()
				close(teardownDone)
			}()
			if err := o.stopAgentRuntime(context.Background(), ar); err != nil {
				o.logger.Error("teardown after duplicate channel identity failure returned error",
					slog.String("source", "orchestrator"),
					slog.String("agent_id", ar.id),
					slog.String("error", err.Error()),
				)
			}
			o.quotaWatcher.InvalidateAgent(ar.id)
		}()
	})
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
	routeMeta := filterInboundRouteMeta(ev.Meta)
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
			identityID := strings.TrimSpace(ev.Identity.ID)
			dupErr := fmt.Sprintf("duplicate bot identity %q already connected on channel %q", identityID, duplicateWith)
			// 0.3 parity (F05 / B2 / contrib/agent/__init__.py:203-225): duplicate channel identity
			// fails the ENTIRE owning agent, stops all of its channels & harnesses, and records an
			// explicit failed state instead of continuing on a single channel.
			o.failAgentRuntimeOnDuplicateIdentity(ctx, ar, slot, duplicateWith, identityID, dupErr)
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
		o.activity.ObserveChannelFailed(ar.id, slot.cfg.ID, "channel."+ev.Type, ev.Error, ev.RetryInMs != nil)
		payload := map[string]any{
			"channelId": slot.cfg.ID,
			"error":     ev.Error,
		}
		if ev.RetryInMs != nil {
			payload["retry_in_ms"] = *ev.RetryInMs
			payload["retryInMs"] = *ev.RetryInMs
		}
		var auditErr *bridge.AuditError
		if ev.Error != "" {
			auditErr = &bridge.AuditError{Kind: ev.Type, Message: ev.Error}
		}
		_, _ = o.events.PublishEvent(ctx, bridge.PublishOptions{
			Type:     "channel." + ev.Type,
			AgentID:  ar.id,
			PluginID: slot.cfg.PluginID,
			Context: bridge.AuditContext{
				AgentID:    ar.id,
				Channel:    slot.cfg.PluginID,
				Connection: slot.cfg.ID,
			},
			Payload: payload,
			Error:   auditErr,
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
			"providerMsgId":  ev.ProviderMsgID,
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
				val, ok, gerr := o.convStore.GetSetting(ctx, ar.id, "review.reply")
				if gerr != nil {
					// 0.3 parity (collaboration/service.py:300-348, F46): do not swallow settings DB error.
					o.logger.Error("failed to read review.reply setting; aborting review reply",
						slog.String("source", "orchestrator"),
						slog.String("agent_id", ar.id),
						slog.String("channel_id", slot.cfg.ID),
						slog.String("conversation_id", rec.Conversation.ID),
						slog.String("error", gerr.Error()),
					)
					return
				}
				if ok {
					replyText = val
				}
				if strings.TrimSpace(replyText) != "" {
					// 0.3 parity (loop.py:555-558, F46): send synchronously inside channel ingest
					// without ReplyToID and with full correlation/audit fields.
					o.sendReviewReplyWithRetry(ctx, ar, slot, rec.Conversation, rec.Message, replyText)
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
	origRemoteRef := att.RemoteRef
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
				if len(cur.RemoteRef) == 0 && len(origRemoteRef) > 0 {
					cur.RemoteRef = origRemoteRef
				}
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
		if len(cur.RemoteRef) == 0 && len(origRemoteRef) > 0 {
			cur.RemoteRef = origRemoteRef
		}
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

func (o *Orchestrator) sendReviewReplyWithRetry(ctx context.Context, ar *agentRuntime, slot *channelSlot, conv conversation.Conversation, inbound conversation.Message, body string) {
	target := conv.DeliveryTarget()
	meta := storage.RouteMetaToAnyMap(storage.RouteMetaFromContext(ctx))
	if meta == nil {
		meta = make(map[string]any, 1)
	}
	meta["reviewReply"] = true
	// 0.3 parity (collaboration/service.py:300-348, F46): review reply does NOT set ReplyToID.
	req := channel.SendRequest{
		Target:     target,
		TargetKind: conv.Kind,
		Body:       body,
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
	deliveryState := res.Status
	if deliveryState == "" {
		if err != nil {
			deliveryState = "failed"
		} else {
			deliveryState = "sent"
		}
	}
	payload := map[string]any{
		"channelId":          slot.cfg.ID,
		"target":             target,
		"status":             deliveryState,
		"delivery_state":     deliveryState,
		"review":             conv.ReviewStatus,
		"channel_session_id": conv.ID,
		"inbound_seq":        inbound.Seq,
	}
	var auditErr *bridge.AuditError
	if err != nil || (deliveryState != "sent" && deliveryState != "queued") {
		msg := res.Error
		if err != nil {
			msg = err.Error()
		}
		payload["error"] = msg
		auditErr = &bridge.AuditError{Kind: "provider_failed", Message: msg}
	}
	_, _ = o.events.PublishEvent(ctx, bridge.PublishOptions{
		Type:     "channel.review.replied",
		AgentID:  ar.id,
		ActorID:  conv.ID,
		PluginID: slot.cfg.PluginID,
		Context: bridge.AuditContext{
			AgentID:    ar.id,
			Channel:    slot.cfg.PluginID,
			Connection: slot.cfg.ID,
			TargetKind: conv.Kind,
			ThreadID:   conv.ID,
			MessageID:  inbound.ID,
		},
		Payload: payload,
		Error:   auditErr,
	})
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

func (o *Orchestrator) handleIPCMessageSend(ctx context.Context, claims ipc.SessionClaims, raw json.RawMessage) (any, error) {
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
		for id := range o.failedAgents {
			if _, ok := o.agents[id]; !ok {
				agentCount++
			}
		}
		o.mu.RUnlock()
		bridges := o.SnapshotBridges()
		metrics := collectHostMetrics()
		configPath := ""
		if p, ok := o.opts.ConfigSource.(interface{ ConfigPath() string }); ok {
			configPath = strings.TrimSpace(p.ConfigPath())
		}
		return map[string]any{
			"version":     o.hostVersion(),
			"runId":       o.events.RunID(),
			"pid":         os.Getpid(),
			"homeDir":     o.opts.HomeDir,
			"envBcnHome":  os.Getenv("BCN_HOME"),
			"configPath":  configPath,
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
			// 0.3 parity (node-management/node.py, F71): full OS/CPU/memory/disk metrics.
			"system":     metrics.System,
			"name":       metrics.Name,
			"release":    metrics.Release,
			"machine":    metrics.Machine,
			"started_ms": metrics.StartedMs,
			"cpu":        metrics.CPU,
			"memory":     metrics.Memory,
			"disks":      metrics.Disks,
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
		return map[string]any{"agents": o.SnapshotActivity(ctx, true)}, nil

	case "agents.activity":
		return map[string]any{"agents": o.SnapshotActivity(ctx, true)}, nil

	case "agents.quota":
		agentFilter, _ := params["agent"].(string)
		return map[string]any{"quotas": o.SnapshotQuotas(ctx, agentFilter, true)}, nil

	case "agents.inspect":
		agentFilter, _ := params["agent"].(string)
		reports, err := o.InspectAgentHarnesses(ctx, agentFilter, true)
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
		pending, err := o.applyConfigWithResult(ctx, loaded, false)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"revision":       loaded.Revision,
			"applied":        !pending,
			"pendingRestart": pending,
		}, nil

	case "events.since":
		var afterSeq int64
		if v, ok := asInt64Param(params["afterSeq"]); ok {
			afterSeq = v
		}
		limit := 200
		if v, ok := asInt64Param(params["limit"]); ok && v > 0 {
			limit = int(v)
		}
		evs, oldestSeq, gap, err := o.events.SinceWithCursor(ctx, afterSeq, limit)
		if err != nil {
			return nil, err
		}
		if evs == nil {
			evs = []bridge.AuditEvent{}
		}
		dropped := int64(0)
		if gap && oldestSeq > afterSeq+1 {
			dropped = oldestSeq - (afterSeq + 1)
		}
		return map[string]any{
			"events":    evs,
			"oldestSeq": oldestSeq,
			"gap":       gap,
			"dropped":   dropped,
		}, nil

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
		if agentFilter != "" && ac.ID != agentFilter && ac.Name != agentFilter {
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
	// 0.3 parity (config/loading.py:263-279, F59): validate config schema & provider availability
	// BEFORE writing to ConfigSource.
	migrated, err := config.Migrate(merged)
	if err != nil {
		return nil, err
	}
	if err := migrated.Validate(); err != nil {
		return nil, err
	}
	if err := o.validateConfigProviders(ctx, migrated); err != nil {
		return nil, err
	}
	saved, err := o.opts.ConfigSource.Save(ctx, migrated, expectedRev)
	if err != nil {
		return nil, err
	}
	pending, err := o.applyConfigWithResult(ctx, saved, false)
	if err != nil {
		o.mu.Lock()
		o.cfg.Revision = saved.Revision
		o.mu.Unlock()
		// 0.3 parity (manager/service.py, F79): preserve committed stage metadata when save succeeded but apply failed.
		return nil, &ipc.RPCError{
			Code:    "CONFIG_APPLY_FAILED",
			Message: fmt.Sprintf("configuration saved (revision %d) but not applied: %v", saved.Revision, err),
			Extra: map[string]any{
				"configSaved":    true,
				"applied":        false,
				"pendingRestart": true,
				"revision":       saved.Revision,
				"stage":          "apply",
				"error":          err.Error(),
			},
		}
	}
	masked, err := o.maskConfigSecrets(ctx, saved)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"config":         masked,
		"revision":       saved.Revision,
		"configSaved":    true,
		"applied":        !pending,
		"pendingRestart": pending,
	}, nil
}

func (o *Orchestrator) validateConfigProviders(ctx context.Context, cfg config.Config) error {
	if o.opts.PluginSource == nil {
		return nil
	}
	validateOne := func(expectedKind plugin.Kind, p config.PluginConfig) error {
		if !p.IsEnabled() {
			return nil
		}
		lp, err := o.opts.PluginSource.LoadPlugin(ctx, p.PluginID)
		if err != nil {
			return fmt.Errorf("plugin %q (%s): %w", p.ID, p.PluginID, err)
		}
		if lp == nil || lp.Archive == nil || lp.Archive.Manifest == nil {
			return fmt.Errorf("plugin %q (%s): missing manifest", p.ID, p.PluginID)
		}
		if lp.Archive.Manifest.Kind != expectedKind {
			return fmt.Errorf("plugin %q (%s): expected kind %q, got %q", p.ID, p.PluginID, expectedKind, lp.Archive.Manifest.Kind)
		}
		if lp.Archive.Manifest.ConfigSchema != nil {
			if err := lp.Archive.Manifest.ConfigSchema.ValidateValues(p.Options); err != nil {
				return fmt.Errorf("plugin %q (%s): %w", p.ID, p.PluginID, err)
			}
		}
		return nil
	}
	for _, ac := range cfg.Agents {
		for _, ch := range ac.Channels {
			if err := validateOne(plugin.KindChannel, ch); err != nil {
				return fmt.Errorf("agent %q: %w", ac.ID, err)
			}
		}
		for _, h := range ac.Harnesses {
			if err := validateOne(plugin.KindHarness, h); err != nil {
				return fmt.Errorf("agent %q: %w", ac.ID, err)
			}
		}
	}
	for _, br := range cfg.Bridges {
		if err := validateOne(plugin.KindBridge, br); err != nil {
			return fmt.Errorf("bridge %q: %w", br.ID, err)
		}
	}
	return nil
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
