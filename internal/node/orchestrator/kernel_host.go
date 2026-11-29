package orchestrator

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/yuchanns/spacenet"
	spnrt "github.com/yuchanns/spacenet/runtime"
	"github.com/yuchanns/spacenet/runtime/contrib"

	"github.com/yuchanns/bazaar-compute-node/internal/node/harness"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

//go:embed lua
var kernelLuaRawFS embed.FS

const (
	kernelHostServiceName = "bcn_host"
	kernelSupervisorName  = ".bcn_supervisor"
	kernelStateExtKey     = "bcn.orchestrator.kernel_state"
)

type kernelTimer struct {
	tm        *timerwheel.Timer
	cancelOne sync.Once
}

func (kt *kernelTimer) cancel() {
	kt.cancelOne.Do(func() {
		if kt.tm != nil {
			kt.tm.Cancel()
		}
	})
}

type turnAttempt struct {
	id           uint64
	agentID      string
	actorID      string
	slot         *harnessSlot
	sessionID    string
	turnID       string
	sessionToken string
	ctx          context.Context
	cancel       context.CancelFunc
	startWg      sync.WaitGroup

	primary wakeupItem

	mu           sync.Mutex
	participants map[string]wakeupItem
}

func (ta *turnAttempt) addParticipants(items []wakeupItem) {
	ta.mu.Lock()
	if ta.participants == nil {
		ta.participants = make(map[string]wakeupItem)
	}
	for _, it := range items {
		if _, exists := ta.participants[it.conversation.ID]; !exists {
			ta.participants[it.conversation.ID] = it
		}
	}
	ta.mu.Unlock()
}

func (ta *turnAttempt) allParticipants() []wakeupItem {
	ta.mu.Lock()
	defer ta.mu.Unlock()
	if len(ta.participants) == 0 {
		if ta.primary.conversation.ID != "" {
			return []wakeupItem{ta.primary}
		}
		return nil
	}
	out := make([]wakeupItem, 0, len(ta.participants))
	if ta.primary.conversation.ID != "" {
		if p, ok := ta.participants[ta.primary.conversation.ID]; ok {
			out = append(out, p)
		}
	}
	for convID, it := range ta.participants {
		if convID == ta.primary.conversation.ID {
			continue
		}
		out = append(out, it)
	}
	return out
}

func (ta *turnAttempt) primaryParticipant() (wakeupItem, bool) {
	if ta.primary.conversation.ID == "" {
		return wakeupItem{}, false
	}
	return ta.primary, true
}

type actorSessionKey struct {
	agentID string
	actorID string
}

type sessionApprovalRoute struct {
	agentID   string
	actorID   string
	sessionID string
	turnID    string
	primary   wakeupItem
}

type kernelState struct {
	orch *Orchestrator

	readyOnce sync.Once
	readyCh   chan struct{}

	seq           atomic.Uint64
	items         sync.Map // uint64 -> wakeupItem
	slots         sync.Map // uint64 -> *harnessSlot
	timers        sync.Map // uint64 -> *kernelTimer
	attempts      sync.Map // uint64 -> *turnAttempt
	actorRoutes   sync.Map // actorSessionKey -> map[string]string
	sessionRoutes sync.Map // sessionID -> sessionApprovalRoute

	activeMu       sync.RWMutex
	activeAttempts map[actorSessionKey]*turnAttempt
}

func (k *kernelState) setActorRoute(agentID, actorID string, meta map[string]string) {
	if len(meta) == 0 {
		return
	}
	k.actorRoutes.Store(actorSessionKey{agentID: agentID, actorID: actorID}, storage.CloneMeta(meta))
}

func (k *kernelState) actorRoute(agentID, actorID string) map[string]string {
	if raw, ok := k.actorRoutes.Load(actorSessionKey{agentID: agentID, actorID: actorID}); ok {
		if m, ok := raw.(map[string]string); ok {
			return storage.CloneMeta(m)
		}
	}
	return nil
}

func (k *kernelState) actorCtx(base context.Context, agentID, actorID string) context.Context {
	if base == nil {
		base = context.Background()
	}
	if meta := k.actorRoute(agentID, actorID); len(meta) > 0 {
		return storage.WithRouteMeta(base, meta)
	}
	return base
}

func (k *kernelState) clearAgentRoutes(agentID string) {
	k.actorRoutes.Range(func(key, _ any) bool {
		if ask, ok := key.(actorSessionKey); ok && ask.agentID == agentID {
			k.actorRoutes.Delete(key)
		}
		return true
	})
}

func newKernelState(o *Orchestrator) *kernelState {
	return &kernelState{
		orch:           o,
		readyCh:        make(chan struct{}),
		activeAttempts: make(map[actorSessionKey]*turnAttempt),
	}
}

func (k *kernelState) nextID() uint64 {
	return k.seq.Add(1)
}

func (k *kernelState) registerSlot(slot *harnessSlot) {
	if slot == nil {
		return
	}
	if slot.gen == 0 {
		slot.gen = k.nextID()
	}
	k.slots.Store(slot.gen, slot)
}

func (k *kernelState) unregisterSlot(slot *harnessSlot) {
	if slot == nil || slot.gen == 0 {
		return
	}
	k.slots.Delete(slot.gen)
}

func (k *kernelState) lookupSlot(gen uint64) *harnessSlot {
	if gen == 0 {
		return nil
	}
	if v, ok := k.slots.Load(gen); ok {
		return v.(*harnessSlot)
	}
	return nil
}

func (k *kernelState) storeItem(item wakeupItem) uint64 {
	id := k.nextID()
	k.items.Store(id, item)
	return id
}

func (k *kernelState) loadItems(ids []uint64) []wakeupItem {
	out := make([]wakeupItem, 0, len(ids))
	for _, id := range ids {
		if v, ok := k.items.Load(id); ok {
			out = append(out, v.(wakeupItem))
		}
	}
	return out
}

func (k *kernelState) loadItem(id uint64) (wakeupItem, bool) {
	if v, ok := k.items.Load(id); ok {
		return v.(wakeupItem), true
	}
	return wakeupItem{}, false
}

func (k *kernelState) releaseItems(ids []uint64) {
	for _, id := range ids {
		k.items.Delete(id)
	}
}

func (k *kernelState) setActiveAttempt(agentID, actorID string, ta *turnAttempt) {
	k.activeMu.Lock()
	if ta == nil {
		delete(k.activeAttempts, actorSessionKey{agentID: agentID, actorID: actorID})
	} else {
		k.activeAttempts[actorSessionKey{agentID: agentID, actorID: actorID}] = ta
	}
	k.activeMu.Unlock()
}

func (k *kernelState) clearActiveAttempt(agentID, actorID string, ta *turnAttempt) {
	k.activeMu.Lock()
	key := actorSessionKey{agentID: agentID, actorID: actorID}
	if k.activeAttempts[key] == ta {
		delete(k.activeAttempts, key)
	}
	k.activeMu.Unlock()
}

func (k *kernelState) getActiveAttempt(agentID, actorID string) *turnAttempt {
	k.activeMu.RLock()
	ta := k.activeAttempts[actorSessionKey{agentID: agentID, actorID: actorID}]
	k.activeMu.RUnlock()
	return ta
}

func (k *kernelState) markSupervisorReady() {
	k.readyOnce.Do(func() {
		close(k.readyCh)
	})
}

// KernelSpaceNetContrib returns a SpaceNet contrib registering BCN's embedded
// snlua kernel scripts (bcn_supervisor.lua, bcn_agent_actor.lua) and the native
// Go ".bcn_host" bridge service. Pass this alongside plugin.SpaceNetContrib()
// when supplying a custom *spacenet.Node via Options.SpaceNet.
func KernelSpaceNetContrib() (*spacenet.Contrib, error) {
	sub, err := fs.Sub(kernelLuaRawFS, "lua")
	if err != nil {
		return nil, fmt.Errorf("orchestrator: embed kernel lua fs: %w", err)
	}
	return contrib.New(
		"bcn_kernel",
		contrib.WithFS(sub),
		contrib.WithService(kernelHostServiceName, func() spnrt.ServiceHandler {
			return &bcnHostService{}
		}),
	), nil
}

func (o *Orchestrator) startKernel() error {
	if o.spaceNet == nil || o.kernel == nil {
		return errors.New("orchestrator: spacenet node not initialized")
	}
	rt := o.spaceNet.Runtime()
	if existing, ok := rt.Ext[any](kernelStateExtKey); ok && existing != o.kernel {
		return errors.New("orchestrator: spacenet.Node is already bound to another Orchestrator")
	}
	rt.SetExt(kernelStateExtKey, o.kernel)

	if _, err := o.spaceNet.Launch(kernelHostServiceName, ""); err != nil {
		return fmt.Errorf("orchestrator: launch %s (ensure KernelSpaceNetContrib is registered): %w", kernelHostServiceName, err)
	}
	if _, err := o.spaceNet.Launch("snlua", "bcn_supervisor"); err != nil {
		return fmt.Errorf("orchestrator: launch bcn_supervisor: %w", err)
	}
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	select {
	case <-o.kernel.readyCh:
		return nil
	case <-timer.C:
		return errors.New("orchestrator: timed out waiting for .bcn_supervisor")
	}
}

// bcnHostService is a native Go SpaceNet ServiceHandler registered as ".bcn_host".
// Fast queries execute inline; blocking I/O and TimerWheel waits dispatch asynchronously
// onto goroutines and deliver PTypeResponse back to the yielding snlua coroutine so
// SpaceNet's bounded worker pool is never blocked.
type bcnHostService struct {
	kernel *kernelState

	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce sync.Once
}

func (h *bcnHostService) Init(actor *spnrt.Actor, _ string) error {
	ks, ok := actor.Node().Ext[*kernelState](kernelStateExtKey)
	if !ok || ks == nil {
		return errors.New("orchestrator: missing kernel state on spacenet.Node")
	}
	h.kernel = ks
	h.ctx, h.cancel = context.WithCancel(actor.Context())
	if name := actor.Node().Handles().NameHandle(actor.Handle(), kernelHostServiceName); name == "" {
		return fmt.Errorf("orchestrator: failed to register .%s name", kernelHostServiceName)
	}
	return nil
}

func (h *bcnHostService) Signal(_ *spnrt.Actor, _ int) {}

func (h *bcnHostService) Close(_ *spnrt.Actor) {
	h.closeOnce.Do(func() {
		if h.cancel != nil {
			h.cancel()
		}
		if h.kernel != nil {
			// Cancel all remaining kernel timers and active turn attempts so waiting
			// goroutines unblock promptly even on direct Node.Close().
			h.kernel.timers.Range(func(key, val any) bool {
				if kt, ok := val.(*kernelTimer); ok {
					kt.cancel()
				}
				h.kernel.timers.Delete(key)
				return true
			})
			h.kernel.attempts.Range(func(key, val any) bool {
				if ta, ok := val.(*turnAttempt); ok && ta.cancel != nil {
					ta.cancel()
				}
				h.kernel.attempts.Delete(key)
				return true
			})
		}
		h.wg.Wait()
	})
}

func (h *bcnHostService) opCtx(parent context.Context) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	stop := context.AfterFunc(h.ctx, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}

func (h *bcnHostService) reply(actor *spnrt.Actor, source uint32, session int32, vals ...any) {
	if session == 0 || source == 0 {
		return
	}
	data, err := spnrt.PackGoValues(vals...)
	if err != nil {
		actor.Node().Send(actor, actor.Handle(), source, spnrt.PTypeError, session, nil)
		return
	}
	actor.Node().Send(actor, actor.Handle(), source, spnrt.PTypeResponse, session, data)
}

func (h *bcnHostService) Dispatch(actor *spnrt.Actor, msg *spnrt.Message) error {
	if msg == nil || msg.Type != spnrt.PTypeLua {
		return nil
	}
	vals, err := spnrt.UnpackGoValues(msg.Data)
	if err != nil || len(vals) == 0 {
		h.reply(actor, msg.Source, msg.Session, nil)
		return nil
	}
	op := asString(vals[0])
	args := vals[1:]
	source := msg.Source
	session := msg.Session

	// Fast, non-blocking operations execute directly on the SpaceNet worker.
	switch op {
	case "supervisor_ready":
		h.kernel.markSupervisorReady()
		h.reply(actor, source, session, true)
		return nil

	case "now_ms":
		h.reply(actor, source, session, h.kernel.orch.now().UnixMilli())
		return nil

	case "new_uuid":
		h.reply(actor, source, session, uuid.NewV7().String())
		return nil

	case "scrub_token":
		h.reply(actor, source, session, scrubToken(asString(argAt(args, 0)), asString(argAt(args, 1))))
		return nil

	case "is_slot_stopping":
		slot := h.kernel.lookupSlot(asUint64(argAt(args, 1)))
		stopping := slot == nil || slot.stopping.Load() || slot.adapter == nil
		h.reply(actor, source, session, stopping)
		return nil

	case "timer_create":
		ms := asInt64(argAt(args, 0))
		if ms < 0 {
			ms = 0
		}
		tm, terr := h.kernel.orch.wheel.Create(time.Duration(ms) * time.Millisecond)
		if terr != nil {
			h.reply(actor, source, session, int64(0))
			return nil
		}
		tid := h.kernel.nextID()
		h.kernel.timers.Store(tid, &kernelTimer{tm: tm})
		h.reply(actor, source, session, int64(tid))
		return nil

	case "timer_max_delay_ms":
		maxMs := int64(0)
		if h.kernel != nil && h.kernel.orch != nil && h.kernel.orch.wheel != nil {
			maxMs = h.kernel.orch.wheel.MaxDelay().Milliseconds()
		}
		h.reply(actor, source, session, maxMs)
		return nil

	case "timer_cancel":
		tid := asUint64(argAt(args, 0))
		if raw, ok := h.kernel.timers.LoadAndDelete(tid); ok {
			raw.(*kernelTimer).cancel()
		}
		h.reply(actor, source, session, true)
		return nil

	case "release_items":
		h.kernel.releaseItems(asUint64Slice(argAt(args, 0)))
		h.reply(actor, source, session, true)
		return nil

	case "add_turn_participants":
		attemptID := asUint64(argAt(args, 0))
		itemIDs := asUint64Slice(argAt(args, 1))
		if raw, ok := h.kernel.attempts.Load(attemptID); ok {
			raw.(*turnAttempt).addParticipants(h.kernel.loadItems(itemIDs))
		}
		h.reply(actor, source, session, true)
		return nil
	}

	// All potentially blocking / I/O / wait operations run asynchronously so
	// SpaceNet's worker threads never stall.
	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		resp := h.handleAsyncOp(actor, source, op, args)
		h.reply(actor, source, session, resp...)
	}()
	return nil
}

func (h *bcnHostService) handleAsyncOp(_ *spnrt.Actor, source uint32, op string, args []any) []any {
	o := h.kernel.orch

	switch op {
	case "timer_wait":
		tid := asUint64(argAt(args, 0))
		raw, ok := h.kernel.timers.Load(tid)
		if !ok {
			return []any{"cancelled"}
		}
		kt := raw.(*kernelTimer)
		err := kt.tm.Wait(h.ctx)
		h.kernel.timers.Delete(tid)
		if err == nil {
			return []any{"fired"}
		}
		return []any{"cancelled"}

	case "prepare_turn":
		agentID := asString(argAt(args, 0))
		actorID := asString(argAt(args, 1))
		scopeID := asString(argAt(args, 2))
		batchIDs := asUint64Slice(argAt(args, 3))
		prevNotices := asStringMap(argAt(args, 4))

		ar := o.lookupAgent(agentID)
		if ar == nil || len(batchIDs) == 0 {
			return []any{map[string]any{"skip": true}, stringMapToAny(prevNotices)}
		}
		items := h.kernel.loadItems(batchIDs)
		if len(items) == 0 {
			return []any{map[string]any{"skip": true}, stringMapToAny(prevNotices)}
		}
		ctx := h.kernel.actorCtx(ar.ctx, agentID, actorID)
		text, nextNotices, err := ar.buildTurnNotice(ctx, scopeID, prevNotices)
		if err != nil || text == "" {
			return []any{map[string]any{"skip": true}, stringMapToAny(prevNotices)}
		}

		primary := items[0]
		clientMsgID := primary.wakeID
		if clientMsgID == "" {
			clientMsgID = primary.message.ID
		}
		turnID := "turn-" + clientMsgID
		exists, herr := ar.hasRuntimeAttempt(ctx, turnID)
		if herr != nil {
			// 0.3 parity (loop.py:1260-1274, F10): never proceed when runtime_attempts lookup fails.
			o.logger.Error("runtime_attempts lookup failed; aborting turn",
				slog.String("source", "orchestrator"),
				slog.String("agent_id", agentID),
				slog.String("turn_id", turnID),
				slog.String("error", herr.Error()),
			)
			return []any{map[string]any{"skip": true, "error": herr.Error()}, stringMapToAny(prevNotices)}
		}
		if exists {
			return []any{map[string]any{"skip": true}, stringMapToAny(prevNotices)}
		}

		// 0.3 parity (loop.py:1310): keep StartTurn strictly content-free; the agent retrieves
		// attachment paths only after explicitly reading unread messages via bcc message check/read.
		return []any{map[string]any{
			"skip":        false,
			"turnId":      turnID,
			"clientMsgId": clientMsgID,
			"text":        text,
		}, stringMapToAny(nextNotices)}

	case "select_harness":
		agentID := asString(argAt(args, 0))
		boundGen := asUint64(argAt(args, 1))
		excludedGens := asUint64Slice(argAt(args, 2))

		ar := o.lookupAgent(agentID)
		if ar == nil {
			return []any{nil}
		}
		var boundSlot *harnessSlot
		if boundGen != 0 {
			boundSlot = h.kernel.lookupSlot(boundGen)
		}
		exclude := make(map[*harnessSlot]bool, len(excludedGens))
		for _, g := range excludedGens {
			if sl := h.kernel.lookupSlot(g); sl != nil {
				exclude[sl] = true
			}
		}
		slot := ar.selectHarnessSlot(boundSlot, exclude)
		if slot == nil {
			return []any{nil}
		}
		return []any{map[string]any{
			"slotId":       slot.cfg.ID,
			"slotGen":      int64(slot.gen),
			"slotPluginId": slot.cfg.PluginID,
		}}

	case "open_session":
		agentID := asString(argAt(args, 0))
		actorID := asString(argAt(args, 1))
		scopeID := asString(argAt(args, 2))
		slotGen := asUint64(argAt(args, 3))
		resumeThreadID := asString(argAt(args, 4))

		ar := o.lookupAgent(agentID)
		slot := h.kernel.lookupSlot(slotGen)
		if ar == nil || slot == nil {
			return []any{false, "harness slot unavailable", "unavailable", false}
		}
		ctx, cancel := h.opCtx(h.kernel.actorCtx(ar.ctx, agentID, actorID))
		defer cancel()
		res, err := ar.openHarnessSession(ctx, actorID, scopeID, source, slot, resumeThreadID)
		if err != nil {
			reason := "unavailable"
			reconcile := false
			if sf, ok := errors.AsType[*harness.SessionFailureError](err); ok {
				if sf.Reason != "" {
					reason = sf.Reason
				}
				reconcile = sf.Reconcile
			}
			return []any{false, err.Error(), reason, reconcile}
		}
		return []any{true, map[string]any{
			"sessionId":        res.sessionID,
			"providerThreadId": res.providerThreadID,
			"sessionToken":     res.sessionToken,
			"slotId":           slot.cfg.ID,
			"slotGen":          int64(slot.gen),
			"slotPluginId":     slot.cfg.PluginID,
		}}

	case "reconcile_session":
		agentID := asString(argAt(args, 0))
		actorID := asString(argAt(args, 1))
		slotGen := asUint64(argAt(args, 2))
		sessionID := asString(argAt(args, 3))
		turnID := asString(argAt(args, 4))

		ar := o.lookupAgent(agentID)
		slot := h.kernel.lookupSlot(slotGen)
		if ar == nil || slot == nil || slot.adapter == nil {
			return []any{map[string]any{
				"supported":     false,
				"status":        "failed",
				"failureReason": "unavailable",
				"error":         "harness slot unavailable",
				"reconcile":     false,
			}}
		}
		if !slot.adapter.HasCapability("reconcile") {
			return []any{map[string]any{
				"supported": false,
				"status":    "unsupported",
			}}
		}
		ctx, cancel := h.opCtx(h.kernel.actorCtx(ar.ctx, agentID, actorID))
		defer cancel()
		res, err := ar.reconcileHarnessSession(ctx, actorID, slot, sessionID, turnID)
		if err != nil {
			reason := "internal"
			reconcile := false
			if sf, ok := errors.AsType[*harness.SessionFailureError](err); ok {
				if sf.Reason != "" {
					reason = sf.Reason
				}
				reconcile = sf.Reconcile
			}
			return []any{map[string]any{
				"supported":     true,
				"status":        "failed",
				"failureReason": reason,
				"error":         err.Error(),
				"reconcile":     reconcile,
			}}
		}
		return []any{map[string]any{
			"supported":        true,
			"status":           res.Status,
			"sessionId":        res.SessionID,
			"providerThreadId": res.ResolvedProviderThreadID(),
			"recoveredTurn":    res.RecoveredTurn,
			"failureReason":    res.FailureReason,
			"error":            res.Error,
			"reconcile":        res.Reconcile,
		}}

	case "record_runtime_attempt":
		agentID := asString(argAt(args, 0))
		turnID := asString(argAt(args, 1))
		sessionID := asString(argAt(args, 2))
		clientMsgID := asString(argAt(args, 3))
		actorID := asString(argAt(args, 4))
		ar := o.lookupAgent(agentID)
		if ar == nil {
			return []any{false, "agent runtime unavailable"}
		}
		if err := ar.recordRuntimeAttempt(h.kernel.actorCtx(ar.ctx, agentID, actorID), turnID, sessionID, clientMsgID); err != nil {
			// 0.3 parity (loop.py:1353-1370, F10): propagate write failure so the turn does not start.
			o.logger.Error("record_runtime_attempt failed; aborting turn",
				slog.String("source", "orchestrator"),
				slog.String("agent_id", agentID),
				slog.String("turn_id", turnID),
				slog.String("error", err.Error()),
			)
			return []any{false, err.Error()}
		}
		return []any{true, ""}

	case "begin_turn_attempt":
		agentID := asString(argAt(args, 0))
		actorID := asString(argAt(args, 1))
		slotGen := asUint64(argAt(args, 2))
		sessionID := asString(argAt(args, 3))
		turnID := asString(argAt(args, 4))
		sessionToken := asString(argAt(args, 5))
		primaryItemID := asUint64(argAt(args, 6))
		participantItemIDs := asUint64Slice(argAt(args, 7))

		ar := o.lookupAgent(agentID)
		slot := h.kernel.lookupSlot(slotGen)
		baseCtx := h.ctx
		if ar != nil && ar.ctx != nil {
			baseCtx = ar.ctx
		}
		baseCtx = h.kernel.actorCtx(baseCtx, agentID, actorID)
		var (
			turnCtx    context.Context
			turnCancel context.CancelFunc
		)
		if timeout := o.turnTimeout(); timeout > 0 {
			turnCtx, turnCancel = context.WithTimeout(baseCtx, timeout)
		} else {
			turnCtx, turnCancel = context.WithCancel(baseCtx)
		}
		primary, _ := h.kernel.loadItem(primaryItemID)
		parts := map[string]wakeupItem{}
		if primary.conversation.ID != "" {
			parts[primary.conversation.ID] = primary
		}
		for _, it := range h.kernel.loadItems(participantItemIDs) {
			if it.conversation.ID != "" {
				if _, exists := parts[it.conversation.ID]; !exists {
					parts[it.conversation.ID] = it
				}
			}
		}
		attemptID := h.kernel.nextID()
		ta := &turnAttempt{
			id:           attemptID,
			agentID:      agentID,
			actorID:      actorID,
			slot:         slot,
			sessionID:    sessionID,
			turnID:       turnID,
			sessionToken: sessionToken,
			ctx:          turnCtx,
			cancel:       turnCancel,
			primary:      primary,
			participants: parts,
		}
		h.kernel.attempts.Store(attemptID, ta)
		h.kernel.setActiveAttempt(agentID, actorID, ta)
		if sessionID != "" && primary.conversation.ID != "" {
			h.kernel.sessionRoutes.Store(sessionID, sessionApprovalRoute{
				agentID:   agentID,
				actorID:   actorID,
				sessionID: sessionID,
				turnID:    turnID,
				primary:   primary,
			})
		}
		return []any{int64(attemptID)}

	case "start_turn":
		attemptID := asUint64(argAt(args, 0))
		text := asString(argAt(args, 1))

		raw, ok := h.kernel.attempts.Load(attemptID)
		if !ok {
			return []any{false, "turn attempt closed", "interrupted", false}
		}
		ta := raw.(*turnAttempt)
		ta.startWg.Add(1)
		defer ta.startWg.Done()

		if ta.slot == nil || ta.slot.adapter == nil {
			return []any{false, "harness adapter unavailable", "unavailable", true}
		}
		_, err := ta.slot.adapter.StartTurn(ta.ctx, ta.sessionID, harness.TurnInput{
			TurnID:    ta.turnID,
			InputText: text,
		})
		if err != nil {
			reconcile := ta.slot.adapter.ConsumeReconcile(ta.sessionID)
			reason := "execution"
			msg := err.Error()
			if sf, ok := errors.AsType[*harness.SessionFailureError](err); ok {
				if sf.Reason != "" {
					reason = sf.Reason
				}
				if sf.Message != "" {
					msg = sf.Message
				}
				if sf.Reconcile {
					reconcile = true
				}
			} else if f, ok := ta.slot.adapter.ConsumeFailure(ta.sessionID); ok && f.Reason != "" {
				reason = f.Reason
				if f.Message != "" {
					msg = f.Message
				}
				if f.Reconcile {
					reconcile = true
				}
			} else if errors.Is(err, context.Canceled) {
				reason = "interrupted"
			} else if errors.Is(err, context.DeadlineExceeded) {
				reason = "timeout"
			}
			return []any{false, scrubToken(msg, ta.sessionToken), reason, reconcile}
		}
		return []any{true, "", "", false}

	case "cancel_turn":
		attemptID := asUint64(argAt(args, 0))
		if raw, ok := h.kernel.attempts.Load(attemptID); ok {
			ta := raw.(*turnAttempt)
			if ta.slot != nil && ta.slot.adapter != nil {
				// 0.3 parity (A7): allow >= 15s for Codex/Claude Code cancel graceful tail (5s + 3s).
				cctx, cancel := context.WithTimeout(h.kernel.actorCtx(context.Background(), ta.agentID, ta.actorID), 15*time.Second)
				_ = ta.slot.adapter.CancelTurn(cctx, ta.sessionID, ta.turnID)
				cancel()
			}
		}
		return []any{true}

	case "end_turn_attempt":
		attemptID := asUint64(argAt(args, 0))
		waitUnwind := asBool(argAt(args, 1))
		if raw, ok := h.kernel.attempts.LoadAndDelete(attemptID); ok {
			ta := raw.(*turnAttempt)
			// Cancel turnCtx BEFORE unwinding so turn-scoped pending approvals invoke
			// CancelInteraction and clean up immediately.
			ta.cancel()
			if waitUnwind {
				// 0.3 parity (loop.py:1203-1207, F49): wait for startTurn stream close
				// to complete without an artificial 300ms cutoff before publishing stream.closed.
				ta.startWg.Wait()
			}
			h.kernel.clearActiveAttempt(ta.agentID, ta.actorID, ta)
			pluginID := ""
			if ta.slot != nil {
				pluginID = ta.slot.cfg.PluginID
			}
			_, _ = o.events.Publish(h.kernel.actorCtx(context.Background(), ta.agentID, ta.actorID), "harness.stream.closed", ta.agentID, ta.actorID, pluginID, map[string]any{
				"sessionId": ta.sessionID,
				"turnId":    ta.turnID,
			})
		}
		return []any{true}

	case "steer_turn":
		agentID := asString(argAt(args, 0))
		actorID := asString(argAt(args, 1))
		scopeID := asString(argAt(args, 2))
		slotGen := asUint64(argAt(args, 3))
		sessionID := asString(argAt(args, 4))
		turnID := asString(argAt(args, 5))
		itemIDs := asUint64Slice(argAt(args, 6))
		prevNotices := asStringMap(argAt(args, 7))

		ar := o.lookupAgent(agentID)
		slot := h.kernel.lookupSlot(slotGen)
		if ar == nil || slot == nil || slot.adapter == nil {
			return []any{false, 0, nil, stringMapToAny(prevNotices)}
		}
		ta := h.kernel.getActiveAttempt(agentID, actorID)
		ctx := h.kernel.actorCtx(ar.ctx, agentID, actorID)
		if ta != nil && ta.ctx != nil {
			ctx = ta.ctx
		}
		items := h.kernel.loadItems(itemIDs)
		accepted, freshIDs, nextNotices := ar.steerActiveHarnessTurn(ctx, scopeID, slot, sessionID, turnID, items, itemIDs, prevNotices)
		freshAny := make([]any, len(freshIDs))
		for i, id := range freshIDs {
			freshAny[i] = int64(id)
		}
		return []any{accepted, len(freshIDs), freshAny, stringMapToAny(nextNotices)}

	case "record_steer_outcome":
		agentID := asString(argAt(args, 0))
		actorID := asString(argAt(args, 1))
		pluginID := asString(argAt(args, 2))
		sessionID := asString(argAt(args, 3))
		turnID := asString(argAt(args, 4))
		count := asInt64(argAt(args, 5))
		accepted := asBool(argAt(args, 6))
		evName := "harness.turn.steer.not_accepted"
		if accepted {
			evName = "harness.turn.steer.accepted"
		}
		_, _ = o.events.Publish(h.kernel.actorCtx(context.Background(), agentID, actorID), evName, agentID, actorID, pluginID, map[string]any{
			"sessionId": sessionID,
			"turnId":    turnID,
			"count":     int(count),
		})
		return []any{true}

	case "has_background_job":
		agentID := asString(argAt(args, 0))
		slotGen := asUint64(argAt(args, 1))
		sessionID := asString(argAt(args, 2))
		actorID := asString(argAt(args, 3))
		ar := o.lookupAgent(agentID)
		slot := h.kernel.lookupSlot(slotGen)
		if ar == nil || slot == nil || slot.adapter == nil {
			return []any{false}
		}
		baseCtx, baseCancel := h.opCtx(ar.ctx)
		chkCtx, cancel := context.WithTimeout(h.kernel.actorCtx(baseCtx, agentID, actorID), defaultBackgroundCheckTimeout)
		has, err := slot.adapter.HasBackgroundJob(chkCtx, sessionID)
		cancel()
		baseCancel()
		if err != nil {
			// 0.3 parity: fail safe by assuming background work is active.
			return []any{true}
		}
		return []any{has}

	case "close_session":
		agentID := asString(argAt(args, 0))
		actorID := asString(argAt(args, 1))
		slotGen := asUint64(argAt(args, 2))
		slotID := asString(argAt(args, 3))
		pluginID := asString(argAt(args, 4))
		sessionID := asString(argAt(args, 5))
		sessionToken := asString(argAt(args, 6))

		if sessionToken != "" && o.ipcServer != nil {
			o.ipcServer.RevokeToken(sessionToken)
		}
		if o.activity != nil && sessionID != "" {
			o.activity.MarkSessionClosed(sessionID)
		}
		if sessionID != "" {
			h.kernel.sessionRoutes.Delete(sessionID)
			o.cancelPendingApprovalsForSession(agentID, sessionID, "session_closed")
		}
		slot := h.kernel.lookupSlot(slotGen)
		// 0.3 parity (loop.py:695-767, F11): actor transitions to Dormant immediately while
		// session teardown runs asynchronously with the full 600s budget tracked on slot.
		// Track on slot.teardownWg (not o.lookupAgent) so shutdown/hot-reload removals that
		// already deleted o.agents[agentID] still await CloseSession before stopping the VM.
		if slot != nil && slot.adapter != nil {
			evCtx := h.kernel.actorCtx(context.Background(), agentID, actorID)
			slot.pendingTeardowns.Add(1)
			slot.teardownWg.Go(func() {
				defer slot.pendingTeardowns.Add(-1)
				_, _ = o.events.Publish(evCtx, "harness.session.stopping", agentID, actorID, pluginID, map[string]any{
					"sessionId": sessionID,
					"harnessId": slotID,
				})
				closeBase, baseCancel := h.opCtx(evCtx)
				closeCtx, cancel := context.WithTimeout(closeBase, defaultCloseSessionTimeout)
				closeErr := slot.adapter.CloseSession(closeCtx, sessionID)
				cancel()
				baseCancel()
				if closeErr != nil {
					_, _ = o.events.Publish(evCtx, "harness.session.stop.failed", agentID, actorID, pluginID, map[string]any{
						"sessionId": sessionID,
						"harnessId": slotID,
						"error":     closeErr.Error(),
					})
				} else {
					_, _ = o.events.Publish(evCtx, "harness.session.stopped", agentID, actorID, pluginID, map[string]any{
						"sessionId": sessionID,
						"harnessId": slotID,
					})
				}
			})
		}
		return []any{true}

	case "clear_harness_ban":
		agentID := asString(argAt(args, 0))
		actorID := asString(argAt(args, 1))
		slotGen := asUint64(argAt(args, 2))
		ar := o.lookupAgent(agentID)
		slot := h.kernel.lookupSlot(slotGen)
		if ar != nil && slot != nil {
			ar.mu.Lock()
			wasBanned := !slot.bannedUntil.IsZero()
			slot.bannedUntil = time.Time{}
			ar.mu.Unlock()
			if wasBanned {
				_, _ = o.events.Publish(h.kernel.actorCtx(context.Background(), agentID, actorID), "harness.pool.released", agentID, actorID, slot.cfg.PluginID, map[string]any{
					"harnessId": slot.cfg.ID,
				})
			}
		}
		return []any{true}

	case "ban_harness":
		agentID := asString(argAt(args, 0))
		actorID := asString(argAt(args, 1))
		slotGen := asUint64(argAt(args, 2))
		failureReason := asString(argAt(args, 3))
		boundGen := asUint64(argAt(args, 4))
		excludedGens := asUint64Slice(argAt(args, 5))

		ar := o.lookupAgent(agentID)
		slot := h.kernel.lookupSlot(slotGen)
		if ar == nil || slot == nil {
			return []any{nil}
		}
		banUntil := o.now().Add(o.harnessBanDuration())
		ar.mu.Lock()
		slot.bannedUntil = banUntil
		ar.mu.Unlock()

		var boundSlot *harnessSlot
		if boundGen != 0 {
			boundSlot = h.kernel.lookupSlot(boundGen)
		}
		exclude := make(map[*harnessSlot]bool, len(excludedGens)+1)
		exclude[slot] = true
		for _, g := range excludedGens {
			if sl := h.kernel.lookupSlot(g); sl != nil {
				exclude[sl] = true
			}
		}
		alt := ar.selectHarnessSlot(boundSlot, exclude)
		altID := ""
		if alt != nil {
			altID = alt.cfg.ID
		}
		_, _ = o.events.Publish(h.kernel.actorCtx(context.Background(), agentID, actorID), "harness.pool.banned", agentID, actorID, slot.cfg.PluginID, map[string]any{
			"harnessId":     slot.cfg.ID,
			"banUntilMs":    banUntil.UnixMilli(),
			"failureReason": failureReason,
			"fallback":      altID,
		})
		if alt == nil {
			return []any{nil}
		}
		return []any{map[string]any{
			"slotId":       alt.cfg.ID,
			"slotGen":      int64(alt.gen),
			"slotPluginId": alt.cfg.PluginID,
		}}

	case "consume_reconcile":
		slot := h.kernel.lookupSlot(asUint64(argAt(args, 1)))
		sessionID := asString(argAt(args, 2))
		if slot == nil || slot.adapter == nil {
			return []any{false}
		}
		return []any{slot.adapter.ConsumeReconcile(sessionID)}

	case "announce_turn_terminal":
		agentID := asString(argAt(args, 0))
		partIDs := asUint64Slice(argAt(args, 1))
		evMap := toStringMap(argAt(args, 2))
		if ar := o.lookupAgent(agentID); ar != nil && evMap != nil {
			ar.announceTurnEvent(h.kernel.loadItems(partIDs), harness.Event{
				Type:          asString(evMap["type"]),
				SessionID:     asString(evMap["sessionId"]),
				TurnID:        asString(evMap["turnId"]),
				Error:         asString(evMap["error"]),
				FailureReason: asString(evMap["failureReason"]),
				Reconcile:     asBool(evMap["reconcile"]),
			})
		}
		return []any{true}

	case "report_turn_error":
		agentID := asString(argAt(args, 0))
		actorID := asString(argAt(args, 1))
		partIDs := asUint64Slice(argAt(args, 2))
		failureReason := asString(argAt(args, 3))
		errText := asString(argAt(args, 4))
		unknown := asBool(argAt(args, 5))
		if ar := o.lookupAgent(agentID); ar != nil {
			ar.reportTurnError(actorID, h.kernel.loadItems(partIDs), failureReason, errText, unknown)
		}
		return []any{true}

	case "publish_event":
		evName := asString(argAt(args, 0))
		agentID := asString(argAt(args, 1))
		actorID := asString(argAt(args, 2))
		pluginID := asString(argAt(args, 3))
		payload := toStringMap(argAt(args, 4))
		_, _ = o.events.Publish(h.kernel.actorCtx(context.Background(), agentID, actorID), evName, agentID, actorID, pluginID, payload)
		return []any{true}

	default:
		return []any{nil}
	}
}

// --- Supervisor Go client helpers ---

type agentActorsSnapshot struct {
	turns          []string
	inUseSlots     map[string]struct{}
	workingSinceMs int64
	workingOn      string
	busy           bool
}

func (o *Orchestrator) lookupAgent(agentID string) *agentRuntime {
	o.mu.RLock()
	ar := o.agents[agentID]
	o.mu.RUnlock()
	return ar
}

func (o *Orchestrator) supervisorCall(ctx context.Context, cmd string, args ...any) ([]any, error) {
	if o == nil || o.spaceNet == nil {
		return nil, errors.New("orchestrator: spacenet node not initialized")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	callArgs := make([]any, 0, 1+len(args))
	callArgs = append(callArgs, cmd)
	callArgs = append(callArgs, args...)
	return o.spaceNet.Call(ctx, kernelSupervisorName, callArgs...)
}

func (o *Orchestrator) supervisorSend(cmd string, args ...any) {
	if o == nil || o.spaceNet == nil {
		return
	}
	sendArgs := make([]any, 0, 1+len(args))
	sendArgs = append(sendArgs, cmd)
	sendArgs = append(sendArgs, args...)
	_ = o.spaceNet.Send(kernelSupervisorName, sendArgs...)
}

func (o *Orchestrator) updateAgentActorConfig(ctx context.Context, agentID string, idleTimeoutSec float64) {
	if o == nil || o.spaceNet == nil || strings.TrimSpace(agentID) == "" {
		return
	}
	uctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_, _ = o.supervisorCall(uctx, "update_agent_config", agentID, map[string]any{
		"idleTimeoutSec":  idleTimeoutSec,
		"steerDebounceMs": o.steerDebounce().Milliseconds(),
		"turnTimeoutMs":   o.turnTimeout().Milliseconds(),
	})
}

func (o *Orchestrator) wakeActor(ctx context.Context, agentID, actorID, scopeID string, item wakeupItem) bool {
	if o.kernel == nil {
		return false
	}
	if len(item.routeMeta) > 0 {
		o.kernel.setActorRoute(agentID, actorID, item.routeMeta)
	}
	itemID := o.kernel.storeItem(item)
	workLabel := strings.TrimSpace(item.conversation.DisplayName)
	if workLabel == "" {
		workLabel = item.conversation.Target
	}
	var chGen uint64
	if item.channelSlot != nil {
		chGen = item.channelSlot.gen
	}
	payload := map[string]any{
		"itemId":     int64(itemID),
		"convId":     item.conversation.ID,
		"channelId":  item.channelID,
		"channelGen": int64(chGen),
		"workLabel":  workLabel,
	}
	res, err := o.supervisorCall(ctx, "wake", agentID, actorID, scopeID, payload)
	if err != nil || len(res) == 0 || !asBool(res[0]) {
		o.kernel.releaseItems([]uint64{itemID})
		return false
	}
	return true
}

func (o *Orchestrator) snapshotAgentActors(ctx context.Context, agentID string) agentActorsSnapshot {
	out := agentActorsSnapshot{
		inUseSlots: make(map[string]struct{}),
	}
	qctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	res, err := o.supervisorCall(qctx, "snapshot_agent", agentID)
	if err != nil || len(res) == 0 {
		return out
	}
	m := toStringMap(res[0])
	if m == nil {
		return out
	}
	out.turns = asStringSlice(m["turns"])
	for _, slotID := range asStringSlice(m["inUseSlots"]) {
		if slotID != "" {
			out.inUseSlots[slotID] = struct{}{}
		}
	}
	out.workingSinceMs = asInt64(m["workingSinceMs"])
	out.workingOn = asString(m["workingOn"])
	out.busy = asBool(m["busy"])
	return out
}

func (o *Orchestrator) isAgentBusy(ctx context.Context, agentID string) bool {
	res, err := o.supervisorCall(ctx, "is_agent_busy", agentID)
	if err != nil || len(res) == 0 {
		// 0.3 parity (F03): query errors fail safe as busy, never idle.
		return true
	}
	return asBool(res[0])
}

func (o *Orchestrator) isHarnessBusy(ctx context.Context, agentID string, slot *harnessSlot) bool {
	if slot != nil && slot.pendingTeardowns.Load() > 0 {
		return true
	}
	var slotGen uint64
	if slot != nil {
		slotGen = slot.gen
	}
	res, err := o.supervisorCall(ctx, "is_harness_busy", agentID, int64(slotGen))
	if err != nil || len(res) == 0 {
		// 0.3 parity (F03): query errors fail safe as busy, never idle.
		return true
	}
	if asBool(res[0]) {
		return true
	}
	// Re-check pendingTeardowns because is_harness_busy may have just started an async close_session.
	if slot != nil && slot.pendingTeardowns.Load() > 0 {
		return true
	}
	return false
}

func (o *Orchestrator) isChannelBusy(ctx context.Context, agentID, channelID string, channelGen uint64) bool {
	res, err := o.supervisorCall(ctx, "is_channel_busy", agentID, channelID, int64(channelGen))
	if err != nil || len(res) == 0 {
		// 0.3 parity (F03): query errors fail safe as busy, never idle.
		return true
	}
	return asBool(res[0])
}

func (o *Orchestrator) stopAgentActors(ctx context.Context, agentID string) {
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	_, _ = o.supervisorCall(sctx, "stop_agent", agentID)
	if o.kernel != nil {
		o.kernel.clearAgentRoutes(agentID)
	}
}

func (o *Orchestrator) notifySessionExpired(agentID string, slotGen uint64, sessionID string, preserveThread bool) {
	o.supervisorSend("session_expired", agentID, int64(slotGen), sessionID, preserveThread)
}

func (o *Orchestrator) sendActorHarnessEvent(actorHandle uint32, ev map[string]any) {
	if o == nil || o.spaceNet == nil || actorHandle == 0 {
		return
	}
	_ = o.spaceNet.Send(spnrt.FormatHandle(actorHandle), "harness_event", ev)
}

// --- lua-seri decoding helpers ---

func argAt(args []any, i int) any {
	if i < 0 || i >= len(args) {
		return nil
	}
	return args[i]
}

func asString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return ""
	}
}

func asBool(v any) bool {
	b, _ := v.(bool)
	return b
}

func asInt64(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case int32:
		return int64(x)
	case uint64:
		return int64(x)
	case uint32:
		return int64(x)
	case float64:
		return int64(x)
	default:
		return 0
	}
}

func asUint64(v any) uint64 {
	n := asInt64(v)
	if n <= 0 {
		return 0
	}
	return uint64(n)
}

func asUint64Slice(v any) []uint64 {
	switch x := v.(type) {
	case map[any]any:
		if len(x) == 0 {
			return nil
		}
		keys := make([]int64, 0, len(x))
		for k := range x {
			if idx, ok := k.(int64); ok && idx >= 1 {
				keys = append(keys, idx)
			}
		}
		slices.Sort(keys)
		out := make([]uint64, 0, len(keys))
		for _, idx := range keys {
			if id := asUint64(x[idx]); id > 0 {
				out = append(out, id)
			}
		}
		return out
	case []any:
		out := make([]uint64, 0, len(x))
		for _, elem := range x {
			if id := asUint64(elem); id > 0 {
				out = append(out, id)
			}
		}
		return out
	default:
		return nil
	}
}

func asStringSlice(v any) []string {
	switch x := v.(type) {
	case map[any]any:
		if len(x) == 0 {
			return nil
		}
		keys := make([]int64, 0, len(x))
		for k := range x {
			if idx, ok := k.(int64); ok && idx >= 1 {
				keys = append(keys, idx)
			}
		}
		slices.Sort(keys)
		out := make([]string, 0, len(keys))
		for _, idx := range keys {
			out = append(out, asString(x[idx]))
		}
		return out
	case []any:
		out := make([]string, 0, len(x))
		for _, elem := range x {
			out = append(out, asString(elem))
		}
		return out
	default:
		return nil
	}
}

func asStringMap(v any) map[string]string {
	m := toStringMap(v)
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, val := range m {
		if s := asString(val); s != "" {
			out[k] = s
		}
	}
	return out
}

func stringMapToAny(m map[string]string) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func toStringMap(v any) map[string]any {
	switch x := v.(type) {
	case map[string]any:
		return x
	case map[any]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			ks, ok := k.(string)
			if !ok {
				continue
			}
			out[ks] = normalizeSeriValue(val)
		}
		return out
	default:
		return nil
	}
}

func normalizeSeriValue(v any) any {
	m, ok := v.(map[any]any)
	if !ok {
		return v
	}
	if len(m) == 0 {
		return map[string]any{}
	}
	isSeq := true
	maxIdx := int64(0)
	for k := range m {
		idx, ok := k.(int64)
		if !ok || idx < 1 {
			isSeq = false
			break
		}
		if idx > maxIdx {
			maxIdx = idx
		}
	}
	if isSeq && int(maxIdx) == len(m) {
		arr := make([]any, len(m))
		for i := int64(1); i <= maxIdx; i++ {
			arr[i-1] = normalizeSeriValue(m[i])
		}
		return arr
	}
	out := make(map[string]any, len(m))
	for k, val := range m {
		if ks, ok := k.(string); ok {
			out[ks] = normalizeSeriValue(val)
		}
	}
	return out
}

// Suppress unused io import guard if needed in future expansions.
var _ io.Closer
