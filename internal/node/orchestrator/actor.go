package orchestrator

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/node/harness"
	"github.com/yuchanns/bazaar-compute-node/internal/node/ipc"
	"github.com/yuchanns/bazaar-compute-node/internal/node/templates"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

func (o *Orchestrator) now() time.Time {
	if o != nil && o.opts.NowFunc != nil {
		return o.opts.NowFunc()
	}
	return time.Now()
}

func (o *Orchestrator) harnessBanDuration() time.Duration {
	if o != nil && o.opts.HarnessBanDuration > 0 {
		return o.opts.HarnessBanDuration
	}
	return defaultHarnessBanDuration
}

func (o *Orchestrator) steerDebounce() time.Duration {
	if o != nil && o.opts.SteerDebounce > 0 {
		return o.opts.SteerDebounce
	}
	return defaultSteerDebounce
}

func (o *Orchestrator) approvalTimeout() time.Duration {
	if o != nil && o.opts.ApprovalTimeout > 0 {
		return o.opts.ApprovalTimeout
	}
	return defaultApprovalTimeout
}

func (o *Orchestrator) turnTimeout() time.Duration {
	if o != nil && o.opts.TurnTimeout > 0 {
		return o.opts.TurnTimeout
	}
	return 0
}

func (o *Orchestrator) openSessionRetries() int {
	if o != nil && o.opts.OpenSessionRetries != nil && *o.opts.OpenSessionRetries >= 0 {
		return *o.opts.OpenSessionRetries
	}
	return defaultOpenSessionRetries
}

func (o *Orchestrator) openRetryBaseDelay() time.Duration {
	if o != nil && o.opts.OpenRetryBaseDelay > 0 {
		return o.opts.OpenRetryBaseDelay
	}
	return time.Second
}

// selectHarnessSlot implements strict 0.3 AgentLoop.select parity (loop.py:274-300):
//  1. Keep actor's currently bound running, non-excluded, non-banned harness.
//  2. Otherwise pick the lowest-priority (earliest configured) running, non-excluded, non-banned harness.
//  3. If ALL running non-excluded harnesses are banned, pick the one with the earliest bannedUntil
//     (NEVER lock out an agent for 1 hour when every harness is banned!).
func (ar *agentRuntime) selectHarnessSlot(boundSlot *harnessSlot, exclude map[*harnessSlot]bool) *harnessSlot {
	now := ar.orch.now()

	ar.mu.Lock()
	defer ar.mu.Unlock()

	if boundSlot != nil &&
		!boundSlot.stopping.Load() &&
		boundSlot.adapter != nil &&
		!exclude[boundSlot] &&
		!now.Before(boundSlot.bannedUntil) {
		return boundSlot
	}

	var candidates []*harnessSlot
	for _, slot := range ar.harnesses {
		if slot == nil || slot.stopping.Load() || slot.adapter == nil || exclude[slot] {
			continue
		}
		candidates = append(candidates, slot)
	}
	if len(candidates) == 0 {
		return nil
	}
	slices.SortStableFunc(candidates, func(a, b *harnessSlot) int {
		if a.priority < b.priority {
			return -1
		}
		if a.priority > b.priority {
			return 1
		}
		return 0
	})
	for _, slot := range candidates {
		if !now.Before(slot.bannedUntil) {
			return slot
		}
	}
	// All candidates are banned: pick earliest expiry (0.3 loop.py:300).
	best := candidates[0]
	for _, slot := range candidates[1:] {
		if slot.bannedUntil.Before(best.bannedUntil) {
			best = slot
		}
	}
	return best
}

func (ar *agentRuntime) actorKeyForConversation(convID, routeKey string) (actorID, scopeID string) {
	ar.mu.Lock()
	mode := ar.cfg.Mode
	ar.mu.Unlock()
	if mode == config.ModeDangerousIndividual {
		if routeKey != "" {
			return ar.id + "@" + routeKey, ""
		}
		return ar.id, ""
	}
	if routeKey != "" {
		return convID + "@" + routeKey, convID
	}
	return convID, convID
}

func (ar *agentRuntime) hasPrimaryHarnessRunning() bool {
	ar.mu.Lock()
	defer ar.mu.Unlock()
	primaryID := ""
	for _, hc := range ar.cfg.Harnesses {
		if hc.IsEnabled() {
			primaryID = hc.ID
			break
		}
	}
	if primaryID == "" {
		return false
	}
	for _, slot := range ar.harnesses {
		if slot != nil && slot.cfg.ID == primaryID && !slot.stopping.Load() && slot.adapter != nil {
			return true
		}
	}
	return false
}

func (ar *agentRuntime) wakeMessage(ctx context.Context, conv conversation.Conversation, msg conversation.Message, channelID, wakeID string) bool {
	if ar.ctx.Err() != nil || ar.orch.stopping.Load() {
		return false
	}
	// 0.3 parity (loop.py:259-262, 312-316): require priority-0 primary runtime to be running on wakeup.
	if !ar.hasPrimaryHarnessRunning() || ar.selectHarnessSlot(nil, nil) == nil {
		return false
	}

	routeMeta := storage.RouteMetaFromContext(ctx)
	routeKey := storage.RouteKeyFromMeta(routeMeta)

	anchor := msg
	if ar.orch.remStore != nil {
		resolved, err := ar.orch.remStore.ResolveAnchor(ctx, ar.id, msg)
		if err != nil || resolved == nil {
			return false
		}
		anchor = *resolved
	}

	if channelID == "" {
		channelID = conv.ChannelID
	}
	ar.mu.Lock()
	chSlot := ar.channels[channelID]
	chRunning := chSlot != nil && !chSlot.stopping.Load() && !chSlot.draining.Load() && chSlot.adapter != nil
	if !chRunning && channelID == "" {
		for id, cs := range ar.channels {
			if cs != nil && !cs.stopping.Load() && !cs.draining.Load() && cs.adapter != nil {
				channelID = id
				chSlot = cs
				chRunning = true
				break
			}
		}
	}
	if !chRunning {
		ar.mu.Unlock()
		return false
	}
	if msg.Seq > ar.notified[conv.ID] {
		ar.notified[conv.ID] = msg.Seq
	}
	ar.mu.Unlock()

	actorID, scopeID := ar.actorKeyForConversation(conv.ID, routeKey)
	return ar.orch.wakeActor(ar.ctx, ar.id, actorID, scopeID, wakeupItem{
		conversation: conv,
		message:      msg,
		anchor:       anchor,
		channelID:    channelID,
		channelSlot:  chSlot,
		wakeID:       wakeID,
		routeMeta:    routeMeta,
		routeKey:     routeKey,
	})
}

func (ar *agentRuntime) buildInboxNoticeMessages(ctx context.Context, msgs []conversation.Message) []templates.InboxNoticeMessage {
	convCache := make(map[string]conversation.Conversation)
	targetCache := make(map[string]string)

	out := make([]templates.InboxNoticeMessage, 0, len(msgs))
	for _, m := range msgs {
		conv, ok := convCache[m.ConversationID]
		if !ok {
			if loaded, err := ar.orch.convStore.GetConversation(ctx, ar.id, m.ConversationID); err == nil && loaded != nil {
				conv = *loaded
			} else {
				conv = conversation.Conversation{ID: m.ConversationID, Target: m.Target, Kind: conversation.KindGroup}
			}
			convCache[m.ConversationID] = conv
		}
		disp, ok := targetCache[m.ConversationID]
		if !ok {
			if proj, err := ar.orch.convStore.DisplayTargetFor(ctx, conv); err == nil && proj != "" {
				disp = proj
			} else {
				disp = conv.Target
			}
			targetCache[m.ConversationID] = disp
		}
		if disp != "" {
			m.Target = disp
		}
		out = append(out, templates.InboxNoticeMessageFromConversation(m, conv.Kind))
	}
	return out
}

func (ar *agentRuntime) buildTurnNotice(ctx context.Context, scopeID string, prevNotices map[string]string) (string, map[string]string, error) {
	summary, err := ar.orch.convStore.UnreadSummary(ctx, ar.id, scopeID, 100)
	if err != nil {
		return "", prevNotices, err
	}
	if summary == nil || len(summary.Messages) == 0 {
		return "", prevNotices, nil
	}
	items := ar.buildInboxNoticeMessages(ctx, summary.Messages)
	pending, nextNotices := ar.orch.pendingNotices(prevNotices)
	text, err := templates.RenderInboxNotice(templates.InboxNoticeInput{
		Messages:                items,
		TotalUnreadCount:        summary.Total,
		ClosingBracketOnOwnLine: true,
		Notices:                 pending,
	})
	if err != nil {
		return "", prevNotices, err
	}
	return text, nextNotices, nil
}

// steerActiveHarnessTurn checks whether pending items are still unread, builds a content-free
// inbox notice, and invokes the harness plugin's steerTurn export preserving its boolean outcome.
func (ar *agentRuntime) steerActiveHarnessTurn(
	ctx context.Context,
	scopeID string,
	slot *harnessSlot,
	sessionID, turnID string,
	items []wakeupItem,
	itemIDs []uint64,
	prevNotices map[string]string,
) (accepted bool, freshIDs []uint64, nextNotices map[string]string) {
	nextNotices = prevNotices
	if slot == nil || slot.adapter == nil {
		return false, nil, nextNotices
	}

	fresh := make([]wakeupItem, 0, len(items))
	freshIDs = make([]uint64, 0, len(items))
	for i, it := range items {
		conv, err := ar.orch.convStore.GetConversation(ctx, ar.id, it.conversation.ID)
		if err != nil || conv == nil || it.message.Seq > conv.DeliveredSeq {
			fresh = append(fresh, it)
			if i < len(itemIDs) {
				freshIDs = append(freshIDs, itemIDs[i])
			}
		}
	}
	if len(fresh) == 0 {
		return true, nil, nextNotices
	}

	summary, _ := ar.orch.convStore.UnreadSummary(ctx, ar.id, scopeID, 0)
	total := len(fresh)
	if summary != nil && summary.Total > total {
		total = summary.Total
	}
	msgs := make([]conversation.Message, len(fresh))
	for i, it := range fresh {
		msgs[i] = it.message
	}
	pending, candidateNext := ar.orch.pendingNotices(prevNotices)
	text, err := templates.RenderInboxNotice(templates.InboxNoticeInput{
		Messages:                ar.buildInboxNoticeMessages(ctx, msgs),
		TotalUnreadCount:        total,
		ClosingBracketOnOwnLine: false,
		Notices:                 pending,
	})
	if err != nil {
		return false, freshIDs, nextNotices
	}

	steerCtx, cancel := context.WithTimeout(ctx, defaultOpenSessionTimeout)
	ok, steerErr := slot.adapter.SteerTurn(steerCtx, sessionID, turnID, text)
	cancel()
	if steerErr != nil {
		ok = false
	}
	if ok {
		nextNotices = candidateNext
	}
	return ok, freshIDs, nextNotices
}

// reconcileHarnessSession runs 0.3 Harness.reconcile_session with a 60s timeout and publishes
// harness.session.reconciled audit telemetry (loop.py:814-857).
func (ar *agentRuntime) reconcileHarnessSession(
	ctx context.Context,
	actorID string,
	slot *harnessSlot,
	sessionID, turnID string,
) (harness.ReconcileSessionResult, error) {
	if slot == nil || slot.adapter == nil {
		return harness.ReconcileSessionResult{}, errors.New("harness slot unavailable")
	}
	rctx, cancel := context.WithTimeout(ctx, defaultReconcileSessionTimeout)
	res, err := slot.adapter.ReconcileSession(rctx, sessionID, harness.ReconcileSessionInput{
		TurnID: turnID,
	})
	cancel()
	if errors.Is(err, harness.ErrReconcileUnsupported) {
		return res, err
	}
	payload := map[string]any{
		"sessionId":     sessionID,
		"harnessId":     slot.cfg.ID,
		"status":        res.Status,
		"recoveredTurn": res.RecoveredTurn,
	}
	if pt := res.ResolvedProviderThreadID(); pt != "" {
		payload["providerThreadId"] = pt
	}
	if err != nil {
		payload["status"] = "failed"
		payload["error"] = err.Error()
	} else if res.Status != "confirmed" {
		payload["failureReason"] = res.FailureReason
		payload["error"] = res.Error
		payload["reconcile"] = res.Reconcile
	}
	_, _ = ar.orch.events.Publish(ctx, "harness.session.reconciled", ar.id, actorID, slot.cfg.PluginID, payload)
	return res, err
}

func (ar *agentRuntime) collectBotNames() []string {
	ar.mu.Lock()
	defer ar.mu.Unlock()
	names := make([]string, 0, len(ar.cfg.Channels))
	for _, ccfg := range ar.cfg.Channels {
		cs := ar.channels[ccfg.ID]
		if cs == nil || cs.identity == nil {
			continue
		}
		label := strings.TrimSpace(cs.identity.Name)
		if label == "" {
			label = strings.TrimSpace(cs.identity.Username)
		}
		if label == "" {
			label = strings.TrimSpace(cs.identity.ID)
		}
		if label != "" && !slices.Contains(names, label) {
			names = append(names, label)
		}
	}
	return names
}

// openHarnessSession opens a fresh harness session on slot without calling inspectSlot on the hot path.
// Retries up to defaultOpenSessionRetries with reconcile_session recovery (when openSession reports
// reconcile=true) and TimerWheel jittered backoff matching 0.3 loop.py:606-694, 859-897.
// Provider thread IDs are NEVER persisted across idle close or node restart; resumeThreadID is
// supplied only for in-memory crash recovery within an existing binding.
func (ar *agentRuntime) openHarnessSession(
	ctx context.Context,
	actorID, scopeID string,
	actorHandle uint32,
	slot *harnessSlot,
	resumeThreadID string,
) (openedSession, error) {
	retries := ar.orch.openSessionRetries()
	baseDelay := ar.orch.openRetryBaseDelay()
	var lastErr error

	ar.mu.Lock()
	agentCfg := ar.cfg
	workspaceDir := ar.workspaceDir
	ar.mu.Unlock()

	instructions, err := templates.RenderDeveloperInstructions(templates.DeveloperInstructionContext{
		AgentName: agentCfg.Name,
		BotNames:  ar.collectBotNames(),
		AgentID:   ar.id,
		Workspace: workspaceDir,
		Mode:      agentCfg.Mode,
	})
	if err != nil {
		return openedSession{}, err
	}

	resumeID := strings.TrimSpace(resumeThreadID)
	var recoveringSID, recoveringToken string

	for attempt := 0; attempt <= retries; attempt++ {
		if ctx.Err() != nil {
			if recoveringSID != "" {
				cctx, ccancel := context.WithTimeout(context.Background(), 15*time.Second)
				_ = slot.adapter.CloseSession(cctx, recoveringSID)
				ccancel()
				ar.orch.ipcServer.RevokeToken(recoveringToken)
			}
			return openedSession{}, ctx.Err()
		}

		var (
			sessionID string
			token     string
			openRes   harness.OpenSessionResult
			openErr   error
		)
		if recoveringSID != "" {
			sessionID = recoveringSID
			token = recoveringToken
			openErr = &harness.SessionFailureError{SessionID: sessionID, Reconcile: true}
		} else {
			sessionID = uuid.NewV7().String()
			token = ar.orch.ipcServer.IssueToken(ipc.SessionClaims{
				AgentID:        ar.id,
				ActorID:        actorID,
				ConversationID: scopeID,
				WorkspaceDir:   workspaceDir,
				Mode:           agentCfg.Mode,
				RouteMeta:      storage.RouteMetaFromContext(ctx),
			})

			pathEnv := os.Getenv("PATH")
			if ar.bccCommand != "" {
				binDir := filepath.Dir(ar.bccCommand)
				if pathEnv != "" {
					pathEnv = binDir + string(os.PathListSeparator) + pathEnv
				} else {
					pathEnv = binDir
				}
			}

			openResume := resumeID
			if attempt > 0 {
				openResume = ""
			}

			env := map[string]string{
				"PATH":                   pathEnv,
				"BCN_AGENT_ID":           ar.id,
				"BCN_AGENT_MODE":         agentCfg.Mode,
				"BCN_ACTOR_ID":           actorID,
				"BCN_RUNTIME_SESSION_ID": sessionID,
				"BCN_IPC_ENDPOINT":       ar.orch.ipcServer.Endpoint(),
				"BCN_SESSION_TOKEN":      token,
			}

			_, _ = ar.orch.events.Publish(ctx, "harness.session.requested", ar.id, actorID, slot.cfg.PluginID, map[string]any{
				"sessionId":     sessionID,
				"harnessId":     slot.cfg.ID,
				"workspace":     workspaceDir,
				"sandboxPolicy": agentCfg.Sandbox,
			})

			openCtx, cancel := context.WithTimeout(ctx, defaultOpenSessionTimeout)
			openRes, openErr = slot.adapter.OpenSession(openCtx, harness.OpenSessionInput{
				SessionID:       sessionID,
				ResumeSessionID: openResume,
				Workspace:       workspaceDir,
				Instructions:    instructions,
				SandboxPolicy:   agentCfg.Sandbox,
				Env:             env,
				RedactSecrets:   []string{token},
			}, func(ev harness.Event) {
				ar.handleHarnessEvent(actorID, actorHandle, slot, ev)
			})
			cancel()
		}

		if openErr == nil {
			finalSID := openRes.SessionID
			if finalSID == "" {
				finalSID = sessionID
			}
			provThread := openRes.ResolvedProviderThreadID()
			if provThread == "" {
				provThread = slot.adapter.ProviderThreadID(finalSID)
			}
			_, _ = ar.orch.events.Publish(ctx, "harness.session.started", ar.id, actorID, slot.cfg.PluginID, map[string]any{
				"sessionId":        finalSID,
				"harnessId":        slot.cfg.ID,
				"providerThreadId": provThread,
			})
			return openedSession{
				sessionID:        finalSID,
				providerThreadID: provThread,
				sessionToken:     token,
			}, nil
		}

		// 0.3 parity (loop.py:878-888): when openSession reports a recoverable failure,
		// attempt reconcile_session before backing off or closing.
		keepRecovering := false
		if sf, ok := errors.AsType[*harness.SessionFailureError](openErr); ok && sf.Reconcile && slot.adapter.HasCapability("reconcile") {
			recSID := sf.SessionID
			if recSID == "" {
				recSID = sessionID
			}
			recRes, recErr := ar.reconcileHarnessSession(ctx, actorID, slot, recSID, "")
			if recErr == nil && recRes.Status == "confirmed" {
				if recRes.RecoveredTurn {
					cctx, ccancel := context.WithTimeout(context.Background(), 15*time.Second)
					_ = slot.adapter.CloseSession(cctx, recSID)
					ccancel()
					ar.orch.ipcServer.RevokeToken(token)
					return openedSession{}, errors.New("session establishment recovered an active turn")
				}
				provThread := recRes.ResolvedProviderThreadID()
				if provThread == "" {
					provThread = slot.adapter.ProviderThreadID(recSID)
				}
				_, _ = ar.orch.events.Publish(ctx, "harness.session.started", ar.id, actorID, slot.cfg.PluginID, map[string]any{
					"sessionId":        recSID,
					"harnessId":        slot.cfg.ID,
					"providerThreadId": provThread,
				})
				return openedSession{
					sessionID:        recSID,
					providerThreadID: provThread,
					sessionToken:     token,
				}, nil
			}
			if recErr != nil {
				openErr = recErr
			} else if recRes.Error != "" {
				openErr = &harness.SessionFailureError{
					SessionID: recSID,
					Reason:    recRes.FailureReason,
					Message:   recRes.Error,
					Reconcile: recRes.Reconcile,
				}
			}
			if recErr == nil && recRes.Reconcile {
				keepRecovering = true
				recoveringSID = recSID
				recoveringToken = token
			} else {
				cctx, ccancel := context.WithTimeout(context.Background(), 15*time.Second)
				_ = slot.adapter.CloseSession(cctx, recSID)
				ccancel()
			}
		} else if sf, ok := errors.AsType[*harness.SessionFailureError](openErr); ok && sf.Reconcile {
			recSID := sf.SessionID
			if recSID == "" {
				recSID = sessionID
			}
			cctx, ccancel := context.WithTimeout(context.Background(), 15*time.Second)
			_ = slot.adapter.CloseSession(cctx, recSID)
			ccancel()
		}

		if !keepRecovering {
			recoveringSID = ""
			recoveringToken = ""
			ar.orch.ipcServer.RevokeToken(token)
		}
		lastErr = openErr
		_, _ = ar.orch.events.Publish(ctx, "harness.session.failed", ar.id, actorID, slot.cfg.PluginID, map[string]any{
			"sessionId": sessionID,
			"harnessId": slot.cfg.ID,
			"error":     scrubToken(openErr.Error(), token),
		})
		if attempt == retries {
			break
		}

		// Jittered backoff in [0, min(baseDelay<<attempt, 30s)] matching 0.3 loop.py:889-896.
		capDelay := min(baseDelay<<attempt, 30*time.Second)
		jitterMs := int64(0)
		if capMs := capDelay.Milliseconds(); capMs > 0 {
			if n, rerr := rand.Int(rand.Reader, big.NewInt(capMs+1)); rerr == nil {
				jitterMs = n.Int64()
			}
		}
		if jitterMs > 0 {
			if err := ar.orch.wheel.Sleep(ctx, time.Duration(jitterMs)*time.Millisecond); err != nil {
				if recoveringSID != "" {
					cctx, ccancel := context.WithTimeout(context.Background(), 15*time.Second)
					_ = slot.adapter.CloseSession(cctx, recoveringSID)
					ccancel()
					ar.orch.ipcServer.RevokeToken(recoveringToken)
				}
				return openedSession{}, err
			}
		}
	}

	if recoveringSID != "" {
		cctx, ccancel := context.WithTimeout(context.Background(), 15*time.Second)
		_ = slot.adapter.CloseSession(cctx, recoveringSID)
		ccancel()
		ar.orch.ipcServer.RevokeToken(recoveringToken)
	}
	if lastErr == nil {
		lastErr = errors.New("harness session failed to open")
	}
	return openedSession{}, lastErr
}

func (ar *agentRuntime) hasRuntimeAttempt(ctx context.Context, turnID string) (bool, error) {
	dbCtx := storage.WithDBScope(ctx, storage.DBScopeConversation)
	db, err := ar.orch.dbSrc.DB(dbCtx)
	if err != nil {
		return false, err
	}
	var one int
	err = db.QueryRowContext(dbCtx, `SELECT 1 FROM runtime_attempts WHERE turn_id = ? LIMIT 1`, turnID).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (ar *agentRuntime) recordRuntimeAttempt(ctx context.Context, turnID, sessionID, clientMsgID string) error {
	dbCtx := storage.WithDBScope(ctx, storage.DBScopeConversation)
	db, err := ar.orch.dbSrc.DB(dbCtx)
	if err != nil {
		return err
	}
	_, err = db.ExecContext(dbCtx,
		`INSERT INTO runtime_attempts (turn_id, agent_id, session_id, client_message_id, started_at)
		 VALUES (?, ?, ?, ?, ?)`,
		turnID, ar.id, sessionID, clientMsgID, ar.orch.now().UnixMilli(),
	)
	return err
}

func (ar *agentRuntime) handleHarnessEvent(actorID string, actorHandle uint32, slot *harnessSlot, ev harness.Event) {
	orch := ar.orch
	orch.activity.ObserveEvent(ar.id, "harness."+ev.Type)
	evCtx := orch.kernel.actorCtx(context.Background(), ar.id, actorID)

	broadcastNonTerminal := func() {
		ta := orch.kernel.getActiveAttempt(ar.id, actorID)
		if ta != nil && matchesTurnAttempt(ta, ev) {
			ar.announceTurnEvent(ta.allParticipants(), ev)
		}
	}

	switch ev.Type {
	case "session_started":
		pt := ev.ResolvedProviderThreadID()
		if pt != "" {
			orch.sendActorHarnessEvent(actorHandle, map[string]any{
				"type":             "session_started",
				"sessionId":        ev.SessionID,
				"providerThreadId": pt,
			})
		}
		_, _ = orch.events.Publish(evCtx, "harness.session_started", ar.id, actorID, slot.cfg.PluginID, map[string]any{
			"sessionId":        ev.SessionID,
			"providerThreadId": pt,
			"model":            ev.Model,
		})

	case "usage_updated":
		orch.activity.ObserveUsage(ar.id, ev.SessionID, ev.Usage)
		_, _ = orch.events.Publish(evCtx, "harness.usage_updated", ar.id, actorID, slot.cfg.PluginID, map[string]any{
			"sessionId": ev.SessionID,
			"turnId":    ev.TurnID,
			"usage":     ev.Usage,
			"metadata":  ev.Metadata,
		})
		broadcastNonTerminal()

	case "session_expired":
		// 0.3 parity (loop.py:782-800): broadcast via .bcn_supervisor.
		// Instruction/skill refresh expires sibling bindings and clears provider threads;
		// unexpected process exit (preserveThread=true) expires only the dead session and
		// keeps its in-memory providerThreadId so the next turn can reopen and resume cleanly.
		preserveThread := ev.PreserveProviderThread()
		orch.notifySessionExpired(ar.id, slot.gen, ev.SessionID, preserveThread)
		_, _ = orch.events.Publish(evCtx, "harness.session_expired", ar.id, actorID, slot.cfg.PluginID, map[string]any{
			"sessionId":      ev.SessionID,
			"harnessId":      slot.cfg.ID,
			"preserveThread": preserveThread,
			"metadata":       ev.Metadata,
		})

	case "turn_started":
		orch.sendActorHarnessEvent(actorHandle, map[string]any{
			"type":      "turn_started",
			"sessionId": ev.SessionID,
			"turnId":    ev.TurnID,
		})
		_, _ = orch.events.Publish(evCtx, "harness.turn_started", ar.id, actorID, slot.cfg.PluginID, map[string]any{
			"sessionId": ev.SessionID,
			"turnId":    ev.TurnID,
			"model":     ev.Model,
			"metadata":  ev.Metadata,
		})
		broadcastNonTerminal()

	case "approval_requested":
		ta := orch.kernel.getActiveAttempt(ar.id, actorID)
		ar.wg.Go(func() {
			ar.handleApprovalRequest(actorID, slot, ta, ev)
		})

	case "approval_cancelled":
		ar.cancelPendingApprovalByRequest(ev.SessionID, ev.RequestID)

	case "turn_completed", "turn_failed", "turn_cancelled":
		// 0.3 parity (loop.py:1158-1167, 1578): terminal events are NOT announced to channels here
		// because failover retries may continue; bcn_agent_actor announces the single final terminal
		// outcome once at turn settlement.
		orch.sendActorHarnessEvent(actorHandle, map[string]any{
			"type":          ev.Type,
			"sessionId":     ev.SessionID,
			"turnId":        ev.TurnID,
			"error":         ev.Error,
			"code":          ev.Code,
			"failureReason": ev.FailureReason,
			"reconcile":     ev.Reconcile,
		})
		_, _ = orch.events.Publish(evCtx, "harness."+ev.Type, ar.id, actorID, slot.cfg.PluginID, map[string]any{
			"sessionId":     ev.SessionID,
			"turnId":        ev.TurnID,
			"error":         ev.Error,
			"code":          ev.Code,
			"failureReason": ev.FailureReason,
			"reconcile":     ev.Reconcile,
			"metadata":      ev.Metadata,
		})

	default:
		_, _ = orch.events.Publish(evCtx, "harness."+ev.Type, ar.id, actorID, slot.cfg.PluginID, map[string]any{
			"sessionId":  ev.SessionID,
			"turnId":     ev.TurnID,
			"model":      ev.Model,
			"toolName":   ev.ToolName,
			"toolCallId": ev.ToolCallID,
			"text":       ev.Text,
			"error":      ev.Error,
			"details":    ev.Details,
			"metadata":   ev.Metadata,
		})
		broadcastNonTerminal()
	}
}

func matchesTurnAttempt(ta *turnAttempt, ev harness.Event) bool {
	if ta == nil {
		return false
	}
	if ev.SessionID == "" || ev.TurnID == "" || ta.sessionID == "" || ta.turnID == "" {
		return false
	}
	return ev.SessionID == ta.sessionID && ev.TurnID == ta.turnID
}

// handleApprovalRequest implements strict 0.3 ApprovalRoute parity (events.py:49-160):
//   - Strictly validates non-empty (sessionId, turnId) against active turnAttempt.
//   - danger-full-access auto-approves using canonical scope precedence (once -> session -> always).
//   - Non-human or empty sender is denied with templates.ApprovalNoPersonReason.
//   - Passes decision AND human-readable reason to RespondApproval.
//   - Turn-scoped lifecycle: when ta.ctx ends (turn finished/failed/canceled or agent stopped),
//     pending approval is removed and channel.CancelInteraction is called.
//   - 600s default timeout via shared TimerWheel with stdlib timer fallback.
func (ar *agentRuntime) handleApprovalRequest(actorID string, slot *harnessSlot, ta *turnAttempt, ev harness.Event) {
	orch := ar.orch
	evCtx := orch.kernel.actorCtx(context.Background(), ar.id, actorID)
	respond := func(decision, reason string) {
		rctx, cancel := context.WithTimeout(evCtx, 15*time.Second)
		_ = slot.adapter.RespondApproval(rctx, ev.SessionID, ev.RequestID, decision, reason)
		cancel()
		_, _ = orch.events.Publish(evCtx, "approval.decided", ar.id, actorID, slot.cfg.PluginID, map[string]any{
			"requestId": ev.RequestID,
			"sessionId": ev.SessionID,
			"turnId":    ev.TurnID,
			"decision":  decision,
			"reason":    reason,
		})
	}

	_, _ = orch.events.Publish(evCtx, "approval.requested", ar.id, actorID, slot.cfg.PluginID, map[string]any{
		"requestId":     ev.RequestID,
		"sessionId":     ev.SessionID,
		"turnId":        ev.TurnID,
		"title":         ev.Title,
		"action":        ev.Action,
		"allowedScopes": ev.AllowedScopes,
	})

	var (
		primary       wakeupItem
		hasPrimary    bool
		routeSession  string
		routeTurn     string
		scopeCtx      context.Context
		postTurnRoute bool
	)
	if ta != nil {
		if !matchesTurnAttempt(ta, ev) {
			respond("deny", "The approval request for this operation is invalid.")
			return
		}
		primary, hasPrimary = ta.primaryParticipant()
		routeSession = ta.sessionID
		routeTurn = ta.turnID
		scopeCtx = ta.ctx
	} else if ev.SessionID != "" {
		// 0.3 parity (contrib-antigravity/runtime.py:723-729, 767): allow provider-initiated
		// follow-up approvals on an open session after a turn completed (e.g. background job wakeup)
		// using the completed turn's approval route, while still strictly verifying session ownership.
		if rawRoute, ok := orch.kernel.sessionRoutes.Load(ev.SessionID); ok {
			route := rawRoute.(sessionApprovalRoute)
			if route.agentID == ar.id && route.actorID == actorID && (ev.TurnID == "" || ev.TurnID == route.turnID) {
				primary = route.primary
				hasPrimary = primary.conversation.ID != ""
				routeSession = route.sessionID
				routeTurn = ev.TurnID
				if routeTurn == "" {
					routeTurn = route.turnID
				}
				scopeCtx = ar.ctx
				postTurnRoute = true
			}
		}
	}
	if scopeCtx == nil {
		respond("deny", "The approval request for this operation is invalid.")
		return
	}

	scopes := normalizeAllowedScopes(ev.AllowedScopes)

	ar.mu.Lock()
	sandbox := ar.cfg.Sandbox
	ar.mu.Unlock()

	if sandbox == config.SandboxDangerFullAccess {
		respond("approve:"+selectDangerFullAccessScope(scopes), "Full-access execution allows tool use without asking.")
		return
	}

	if !hasPrimary {
		respond("deny", templates.ApprovalNoPersonReason)
		return
	}
	if primary.anchor.SenderType != conversation.SenderHuman || strings.TrimSpace(primary.anchor.SenderID) == "" {
		respond("deny", templates.ApprovalNoPersonReason)
		return
	}

	ar.mu.Lock()
	chSlot := ar.channels[primary.channelID]
	var chAdapter *channel.Adapter
	if chSlot != nil && !chSlot.stopping.Load() {
		chAdapter = chSlot.adapter
	}
	ar.mu.Unlock()

	if chAdapter == nil || !chAdapter.HasCapability("interactive_prompt") {
		respond("deny", "Channel does not support interactive tool approval.")
		return
	}

	promptID := "apr-" + uuid.NewV7().String()
	pa := &pendingApproval{
		requestID:      ev.RequestID,
		promptID:       promptID,
		agentID:        ar.id,
		channelID:      primary.channelID,
		channelGen:     chSlot.gen,
		conversationID: primary.conversation.ID,
		sessionID:      routeSession,
		turnID:         routeTurn,
		allowedActorID: strings.TrimSpace(primary.anchor.SenderID),
		allowedScopes:  scopes,
		decisionCh:     make(chan approvalDecision, 1),
	}

	orch.approvalsMu.Lock()
	orch.approvals[promptID] = pa
	orch.approvalsMu.Unlock()
	cleanupApproval := func() {
		orch.approvalsMu.Lock()
		delete(orch.approvals, promptID)
		orch.approvalsMu.Unlock()
	}
	defer cleanupApproval()

	actions := make([]channel.InteractionAction, 0, len(scopes)+1)
	for _, sc := range scopes {
		label := "Approve"
		switch sc {
		case "once":
			label = "Approve once"
		case "session":
			label = "Approve session"
		case "always":
			label = "Always approve"
		}
		actions = append(actions, channel.InteractionAction{
			ID:    "approve:" + sc,
			Label: label,
			Style: "primary",
		})
	}
	actions = append(actions, channel.InteractionAction{
		ID:    "deny",
		Label: "Deny",
		Style: "danger",
	})

	title := strings.TrimSpace(ev.Title)
	if title == "" {
		title = strings.TrimSpace(ev.Action)
	}
	if title == "" {
		title = "Tool approval requested"
	}
	body := strings.TrimSpace(ev.Description)
	if body == "" {
		body = strings.TrimSpace(ev.Action)
	}

	timeout := orch.approvalTimeout()
	promptCtx := storage.WithRouteMeta(scopeCtx, primary.routeMeta)
	if err := chAdapter.PromptInteraction(promptCtx, channel.InteractionPrompt{
		PromptID:       promptID,
		Target:         primary.conversation.DeliveryTarget(),
		TargetKind:     primary.conversation.Kind,
		ReplyToID:      primary.anchor.ProviderMsgID,
		AllowedActorID: pa.allowedActorID,
		Title:          title,
		Body:           body,
		Actions:        actions,
		TimeoutMs:      timeout.Milliseconds(),
		Meta:           storage.RouteMetaToAnyMap(primary.routeMeta),
	}); err != nil {
		// If the channel stopped or the approval was already decided/cancelled while
		// PromptInteraction was in flight (e.g. hot-reload/disconnect closed the plugin
		// instance before PromptInteraction returned), honor that terminal reason.
		select {
		case d := <-pa.decisionCh:
			if d.reason == "provider_cancelled" {
				return
			}
			if !d.approved && d.reason == "session_closed" {
				respond("deny", "Session closed before approval was decided.")
				return
			}
			if !d.approved && d.reason != "" {
				respond("deny", d.reason)
				return
			}
		default:
		}
		if chSlot.stopping.Load() {
			respond("deny", "channel_stopped")
			return
		}
		if scopeCtx.Err() != nil {
			cctx, cancel := context.WithTimeout(storage.WithRouteMeta(context.Background(), primary.routeMeta), 5*time.Second)
			_ = chAdapter.CancelInteraction(cctx, promptID, "turn_ended")
			cancel()
		}
		respond("deny", fmt.Sprintf("Failed to present approval prompt: %v", err))
		return
	}

	tm, tmErr := orch.wheel.Create(timeout)
	var (
		tmDone        <-chan struct{}
		fallbackTimer *time.Timer
		fallbackCh    <-chan time.Time
	)
	if tmErr == nil {
		tmDone = tm.Done()
		defer tm.Cancel()
	} else {
		fallbackTimer = time.NewTimer(timeout)
		fallbackCh = fallbackTimer.C
		defer fallbackTimer.Stop()
	}

	onTimeout := func() {
		cleanupApproval()
		cctx, cancel := context.WithTimeout(storage.WithRouteMeta(context.Background(), primary.routeMeta), 5*time.Second)
		_ = chAdapter.CancelInteraction(cctx, promptID, "timeout")
		cancel()
		respond("deny", "Approval request timed out.")
	}

	select {
	case d := <-pa.decisionCh:
		if d.reason == "provider_cancelled" {
			cleanupApproval()
			cctx, cancel := context.WithTimeout(storage.WithRouteMeta(context.Background(), primary.routeMeta), 5*time.Second)
			_ = chAdapter.CancelInteraction(cctx, promptID, "cancelled")
			cancel()
			return
		}
		if !d.approved && d.reason == "session_closed" {
			cleanupApproval()
			cctx, cancel := context.WithTimeout(storage.WithRouteMeta(context.Background(), primary.routeMeta), 5*time.Second)
			_ = chAdapter.CancelInteraction(cctx, promptID, "session_closed")
			cancel()
			respond("deny", "Session closed before approval was decided.")
			return
		}
		if d.approved && slices.Contains(scopes, d.scope) {
			respond("approve:"+d.scope, d.reason)
		} else {
			reason := d.reason
			if reason == "" {
				reason = "Denied by user."
			}
			respond("deny", reason)
		}
	case <-tmDone:
		onTimeout()
	case <-fallbackCh:
		onTimeout()
	case <-scopeCtx.Done():
		cleanupApproval()
		cancelReason := "turn_ended"
		denyReason := "Turn ended before approval was decided."
		if postTurnRoute {
			cancelReason = "channel_stopped"
			denyReason = "Session stopped before approval was decided."
		}
		cctx, cancel := context.WithTimeout(storage.WithRouteMeta(context.Background(), primary.routeMeta), 5*time.Second)
		_ = chAdapter.CancelInteraction(cctx, promptID, cancelReason)
		cancel()
		respond("deny", denyReason)
	}
}

func (ar *agentRuntime) cancelPendingApprovalByRequest(sessionID, requestID string) {
	if strings.TrimSpace(requestID) == "" {
		return
	}
	orch := ar.orch
	orch.approvalsMu.Lock()
	var targets []*pendingApproval
	for _, pa := range orch.approvals {
		if pa.agentID == ar.id && pa.requestID == requestID && (sessionID == "" || pa.sessionID == sessionID) {
			targets = append(targets, pa)
		}
	}
	orch.approvalsMu.Unlock()
	for _, pa := range targets {
		pa.resolve(approvalDecision{approved: false, reason: "provider_cancelled"})
	}
}

// normalizeAllowedScopes returns valid deduplicated scopes, defaulting strictly to ["once"]
// (never escalating to "session") matching 0.3 contrib/harness/models.py:70-72.
func normalizeAllowedScopes(in []string) []string {
	seen := make(map[string]bool, 3)
	for _, s := range in {
		s = strings.ToLower(strings.TrimSpace(s))
		switch s {
		case "once", "session", "always":
			seen[s] = true
		}
	}
	var out []string
	for _, cand := range []string{"once", "session", "always"} {
		if seen[cand] {
			out = append(out, cand)
		}
	}
	if len(out) == 0 {
		return []string{"once"}
	}
	return out
}

// selectDangerFullAccessScope selects the narrowest canonical scope (once -> session -> always)
// matching 0.3 ApprovalScope enum iteration order (events.py:93-95).
func selectDangerFullAccessScope(scopes []string) string {
	for _, cand := range []string{"once", "session", "always"} {
		if slices.Contains(scopes, cand) {
			return cand
		}
	}
	return "once"
}

// announceTurnEvent broadcasts a harness turn event asynchronously in strict per-channel FIFO
// order to EVERY participating channel that declares the "turn_events" capability
// (matching 0.3 Channels.announce(event) / CHANNEL_TURN).
func (ar *agentRuntime) announceTurnEvent(participants []wakeupItem, ev harness.Event) {
	if len(participants) == 0 || ev.Type == "" {
		return
	}
	for _, it := range participants {
		ar.mu.Lock()
		chSlot := ar.channels[it.channelID]
		var disp *turnEventDispatcher
		if chSlot != nil && !chSlot.stopping.Load() {
			disp = chSlot.turnEvents
		}
		ar.mu.Unlock()
		if disp == nil {
			continue
		}
		turnEv := channel.TurnEvent{
			Target:            it.conversation.DeliveryTarget(),
			TargetKind:        it.conversation.Kind,
			ReplyToID:         it.anchor.ProviderMsgID,
			SessionID:         ev.SessionID,
			TurnID:            ev.TurnID,
			ProviderSessionID: ev.ProviderSessionID,
			ProviderThreadID:  ev.ProviderThreadID,
			Type:              ev.Type,
			Model:             ev.Model,
			Text:              ev.Text,
			ToolName:          ev.ToolName,
			ToolCallID:        ev.ToolCallID,
			Error:             ev.Error,
			FailureReason:     ev.FailureReason,
			Reconcile:         ev.Reconcile,
			Details:           ev.Details,
			Usage:             ev.Usage,
			Metadata:          ev.Metadata,
			Meta:              storage.RouteMetaToAnyMap(it.routeMeta),
		}
		disp.Enqueue(storage.WithRouteMeta(context.Background(), it.routeMeta), turnEv)
	}
}

func (ar *agentRuntime) reportTurnError(actorID string, participants []wakeupItem, failureReason, errText string, unknown bool) {
	// 0.3 parity (loop.py:1217-1220): hide raw internal failure text from end users.
	displayErr := errText
	if strings.EqualFold(strings.TrimSpace(failureReason), "internal") {
		displayErr = "internal"
	}
	body := templates.RenderRuntimeFailed(displayErr, unknown)
	for _, it := range participants {
		ar.mu.Lock()
		chSlot := ar.channels[it.channelID]
		var ad *channel.Adapter
		if chSlot != nil && !chSlot.stopping.Load() {
			ad = chSlot.adapter
		}
		ar.mu.Unlock()
		if ad == nil {
			continue
		}
		evCtx := storage.WithRouteMeta(ar.ctx, it.routeMeta)
		req := channel.SendRequest{
			Target:     it.conversation.DeliveryTarget(),
			TargetKind: it.conversation.Kind,
			Body:       body,
			ReplyToID:  it.anchor.ProviderMsgID,
			Meta:       storage.RouteMetaToAnyMap(it.routeMeta),
		}
		_, err := channel.SendWithRetry(evCtx, ar.orch.wheel, channel.LongRetryPolicy(), req, func(aCtx context.Context, aReq channel.SendRequest) (channel.SendResult, error) {
			return ad.Send(aCtx, aReq)
		})
		evName := "harness.error_feedback.sent"
		payload := map[string]any{"conversationId": it.conversation.ID}
		if err != nil {
			evName = "harness.error_feedback.failed"
			payload["error"] = err.Error()
		}
		_, _ = ar.orch.events.Publish(evCtx, evName, ar.id, actorID, "", payload)
	}
}

func scrubToken(s, token string) string {
	if s == "" || token == "" {
		return s
	}
	return strings.ReplaceAll(s, token, "<redacted>")
}
