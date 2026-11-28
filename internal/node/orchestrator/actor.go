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

func (ar *agentRuntime) wakeMessage(ctx context.Context, conv conversation.Conversation, msg conversation.Message, channelID, wakeID string) bool {
	if ar.ctx.Err() != nil {
		return false
	}
	if ar.selectHarnessSlot(nil, nil) == nil {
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

func (ar *agentRuntime) nextUpgradeNotice(prevAnnounced string) (available, installed, nextAnnounced string) {
	orch := ar.orch
	if orch.versionWatcher == nil {
		return "", "", prevAnnounced
	}
	avail := strings.TrimSpace(orch.versionWatcher.AvailableVersion())
	if avail == "" {
		return "", "", ""
	}
	if prevAnnounced == avail {
		return "", "", prevAnnounced
	}
	return avail, orch.hostVersion(), avail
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

func (ar *agentRuntime) buildTurnNotice(ctx context.Context, scopeID, prevUpgrade string) (string, []conversation.Message, string, error) {
	summary, err := ar.orch.convStore.UnreadSummary(ctx, ar.id, scopeID, 100)
	if err != nil {
		return "", nil, prevUpgrade, err
	}
	if summary == nil || len(summary.Messages) == 0 {
		return "", nil, prevUpgrade, nil
	}
	items := ar.buildInboxNoticeMessages(ctx, summary.Messages)
	avail, installed, nextUpgrade := ar.nextUpgradeNotice(prevUpgrade)
	text, err := templates.RenderInboxNotice(templates.InboxNoticeInput{
		Messages:                items,
		TotalUnreadCount:        summary.Total,
		ClosingBracketOnOwnLine: true,
		Distribution:            "bazaar-compute",
		UpgradeVersion:          avail,
		InstalledVersion:        installed,
	})
	if err != nil {
		return "", nil, nextUpgrade, err
	}
	return text, summary.Messages, nextUpgrade, nil
}

func (ar *agentRuntime) collectReadyAttachments(unreadMsgs []conversation.Message) ([]string, []harness.TurnAttachment) {
	var attPaths []string
	var attDetails []harness.TurnAttachment
	seenAtt := make(map[string]struct{})
	for _, m := range unreadMsgs {
		for _, att := range m.Attachments {
			if att.Status != "ready" || strings.TrimSpace(att.LocalPath) == "" {
				continue
			}
			absPath := att.LocalPath
			if !filepath.IsAbs(absPath) {
				absPath = filepath.Join(ar.workspaceDir, absPath)
			}
			if _, dup := seenAtt[absPath]; dup {
				continue
			}
			seenAtt[absPath] = struct{}{}
			attPaths = append(attPaths, absPath)
			attDetails = append(attDetails, harness.TurnAttachment{
				Path:      absPath,
				MediaType: att.ContentType,
				Filename:  att.Filename,
			})
		}
	}
	return attPaths, attDetails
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
	prevUpgrade string,
) (accepted bool, freshIDs []uint64, nextUpgrade string) {
	nextUpgrade = prevUpgrade
	if slot == nil || slot.adapter == nil {
		return false, nil, nextUpgrade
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
		return true, nil, nextUpgrade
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
	avail, installed, nextUp := ar.nextUpgradeNotice(prevUpgrade)
	nextUpgrade = nextUp
	text, err := templates.RenderInboxNotice(templates.InboxNoticeInput{
		Messages:                ar.buildInboxNoticeMessages(ctx, msgs),
		TotalUnreadCount:        total,
		ClosingBracketOnOwnLine: false,
		Distribution:            "bazaar-compute",
		UpgradeVersion:          avail,
		InstalledVersion:        installed,
	})
	if err != nil {
		return false, freshIDs, nextUpgrade
	}

	steerCtx, cancel := context.WithTimeout(ctx, defaultOpenSessionTimeout)
	ok, steerErr := slot.adapter.SteerTurn(steerCtx, sessionID, turnID, text)
	cancel()
	if steerErr != nil {
		ok = false
	}
	return ok, freshIDs, nextUpgrade
}

func providerThreadSettingKey(actorID, harnessID string) string {
	return "provider_thread:" + actorID + ":" + harnessID
}

func (ar *agentRuntime) loadProviderThreadID(ctx context.Context, actorID, harnessID string) string {
	if ar.orch.convStore == nil {
		return ""
	}
	val, ok, err := ar.orch.convStore.GetSetting(ctx, ar.id, providerThreadSettingKey(actorID, harnessID))
	if err != nil || !ok {
		return ""
	}
	return strings.TrimSpace(val)
}

func (ar *agentRuntime) saveProviderThreadID(ctx context.Context, actorID, harnessID, threadID string) {
	if ar.orch.convStore == nil || harnessID == "" {
		return
	}
	_ = ar.orch.convStore.SetSetting(ctx, ar.id, providerThreadSettingKey(actorID, harnessID), strings.TrimSpace(threadID))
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
// Retries up to defaultOpenSessionRetries with TimerWheel jittered backoff (0.3 loop.py:859-897).
func (ar *agentRuntime) openHarnessSession(
	ctx context.Context,
	actorID, scopeID string,
	actorHandle uint32,
	slot *harnessSlot,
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

	resumeID := ar.loadProviderThreadID(ctx, actorID, slot.cfg.ID)

	for attempt := 0; attempt <= retries; attempt++ {
		if ctx.Err() != nil {
			return openedSession{}, ctx.Err()
		}
		sessionID := uuid.NewV7().String()
		token := ar.orch.ipcServer.IssueToken(ipc.SessionClaims{
			AgentID:        ar.id,
			ActorID:        actorID,
			ConversationID: scopeID,
			WorkspaceDir:   workspaceDir,
			Mode:           agentCfg.Mode,
			RouteMeta:      storage.RouteMetaFromContext(ctx),
		})

		pathEnv := os.Getenv("PATH")
		if ar.orch.bccShimDir != "" {
			if pathEnv != "" {
				pathEnv = ar.orch.bccShimDir + string(os.PathListSeparator) + pathEnv
			} else {
				pathEnv = ar.orch.bccShimDir
			}
		}

		openResume := resumeID
		if attempt > 0 {
			// If resuming a stale provider thread failed on the first try, fall back to a fresh session.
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

		openCtx, cancel := context.WithTimeout(ctx, defaultOpenSessionTimeout)
		res, openErr := slot.adapter.OpenSession(openCtx, harness.OpenSessionInput{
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

		if openErr == nil {
			finalSID := res.SessionID
			if finalSID == "" {
				finalSID = sessionID
			}
			provThread := res.ResolvedProviderThreadID()
			if provThread == "" {
				provThread = slot.adapter.ProviderThreadID(finalSID)
			}
			if provThread != "" {
				ar.saveProviderThreadID(ctx, actorID, slot.cfg.ID, provThread)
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

		ar.orch.ipcServer.RevokeToken(token)
		lastErr = openErr
		if openResume != "" {
			ar.saveProviderThreadID(ctx, actorID, slot.cfg.ID, "")
		}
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
				return openedSession{}, err
			}
		}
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

	switch ev.Type {
	case "session_started":
		pt := ev.ResolvedProviderThreadID()
		if pt != "" {
			ar.saveProviderThreadID(evCtx, actorID, slot.cfg.ID, pt)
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
		})

	case "session_expired":
		// 0.3 parity (loop.py:782-800): broadcast via .bcn_supervisor.
		// Instruction/skill refresh expires sibling bindings and clears provider threads;
		// unexpected process exit (preserveThread=true) expires only the dead session and
		// keeps provider_thread_id so the next turn reopens and resumes cleanly.
		preserveThread := ev.PreserveProviderThread()
		orch.notifySessionExpired(ar.id, slot.gen, ev.SessionID, preserveThread)
		_, _ = orch.events.Publish(evCtx, "harness.session_expired", ar.id, actorID, slot.cfg.PluginID, map[string]any{
			"sessionId":      ev.SessionID,
			"harnessId":      slot.cfg.ID,
			"preserveThread": preserveThread,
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
		})

	case "approval_requested":
		ta := orch.kernel.getActiveAttempt(ar.id, actorID)
		ar.wg.Go(func() {
			ar.handleApprovalRequest(actorID, slot, ta, ev)
		})

	case "turn_completed", "turn_failed", "turn_cancelled":
		orch.sendActorHarnessEvent(actorHandle, map[string]any{
			"type":          ev.Type,
			"sessionId":     ev.SessionID,
			"turnId":        ev.TurnID,
			"error":         ev.Error,
			"failureReason": ev.FailureReason,
			"reconcile":     ev.Reconcile,
		})
		_, _ = orch.events.Publish(evCtx, "harness."+ev.Type, ar.id, actorID, slot.cfg.PluginID, map[string]any{
			"sessionId":     ev.SessionID,
			"turnId":        ev.TurnID,
			"error":         ev.Error,
			"failureReason": ev.FailureReason,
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
		})
	}
}

func matchesTurnAttempt(ta *turnAttempt, ev harness.Event) bool {
	if ta == nil {
		return false
	}
	if ev.SessionID != "" && ta.sessionID != "" && ev.SessionID != ta.sessionID {
		return false
	}
	if ev.TurnID != "" && ta.turnID != "" && ev.TurnID != ta.turnID {
		return false
	}
	return true
}

// handleApprovalRequest implements strict 0.3 ApprovalRoute parity (events.py:49-160):
//   - Validates (sessionId, turnId) against active turnAttempt.
//   - danger-full-access auto-approves using the first allowed scope (e.g. "approve:once", never bare "approve").
//   - Non-human or empty sender is denied with templates.ApprovalNoPersonReason.
//   - Turn-scoped lifecycle: when ta.ctx ends (turn finished/failed/canceled or agent stopped),
//     pending approval is removed and channel.CancelInteraction is called.
//   - 600s default timeout via shared TimerWheel.
func (ar *agentRuntime) handleApprovalRequest(actorID string, slot *harnessSlot, ta *turnAttempt, ev harness.Event) {
	orch := ar.orch
	evCtx := orch.kernel.actorCtx(context.Background(), ar.id, actorID)
	respond := func(decision, reason string) {
		rctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		_ = slot.adapter.RespondApproval(rctx, ev.SessionID, ev.RequestID, decision)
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

	if ta == nil || !matchesTurnAttempt(ta, ev) {
		respond("deny", "The approval request for this operation is invalid.")
		return
	}

	scopes := normalizeAllowedScopes(ev.AllowedScopes)

	ar.mu.Lock()
	sandbox := ar.cfg.Sandbox
	ar.mu.Unlock()

	if sandbox == config.SandboxDangerFullAccess {
		respond("approve:"+scopes[0], "Full-access execution allows tool use without asking.")
		return
	}

	primary, ok := ta.primaryParticipant()
	if !ok {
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
		conversationID: primary.conversation.ID,
		sessionID:      ta.sessionID,
		turnID:         ta.turnID,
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
	promptCtx := storage.WithRouteMeta(ta.ctx, primary.routeMeta)
	if err := chAdapter.PromptInteraction(promptCtx, channel.InteractionPrompt{
		PromptID:       promptID,
		Target:         primary.conversation.DeliveryTarget(),
		ReplyToID:      primary.anchor.ProviderMsgID,
		AllowedActorID: pa.allowedActorID,
		Title:          title,
		Body:           body,
		Actions:        actions,
		TimeoutMs:      timeout.Milliseconds(),
		Meta:           storage.CloneMeta(primary.routeMeta),
	}); err != nil {
		if ta.ctx.Err() != nil {
			cctx, cancel := context.WithTimeout(storage.WithRouteMeta(context.Background(), primary.routeMeta), 5*time.Second)
			_ = chAdapter.CancelInteraction(cctx, promptID, "turn_ended")
			cancel()
		}
		respond("deny", fmt.Sprintf("Failed to present approval prompt: %v", err))
		return
	}

	tm, tmErr := orch.wheel.Create(timeout)
	var tmDone <-chan struct{}
	if tmErr == nil {
		tmDone = tm.Done()
		defer tm.Cancel()
	}

	select {
	case d := <-pa.decisionCh:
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
		cleanupApproval()
		cctx, cancel := context.WithTimeout(storage.WithRouteMeta(context.Background(), primary.routeMeta), 5*time.Second)
		_ = chAdapter.CancelInteraction(cctx, promptID, "timeout")
		cancel()
		respond("deny", "Approval request timed out.")
	case <-ta.ctx.Done():
		cleanupApproval()
		cctx, cancel := context.WithTimeout(storage.WithRouteMeta(context.Background(), primary.routeMeta), 5*time.Second)
		_ = chAdapter.CancelInteraction(cctx, promptID, "turn_ended")
		cancel()
		respond("deny", "Turn ended before approval was decided.")
	}
}

func normalizeAllowedScopes(in []string) []string {
	var out []string
	for _, s := range in {
		s = strings.ToLower(strings.TrimSpace(s))
		switch s {
		case "once", "session", "always":
			if !slices.Contains(out, s) {
				out = append(out, s)
			}
		}
	}
	if len(out) == 0 {
		return []string{"once", "session"}
	}
	return out
}

func (ar *agentRuntime) setTypingBestEffort(item wakeupItem, active bool) {
	ar.mu.Lock()
	chSlot := ar.channels[item.channelID]
	var ad *channel.Adapter
	if chSlot != nil && !chSlot.stopping.Load() {
		ad = chSlot.adapter
	}
	ar.mu.Unlock()
	if ad == nil || !ad.HasCapability("typing") {
		return
	}
	tctx, cancel := context.WithTimeout(storage.WithRouteMeta(context.Background(), item.routeMeta), 5*time.Second)
	defer cancel()
	meta := storage.CloneMeta(item.routeMeta)
	if item.anchor.ProviderMsgID != "" {
		if meta == nil {
			meta = map[string]any{}
		}
		meta["messageId"] = item.anchor.ProviderMsgID
	}
	if len(meta) > 0 {
		_ = ad.SetTyping(tctx, item.conversation.DeliveryTarget(), active, meta)
	} else {
		_ = ad.SetTyping(tctx, item.conversation.DeliveryTarget(), active)
	}
}

func (ar *agentRuntime) reportTurnError(actorID string, participants []wakeupItem, errText string, unknown bool) {
	body := templates.RenderRuntimeFailed(errText, unknown)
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
		evCtx := storage.WithRouteMeta(context.Background(), it.routeMeta)
		sctx, cancel := context.WithTimeout(evCtx, 30*time.Second)
		_, err := ad.Send(sctx, channel.SendRequest{
			Target:    it.conversation.DeliveryTarget(),
			Body:      body,
			ReplyToID: it.anchor.ProviderMsgID,
			Meta:      storage.CloneMeta(it.routeMeta),
		})
		cancel()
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
