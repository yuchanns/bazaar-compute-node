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
	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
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
	return defaultTurnTimeout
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

// selectHarness implements strict 0.3 AgentLoop.select parity (loop.py:274-300):
//  1. Keep actor's currently bound running, non-excluded, non-banned harness.
//  2. Otherwise pick the lowest-priority (earliest configured) running, non-excluded, non-banned harness.
//  3. If ALL running non-excluded harnesses are banned, pick the one with the earliest bannedUntil
//     (NEVER lock out an agent for 1 hour when every harness is banned!).
func (ar *agentRuntime) selectHarness(actor *actorSession, exclude map[*harnessSlot]bool) *harnessSlot {
	now := ar.orch.now()

	var boundSlot *harnessSlot
	if actor != nil {
		actor.mu.Lock()
		if actor.binding != nil {
			boundSlot = actor.binding.slot
		}
		actor.mu.Unlock()
	}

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

func (ar *agentRuntime) actorKeyForConversation(convID string) (actorID, scopeID string) {
	ar.mu.Lock()
	mode := ar.cfg.Mode
	ar.mu.Unlock()
	if mode == config.ModeDangerousIndividual {
		return ar.id, ""
	}
	return convID, convID
}

func (ar *agentRuntime) getOrStartActor(convID string) *actorSession {
	actorID, scopeID := ar.actorKeyForConversation(convID)

	ar.mu.Lock()
	if existing, ok := ar.actors[actorID]; ok {
		ar.mu.Unlock()
		return existing
	}
	idleDur := time.Duration(ar.cfg.IdleTimeoutSeconds) * time.Second
	actor := &actorSession{
		ar:            ar,
		actorID:       actorID,
		scopeID:       scopeID,
		wakeNotify:    make(chan struct{}, 1),
		idleRemaining: idleDur,
		doneCh:        make(chan struct{}),
	}
	ar.actors[actorID] = actor
	ar.wg.Go(func() {
		actor.run()
	})
	ar.mu.Unlock()
	return actor
}

func (ar *agentRuntime) wakeMessage(ctx context.Context, conv conversation.Conversation, msg conversation.Message, channelID, wakeID string) bool {
	if ar.ctx.Err() != nil {
		return false
	}
	if ar.selectHarness(nil, nil) == nil {
		return false
	}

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

	actor := ar.getOrStartActor(conv.ID)
	return actor.enqueue(wakeupItem{
		conversation: conv,
		message:      msg,
		anchor:       anchor,
		channelID:    channelID,
		channelSlot:  chSlot,
		wakeID:       wakeID,
	})
}

func (a *actorSession) enqueue(item wakeupItem) bool {
	a.mu.Lock()
	if a.stopped {
		a.mu.Unlock()
		return false
	}
	a.pending = append(a.pending, item)
	a.mu.Unlock()
	select {
	case a.wakeNotify <- struct{}{}:
	default:
	}
	return true
}

func (a *actorSession) drainPending() []wakeupItem {
	a.mu.Lock()
	if len(a.pending) == 0 {
		a.mu.Unlock()
		return nil
	}
	items := a.pending
	a.pending = nil
	a.mu.Unlock()
	return items
}

func (a *actorSession) prependPending(items []wakeupItem) {
	if len(items) == 0 {
		return
	}
	a.mu.Lock()
	if !a.stopped {
		combined := make([]wakeupItem, 0, len(items)+len(a.pending))
		combined = append(combined, items...)
		combined = append(combined, a.pending...)
		a.pending = combined
	}
	a.mu.Unlock()
}

func (a *actorSession) hasPending() bool {
	a.mu.Lock()
	n := len(a.pending)
	a.mu.Unlock()
	return n > 0
}

func (a *actorSession) idleTimeout() time.Duration {
	a.ar.mu.Lock()
	sec := a.ar.cfg.IdleTimeoutSeconds
	a.ar.mu.Unlock()
	if sec <= 0 {
		return 0
	}
	return time.Duration(sec) * time.Second
}

// run is the 0.3-faithful per-actor loop (loop.py:991-1132):
// idle-timeout reaping with background check, 3s quiet steer debounce with rejection fallback,
// and stopping-harness teardown once drained.
func (a *actorSession) run() {
	defer func() {
		a.mu.Lock()
		a.stopped = true
		a.pending = nil
		a.mu.Unlock()
		a.closeSession(context.Background())
		close(a.doneCh)
	}()

	for {
		batch := a.drainPending()
		if len(batch) == 0 {
			if a.ar.ctx.Err() != nil {
				return
			}
			a.mu.Lock()
			hasBinding := a.binding != nil
			remaining := a.idleRemaining
			a.mu.Unlock()
			idleCap := a.idleTimeout()
			if hasBinding && idleCap > 0 {
				if remaining <= 0 {
					remaining = idleCap
				}
				tm, err := a.ar.orch.wheel.Create(remaining)
				if err != nil {
					return
				}
				select {
				case <-a.ar.ctx.Done():
					tm.Cancel()
					return
				case <-a.wakeNotify:
					tm.Cancel()
					continue
				case <-tm.Done():
					if a.hasPending() {
						continue
					}
					if a.hasBackgroundJob(a.ar.ctx) {
						a.mu.Lock()
						a.idleRemaining = idleCap
						a.mu.Unlock()
						continue
					}
					a.closeSession(a.ar.ctx)
					continue
				}
			}

			select {
			case <-a.ar.ctx.Done():
				return
			case <-a.wakeNotify:
				continue
			}
		}

		// Launch the turn and concurrently debounce incoming mid-turn messages for steering.
		workLabel := strings.TrimSpace(batch[0].conversation.DisplayName)
		if workLabel == "" {
			workLabel = batch[0].conversation.Target
		}
		a.mu.Lock()
		a.workingSinceMs = a.ar.orch.now().UnixMilli()
		a.workingOn = workLabel
		a.mu.Unlock()

		turnDone := make(chan struct{})
		go func() {
			defer close(turnDone)
			a.executeTurn(batch)
		}()

		var (
			midPending    []wakeupItem
			debounceTimer *timerwheel.Timer
			debounceDone  <-chan struct{}
		)
		cancelDebounce := func() {
			if debounceTimer != nil {
				debounceTimer.Cancel()
				debounceTimer = nil
				debounceDone = nil
			}
		}

	turnWait:
		for {
			select {
			case <-turnDone:
				cancelDebounce()
				break turnWait
			case <-a.ar.ctx.Done():
				cancelDebounce()
				<-turnDone
				return
			case <-a.wakeNotify:
				if arrived := a.drainPending(); len(arrived) > 0 {
					midPending = append(midPending, arrived...)
					cancelDebounce()
					if tm, err := a.ar.orch.wheel.Create(a.ar.orch.steerDebounce()); err == nil {
						debounceTimer = tm
						debounceDone = tm.Done()
					}
				}
			case <-debounceDone:
				debounceTimer = nil
				debounceDone = nil
				if len(midPending) > 0 {
					if a.steerActiveTurn(midPending) {
						midPending = nil
					}
				}
			}
		}

		if len(midPending) > 0 {
			a.prependPending(midPending)
		}

		// Read idle timeout BEFORE acquiring a.mu to preserve global lock order (ar.mu -> a.mu)
		// and prevent deadlock with SnapshotActivity / drainHarnessSlot.
		idleTimeout := a.idleTimeout()
		a.mu.Lock()
		a.workingSinceMs = 0
		a.workingOn = ""
		a.idleRemaining = idleTimeout
		shouldCloseStopping := a.binding != nil && a.binding.slot != nil && a.binding.slot.stopping.Load() && len(a.pending) == 0
		a.mu.Unlock()

		if shouldCloseStopping {
			a.closeSession(a.ar.ctx)
		}
	}
}

func (a *actorSession) nextUpgradeNotice() (available string, installed string) {
	orch := a.ar.orch
	if orch.versionWatcher == nil {
		return "", ""
	}
	avail := strings.TrimSpace(orch.versionWatcher.AvailableVersion())
	if avail == "" {
		a.mu.Lock()
		a.upgradeAnnounced = ""
		a.mu.Unlock()
		return "", ""
	}
	a.mu.Lock()
	if a.upgradeAnnounced == avail {
		a.mu.Unlock()
		return "", ""
	}
	a.upgradeAnnounced = avail
	a.mu.Unlock()
	return avail, orch.hostVersion()
}

func (a *actorSession) buildInboxNoticeMessages(ctx context.Context, msgs []conversation.Message) []templates.InboxNoticeMessage {
	convCache := make(map[string]conversation.Conversation)
	targetCache := make(map[string]string)

	out := make([]templates.InboxNoticeMessage, 0, len(msgs))
	for _, m := range msgs {
		conv, ok := convCache[m.ConversationID]
		if !ok {
			if loaded, err := a.ar.orch.convStore.GetConversation(ctx, a.ar.id, m.ConversationID); err == nil && loaded != nil {
				conv = *loaded
			} else {
				conv = conversation.Conversation{ID: m.ConversationID, Target: m.Target, Kind: conversation.KindGroup}
			}
			convCache[m.ConversationID] = conv
		}
		disp, ok := targetCache[m.ConversationID]
		if !ok {
			if proj, err := a.ar.orch.convStore.DisplayTargetFor(ctx, conv); err == nil && proj != "" {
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

func (a *actorSession) buildTurnNotice(ctx context.Context) (string, []conversation.Message, error) {
	summary, err := a.ar.orch.convStore.UnreadSummary(ctx, a.ar.id, a.scopeID, 100)
	if err != nil {
		return "", nil, err
	}
	if summary == nil || len(summary.Messages) == 0 {
		return "", nil, nil
	}
	items := a.buildInboxNoticeMessages(ctx, summary.Messages)
	avail, installed := a.nextUpgradeNotice()
	text, err := templates.RenderInboxNotice(templates.InboxNoticeInput{
		Messages:                items,
		TotalUnreadCount:        summary.Total,
		ClosingBracketOnOwnLine: true,
		Distribution:            "bazaar-compute",
		UpgradeVersion:          avail,
		InstalledVersion:        installed,
	})
	if err != nil {
		return "", nil, err
	}
	return text, summary.Messages, nil
}

// steerActiveTurn implements 0.3 AgentLoop.steer (loop.py:932-990) & P0 #5 fix:
// checks whether pending items are still unread, builds a content-free inbox notice,
// preserves Lua steerTurn's boolean acceptance result, merges newly steered participants
// into active.participants on accept, and retains pending on decline/error.
func (a *actorSession) steerActiveTurn(pending []wakeupItem) bool {
	a.mu.Lock()
	active := a.active
	a.mu.Unlock()
	if active == nil || !active.isRunning() || active.slot == nil || active.slot.adapter == nil {
		return false
	}

	ctx := active.ctx
	fresh := make([]wakeupItem, 0, len(pending))
	for _, it := range pending {
		conv, err := a.ar.orch.convStore.GetConversation(ctx, a.ar.id, it.conversation.ID)
		if err != nil || conv == nil || it.message.Seq > conv.DeliveredSeq {
			fresh = append(fresh, it)
		}
	}
	if len(fresh) == 0 {
		return true
	}

	summary, _ := a.ar.orch.convStore.UnreadSummary(ctx, a.ar.id, a.scopeID, 0)
	total := len(fresh)
	if summary != nil && summary.Total > total {
		total = summary.Total
	}
	msgs := make([]conversation.Message, len(fresh))
	for i, it := range fresh {
		msgs[i] = it.message
	}
	avail, installed := a.nextUpgradeNotice()
	text, err := templates.RenderInboxNotice(templates.InboxNoticeInput{
		Messages:                a.buildInboxNoticeMessages(ctx, msgs),
		TotalUnreadCount:        total,
		ClosingBracketOnOwnLine: false,
		Distribution:            "bazaar-compute",
		UpgradeVersion:          avail,
		InstalledVersion:        installed,
	})
	if err != nil {
		return false
	}

	steerCtx, cancel := context.WithTimeout(ctx, defaultOpenSessionTimeout)
	accepted, steerErr := active.slot.adapter.SteerTurn(steerCtx, active.sessionID, active.turnID, text)
	cancel()
	if steerErr != nil {
		accepted = false
	}

	a.mu.Lock()
	stillSame := a.active == active && active.isRunning()
	a.mu.Unlock()
	if accepted && !stillSame {
		accepted = false
	}

	if accepted {
		for _, it := range fresh {
			active.addParticipant(it)
		}
		_, _ = a.ar.orch.events.Publish(context.Background(), "harness.turn.steer.accepted", a.ar.id, a.actorID, active.slot.cfg.PluginID, map[string]any{
			"sessionId": active.sessionID,
			"turnId":    active.turnID,
			"count":     len(fresh),
		})
	} else {
		_, _ = a.ar.orch.events.Publish(context.Background(), "harness.turn.steer.not_accepted", a.ar.id, a.actorID, active.slot.cfg.PluginID, map[string]any{
			"sessionId": active.sessionID,
			"turnId":    active.turnID,
			"count":     len(fresh),
		})
	}
	return accepted
}

func (a *actorSession) hasBackgroundJob(ctx context.Context) bool {
	a.mu.Lock()
	b := a.binding
	a.mu.Unlock()
	if b == nil || b.slot == nil || b.slot.adapter == nil {
		return false
	}
	chkCtx, cancel := context.WithTimeout(ctx, defaultBackgroundCheckTimeout)
	defer cancel()
	has, err := b.slot.adapter.HasBackgroundJob(chkCtx, b.sessionID)
	if err != nil {
		// 0.3 parity (loop.py:778-780): fail safe by assuming background work is active.
		return true
	}
	return has
}

func (a *actorSession) closeSession(ctx context.Context) {
	a.mu.Lock()
	b := a.binding
	a.binding = nil
	a.mu.Unlock()
	if b == nil {
		return
	}
	if b.sessionToken != "" && a.ar.orch.ipcServer != nil {
		a.ar.orch.ipcServer.RevokeToken(b.sessionToken)
	}
	if a.ar.orch.activity != nil {
		a.ar.orch.activity.MarkSessionClosed(b.sessionID)
	}
	if b.slot != nil && b.slot.adapter != nil {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		_ = b.slot.adapter.CloseSession(closeCtx, b.sessionID)
		cancel()
		_, _ = a.ar.orch.events.Publish(context.Background(), "harness.session.stopped", a.ar.id, a.actorID, b.slot.cfg.PluginID, map[string]any{
			"sessionId": b.sessionID,
			"harnessId": b.slot.cfg.ID,
		})
	}
}

func (a *actorSession) providerThreadSettingKey(harnessID string) string {
	return "provider_thread:" + a.actorID + ":" + harnessID
}

func (a *actorSession) loadProviderThreadID(ctx context.Context, harnessID string) string {
	if a.ar.orch.convStore == nil {
		return ""
	}
	val, ok, err := a.ar.orch.convStore.GetSetting(ctx, a.ar.id, a.providerThreadSettingKey(harnessID))
	if err != nil || !ok {
		return ""
	}
	return strings.TrimSpace(val)
}

func (a *actorSession) saveProviderThreadID(ctx context.Context, harnessID, threadID string) {
	if a.ar.orch.convStore == nil || harnessID == "" {
		return
	}
	_ = a.ar.orch.convStore.SetSetting(ctx, a.ar.id, a.providerThreadSettingKey(harnessID), strings.TrimSpace(threadID))
}

func (a *actorSession) collectBotNames() []string {
	a.ar.mu.Lock()
	defer a.ar.mu.Unlock()
	names := make([]string, 0, len(a.ar.cfg.Channels))
	for _, ccfg := range a.ar.cfg.Channels {
		cs := a.ar.channels[ccfg.ID]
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

// establishSession ensures actor has an active session on slot without calling inspectSlot on the hot path.
// Retries up to defaultOpenSessionRetries with jittered backoff (0.3 loop.py:859-897).
func (a *actorSession) establishSession(ctx context.Context, slot *harnessSlot) (*sessionBinding, error) {
	a.mu.Lock()
	cur := a.binding
	a.mu.Unlock()

	if cur != nil {
		reuse := cur.slot == slot && !cur.slot.stopping.Load() && cur.slot.adapter != nil
		if reuse && cur.expired {
			if !a.hasBackgroundJob(ctx) {
				reuse = false
			}
		}
		if reuse {
			return cur, nil
		}
		a.closeSession(ctx)
	}

	retries := a.ar.orch.openSessionRetries()
	baseDelay := a.ar.orch.openRetryBaseDelay()
	var lastErr error

	a.ar.mu.Lock()
	agentCfg := a.ar.cfg
	workspaceDir := a.ar.workspaceDir
	a.ar.mu.Unlock()

	instructions, err := templates.RenderDeveloperInstructions(templates.DeveloperInstructionContext{
		AgentName: agentCfg.Name,
		BotNames:  a.collectBotNames(),
		AgentID:   a.ar.id,
		Workspace: workspaceDir,
		Mode:      agentCfg.Mode,
	})
	if err != nil {
		return nil, err
	}

	resumeID := a.loadProviderThreadID(ctx, slot.cfg.ID)

	for attempt := 0; attempt <= retries; attempt++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		sessionID := uuid.NewV7().String()
		token := a.ar.orch.ipcServer.IssueToken(ipc.SessionClaims{
			AgentID:        a.ar.id,
			ActorID:        a.actorID,
			ConversationID: a.scopeID,
			WorkspaceDir:   workspaceDir,
			Mode:           agentCfg.Mode,
		})

		pathEnv := os.Getenv("PATH")
		if a.ar.orch.bccShimDir != "" {
			if pathEnv != "" {
				pathEnv = a.ar.orch.bccShimDir + string(os.PathListSeparator) + pathEnv
			} else {
				pathEnv = a.ar.orch.bccShimDir
			}
		}

		openResume := resumeID
		if attempt > 0 {
			// If resuming a stale provider thread failed on the first try, fall back to a fresh session.
			openResume = ""
		}

		env := map[string]string{
			"PATH":                   pathEnv,
			"BCN_AGENT_ID":           a.ar.id,
			"BCN_AGENT_MODE":         agentCfg.Mode,
			"BCN_ACTOR_ID":           a.actorID,
			"BCN_RUNTIME_SESSION_ID": sessionID,
			"BCN_IPC_ENDPOINT":       a.ar.orch.ipcServer.Endpoint(),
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
			a.handleHarnessEvent(slot, ev)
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
			b := &sessionBinding{
				sessionID:        finalSID,
				providerThreadID: provThread,
				sessionToken:     token,
				slot:             slot,
			}
			a.mu.Lock()
			a.binding = b
			a.mu.Unlock()
			if provThread != "" {
				a.saveProviderThreadID(ctx, slot.cfg.ID, provThread)
			}
			_, _ = a.ar.orch.events.Publish(context.Background(), "harness.session.started", a.ar.id, a.actorID, slot.cfg.PluginID, map[string]any{
				"sessionId":        finalSID,
				"harnessId":        slot.cfg.ID,
				"providerThreadId": provThread,
			})
			return b, nil
		}

		a.ar.orch.ipcServer.RevokeToken(token)
		lastErr = openErr
		if openResume != "" {
			a.saveProviderThreadID(ctx, slot.cfg.ID, "")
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
			if err := a.ar.orch.wheel.Sleep(ctx, time.Duration(jitterMs)*time.Millisecond); err != nil {
				return nil, err
			}
		}
	}

	if lastErr == nil {
		lastErr = errors.New("harness session failed to open")
	}
	return nil, lastErr
}

func (a *actorSession) hasRuntimeAttempt(ctx context.Context, turnID string) (bool, error) {
	db, err := a.ar.orch.dbSrc.DB(ctx)
	if err != nil {
		return false, err
	}
	var one int
	err = db.QueryRowContext(ctx, `SELECT 1 FROM runtime_attempts WHERE turn_id = ? LIMIT 1`, turnID).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (a *actorSession) recordRuntimeAttempt(ctx context.Context, turnID, sessionID, clientMsgID string) error {
	db, err := a.ar.orch.dbSrc.DB(ctx)
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx,
		`INSERT INTO runtime_attempts (turn_id, agent_id, session_id, client_message_id, started_at)
		 VALUES (?, ?, ?, ?, ?)`,
		turnID, a.ar.id, sessionID, clientMsgID, a.ar.orch.now().UnixMilli(),
	)
	return err
}

func (a *actorSession) executeTurn(batch []wakeupItem) {
	ctx := a.ar.ctx
	text, unreadMsgs, err := a.buildTurnNotice(ctx)
	if err != nil || text == "" {
		return
	}

	primary := batch[0]
	clientMsgID := primary.wakeID
	if clientMsgID == "" {
		clientMsgID = primary.message.ID
	}
	turnID := "turn-" + clientMsgID

	if exists, err := a.hasRuntimeAttempt(ctx, turnID); err == nil && exists {
		return
	}

	participants := make(map[string]wakeupItem, len(batch))
	for _, it := range batch {
		if _, ok := participants[it.conversation.ID]; !ok {
			participants[it.conversation.ID] = it
		}
	}

	// Collect ready workspace attachment paths from unread messages so harnesses with multimodal input can reference them.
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
				absPath = filepath.Join(a.ar.workspaceDir, absPath)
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

	slot := a.ar.selectHarness(a, nil)
	if slot == nil {
		return
	}
	attempted := make(map[*harnessSlot]bool)
	recorded := false

	for slot != nil {
		attempted[slot] = true

		binding, estErr := a.establishSession(ctx, slot)
		sessionID := ""
		sessionToken := ""
		if binding != nil {
			sessionID = binding.sessionID
			sessionToken = binding.sessionToken
		} else {
			sessionID = uuid.NewV7().String()
		}

		if !recorded {
			_ = a.recordRuntimeAttempt(ctx, turnID, sessionID, clientMsgID)
			recorded = true
		}

		turnCtx, turnCancel := context.WithTimeout(ctx, a.ar.orch.turnTimeout())
		active := &activeTurn{
			turnID:       turnID,
			sessionID:    sessionID,
			sessionToken: sessionToken,
			slot:         slot,
			ctx:          turnCtx,
			cancel:       turnCancel,
			participants: make(map[string]wakeupItem, len(participants)),
			primaryConv:  primary.conversation.ID,
			doneCh:       make(chan struct{}),
		}
		for k, v := range participants {
			active.participants[k] = v
		}

		a.mu.Lock()
		a.active = active
		a.mu.Unlock()

		var (
			terminal      harness.Event
			startDone     chan error
			startReturned bool
		)
		if estErr != nil {
			terminal = harness.Event{
				Type:          "turn_failed",
				SessionID:     sessionID,
				TurnID:        turnID,
				Error:         scrubToken(estErr.Error(), sessionToken),
				FailureReason: "unavailable",
			}
			active.setTerminal(terminal)
		} else {
			a.setTypingBestEffort(primary, true)
			_, _ = a.ar.orch.events.Publish(context.Background(), "harness.turn.requested", a.ar.id, a.actorID, slot.cfg.PluginID, map[string]any{
				"sessionId": sessionID,
				"turnId":    turnID,
				"harnessId": slot.cfg.ID,
			})

			startDone = make(chan error, 1)
			go func() {
				_, serr := slot.adapter.StartTurn(turnCtx, sessionID, harness.TurnInput{
					TurnID:            turnID,
					InputText:         text,
					Attachments:       attPaths,
					AttachmentDetails: attDetails,
				})
				startDone <- serr
			}()

			var startErr error
			select {
			case <-active.doneCh:
				// Terminal event already delivered; wait briefly for StartTurn call to unwind cleanly.
				select {
				case startErr = <-startDone:
					startReturned = true
				case <-turnCtx.Done():
				}
			case startErr = <-startDone:
				startReturned = true
				if startErr != nil {
					if active.getTerminal() == nil {
						reconcile := slot.adapter.ConsumeReconcile(sessionID)
						reason := "execution"
						if errors.Is(startErr, context.Canceled) {
							reason = "interrupted"
						} else if errors.Is(startErr, context.DeadlineExceeded) {
							reason = "timeout"
						}
						active.setTerminal(harness.Event{
							Type:          "turn_failed",
							SessionID:     sessionID,
							TurnID:        turnID,
							Error:         scrubToken(startErr.Error(), sessionToken),
							FailureReason: reason,
							Reconcile:     reconcile,
						})
					}
				} else if active.getTerminal() == nil {
					// Wait for asynchronous terminal event delivered via openSession FIFO dispatcher.
					select {
					case <-active.doneCh:
					case <-turnCtx.Done():
						if ctx.Err() != nil {
							active.setTerminal(harness.Event{
								Type:      "turn_cancelled",
								SessionID: sessionID,
								TurnID:    turnID,
							})
						} else {
							active.setTerminal(harness.Event{
								Type:          "turn_failed",
								SessionID:     sessionID,
								TurnID:        turnID,
								Error:         "turn timed out waiting for terminal event",
								FailureReason: "timeout",
								Reconcile:     true,
							})
						}
					}
				}
			case <-turnCtx.Done():
				cancelCtx, cancelEnd := context.WithTimeout(context.Background(), 5*time.Second)
				_ = slot.adapter.CancelTurn(cancelCtx, sessionID, turnID)
				cancelEnd()
				if active.getTerminal() == nil {
					if ctx.Err() != nil {
						active.setTerminal(harness.Event{
							Type:      "turn_cancelled",
							SessionID: sessionID,
							TurnID:    turnID,
						})
					} else {
						active.setTerminal(harness.Event{
							Type:          "turn_failed",
							SessionID:     sessionID,
							TurnID:        turnID,
							Error:         "turn execution timed out",
							FailureReason: "timeout",
							Reconcile:     true,
						})
					}
				}
			}
			_ = startReturned
			_ = startErr
			if ev := active.getTerminal(); ev != nil {
				terminal = *ev
			}
			a.setTypingBestEffort(primary, false)
		}

		// Cancel turnCtx BEFORE leaving this attempt so all turn-scoped pending approvals
		// invoke CancelInteraction and clean up immediately (fixes P1 #4).
		turnCancel()
		if estErr == nil && !startReturned {
			// Wait briefly for the canceled StartTurn call to unwind before reusing/closing session.
			unwind := time.NewTimer(300 * time.Millisecond)
			select {
			case <-startDone:
			case <-unwind.C:
			}
			unwind.Stop()
		}
		a.mu.Lock()
		if a.active == active {
			a.active = nil
		}
		a.mu.Unlock()

		// Propagate any newly steered participants across fallback attempts.
		for _, p := range active.snapshotParticipants() {
			if _, exists := participants[p.conversation.ID]; !exists {
				participants[p.conversation.ID] = p
			}
		}

		// Strict 0.3 terminal classification (loop.py:1530-1581):
		//   1. turn_cancelled OR turn_failed(reason=="interrupted"): NEVER ban harness, NEVER report error!
		//   2. turn_completed: clear any ban on this slot and finish cleanly.
		//   3. turn_failed (real error): ban for 1h, close broken session, try fallback harness, else report error to all participants.
		if terminal.Type == "turn_cancelled" ||
			(terminal.Type == "turn_failed" && strings.EqualFold(strings.TrimSpace(terminal.FailureReason), "interrupted")) {
			return
		}

		if terminal.Type == "turn_completed" {
			a.ar.mu.Lock()
			wasBanned := !slot.bannedUntil.IsZero()
			slot.bannedUntil = time.Time{}
			a.ar.mu.Unlock()
			if wasBanned {
				_, _ = a.ar.orch.events.Publish(context.Background(), "harness.pool.released", a.ar.id, a.actorID, slot.cfg.PluginID, map[string]any{
					"harnessId": slot.cfg.ID,
				})
			}
			return
		}

		// Real failure path.
		errMsg := scrubToken(terminal.Error, sessionToken)
		if errMsg == "" {
			errMsg = terminal.FailureReason
		}
		needsReconcile := terminal.Reconcile || (binding != nil && slot.adapter.ConsumeReconcile(binding.sessionID))
		if needsReconcile || estErr != nil {
			a.closeSession(ctx)
		}

		banUntil := a.ar.orch.now().Add(a.ar.orch.harnessBanDuration())
		a.ar.mu.Lock()
		slot.bannedUntil = banUntil
		a.ar.mu.Unlock()

		alt := a.ar.selectHarness(a, attempted)
		altID := ""
		if alt != nil {
			altID = alt.cfg.ID
		}
		_, _ = a.ar.orch.events.Publish(context.Background(), "harness.pool.banned", a.ar.id, a.actorID, slot.cfg.PluginID, map[string]any{
			"harnessId":     slot.cfg.ID,
			"banUntilMs":    banUntil.UnixMilli(),
			"failureReason": terminal.FailureReason,
			"fallback":      altID,
		})

		if alt != nil {
			a.closeSession(ctx)
			slot = alt
			continue
		}

		// Exhausted all harnesses: report failure to every participant conversation (0.3 loop.py:1209-1252).
		a.reportTurnError(active.snapshotParticipants(), errMsg, needsReconcile)
		return
	}
}

func (a *actorSession) handleHarnessEvent(slot *harnessSlot, ev harness.Event) {
	orch := a.ar.orch
	orch.activity.ObserveEvent(a.ar.id, "harness."+ev.Type)

	switch ev.Type {
	case "session_started":
		if pt := ev.ResolvedProviderThreadID(); pt != "" {
			a.mu.Lock()
			if a.binding != nil && (ev.SessionID == "" || a.binding.sessionID == ev.SessionID) {
				a.binding.providerThreadID = pt
			}
			a.mu.Unlock()
			a.saveProviderThreadID(context.Background(), slot.cfg.ID, pt)
		}
		_, _ = orch.events.Publish(context.Background(), "harness.session_started", a.ar.id, a.actorID, slot.cfg.PluginID, map[string]any{
			"sessionId":        ev.SessionID,
			"providerThreadId": ev.ResolvedProviderThreadID(),
			"model":            ev.Model,
		})

	case "usage_updated":
		orch.activity.ObserveUsage(a.ar.id, ev.SessionID, ev.Usage)
		_, _ = orch.events.Publish(context.Background(), "harness.usage_updated", a.ar.id, a.actorID, slot.cfg.PluginID, map[string]any{
			"sessionId": ev.SessionID,
			"turnId":    ev.TurnID,
			"usage":     ev.Usage,
		})

	case "session_expired":
		// 0.3 parity (loop.py:782-800): mark ALL sibling sessions bound to this runtime slot expired
		// when the reported session belongs to a live binding on slot.
		a.ar.markSlotSessionsExpired(slot, ev.SessionID)
		_, _ = orch.events.Publish(context.Background(), "harness.session_expired", a.ar.id, a.actorID, slot.cfg.PluginID, map[string]any{
			"sessionId": ev.SessionID,
			"harnessId": slot.cfg.ID,
		})

	case "turn_started":
		a.mu.Lock()
		active := a.active
		a.mu.Unlock()
		if active != nil && matchesActiveTurn(active, ev) {
			active.markRunning()
		}
		_, _ = orch.events.Publish(context.Background(), "harness.turn_started", a.ar.id, a.actorID, slot.cfg.PluginID, map[string]any{
			"sessionId": ev.SessionID,
			"turnId":    ev.TurnID,
		})

	case "approval_requested":
		a.mu.Lock()
		active := a.active
		a.mu.Unlock()
		a.ar.wg.Go(func() {
			a.handleApprovalRequest(slot, active, ev)
		})

	case "turn_completed", "turn_failed", "turn_cancelled":
		a.mu.Lock()
		active := a.active
		a.mu.Unlock()
		if active != nil && matchesActiveTurn(active, ev) {
			active.setTerminal(ev)
		}
		_, _ = orch.events.Publish(context.Background(), "harness."+ev.Type, a.ar.id, a.actorID, slot.cfg.PluginID, map[string]any{
			"sessionId":     ev.SessionID,
			"turnId":        ev.TurnID,
			"error":         ev.Error,
			"failureReason": ev.FailureReason,
		})

	default:
		_, _ = orch.events.Publish(context.Background(), "harness."+ev.Type, a.ar.id, a.actorID, slot.cfg.PluginID, map[string]any{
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

func matchesActiveTurn(active *activeTurn, ev harness.Event) bool {
	if active == nil {
		return false
	}
	if ev.SessionID != "" && active.sessionID != "" && ev.SessionID != active.sessionID {
		return false
	}
	if ev.TurnID != "" && active.turnID != "" && ev.TurnID != active.turnID {
		return false
	}
	return true
}

func (ar *agentRuntime) markSlotSessionsExpired(slot *harnessSlot, sessionID string) {
	ar.mu.Lock()
	actors := make([]*actorSession, 0, len(ar.actors))
	for _, actor := range ar.actors {
		actors = append(actors, actor)
	}
	ar.mu.Unlock()

	if sessionID != "" {
		matched := false
		for _, actor := range actors {
			actor.mu.Lock()
			if actor.binding != nil && actor.binding.slot == slot && actor.binding.sessionID == sessionID {
				matched = true
			}
			actor.mu.Unlock()
			if matched {
				break
			}
		}
		if !matched {
			return
		}
	}

	for _, actor := range actors {
		actor.mu.Lock()
		expiredHere := actor.binding != nil && actor.binding.slot == slot
		if expiredHere {
			actor.binding.expired = true
		}
		actor.mu.Unlock()
		if expiredHere {
			actor.saveProviderThreadID(context.Background(), slot.cfg.ID, "")
		}
	}
}

// handleApprovalRequest implements strict 0.3 ApprovalRoute parity (events.py:49-160):
//   - Validates (sessionId, turnId) against activeTurn.
//   - danger-full-access auto-approves using the first allowed scope (e.g. "approve:once", never bare "approve").
//   - Non-human or empty sender is denied with templates.ApprovalNoPersonReason.
//   - Turn-scoped lifecycle: when active.ctx ends (turn finished/failed/canceled or agent stopped),
//     pending approval is removed and channel.CancelInteraction is called.
//   - 600s default timeout via shared TimerWheel.
func (a *actorSession) handleApprovalRequest(slot *harnessSlot, active *activeTurn, ev harness.Event) {
	orch := a.ar.orch
	respond := func(decision, reason string) {
		rctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		_ = slot.adapter.RespondApproval(rctx, ev.SessionID, ev.RequestID, decision)
		cancel()
		_, _ = orch.events.Publish(context.Background(), "approval.decided", a.ar.id, a.actorID, slot.cfg.PluginID, map[string]any{
			"requestId": ev.RequestID,
			"sessionId": ev.SessionID,
			"turnId":    ev.TurnID,
			"decision":  decision,
			"reason":    reason,
		})
	}

	_, _ = orch.events.Publish(context.Background(), "approval.requested", a.ar.id, a.actorID, slot.cfg.PluginID, map[string]any{
		"requestId":     ev.RequestID,
		"sessionId":     ev.SessionID,
		"turnId":        ev.TurnID,
		"title":         ev.Title,
		"action":        ev.Action,
		"allowedScopes": ev.AllowedScopes,
	})

	if active == nil || !matchesActiveTurn(active, ev) {
		respond("deny", "The approval request for this operation is invalid.")
		return
	}

	scopes := normalizeAllowedScopes(ev.AllowedScopes)

	a.ar.mu.Lock()
	sandbox := a.ar.cfg.Sandbox
	a.ar.mu.Unlock()

	if sandbox == config.SandboxDangerFullAccess {
		respond("approve:"+scopes[0], "Full-access execution allows tool use without asking.")
		return
	}

	primary, ok := active.primaryParticipant()
	if !ok {
		respond("deny", templates.ApprovalNoPersonReason)
		return
	}
	if primary.anchor.SenderType != conversation.SenderHuman || strings.TrimSpace(primary.anchor.SenderID) == "" {
		respond("deny", templates.ApprovalNoPersonReason)
		return
	}

	a.ar.mu.Lock()
	chSlot := a.ar.channels[primary.channelID]
	var chAdapter *channel.Adapter
	if chSlot != nil && !chSlot.stopping.Load() {
		chAdapter = chSlot.adapter
	}
	a.ar.mu.Unlock()

	if chAdapter == nil || !chAdapter.HasCapability("interactive_prompt") {
		respond("deny", "Channel does not support interactive tool approval.")
		return
	}

	promptID := "apr-" + uuid.NewV7().String()
	pa := &pendingApproval{
		requestID:      ev.RequestID,
		promptID:       promptID,
		agentID:        a.ar.id,
		channelID:      primary.channelID,
		conversationID: primary.conversation.ID,
		sessionID:      active.sessionID,
		turnID:         active.turnID,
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
	if err := chAdapter.PromptInteraction(active.ctx, channel.InteractionPrompt{
		PromptID:       promptID,
		Target:         primary.conversation.DeliveryTarget(),
		ReplyToID:      primary.anchor.ProviderMsgID,
		AllowedActorID: pa.allowedActorID,
		Title:          title,
		Body:           body,
		Actions:        actions,
		TimeoutMs:      timeout.Milliseconds(),
	}); err != nil {
		if active.ctx.Err() != nil {
			cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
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
		cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = chAdapter.CancelInteraction(cctx, promptID, "timeout")
		cancel()
		respond("deny", "Approval request timed out.")
	case <-active.ctx.Done():
		cleanupApproval()
		cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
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

func (a *actorSession) setTypingBestEffort(item wakeupItem, active bool) {
	a.ar.mu.Lock()
	chSlot := a.ar.channels[item.channelID]
	var ad *channel.Adapter
	if chSlot != nil && !chSlot.stopping.Load() {
		ad = chSlot.adapter
	}
	a.ar.mu.Unlock()
	if ad == nil || !ad.HasCapability("typing") {
		return
	}
	tctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var meta map[string]any
	if item.anchor.ProviderMsgID != "" {
		meta = map[string]any{"messageId": item.anchor.ProviderMsgID}
	}
	if meta != nil {
		_ = ad.SetTyping(tctx, item.conversation.DeliveryTarget(), active, meta)
	} else {
		_ = ad.SetTyping(tctx, item.conversation.DeliveryTarget(), active)
	}
}

func (a *actorSession) reportTurnError(participants []wakeupItem, errText string, unknown bool) {
	body := templates.RenderRuntimeFailed(errText, unknown)
	for _, it := range participants {
		a.ar.mu.Lock()
		chSlot := a.ar.channels[it.channelID]
		var ad *channel.Adapter
		if chSlot != nil && !chSlot.stopping.Load() {
			ad = chSlot.adapter
		}
		a.ar.mu.Unlock()
		if ad == nil {
			continue
		}
		sctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		_, err := ad.Send(sctx, channel.SendRequest{
			Target:    it.conversation.DeliveryTarget(),
			Body:      body,
			ReplyToID: it.anchor.ProviderMsgID,
		})
		cancel()
		evName := "harness.error_feedback.sent"
		payload := map[string]any{"conversationId": it.conversation.ID}
		if err != nil {
			evName = "harness.error_feedback.failed"
			payload["error"] = err.Error()
		}
		_, _ = a.ar.orch.events.Publish(context.Background(), evName, a.ar.id, a.actorID, "", payload)
	}
}

func scrubToken(s, token string) string {
	if s == "" || token == "" {
		return s
	}
	return strings.ReplaceAll(s, token, "<redacted>")
}
