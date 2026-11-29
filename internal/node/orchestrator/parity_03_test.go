package orchestrator_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bcc"
	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/node/orchestrator"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
	"github.com/yuchanns/bazaar-compute-node/internal/sqlitetest"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

func hasAuditEvent(t *testing.T, orch *orchestrator.Orchestrator, eventType string) bool {
	t.Helper()
	evs, err := orch.EventBus().Since(t.Context(), 0, 500)
	if err != nil {
		t.Fatalf("EventBus.Since: %v", err)
	}
	for _, ev := range evs {
		if ev.Type == eventType {
			return true
		}
	}
	return false
}

// Ported from 0.3 messages/node/service.py:842-896 (I03):
// Every outbound delivery outcome (sent, failed, partial, unknown, freshness_hold) publishes
// both channel.outbound.<state> / bcc.send.freshness_hold AND tool.bcc.message.send.<state>.
func TestOutboundAuditEventsOnAllDeliveryStatesAndFreshnessHold03Parity(t *testing.T) {
	var sendMode atomic.Value
	sendMode.Store("sent")

	var mu sync.Mutex
	var pollCh = make(chan map[string]any, 16)
	chSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch r.URL.Path {
		case "/poll":
			select {
			case ev := <-pollCh:
				_ = json.NewEncoder(w).Encode(ev)
			case <-time.After(100 * time.Millisecond):
				w.WriteHeader(http.StatusNoContent)
			case <-r.Context().Done():
			}
		case "/send":
			mode, _ := sendMode.Load().(string)
			switch mode {
			case "failed":
				_ = json.NewEncoder(w).Encode(map[string]any{"status": "failed", "error": "provider rejected", "retryable": false})
			case "partial":
				_ = json.NewEncoder(w).Encode(map[string]any{"status": "partial", "ids": []string{"p-1"}, "error": "chunk 2 failed"})
			case "unknown":
				_ = json.NewEncoder(w).Encode(map[string]any{"status": "unknown", "error": "timeout after write"})
			default:
				mu.Lock()
				mu.Unlock()
				_ = json.NewEncoder(w).Encode(map[string]any{"status": "sent", "ids": []string{"ok-1"}})
			}
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	t.Cleanup(chSrv.Close)

	harnSrv := newWorkbenchHarnessHost(t)
	var sessionTokenMu sync.Mutex
	var capturedToken, capturedEndpoint string
	harnSrv.nextAction = func(turn map[string]any) map[string]any {
		if env, ok := turn["env"].(map[string]any); ok {
			sessionTokenMu.Lock()
			capturedToken, _ = env["BCN_SESSION_TOKEN"].(string)
			capturedEndpoint, _ = env["BCN_IPC_ENDPOINT"].(string)
			sessionTokenMu.Unlock()
		}
		return map[string]any{"outcome": "completed"}
	}

	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:        "ag-i03",
			Name:      "Kana",
			Mode:      config.ModeDangerousIndividual,
			Sandbox:   config.SandboxWorkspaceWrite,
			Channels:  []config.PluginConfig{{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv.URL}}},
			Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": harnSrv.srv.URL}}},
		}},
	}
	orch, _ := newTestOrchestrator(t, cfg, nil)

	rec, err := orch.ConversationStore().RecordInbound(t.Context(), "ag-i03", "ch-1", "bot-1", channel.InboundEvent{
		ConversationKey: "dm:i03", Kind: conversation.KindDM, ProviderMsgID: "m1",
		SenderID: "u1", SenderHandle: "u1", SenderType: conversation.SenderHuman, Body: "wake",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	pollCh <- map[string]any{
		"type": "message", "target": "dm:i03", "conversationKey": "dm:i03",
		"kind": "dm", "providerMsgId": "m2", "senderId": "u1", "senderHandle": "u1", "senderType": "human",
		"body": "start session", "mentionsAgent": true,
	}
	waitUntil(t, 4*time.Second, func() bool {
		sessionTokenMu.Lock()
		defer sessionTokenMu.Unlock()
		return capturedToken != "" && capturedEndpoint != ""
	}, "session token captured")

	client := &bcc.Client{Endpoint: capturedEndpoint, Token: capturedToken}

	// 1. Freshness hold before check -> publishes bcc.send.freshness_hold & tool.bcc.message.send.freshness_hold.
	var holdRes bcc.MessageSendResult
	if err := client.Call(t.Context(), bcc.MethodMessageSend, bcc.MessageSendParams{
		Target: rec.Conversation.Target,
		Body:   "reply before check",
	}, &holdRes); err != nil {
		t.Fatalf("freshness hold send: %v", err)
	}
	if holdRes.Outcome.Status != "freshness_hold" {
		t.Fatalf("expected freshness_hold, got %+v", holdRes.Outcome)
	}

	// Drain unread so subsequent sends execute transport.
	if _, err := orch.ConversationStore().CheckMessages(t.Context(), "ag-i03", ""); err != nil {
		t.Fatal(err)
	}

	// 2. Sent, Failed, Partial, Unknown -> each must publish BOTH audit event families!
	for _, mode := range []string{"sent", "failed", "partial", "unknown"} {
		sendMode.Store(mode)
		var res bcc.MessageSendResult
		_ = client.Call(t.Context(), bcc.MethodMessageSend, bcc.MessageSendParams{
			Target: rec.Conversation.Target,
			Body:   "body-" + mode,
		}, &res)
	}

	for _, want := range []string{
		"bcc.send.freshness_hold",
		"tool.bcc.message.send.freshness_hold",
		"channel.outbound.sent",
		"tool.bcc.message.send.sent",
		"channel.outbound.failed",
		"tool.bcc.message.send.failed",
		"channel.outbound.partial",
		"tool.bcc.message.send.partial",
		"channel.outbound.unknown",
		"tool.bcc.message.send.unknown",
	} {
		if !hasAuditEvent(t, orch, want) {
			t.Fatalf("missing expected outbound audit event %q", want)
		}
	}
}

// Ported from 0.3 agent/loop.py:820-870 (I07):
// Mid-turn connection loss with reconcile=true invokes harness reconcileSession() -> reattached,
// recovers the turn without banning the harness slot, and publishes harness.session.reconciled.
func TestReconcileSessionRecoversMidTurnWithoutBan03Parity(t *testing.T) {
	chSrv := newTestChannelHost(t)
	var reconcileCalls atomic.Int32
	var turnCompleted atomic.Bool

	harnSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/reconcile":
			reconcileCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "confirmed", "recoveredTurn": true})
		case "/done":
			turnCompleted.Store(true)
			w.WriteHeader(http.StatusOK)
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		}
	}))
	t.Cleanup(harnSrv.Close)

	home := t.TempDir()
	db, err := sqlitetest.Open(t.Context(), ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	store := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0")
	installTestChannelPlugin(t, store)
	installInlinePlugin(t, store, `
id = "harn-reconcile"
name = "Reconcile Harness"
kind = "harness"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
capabilities = ["reconcile"]
[permissions]
network = ["127.0.0.1"]
private_hosts = ["127.0.0.1"]
`, `
local http = require("bazaar.http")
local json = require("bazaar.json")
local task = require("bazaar.task")
local M = {}
local baseUrl = ""
local sessions = {}

function M.openSession(ctx, cfg, input, emit)
	baseUrl = cfg.baseUrl
	sessions[input.sessionId] = { emit = emit, activeTurnId = "" }
	emit({ type = "session_started", sessionId = input.sessionId, providerThreadId = "thr-rec-1" })
	return { sessionId = input.sessionId, providerThreadId = "thr-rec-1" }
end

function M.startTurn(sessionId, input)
	local s = sessions[sessionId]
	s.activeTurnId = input.turnId
	s.emit({ type = "turn_started", sessionId = sessionId, turnId = input.turnId })
	s.emit({ type = "turn_failed", sessionId = sessionId, turnId = input.turnId, failureReason = "unavailable", error = "socket dropped", reconcile = true })
end

function M.reconcileSession(sessionId, input)
	local res = http.request({ url = baseUrl .. "/reconcile", method = "POST", headers = { ["Content-Type"] = "application/json" }, body = json.encode(input) })
	local out = json.decode(res.body)
	local s = sessions[sessionId]
	task.fork(function()
		task.sleep(20)
		s.emit({ type = "turn_completed", sessionId = sessionId, turnId = s.activeTurnId })
		http.request({ url = baseUrl .. "/done", method = "POST" })
	end)
	return out
end

function M.cancelTurn() end
function M.closeSession(sessionId) sessions[sessionId] = nil end
return M
`)

	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:        "ag-rec",
			Name:      "Kana",
			Mode:      config.ModeSession,
			Sandbox:   config.SandboxWorkspaceWrite,
			Channels:  []config.PluginConfig{{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv.srv.URL}}},
			Harnesses: []config.PluginConfig{{ID: "h-rec", PluginID: "harn-reconcile", Options: map[string]any{"baseUrl": harnSrv.URL}}},
		}},
	}
	if _, err := config.NewFileStore(home).Save(cfg, -1); err != nil {
		t.Fatal(err)
	}
	orch, err := orchestrator.New(orchestrator.Options{
		HomeDir:       home,
		HostVersion:   "0.4.0",
		PluginSource:  store,
		AccessChecker: store.AccessChecker(),
		DBSource:      db,
		TurnTimeout:   10 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := orch.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = orch.Stop(context.Background()) })

	if _, err := orch.ConversationStore().RecordInbound(t.Context(), "ag-rec", "ch-1", "bot-1", channel.InboundEvent{
		ConversationKey: "dm:rec1", Kind: conversation.KindDM, ProviderMsgID: "pre-1",
		SenderID: "u1", SenderHandle: "u1", SenderType: conversation.SenderHuman, Body: "seed",
	}, conversation.ReviewApproved); err != nil {
		t.Fatal(err)
	}
	chSrv.push(map[string]any{
		"type": "message", "target": "dm:rec1", "conversationKey": "dm:rec1",
		"kind": "dm", "providerMsgId": "m-rec", "senderId": "u1", "senderHandle": "u1", "senderType": "human",
		"body": "do work across disconnect", "mentionsAgent": true,
	})

	waitUntil(t, 4*time.Second, func() bool { return turnCompleted.Load() && reconcileCalls.Load() == 1 }, "reconcileSession reattach and completion")

	acts := orch.SnapshotActivity(t.Context(), false)
	if len(acts) != 1 || len(acts[0].Runtimes) != 1 || acts[0].Runtimes[0].BannedUntilMs != nil {
		t.Fatalf("reconciled harness must NOT be banned, got %+v", acts)
	}
	if !hasAuditEvent(t, orch, "harness.session.reconciled") {
		t.Fatal("expected harness.session.reconciled audit event")
	}
}

// Ported from 0.3 agent/loop.py turn_events (I11):
// Primary harness fails and fails over to secondary harness; channel onTurnEvent must receive
// turn_started and ONLY ONE terminal turn_completed (no intermediate failure flicker!).
func TestEventDrivenTurnEventsNoFailoverFlicker03Parity(t *testing.T) {
	chSrv := newTestChannelHost(t)
	harn1 := newWorkbenchHarnessHost(t)
	harn2 := newWorkbenchHarnessHost(t)

	harn1.nextAction = func(_ map[string]any) map[string]any {
		return map[string]any{"outcome": "failed", "failureReason": "execution", "error": "primary died"}
	}
	harn2.nextAction = func(_ map[string]any) map[string]any {
		return map[string]any{"outcome": "completed"}
	}

	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:      "ag-te",
			Name:    "Kana",
			Mode:    config.ModeSession,
			Sandbox: config.SandboxWorkspaceWrite,
			Channels: []config.PluginConfig{
				{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv.srv.URL}},
			},
			Harnesses: []config.PluginConfig{
				{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": harn1.srv.URL}},
				{ID: "h-2", PluginID: "test-workbench", Options: map[string]any{"baseUrl": harn2.srv.URL}},
			},
		}},
	}
	orch, _ := newTestOrchestrator(t, cfg, nil)
	if _, err := orch.ConversationStore().RecordInbound(t.Context(), "ag-te", "ch-1", "bot-1", channel.InboundEvent{
		ConversationKey: "dm:te1", Kind: conversation.KindDM, ProviderMsgID: "seed",
		SenderID: "u1", SenderHandle: "u1", SenderType: conversation.SenderHuman, Body: "seed",
	}, conversation.ReviewApproved); err != nil {
		t.Fatal(err)
	}
	chSrv.push(map[string]any{
		"type": "message", "target": "dm:te1", "conversationKey": "dm:te1",
		"kind": "dm", "providerMsgId": "m-te1", "senderId": "u1", "senderHandle": "u1", "senderType": "human",
		"body": "trigger failover", "mentionsAgent": true,
	})

	waitUntil(t, 4*time.Second, func() bool {
		chSrv.mu.Lock()
		defer chSrv.mu.Unlock()
		for _, ev := range chSrv.typingEvents {
			if ev["type"] == "turn_completed" {
				return true
			}
		}
		return false
	}, "turn_completed turn event delivered after failover")

	chSrv.mu.Lock()
	evs := append([]map[string]any(nil), chSrv.typingEvents...)
	chSrv.mu.Unlock()

	terminals := 0
	sawStarted := false
	for _, ev := range evs {
		switch ev["type"] {
		case "turn_started":
			sawStarted = true
		case "turn_completed", "turn_failed", "turn_cancelled":
			terminals++
			if ev["type"] != "turn_completed" {
				t.Fatalf("unexpected intermediate terminal turn event during failover: %+v", ev)
			}
		}
	}
	if !sawStarted || terminals != 1 {
		t.Fatalf("expected turn_started + exactly 1 terminal turn_completed, got events=%+v", evs)
	}
}

// Ported from 0.3 approval parity (I12 + Opus 5.5 A1/A7):
// 1) Default allowedScopes = ["once"]; danger-full-access canonical order = ["once", "session", "always"].
// 2) Denial forwards reason string to harness respondApproval().
// 3) Harness approval_cancelled clears the open channel prompt card.
// 4) Post-turn approval (after turn_completed, Antigravity background wakeup) routes via sessionRoutes!
// 5) Retiring/stopping the channel resolves open pending approval immediately with reason="channel_stopped".
func TestApprovalFullParityScopesReasonPostTurnWakeupCancelAndChannelStop03Parity(t *testing.T) {
	chSrv := newTestChannelHost(t)

	var (
		mu              sync.Mutex
		decisions       []map[string]any
		wakeupPrompted  atomic.Bool
		cancelRequested atomic.Bool
	)
	harnSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch r.URL.Path {
		case "/decision":
			mu.Lock()
			decisions = append(decisions, body)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	t.Cleanup(harnSrv.Close)

	home := t.TempDir()
	db, err := sqlitetest.Open(t.Context(), ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	store := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0")
	installTestChannelPlugin(t, store)
	installInlinePlugin(t, store, `
id = "harn-appr"
name = "Approval Parity Harness"
kind = "harness"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
capabilities = ["approval"]
[permissions]
network = ["127.0.0.1"]
private_hosts = ["127.0.0.1"]
`, `
local http = require("bazaar.http")
local json = require("bazaar.json")
local task = require("bazaar.task")
local M = {}
local baseUrl = ""
local sessions = {}
local turnNo = 0

function M.openSession(ctx, cfg, input, emit)
	baseUrl = cfg.baseUrl
	local s = { emit = emit, waits = {}, postTurnTok = {}, lastTurnId = "" }
	sessions[input.sessionId] = s
	task.fork(function()
		task.wait(s.postTurnTok, 10000)
		task.sleep(80)
		s.emit({
			type = "approval_requested",
			sessionId = input.sessionId,
			turnId = s.lastTurnId,
			requestId = "req-post-turn",
			title = "Post-turn wakeup cmd",
		})
	end)
	emit({ type = "session_started", sessionId = input.sessionId, providerThreadId = "thr-appr" })
	return { sessionId = input.sessionId, providerThreadId = "thr-appr" }
end

function M.startTurn(sessionId, input)
	local s = sessions[sessionId]
	turnNo = turnNo + 1
	s.lastTurnId = input.turnId
	s.emit({ type = "turn_started", sessionId = sessionId, turnId = input.turnId })
	if turnNo == 1 then
		-- 1) Explicit unsorted scopes + user deny forwards reason!
		local tok1 = {}
		s.waits["req-deny"] = tok1
		s.emit({
			type = "approval_requested",
			sessionId = sessionId,
			turnId = input.turnId,
			requestId = "req-deny",
			title = "Run dangerous cmd",
			allowedScopes = { "always", "once", "session" },
		})
		task.wait(tok1, 4000)

		-- 2) Omitted allowedScopes defaults to ["once"], then harness cancels approval mid-flight!
		s.emit({
			type = "approval_requested",
			sessionId = sessionId,
			turnId = input.turnId,
			requestId = "req-cancel",
			title = "Cancelable action",
		})
		task.sleep(100)
		s.emit({
			type = "approval_cancelled",
			sessionId = sessionId,
			turnId = input.turnId,
			requestId = "req-cancel",
			reason = "harness_cancelled",
		})
		s.emit({ type = "turn_completed", sessionId = sessionId, turnId = input.turnId })

		-- 3) Signal persistent session reader to emit post-turn background wakeup approval AFTER turn_completed!
		task.wakeup(s.postTurnTok, true)
	end
end

function M.respondApproval(sessionId, requestId, decision, reason)
	http.request({
		url = baseUrl .. "/decision",
		method = "POST",
		headers = { ["Content-Type"] = "application/json" },
		body = json.encode({ requestId = requestId, decision = decision, reason = reason }),
	})
	local s = sessions[sessionId]
	if s and s.waits[requestId] then
		local tok = s.waits[requestId]
		s.waits[requestId] = nil
		task.wakeup(tok, decision)
	end
end

function M.cancelTurn() end
function M.closeSession(sessionId) sessions[sessionId] = nil end
return M
`)

	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:        "ag-appr",
			Name:      "Kana",
			Mode:      config.ModeSession,
			Sandbox:   config.SandboxWorkspaceWrite,
			Channels:  []config.PluginConfig{{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv.srv.URL}}},
			Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "harn-appr", Options: map[string]any{"baseUrl": harnSrv.URL}}},
		}},
	}
	if _, err := config.NewFileStore(home).Save(cfg, -1); err != nil {
		t.Fatal(err)
	}
	orch, err := orchestrator.New(orchestrator.Options{
		HomeDir:         home,
		HostVersion:     "0.4.0",
		PluginSource:    store,
		AccessChecker:   store.AccessChecker(),
		DBSource:        db,
		ApprovalTimeout: 5 * time.Second,
		TurnTimeout:     10 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := orch.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = orch.Stop(context.Background()) })

	if _, err := orch.ConversationStore().RecordInbound(t.Context(), "ag-appr", "ch-1", "bot-1", channel.InboundEvent{
		ConversationKey: "dm:appr", Kind: conversation.KindDM, ProviderMsgID: "seed",
		SenderID: "u1", SenderHandle: "u1", SenderType: conversation.SenderHuman, Body: "seed",
	}, conversation.ReviewApproved); err != nil {
		t.Fatal(err)
	}
	chSrv.push(map[string]any{
		"type": "message", "target": "dm:appr", "conversationKey": "dm:appr",
		"kind": "dm", "providerMsgId": "m-appr", "senderId": "u1", "senderHandle": "u1", "senderType": "human",
		"body": "run approvals", "mentionsAgent": true,
	})

	// 1. Wait for req-deny prompt and verify canonical scopes order: approve:once, approve:session, approve:always, deny.
	waitUntil(t, 4*time.Second, func() bool { return len(chSrv.promptList()) >= 1 }, "first approval prompt")
	p1 := chSrv.promptList()[0]
	actions1, _ := p1["actions"].([]any)
	var actionIDs []string
	for _, a := range actions1 {
		if m, ok := a.(map[string]any); ok {
			actionIDs = append(actionIDs, m["id"].(string))
		}
	}
	wantActions1 := []string{"approve:once", "approve:session", "approve:always", "deny"}
	if !slices.Equal(actionIDs, wantActions1) {
		t.Fatalf("expected canonical danger-full-access actions %v, got %v", wantActions1, actionIDs)
	}
	// Deny it -> reason must reach respondApproval!
	chSrv.push(map[string]any{
		"type": "interaction_response", "promptId": p1["promptId"], "actionId": "deny", "responderId": "u1",
	})

	// 2. Wait for req-cancel prompt (default ["once"]) AND its cancelInteraction call!
	waitUntil(t, 4*time.Second, func() bool { return len(chSrv.promptList()) >= 2 }, "second approval prompt")
	p2 := chSrv.promptList()[1]
	actions2, _ := p2["actions"].([]any)
	var actionIDs2 []string
	for _, a := range actions2 {
		if m, ok := a.(map[string]any); ok {
			actionIDs2 = append(actionIDs2, m["id"].(string))
		}
	}
	if !slices.Equal(actionIDs2, []string{"approve:once", "deny"}) {
		t.Fatalf("expected default allowedScopes [approve:once, deny], got %v", actionIDs2)
	}
	waitUntil(t, 4*time.Second, func() bool {
		for _, c := range chSrv.cancelList() {
			if c["promptId"] == p2["promptId"] {
				cancelRequested.Store(true)
				return true
			}
		}
		return false
	}, "approval_cancelled triggers cancelInteraction on channel")

	// 3. Wait for post-turn wakeup approval prompt (req-post-turn) AFTER turn_completed!
	waitUntil(t, 4*time.Second, func() bool {
		if len(chSrv.promptList()) >= 3 {
			wakeupPrompted.Store(true)
			return true
		}
		return false
	}, "post-turn wakeup approval routed via sessionRoutes")
	if !wakeupPrompted.Load() || !cancelRequested.Load() {
		t.Fatal("missing expected post-turn wakeup or cancelInteraction")
	}

	// 4. Disable ch-1 via hot-reload while req-post-turn is STILL open -> must immediately resolve with reason="channel_stopped"!
	disabled := false
	nextCfg := cfg
	nextCfg.Agents = []config.AgentConfig{cfg.Agents[0]}
	nextCfg.Agents[0].Channels = []config.PluginConfig{{
		ID:       "ch-1",
		PluginID: "test-channel",
		Enabled:  &disabled,
		Options:  map[string]any{"baseUrl": chSrv.srv.URL},
	}}
	if err := orch.ApplyConfig(t.Context(), nextCfg); err != nil {
		t.Fatalf("ApplyConfig(disable ch-1): %v", err)
	}

	waitUntil(t, 3*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(decisions) >= 2
	}, "decisions delivered to harness")

	mu.Lock()
	gotDecisions := append([]map[string]any(nil), decisions...)
	mu.Unlock()

	var sawDenyReason, sawChannelStopped bool
	for _, d := range gotDecisions {
		dec, _ := d["decision"].(string)
		reason, _ := d["reason"].(string)
		if d["requestId"] == "req-deny" && dec == "deny" && strings.Contains(reason, "Denied") {
			sawDenyReason = true
		}
		if d["requestId"] == "req-post-turn" && dec == "deny" && reason == "channel_stopped" {
			sawChannelStopped = true
		}
	}
	if !sawDenyReason {
		t.Fatalf("expected denial reason forwarded to respondApproval, got %+v", gotDecisions)
	}
	if !sawChannelStopped {
		t.Fatalf("expected channel stop to resolve pending approval with reason=channel_stopped, got %+v", gotDecisions)
	}
}

// Ported from 0.3 core/tests/test_isolation.py:41 & SL-H2 (I18) + Opus 5.5 A1:
// 1) Failing channel during Start() is isolated so healthy agent/channel/harness/bridge still start.
// 2) Background Lua task panic/error triggers InstanceConfig.OnError -> plugin.task.error audit event.
// 3) reviews.decide publishes channel.session.reviewed; inbound publishes channel.inbound.persisted.
// 4) Stop() publishes node.stopped BEFORE calling bridge.stop().
func TestStartupFaultIsolationNodeStoppedBeforeBridgeAndOnError03Parity(t *testing.T) {
	chSrv := newTestChannelHost(t)
	harnSrv := newWorkbenchHarnessHost(t)

	var bridgeSawNodeStoppedBeforeStop atomic.Bool
	home := t.TempDir()
	db, err := sqlitetest.Open(t.Context(), ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	store := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0")
	installTestChannelPlugin(t, store)
	installWorkbenchHarnessPlugin(t, store)

	// Broken channel whose connect() always errors.
	installInlinePlugin(t, store, `
id = "chan-broken"
name = "Broken Channel"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`, `
local M = {}
function M.connect() error("invalid bot token 401") end
function M.send() return { status = "failed" } end
function M.disconnect() end
return M
`)

	// Channel whose background task throws an uncaught error -> triggers OnError -> plugin.task.error!
	installInlinePlugin(t, store, `
id = "chan-bg-crash"
name = "BG Crash Channel"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`, `
local task = require("bazaar.task")
local M = {}
function M.connect(ctx, cfg, emit)
	emit({ type = "connected", identity = { id = "bg-bot", name = "BG" } })
	task.fork(function()
		task.sleep(20)
		error("background poll loop exploded")
	end)
end
function M.send() return { status = "sent" } end
function M.disconnect() end
return M
`)

	// Bridge that checks events.since inside stop() to verify node.stopped was published BEFORE stop()!
	bridgeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if saw, _ := body["sawNodeStopped"].(bool); saw {
			bridgeSawNodeStoppedBeforeStop.Store(true)
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(bridgeSrv.Close)

	installInlinePlugin(t, store, `
id = "bridge-stop-check"
name = "Bridge Stop Check"
kind = "bridge"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
network = ["127.0.0.1"]
private_hosts = ["127.0.0.1"]
host_api = ["events.since"]
`, `
local api = require("bazaar.api")
local http = require("bazaar.http")
local json = require("bazaar.json")
local M = {}
local baseUrl = ""
function M.start(ctx, cfg) baseUrl = cfg.baseUrl end
function M.stop()
	local res = api.call("events.since", { afterSeq = 0, limit = 500 })
	local saw = false
	if res and res.events then
		for _, ev in ipairs(res.events) do
			if ev.type == "node.stopped" then
				saw = true
				break
			end
		end
	end
	pcall(http.request, {
		url = baseUrl .. "/stopped",
		method = "POST",
		headers = { ["Content-Type"] = "application/json" },
		body = json.encode({ sawNodeStopped = saw }),
	})
end
return M
`)

	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:      "ag-iso",
			Name:    "Kana",
			Mode:    config.ModeSession,
			Sandbox: config.SandboxWorkspaceWrite,
			Channels: []config.PluginConfig{
				{ID: "ch-broken", PluginID: "chan-broken"},
				{ID: "ch-bg", PluginID: "chan-bg-crash"},
				{ID: "ch-ok", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv.srv.URL}},
			},
			Harnesses: []config.PluginConfig{
				{ID: "h-ok", PluginID: "test-workbench", Options: map[string]any{"baseUrl": harnSrv.srv.URL}},
			},
		}},
		Bridges: []config.PluginConfig{
			{ID: "br-1", PluginID: "bridge-stop-check", Options: map[string]any{"baseUrl": bridgeSrv.URL}},
		},
	}
	if _, err := config.NewFileStore(home).Save(cfg, -1); err != nil {
		t.Fatal(err)
	}
	orch, err := orchestrator.New(orchestrator.Options{
		HomeDir:       home,
		HostVersion:   "0.4.0",
		PluginSource:  store,
		AccessChecker: store.AccessChecker(),
		DBSource:      db,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Start MUST succeed despite ch-broken failing connect()!
	if err := orch.Start(t.Context()); err != nil {
		t.Fatalf("expected Start() to isolate ch-broken failure, got error: %v", err)
	}

	// Verify ch-broken is reported as error while ch-ok is running, and OnError published plugin.task.error!
	waitUntil(t, 4*time.Second, func() bool { return hasAuditEvent(t, orch, "plugin.task.error") }, "plugin.task.error from background Lua task crash")
	acts := orch.SnapshotActivity(t.Context(), false)
	if len(acts) != 1 {
		t.Fatalf("expected 1 agent activity, got %+v", acts)
	}
	var sawBrokenErr bool
	for _, c := range acts[0].Channels {
		if c.ID == "ch-broken" && c.State == "failed" && strings.Contains(c.Error, "invalid bot token 401") {
			sawBrokenErr = true
		}
	}
	if !sawBrokenErr {
		t.Fatalf("expected ch-broken reported with State=failed in SnapshotActivity, got %+v", acts[0].Channels)
	}

	// Push an unapproved inbound on ch-ok -> channel.inbound.persisted; approve via reviews.decide -> channel.session.reviewed!
	chSrv.push(map[string]any{
		"type": "message", "target": "dm:review-me", "conversationKey": "dm:review-me",
		"kind": "dm", "providerMsgId": "m-rev", "senderId": "u1", "senderHandle": "u1", "senderType": "human",
		"body": "hello stranger", "mentionsAgent": true,
	})
	waitUntil(t, 4*time.Second, func() bool { return hasAuditEvent(t, orch, "channel.inbound.persisted") }, "channel.inbound.persisted event")

	convs, err := orch.ConversationStore().ListConversations(t.Context(), "ag-iso", conversation.ReviewPending)
	if err != nil || len(convs) != 1 {
		t.Fatalf("expected 1 pending conversation, got %+v err=%v", convs, err)
	}
	if _, err := orch.HandleControl(t.Context(), "reviews.decide", map[string]any{
		"agentId":        "ag-iso",
		"conversationId": convs[0].ID,
		"decision":       conversation.ReviewApproved,
	}); err != nil {
		t.Fatalf("reviews.decide: %v", err)
	}
	if !hasAuditEvent(t, orch, "channel.session.reviewed") {
		t.Fatal("expected channel.session.reviewed audit event after reviews.decide")
	}

	// Verify Stop() publishes node.stopped BEFORE calling bridge.stop()!
	if err := orch.Stop(t.Context()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if !bridgeSawNodeStoppedBeforeStop.Load() {
		t.Fatal("expected bridge stop() to observe node.stopped in EventBus before teardown")
	}
}

// Ported from 0.3 management_smoke.py (~l.662) + Opus 5.5 A1/A2:
// 1) Hot-reloading Sandbox drains active turns cleanly (outbound send succeeds during drain) instead of killing them.
// 2) Duplicate channel bot identity on same plugin within one agent emits channel.error.
// 3) Inbound attachment filename sanitization handles .., CON, :, CJK >255B, and outbound temp copies are cleaned up.
func TestSandboxHotReloadDrainDuplicateBotIdentityAndAttachmentSanitize03Parity(t *testing.T) {
	chSrv1 := newTestChannelHost(t)
	chSrv2 := newTestChannelHost(t)
	harnSrv := newWorkbenchHarnessHost(t)

	turnEntered := make(chan struct{})
	releaseTurn := make(chan struct{})
	var envMu sync.Mutex
	var tok, ep string
	var turnCount atomic.Int32

	harnSrv.nextAction = func(turn map[string]any) map[string]any {
		if turnCount.Add(1) == 1 {
			if env, ok := turn["env"].(map[string]any); ok {
				envMu.Lock()
				tok, _ = env["BCN_SESSION_TOKEN"].(string)
				ep, _ = env["BCN_IPC_ENDPOINT"].(string)
				envMu.Unlock()
			}
			close(turnEntered)
			<-releaseTurn
		}
		return map[string]any{"outcome": "completed"}
	}

	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:      "ag-drain",
			Name:    "Kana",
			Mode:    config.ModeSession,
			Sandbox: config.SandboxWorkspaceWrite,
			Channels: []config.PluginConfig{
				{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv1.srv.URL, "botId": "same-bot-42"}},
				{ID: "ch-2", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv2.srv.URL, "botId": "same-bot-42"}},
			},
			Harnesses: []config.PluginConfig{
				{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": harnSrv.srv.URL}},
			},
		}},
	}
	var homeDir string
	orch, _ := newTestOrchestrator(t, cfg, func(opts *orchestrator.Options) {
		homeDir = opts.HomeDir
	})

	// 1. Duplicate bot identity across ch-1 & ch-2 MUST fail the entire agent (0.3 parity F05 / B2)!
	waitUntil(t, 4*time.Second, func() bool { return hasAuditEvent(t, orch, "channel.error") && hasAuditEvent(t, orch, "agent.failed") }, "duplicate bot identity fails agent")
	if acts := orch.SnapshotActivity(t.Context(), false); len(acts) != 1 || acts[0].State != "failed" {
		t.Fatalf("expected failed agent state after duplicate bot identity, got %+v", acts)
	}

	// Recover the agent cleanly by removing the duplicate channel ch-2 before testing attachments & sandbox reload.
	cleanCfg := cfg
	cleanCfg.Agents = []config.AgentConfig{cfg.Agents[0]}
	cleanCfg.Agents[0].Channels = []config.PluginConfig{cfg.Agents[0].Channels[0]}
	if err := orch.ApplyConfig(t.Context(), cleanCfg); err != nil {
		t.Fatalf("ApplyConfig(recover single channel) failed: %v", err)
	}
	waitUntil(t, 4*time.Second, func() bool {
		acts := orch.SnapshotActivity(t.Context(), false)
		return len(acts) == 1 && acts[0].State == "running"
	}, "recovered single-channel agent running")

	// 2. Test attachment filename sanitization with malicious/huge CJK + Windows reserved name!
	attStore, err := host.NewDiskAttachmentStore(filepath.Join(homeDir, "attachments"))
	if err != nil {
		t.Fatal(err)
	}
	att1, err := attStore.PutStream(t.Context(), "../../CON:bad,name)]"+strings.Repeat("汉", 100)+".txt", "text/plain", strings.NewReader("safe-content"), host.DefaultMaxAttachmentBytes)
	if err != nil {
		t.Fatal(err)
	}
	att2, err := attStore.PutStream(t.Context(), "CON.log", "text/plain", strings.NewReader("reserved-name"), host.DefaultMaxAttachmentBytes)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := orch.ConversationStore().RecordInbound(t.Context(), "ag-drain", "ch-1", "same-bot-42", channel.InboundEvent{
		ConversationKey: "dm:drain1", Kind: conversation.KindDM, ProviderMsgID: "seed-att",
		SenderID: "u1", SenderHandle: "u1", SenderType: conversation.SenderHuman, Body: "seed",
	}, conversation.ReviewApproved); err != nil {
		t.Fatal(err)
	}
	chSrv1.push(map[string]any{
		"type": "message", "target": "dm:drain1", "conversationKey": "dm:drain1",
		"kind": "dm", "providerMsgId": "m-drain1", "senderId": "u1", "senderHandle": "u1", "senderType": "human",
		"body": "work while sandbox reloads", "mentionsAgent": true,
		"attachments": []map[string]any{
			{"attachmentId": att1.ID, "filename": att1.Filename, "mimeType": "text/plain"},
			{"attachmentId": att2.ID, "filename": "CON.log", "mimeType": "text/plain"},
		},
	})

	select {
	case <-turnEntered:
	case <-time.After(4 * time.Second):
		t.Fatal("timed out waiting for active turn to start")
	}

	// Verify both attachments materialized safely into workspace with clean basenames <= 120 bytes!
	readRes, err := orch.ConversationStore().ReadHistory(t.Context(), "ag-drain", "", "dm:@u1", "", 10, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	checkedAtts := 0
	for _, m := range readRes.Messages {
		for _, a := range m.Attachments {
			checkedAtts++
			if a.Status != "ready" {
				t.Fatalf("expected ready attachment, got %+v", a)
			}
			base := filepath.Base(a.LocalPath)
			if len(base) > 120 || strings.ContainsAny(base, `/:*?"<>|,)]`) || strings.EqualFold(base, "CON.log") {
				t.Fatalf("unsafe materialized attachment filename: %q", base)
			}
		}
	}
	if checkedAtts != 2 {
		t.Fatalf("expected 2 materialized attachments, checked %d", checkedAtts)
	}

	// 3. Hot-reload Sandbox while turn 1 is STILL blocked: ApplyConfig schedules async restart
	// settling (0.3 parity F08) so the live agent finishes turn 1 before restarting.
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseTurn) }) }
	t.Cleanup(release)

	nextCfg := cfg
	nextCfg.Agents = []config.AgentConfig{cfg.Agents[0]}
	nextCfg.Agents[0].Sandbox = config.SandboxDangerFullAccess
	nextCfg.Agents[0].Channels = []config.PluginConfig{cfg.Agents[0].Channels[0]}

	beforeReloadDisc := chSrv1.disconnectCount()
	if err := orch.ApplyConfig(t.Context(), nextCfg); err != nil {
		t.Fatalf("ApplyConfig(Sandbox) failed: %v", err)
	}

	time.Sleep(150 * time.Millisecond)
	if chSrv1.disconnectCount() != beforeReloadDisc {
		t.Fatalf("expected live agent channel to stay connected while active turn drains, got %d disconnects (before=%d)", chSrv1.disconnectCount(), beforeReloadDisc)
	}

	// Outbound bcc message send WITH workspace attachment must STILL succeed during Sandbox drain,
	// AND must clean up its temporary staged attachment copy from ~/.bcn/attachments!
	envMu.Lock()
	cTok, cEp := tok, ep
	envMu.Unlock()
	if _, err := orch.ConversationStore().CheckMessages(t.Context(), "ag-drain", ""); err != nil {
		t.Fatal(err)
	}
	outFile := filepath.Join(homeDir, "workspaces", "ag-drain", "reply.txt")
	if err := os.WriteFile(outFile, []byte("outbound reply during sandbox drain"), 0o600); err != nil {
		t.Fatal(err)
	}
	client := &bcc.Client{Endpoint: cEp, Token: cTok}
	var sendRes bcc.MessageSendResult
	if err := client.Call(t.Context(), bcc.MethodMessageSend, bcc.MessageSendParams{
		Target:          "dm:@u1",
		Body:            "finished cleanly before sandbox restart",
		AttachmentPaths: []string{outFile},
	}, &sendRes); err != nil {
		t.Fatalf("expected outbound send to succeed during Sandbox hot-reload drain, got: %v", err)
	}

	// Check ~/.bcn/attachments has 0 leftover .bin files (both inbound materialized & outbound staged cleaned up)!
	attEntries, _ := os.ReadDir(filepath.Join(homeDir, "attachments"))
	for _, e := range attEntries {
		if strings.HasSuffix(e.Name(), ".bin") {
			t.Fatalf("expected temporary attachment store cleaned up, found leftover %s", e.Name())
		}
	}

	release()
	waitUntil(t, 4*time.Second, func() bool {
		return chSrv1.disconnectCount() >= 1
	}, "old agent channel disconnected on deferred sandbox restart")
}

// Independent audit verification test from @gobugobot (R04 / I03):
// Broadcast to two bot conversations publishes two correlated channel.outbound.sent and tool.bcc.message.send.sent events.
func TestIndependentPR212BroadcastAuditsEveryTarget(t *testing.T) {
	c1, c2 := newTestChannelHost(t), newTestChannelHost(t)
	h := newWorkbenchHarnessHost(t)
	var mu sync.Mutex
	var token, endpoint string
	h.nextAction = func(turn map[string]any) map[string]any {
		env, _ := turn["env"].(map[string]any)
		mu.Lock()
		token, _ = env["BCN_SESSION_TOKEN"].(string)
		endpoint, _ = env["BCN_IPC_ENDPOINT"].(string)
		mu.Unlock()
		return map[string]any{"outcome": "completed"}
	}
	cfg := config.Config{Version: config.CurrentVersion, Agents: []config.AgentConfig{{
		ID: "audit", Name: "Audit", Mode: config.ModeDangerousIndividual, Sandbox: config.SandboxWorkspaceWrite,
		Channels: []config.PluginConfig{
			{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": c1.srv.URL, "botId": "bot-1"}},
			{ID: "ch-2", PluginID: "test-channel", Options: map[string]any{"baseUrl": c2.srv.URL, "botId": "bot-2"}},
		},
		Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": h.srv.URL}}},
	}}}
	orch, _ := newTestOrchestrator(t, cfg, nil)
	for i := 1; i <= 2; i++ {
		_, err := orch.ConversationStore().RecordInbound(t.Context(), "audit", fmt.Sprintf("ch-%d", i), fmt.Sprintf("bot-%d", i), channel.InboundEvent{
			ConversationKey: "dm:alice", Kind: conversation.KindDM, ProviderMsgID: "seed",
			SenderID: "alice", SenderHandle: "alice", SenderType: conversation.SenderHuman, Body: "seed",
		}, conversation.ReviewApproved)
		if err != nil {
			t.Fatal(err)
		}
	}
	c1.push(map[string]any{
		"type": "message", "target": "dm:alice", "conversationKey": "dm:alice",
		"kind": "dm", "providerMsgId": "wake", "senderId": "alice", "senderHandle": "alice", "senderType": "human",
		"body": "start", "mentionsAgent": true,
	})
	waitUntil(t, 4*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return token != "" && endpoint != "" }, "IPC session")
	mu.Lock()
	client := &bcc.Client{Endpoint: endpoint, Token: token}
	mu.Unlock()
	if _, err := orch.ConversationStore().CheckMessages(t.Context(), "audit", ""); err != nil {
		t.Fatal(err)
	}
	var res bcc.MessageSendResult
	if err := client.Call(t.Context(), bcc.MethodMessageSend, bcc.MessageSendParams{Target: "dm:@alice", Body: "broadcast evidence"}, &res); err != nil {
		t.Fatal(err)
	}
	if len(c1.sentList()) != 1 || len(c2.sentList()) != 1 {
		t.Fatalf("expected two actual deliveries; got %d and %d", len(c1.sentList()), len(c2.sentList()))
	}
	events, err := orch.EventBus().Since(t.Context(), 0, 500)
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for _, ev := range events {
		counts[ev.Type]++
	}
	for _, kind := range []string{"channel.outbound.sent", "tool.bcc.message.send.sent"} {
		if counts[kind] != 2 {
			t.Errorf("two targets reached, but %s count=%d; want 2 independently correlated results", kind, counts[kind])
		}
	}
}

// Codex P1 regression: when the first configured harness is disabled (enabled = false),
// the first ENABLED harness is treated as primary so inbound wakeups succeed normally.
func TestWakeupSucceedsWhenFirstConfiguredHarnessIsDisabled03Parity(t *testing.T) {
	chSrv := newTestChannelHost(t)
	harnDisabled := newWorkbenchHarnessHost(t)
	harnEnabled := newWorkbenchHarnessHost(t)
	disabled := false
	enabled := true

	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:      "ag-dis0",
			Name:    "Kana",
			Mode:    config.ModeSession,
			Sandbox: config.SandboxWorkspaceWrite,
			Channels: []config.PluginConfig{
				{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": chSrv.srv.URL}},
			},
			Harnesses: []config.PluginConfig{
				{ID: "h-0", PluginID: "test-workbench", Enabled: &disabled, Options: map[string]any{"baseUrl": harnDisabled.srv.URL}},
				{ID: "h-1", PluginID: "test-workbench", Enabled: &enabled, Options: map[string]any{"baseUrl": harnEnabled.srv.URL}},
			},
		}},
	}
	orch, _ := newTestOrchestrator(t, cfg, nil)
	if _, err := orch.ConversationStore().RecordInbound(t.Context(), "ag-dis0", "ch-1", "bot-1", channel.InboundEvent{
		ConversationKey: "dm:dis0", Kind: conversation.KindDM, ProviderMsgID: "seed",
		SenderID: "u1", SenderHandle: "u1", SenderType: conversation.SenderHuman, Body: "seed",
	}, conversation.ReviewApproved); err != nil {
		t.Fatal(err)
	}
	chSrv.push(map[string]any{
		"type": "message", "target": "dm:dis0", "conversationKey": "dm:dis0",
		"kind": "dm", "providerMsgId": "m-dis0", "senderId": "u1", "senderHandle": "u1", "senderType": "human",
		"body": "wake enabled secondary", "mentionsAgent": true,
	})
	waitUntil(t, 4*time.Second, func() bool { return len(harnEnabled.turnList()) == 1 }, "enabled harness h-1 executed wakeup")
	if len(harnDisabled.turnList()) != 0 {
		t.Fatalf("disabled harness h-0 must not run turns, got %d", len(harnDisabled.turnList()))
	}
}

// Independent audit verification test from @gobugobot (R04a / I03):
// When one broadcast target fails SQLite outbound persistence, the other target's
// delivered result and correlated channel.outbound.sent / tool.bcc.message.send.sent
// audit events MUST still be preserved and published.
func TestIndependentPR212BroadcastPersistenceFailureRetainsOtherTargetAudit(t *testing.T) {
	c1, c2 := newTestChannelHost(t), newTestChannelHost(t)
	h := newWorkbenchHarnessHost(t)
	var mu sync.Mutex
	var token, endpoint string
	h.nextAction = func(turn map[string]any) map[string]any {
		env, _ := turn["env"].(map[string]any)
		mu.Lock()
		token, _ = env["BCN_SESSION_TOKEN"].(string)
		endpoint, _ = env["BCN_IPC_ENDPOINT"].(string)
		mu.Unlock()
		return map[string]any{"outcome": "completed"}
	}
	cfg := config.Config{Version: config.CurrentVersion, Agents: []config.AgentConfig{{
		ID: "audit-pfail", Name: "Audit", Mode: config.ModeDangerousIndividual, Sandbox: config.SandboxWorkspaceWrite,
		Channels: []config.PluginConfig{
			{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": c1.srv.URL, "botId": "bot-1"}},
			{ID: "ch-2", PluginID: "test-channel", Options: map[string]any{"baseUrl": c2.srv.URL, "botId": "bot-2"}},
		},
		Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": h.srv.URL}}},
	}}}
	var auditDB *storage.DB
	orch, _ := newTestOrchestrator(t, cfg, func(opts *orchestrator.Options) {
		var err error
		auditDB, err = opts.DBSource.DB(t.Context())
		if err != nil {
			t.Fatal(err)
		}
	})
	for i := 1; i <= 2; i++ {
		_, err := orch.ConversationStore().RecordInbound(t.Context(), "audit-pfail", fmt.Sprintf("ch-%d", i), fmt.Sprintf("bot-%d", i), channel.InboundEvent{
			ConversationKey: "dm:alice", Kind: conversation.KindDM, ProviderMsgID: "seed",
			SenderID: "alice", SenderHandle: "alice", SenderType: conversation.SenderHuman, Body: "seed",
		}, conversation.ReviewApproved)
		if err != nil {
			t.Fatal(err)
		}
	}
	c1.push(map[string]any{
		"type": "message", "target": "dm:alice", "conversationKey": "dm:alice", "kind": "dm",
		"providerMsgId": "wake", "senderId": "alice", "senderHandle": "alice", "senderType": "human",
		"body": "start", "mentionsAgent": true,
	})
	waitUntil(t, 4*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return token != "" && endpoint != "" }, "IPC session")
	mu.Lock()
	client := &bcc.Client{Endpoint: endpoint, Token: token}
	mu.Unlock()
	if _, err := orch.ConversationStore().CheckMessages(t.Context(), "audit-pfail", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := auditDB.SQL.ExecContext(t.Context(), `CREATE TRIGGER reject_one_outbound BEFORE INSERT ON messages WHEN NEW.is_outbound=1 AND NEW.conversation_id IN (SELECT id FROM conversations WHERE channel_id='ch-1') BEGIN SELECT RAISE(ABORT,'audit one-target persistence unavailable'); END;`); err != nil {
		t.Fatal(err)
	}
	var res bcc.MessageSendResult
	if err := client.Call(t.Context(), bcc.MethodMessageSend, bcc.MessageSendParams{Target: "dm:@alice", Body: "broadcast evidence"}, &res); err == nil {
		t.Fatal("expected one-target persistence error")
	}
	if len(c1.sentList()) != 1 || len(c2.sentList()) != 1 {
		t.Fatalf("expected two actual deliveries; got %d and %d", len(c1.sentList()), len(c2.sentList()))
	}
	events, err := orch.EventBus().Since(t.Context(), 0, 500)
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for _, ev := range events {
		counts[ev.Type]++
	}
	for _, kind := range []string{"channel.outbound.sent", "tool.bcc.message.send.sent", "channel.outbound.failed", "tool.bcc.message.send.failed"} {
		if counts[kind] < 1 {
			t.Errorf("expected %s count >= 1 (retaining both successful and failed broadcast targets), got %d", kind, counts[kind])
		}
	}
}

// Independent audit verification test from @gobugobot (R04b / I03):
// Sending a saved draft via --send-draft MUST populate the actual delivered body
// in channel.outbound.sent audit events.
func TestIndependentPR212DraftAuditUsesDeliveredBody(t *testing.T) {
	c1, c2 := newTestChannelHost(t), newTestChannelHost(t)
	h := newWorkbenchHarnessHost(t)
	var mu sync.Mutex
	var token, endpoint string
	h.nextAction = func(turn map[string]any) map[string]any {
		env, _ := turn["env"].(map[string]any)
		mu.Lock()
		token, _ = env["BCN_SESSION_TOKEN"].(string)
		endpoint, _ = env["BCN_IPC_ENDPOINT"].(string)
		mu.Unlock()
		return map[string]any{"outcome": "completed"}
	}
	cfg := config.Config{Version: config.CurrentVersion, Agents: []config.AgentConfig{{
		ID: "audit-draft", Name: "Audit", Mode: config.ModeDangerousIndividual, Sandbox: config.SandboxWorkspaceWrite,
		Channels: []config.PluginConfig{
			{ID: "ch-1", PluginID: "test-channel", Options: map[string]any{"baseUrl": c1.srv.URL, "botId": "bot-1"}},
			{ID: "ch-2", PluginID: "test-channel", Options: map[string]any{"baseUrl": c2.srv.URL, "botId": "bot-2"}},
		},
		Harnesses: []config.PluginConfig{{ID: "h-1", PluginID: "test-workbench", Options: map[string]any{"baseUrl": h.srv.URL}}},
	}}}
	orch, _ := newTestOrchestrator(t, cfg, nil)
	for i := 1; i <= 2; i++ {
		_, err := orch.ConversationStore().RecordInbound(t.Context(), "audit-draft", fmt.Sprintf("ch-%d", i), fmt.Sprintf("bot-%d", i), channel.InboundEvent{
			ConversationKey: "dm:alice", Kind: conversation.KindDM, ProviderMsgID: "seed",
			SenderID: "alice", SenderHandle: "alice", SenderType: conversation.SenderHuman, Body: "seed",
		}, conversation.ReviewApproved)
		if err != nil {
			t.Fatal(err)
		}
	}
	c1.push(map[string]any{
		"type": "message", "target": "dm:alice", "conversationKey": "dm:alice", "kind": "dm",
		"providerMsgId": "wake", "senderId": "alice", "senderHandle": "alice", "senderType": "human",
		"body": "start", "mentionsAgent": true,
	})
	waitUntil(t, 4*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return token != "" && endpoint != "" }, "IPC session")
	mu.Lock()
	client := &bcc.Client{Endpoint: endpoint, Token: token}
	mu.Unlock()
	var hold bcc.MessageSendResult
	if err := client.Call(t.Context(), bcc.MethodMessageSend, bcc.MessageSendParams{Target: "dm:@alice", Body: "broadcast evidence"}, &hold); err != nil {
		t.Fatal(err)
	}
	if hold.Outcome.Status != "freshness_hold" {
		t.Fatalf("want saved draft, got %+v", hold.Outcome)
	}
	if _, err := orch.ConversationStore().CheckMessages(t.Context(), "audit-draft", ""); err != nil {
		t.Fatal(err)
	}
	var res bcc.MessageSendResult
	if err := client.Call(t.Context(), bcc.MethodMessageSend, bcc.MessageSendParams{Target: "dm:@alice", SendDraft: true}, &res); err != nil {
		t.Fatal(err)
	}
	events, err := orch.EventBus().Since(t.Context(), 0, 500)
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for _, ev := range events {
		counts[ev.Type]++
		if ev.Type == "channel.outbound.sent" && ev.Payload["body"] != "broadcast evidence" {
			t.Errorf("saved draft delivered, but audit body = %#v; want broadcast evidence", ev.Payload["body"])
		}
	}
	for _, kind := range []string{"channel.outbound.sent", "tool.bcc.message.send.sent"} {
		if counts[kind] != 2 {
			t.Errorf("two targets reached, but %s count=%d; want 2", kind, counts[kind])
		}
	}
}
