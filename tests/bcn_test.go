package tests

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"time"
	"uuid"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/internal/dbtest"
	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
)

func testHome(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "bcn-test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func TestNodeAnswersAfterStart(t *testing.T) {
	node, err := bcn.New(
		bcn.WithHome(testHome(t)),
		bcn.WithRemote("health", func(context.Context, bcn.Request) (any, error) {
			return "pong", nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = node.Run(ctx) }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		callCtx, callCancel := context.WithTimeout(t.Context(), time.Second)
		res, err := node.Call(callCtx, bcn.Request{Service: "health", Method: "ping"})
		callCancel()
		if err == nil {
			if res != "pong" {
				t.Fatalf("ping = %v", res)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("node did not answer: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestNodeCloseWithoutRun(t *testing.T) {
	node, err := bcn.New(bcn.WithHome(testHome(t)))
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Close(); err != nil {
		t.Fatalf("first Close failed: %v", err)
	}
	if err := node.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}
}

func TestNodeCloseRunsGracefulQuitAndFlushesAudit(t *testing.T) {
	auditLog := &auditEventCollector{}
	ch := newBCCTestChannel("bot-1")
	const luaHarnessSrc = `
local bcn = require "bcn"
local agent_addr
local open_session

local quit = bcn.quit
bcn.quit = function()
	bcn.sleep(40)
	bcn.audit.publish("harness.plugin.quit", { agent_id = bcn.instance.agent }, { clean = true })
	quit()
end

bcn.start({
	start = function()
		agent_addr = bcn.caller()
		return { quota = false }
	end,
	start_session = function(request)
		open_session = request.id
		bcn.audit.publish("harness.source.opened", { agent_id = bcn.instance.agent, session_id = request.id }, {})
		return { status = "confirmed", value = { id = request.id } }
	end,
	start_turn = function(session, turn, stream_id)
		local target = agent_addr
		bcn.fork(function()
			bcn.send(target, "turn_event", stream_id, {
				session_id = session.id,
				turn_id = turn.id,
				payload = { type = "started", event_name = "test.turn.started" },
			})
			bcn.send(target, "turn_event", stream_id, {
				session_id = session.id,
				turn_id = turn.id,
				payload = { type = "completed", event_name = "test.turn.completed" },
			})
			bcn.send(target, "turn_event", stream_id, nil)
		end)
		return { ok = true }
	end,
	close_turn = function() end,
	stop_session = function(session)
		bcn.sleep(40)
		if open_session == session.id then
			open_session = nil
			bcn.audit.publish("harness.source.closed", { agent_id = bcn.instance.agent, session_id = session.id }, {})
		end
		return { status = "confirmed", value = session }
	end,
})
`
	luaHarness := &bcn.LuaPlugin{
		Manifest: bcn.Manifest{Name: "codex", Version: "1.0.0", Kind: bcn.KindHarness, Main: "main.lua"},
		Files:    fstest.MapFS{"main.lua": {Data: []byte(luaHarnessSrc)}},
	}

	socket, node, _ := startNode(t, &memory{data: []byte(auditTapConfig)},
		auditLog.plugin(),
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(luaHarness),
	)
	if _, err := remote(socket, "agent-configuration", "add", map[string]any{
		"name": "GracefulBot", "mode": "session",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ch.ready)

	now := time.Now().UnixMilli()
	ch.bring(t, map[string]any{
		"id": uuid.NewV7().String(), "provider_message_id": "g1", "channel_session_id": "dm-g", "thread_id": "dm-g",
		"target": map[string]any{"kind": "dm", "thread_id": "dm:g"},
		"sender": map[string]any{"id": "u1", "name": "alice", "kind": "human"},
		"body":   "hello", "occurred_at_ms": now, "received_at_ms": now,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	waitFor(t, func() bool { return len(auditLog.byName("harness.completed")) == 1 })

	if err := node.Close(); err != nil {
		t.Fatalf("node.Close failed: %v", err)
	}
	// Idempotent second close must also succeed cleanly.
	if err := node.Close(); err != nil {
		t.Fatalf("second node.Close failed: %v", err)
	}

	// All teardown audit events must already be flushed to the logger by the time Close returns.
	if got := len(auditLog.byName("harness.source.opened")); got != 1 {
		t.Fatalf("harness.source.opened = %d, want 1", got)
	}
	if got := len(auditLog.byName("harness.source.closed")); got != 1 {
		t.Fatalf("harness.source.closed = %d, want 1", got)
	}
	if got := len(auditLog.byName("harness.session.stopped")); got != 1 {
		t.Fatalf("harness.session.stopped = %d, want 1", got)
	}
	if got := len(auditLog.byName("harness.plugin.quit")); got != 1 {
		t.Fatalf("harness.plugin.quit = %d, want 1", got)
	}
}

func TestNodeCloseStopsActiveTurnGracefully(t *testing.T) {
	auditLog := &auditEventCollector{}
	ch := newBCCTestChannel("bot-1")
	const luaHarnessSrc = `
local bcn = require "bcn"
local agent_addr
local open_session

local quit = bcn.quit
bcn.quit = function()
	bcn.audit.publish("harness.plugin.quit", { agent_id = bcn.instance.agent }, { clean = true })
	quit()
end

bcn.start({
	start = function()
		agent_addr = bcn.caller()
		return { quota = false }
	end,
	start_session = function(request)
		open_session = request.id
		bcn.audit.publish("harness.source.opened", { agent_id = bcn.instance.agent, session_id = request.id }, {})
		return { status = "confirmed", value = { id = request.id } }
	end,
	start_turn = function(session, turn, stream_id)
		local target = agent_addr
		bcn.fork(function()
			bcn.send(target, "turn_event", stream_id, {
				session_id = session.id,
				turn_id = turn.id,
				payload = { type = "started", event_name = "test.turn.started" },
			})
			-- Leave turn running until Node.Close cancels it.
		end)
		return { ok = true }
	end,
	close_turn = function(session_id)
		bcn.sleep(30)
		bcn.audit.publish("harness.turn.interrupted", { agent_id = bcn.instance.agent, session_id = session_id }, {})
	end,
	stop_session = function(session)
		bcn.sleep(30)
		if open_session == session.id then
			open_session = nil
			bcn.audit.publish("harness.source.closed", { agent_id = bcn.instance.agent, session_id = session.id }, {})
		end
		return { status = "confirmed", value = session }
	end,
})
`
	luaHarness := &bcn.LuaPlugin{
		Manifest: bcn.Manifest{Name: "codex", Version: "1.0.0", Kind: bcn.KindHarness, Main: "main.lua"},
		Files:    fstest.MapFS{"main.lua": {Data: []byte(luaHarnessSrc)}},
	}

	socket, node, _ := startNode(t, &memory{data: []byte(auditTapConfig)},
		auditLog.plugin(),
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(luaHarness),
	)
	if _, err := remote(socket, "agent-configuration", "add", map[string]any{
		"name": "ActiveBot", "mode": "session",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ch.ready)

	now := time.Now().UnixMilli()
	ch.bring(t, map[string]any{
		"id": uuid.NewV7().String(), "provider_message_id": "a1", "channel_session_id": "dm-a", "thread_id": "dm-a",
		"target": map[string]any{"kind": "dm", "thread_id": "dm:a"},
		"sender": map[string]any{"id": "u1", "name": "alice", "kind": "human"},
		"body":   "stay active", "occurred_at_ms": now, "received_at_ms": now,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	waitFor(t, func() bool { return len(auditLog.byName("harness.started")) == 1 })

	if err := node.Close(); err != nil {
		t.Fatalf("node.Close failed: %v", err)
	}

	for _, event := range []string{
		"harness.source.opened",
		"harness.turn.interrupted",
		"harness.stream.closed",
		"harness.cancelled",
		"harness.source.closed",
		"harness.session.stopped",
		"harness.plugin.quit",
	} {
		if got := len(auditLog.byName(event)); got != 1 {
			t.Fatalf("%s = %d, want 1", event, got)
		}
	}
}

func TestNodeClosePropagatesQuitFailure(t *testing.T) {
	driver := newTestDriver()
	quitter := newTestDriver()
	quitterPlugin := &bcn.GoPlugin{
		Name: "quitter", Kind: bcn.KindStarlink, Revision: "1",
		New: func(_ context.Context, _ bcn.Instance, peer bcn.Peer) (bcn.Handler, error) {
			quitter.mu.Lock()
			quitter.peer = peer
			quitter.mu.Unlock()
			return handlerFunc(func(context.Context, string, []any) ([]any, error) { return nil, nil }), nil
		},
	}
	node, err := bcn.New(
		bcn.WithHome(testHome(t)),
		bcn.WithConfigSource(&memory{data: []byte(testDriverConfig)}),
		bcn.WithPlugin(driver.plugin(), quitterPlugin),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	t.Cleanup(func() { _ = node.Close() })
	go func() { _ = node.Run(ctx) }()

	waitForTimeout(t, 15*time.Second, func() bool {
		peer := driver.peerRef()
		if peer == nil {
			return false
		}
		c, done := context.WithTimeout(t.Context(), time.Second)
		defer done()
		res, err := peer.Call(c, ".bcn", "ping")
		return err == nil && len(res) == 1 && res[0] == "pong"
	})

	// Launch a detached GoPlugin not owned by .supervisor so it stays alive while
	// .bcn quits .supervisor and finishes exiting ahead of Node.Close.
	if res, err := peerCall(t, driver.peerRef(), ".plugins", "start", "aux/quitter", "quitter", "", ""); err != nil || len(res) < 1 || res[0] != "ok" {
		t.Fatalf("start quitter = %v %v", res, err)
	}
	waitFor(t, func() bool { return quitter.peerRef() != nil })

	// Stop .bcn ahead of Node.Close so graceful quit fails inside Close.
	qCtx, qCancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer qCancel()
	if _, err := quitter.peerRef().Call(qCtx, ".bcn", "quit"); err != nil {
		t.Fatalf("pre-quit .bcn: %v", err)
	}
	err = node.Close()
	if err == nil || !strings.Contains(err.Error(), "graceful quit failed") {
		t.Fatalf("node.Close err = %v, want graceful quit failure", err)
	}
}

func TestDefaultHomeUsesUserHomeDirAndInjectsBCC(t *testing.T) {
	fakeUserHome := testHome(t)
	t.Setenv("HOME", fakeUserHome)
	t.Setenv("USERPROFILE", fakeUserHome)
	wantHome := filepath.Join(fakeUserHome, ".bcn")
	wantEndpoint := ipc.Endpoint(wantHome)

	storeDB, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	agentID := uuid.NewV7().String()
	wantWS := filepath.Join(wantHome, "workspaces", agentID)
	cfgTOML := fmt.Sprintf(`[[agents]]
id = %q
name = "DefaultHomeBot"
mode = "session"

[[agents.channel]]
kind = "telegram"

[[agents.harness]]
kind = "codex"
`, agentID)

	ch := newBCCTestChannel("bot-defhome")
	h := newTestHarness()
	// Omit WithHome so New must resolve ~/.bcn via os.UserHomeDir and wire IPC + BCC + workspaces.
	node, err := bcn.New(
		bcn.WithConfigSource(&memory{data: []byte(cfgTOML)}),
		bcn.WithDatabase(&flakyResolver{db: storeDB}, dialect),
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(h.plugin("codex")),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() { cancel(); _ = node.Close() })
	go func() { _ = node.Run(ctx) }()

	// IPC endpoint must be live at ~/.bcn/bcn.sock (or Windows named pipe) and resolve agent workspace under ~/.bcn/workspaces.
	var listRes any
	waitFor(t, func() bool {
		var callErr error
		listRes, callErr = remote(wantEndpoint, "agent-configuration", "list")
		return callErr == nil
	})
	rawList, err := json.Marshal(listRes)
	if err != nil {
		t.Fatalf("marshal list: %v", err)
	}
	var agents []struct {
		ID        string `json:"id"`
		Workspace string `json:"workspace"`
	}
	if err := json.Unmarshal(rawList, &agents); err != nil {
		t.Fatalf("unmarshal agent list %q: %v", rawList, err)
	}
	if len(agents) != 1 || agents[0].ID != agentID || agents[0].Workspace != wantWS {
		t.Fatalf("agents = %+v, want workspace %q", agents, wantWS)
	}

	// Bring in one approved message and verify harness session receives BCN_ENDPOINT and working bcc shim.
	waitFor(t, ch.ready)
	now := time.Now().UnixMilli()
	ch.bring(t, map[string]any{
		"id": uuid.NewV7().String(), "provider_message_id": "dh-1", "channel_session_id": "dm-dh", "thread_id": "dm-dh",
		"target":              map[string]any{"kind": "dm", "thread_id": "dm:dh"},
		"target_presentation": map[string]any{"handle": "alice"},
		"sender":              map[string]any{"id": "u1", "name": "alice", "kind": "human"},
		"body":                "hello default home", "occurred_at_ms": now, "received_at_ms": now,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	waitForTimeout(t, 15*time.Second, func() bool { return h.turnsFinished() >= 1 })

	h.mu.Lock()
	if len(h.sessions) == 0 {
		h.mu.Unlock()
		t.Fatal("expected harness session to start")
	}
	sessEnv := h.sessions[0].Environment
	h.mu.Unlock()

	if sessEnv["BCN_ENDPOINT"] != wantEndpoint {
		t.Fatalf("BCN_ENDPOINT = %q, want %q", sessEnv["BCN_ENDPOINT"], wantEndpoint)
	}
	out, errOut, code := runShim(t, wantWS, sessEnv, "", "message", "check")
	if code != 0 || errOut != "" || !strings.Contains(out, "hello default home") {
		t.Fatalf("bcc message check via default home failed: code=%d out=%q err=%q", code, out, errOut)
	}
}

func TestWithTablePrefixValidation(t *testing.T) {
	if _, err := bcn.New(bcn.WithHome(testHome(t)), bcn.WithTablePrefix("bad-prefix")); err == nil {
		t.Fatal("expected invalid table prefix to fail New")
	}
	if _, err := bcn.New(bcn.WithHome(testHome(t)), bcn.WithTablePrefix("123_")); err == nil {
		t.Fatal("expected digit-leading table prefix to fail New")
	}
}

func TestNodeCallCustomAgentIDAndTablePrefixEndToEnd(t *testing.T) {
	const prefix = "app_"
	storeDB, dialect := dbtest.Open(t, dbtest.Schemas{
		SQLite:   v03SQLite,
		Postgres: v03Postgres,
		MySQL:    v03MySQL,
		Prefix:   prefix,
	})
	if _, err := storeDB.Exec(`SELECT 1 FROM messages LIMIT 1`); err == nil {
		t.Fatal("expected unprefixed messages table to be absent")
	}

	home := testHome(t)
	ch := newBCCTestChannel("bot-pref")
	h := newTestHarness()
	node, err := bcn.New(
		bcn.WithHome(home),
		bcn.WithConfigSource(&memory{}),
		bcn.WithDatabase(&flakyResolver{db: storeDB}, dialect),
		bcn.WithTablePrefix(prefix),
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(h.plugin("codex")),
		bcn.WithRemote("echo", func(_ context.Context, r bcn.Request) (any, error) {
			if r.Method == "fail" {
				return nil, &bcn.RemoteError{Type: "CustomError", Message: "boom"}
			}
			return map[string]any{"method": r.Method, "args": r.Args}, nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	// Node.Call before Run fails cleanly without panicking.
	if _, err := node.Call(t.Context(), bcn.Request{Service: "echo", Method: "ping"}); err == nil {
		t.Fatal("Node.Call before Run succeeded, want error")
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = node.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		_ = node.Close()
	})

	// Wait until supervisor is up using Node.Call (in-process, not bcn.sock).
	waitFor(t, func() bool {
		_, err := node.Call(t.Context(), bcn.Request{Service: "agent-configuration", Method: "list"})
		return err == nil
	})

	// 1. WithRemote handler and RemoteError work through Node.Call in-process.
	echoVal, err := node.Call(t.Context(), bcn.Request{Service: "echo", Method: "hi", Args: []any{"world"}})
	if err != nil {
		t.Fatalf("Node.Call echo: %v", err)
	}
	if m, ok := echoVal.(map[string]any); !ok || m["method"] != "hi" {
		t.Fatalf("Node.Call echo = %#v", echoVal)
	}
	if _, err := node.Call(t.Context(), bcn.Request{Service: "echo", Method: "fail"}); err == nil {
		t.Fatal("Node.Call echo fail succeeded")
	} else {
		var re *bcn.RemoteError
		if !errors.As(err, &re) || re.Type != "CustomError" || re.Message != "boom" {
			t.Fatalf("Node.Call RemoteError = %T %v", err, err)
		}
	}

	// 2. Omitting ID still auto-generates a UUIDv7, while custom AgentID is preserved
	//    and duplicate/invalid IDs fail. Test auto-ID first and remove it before adding
	//    customID so the test channel's single active peer belongs to customID.
	autoAdded, err := node.Call(t.Context(), bcn.Request{
		Service: "agent-configuration",
		Method:  "add",
		Args: []any{map[string]any{
			"name":    "AutoIDAgent",
			"mode":    "session",
			"channel": []any{map[string]any{"kind": "telegram"}},
			"harness": []any{map[string]any{"kind": "codex"}},
		}},
	})
	if err != nil {
		t.Fatalf("Node.Call add auto id: %v", err)
	}
	autoID, _ := autoAdded.(map[string]any)["id"].(string)
	if _, err := uuid.Parse(autoID); err != nil {
		t.Fatalf("auto-generated id %q is not a UUID: %v", autoID, err)
	}
	if _, err := node.Call(t.Context(), bcn.Request{
		Service: "agent-configuration",
		Method:  "remove",
		Args:    []any{autoID},
	}); err != nil {
		t.Fatalf("Node.Call remove auto agent: %v", err)
	}

	const customID = "conv-42"
	added, err := node.Call(t.Context(), bcn.Request{
		Service: "agent-configuration",
		Method:  "add",
		Args: []any{map[string]any{
			"id":      customID,
			"name":    "CustomAgent",
			"mode":    "session",
			"channel": []any{map[string]any{"kind": "telegram"}},
			"harness": []any{map[string]any{"kind": "codex"}},
		}},
	})
	if err != nil {
		t.Fatalf("Node.Call add custom id: %v", err)
	}
	addedMap, ok := added.(map[string]any)
	if !ok || addedMap["id"] != customID {
		t.Fatalf("added agent = %#v, want id %q", added, customID)
	}
	if _, err := node.Call(t.Context(), bcn.Request{
		Service: "agent-configuration",
		Method:  "add",
		Args: []any{map[string]any{
			"id":      customID,
			"name":    "DuplicateIDAgent",
			"mode":    "session",
			"channel": []any{map[string]any{"kind": "telegram"}},
			"harness": []any{map[string]any{"kind": "codex"}},
		}},
	}); err == nil {
		t.Fatal("duplicate custom id was accepted")
	}
	if _, err := node.Call(t.Context(), bcn.Request{
		Service: "agent-configuration",
		Method:  "add",
		Args: []any{map[string]any{
			"id":      "../invalid",
			"name":    "InvalidIDAgent",
			"mode":    "session",
			"channel": []any{map[string]any{"kind": "telegram"}},
			"harness": []any{map[string]any{"kind": "codex"}},
		}},
	}); err == nil {
		t.Fatal("invalid custom id was accepted")
	}

	// 3. End-to-end prefixed Core storage (messages, search, send, reminders, conversations)
	//    for the custom-ID agent.
	waitFor(t, func() bool {
		ch.mu.Lock()
		defer ch.mu.Unlock()
		return ch.peer != nil && ch.instance.Agent == customID
	})
	msgID := uuid.NewV7().String()
	literalBody := "deploy messages reminders settings consumer_cursors"
	now := time.Now().UnixMilli()
	ch.bring(t, map[string]any{
		"id": msgID, "provider_message_id": "pm-pref-1",
		"channel_session_id": "cs-pref", "thread_id": "cs-pref",
		"target":              map[string]any{"kind": "dm", "thread_id": "dm:pref"},
		"target_presentation": map[string]any{"handle": "alice"},
		"sender":              map[string]any{"id": "u-alice", "name": "alice", "kind": "human"},
		"body":                literalBody, "occurred_at_ms": now, "received_at_ms": now,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	waitForTimeout(t, 15*time.Second, func() bool { return h.turnsFinished() >= 1 })

	h.mu.Lock()
	sessEnv := h.sessions[0].Environment
	h.mu.Unlock()
	workspace := filepath.Join(home, "workspaces", customID)

	out, errOut, code := runShim(t, workspace, sessEnv, "", "message", "check")
	if code != 0 || errOut != "" || !strings.Contains(out, literalBody) {
		t.Fatalf("prefixed message check: code=%d out=%q err=%q", code, out, errOut)
	}
	out, errOut, code = runShim(t, workspace, sessEnv, "", "message", "read", "--target", "dm:@alice")
	if code != 0 || errOut != "" || !strings.Contains(out, literalBody) {
		t.Fatalf("prefixed message read: code=%d out=%q err=%q", code, out, errOut)
	}
	out, errOut, code = runShim(t, workspace, sessEnv, "", "message", "search", "--query", "deploy")
	if code != 0 || errOut != "" || !strings.Contains(out, msgID) {
		t.Fatalf("prefixed message search: code=%d out=%q err=%q", code, out, errOut)
	}
	out, errOut, code = runShim(t, workspace, sessEnv, "acknowledged\n", "message", "send", "--target", "dm:@alice")
	if code != 0 || errOut != "" || !strings.HasPrefix(out, "Message sent to dm:@alice.") {
		t.Fatalf("prefixed message send: code=%d out=%q err=%q", code, out, errOut)
	}
	out, errOut, code = runShim(t, workspace, sessEnv, "", "reminder", "schedule",
		"--message-id", msgID, "--delay-seconds", "1", "--title", "prefixed ping")
	if code != 0 || errOut != "" {
		t.Fatalf("prefixed reminder schedule: code=%d out=%q err=%q", code, out, errOut)
	}
	waitForTimeout(t, 8*time.Second, func() bool {
		var count int
		_ = storeDB.QueryRow(dialect.Rebind(`SELECT COUNT(*) FROM app_messages WHERE agent_id = ? AND body LIKE '%prefixed ping%'`), customID).Scan(&count)
		return count >= 1
	})
	rawConv, err := peerCall(t, ch.peerRef(), ".db", "conversation.page", map[string]any{}, customID, "approved", int64(0), int64(10))
	if err != nil || len(rawConv) < 2 || rawConv[0] != "ok" {
		t.Fatalf("prefixed conversation.page = %v, %v", rawConv, err)
	}
	var page map[string]any
	if err := json.Unmarshal([]byte(rawConv[1].(string)), &page); err != nil {
		t.Fatal(err)
	}
	if total, ok := page["total"].(float64); !ok || total != 1 {
		t.Fatalf("prefixed conversation page total = %v", page["total"])
	}

	// 4. Node.Call after Close fails cleanly.
	cancel()
	if err := node.Close(); err != nil {
		t.Fatalf("node.Close: %v", err)
	}
	if _, err := node.Call(t.Context(), bcn.Request{Service: "echo", Method: "after-close"}); err == nil {
		t.Fatal("Node.Call after Close succeeded, want error")
	}
}
