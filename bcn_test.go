package bcn

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"time"
	"uuid"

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
	node, err := New(WithHome(testHome(t)))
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
		res, err := node.sn.Call(callCtx, ".bcn", "ping")
		callCancel()
		if err == nil {
			if len(res) != 1 || res[0] != "pong" {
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
	node, err := New(WithHome(testHome(t)))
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
	luaHarness := &LuaPlugin{
		Manifest: Manifest{Name: "codex", Version: "1.0.0", Kind: KindHarness, Main: "main.lua"},
		Files:    fstest.MapFS{"main.lua": {Data: []byte(luaHarnessSrc)}},
	}

	socket, node, _ := startNode(t, &memory{},
		WithLogger(slog.New(auditLog)),
		WithPlugin(ch.plugin("telegram")),
		WithPlugin(luaHarness),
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
	luaHarness := &LuaPlugin{
		Manifest: Manifest{Name: "codex", Version: "1.0.0", Kind: KindHarness, Main: "main.lua"},
		Files:    fstest.MapFS{"main.lua": {Data: []byte(luaHarnessSrc)}},
	}

	socket, node, _ := startNode(t, &memory{},
		WithLogger(slog.New(auditLog)),
		WithPlugin(ch.plugin("telegram")),
		WithPlugin(luaHarness),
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
	node, err := New(WithHome(testHome(t)))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = node.Run(ctx) }()

	waitFor(t, func() bool {
		c, done := context.WithTimeout(t.Context(), time.Second)
		defer done()
		res, err := node.sn.Call(c, ".bcn", "ping")
		return err == nil && len(res) == 1 && res[0] == "pong"
	})

	// Stop .bcn ahead of Node.Close so graceful quit fails inside Close.
	qCtx, qCancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer qCancel()
	if _, err := node.sn.Call(qCtx, ".bcn", "quit"); err != nil {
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
	cfgTOML := fmt.Sprintf(`version = "6"

[[agents]]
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
	node, err := New(
		WithConfigSource(&memory{data: []byte(cfgTOML)}),
		WithDatabase(&flakyResolver{db: storeDB}, dialect),
		WithPlugin(ch.plugin("telegram")),
		WithPlugin(h.plugin("codex")),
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
		"attachments":         []any{}, "metadata": map[string]any{"review": "approved"},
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
