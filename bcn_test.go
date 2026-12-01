package bcn

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"time"
	"uuid"
)

func TestNodeAnswersAfterStart(t *testing.T) {
	node, err := New()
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
	node, err := New()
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
	node, err := New()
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

func TestConfigSourceWithoutHomePreservesWorkspacesDefault(t *testing.T) {
	t.Chdir(t.TempDir())
	agentID := uuid.NewV7().String()
	cfgTOML := fmt.Sprintf(`version = "6"

[[agents]]
id = %q
name = "NoHomeBot"
mode = "session"

[[agents.channel]]
kind = "telegram"

[[agents.harness]]
kind = "codex"
`, agentID)

	ch := newBCCTestChannel("bot-nohome")
	h := newTestHarness()
	node, err := New(
		WithConfigSource(&memory{data: []byte(cfgTOML)}),
		WithPlugin(ch.plugin("telegram")),
		WithPlugin(h.plugin("codex")),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() { cancel(); _ = node.Close() })
	go func() { _ = node.Run(ctx) }()

	var raw string
	waitFor(t, func() bool {
		c, done := context.WithTimeout(t.Context(), time.Second)
		defer done()
		res, err := node.sn.Call(c, ".supervisor", "remote", "agent-configuration", "list", []any{}, int64(0), nil)
		if err != nil || len(res) < 2 || res[0] != "ok_json" {
			return false
		}
		raw, _ = res[1].(string)
		return strings.Contains(raw, agentID)
	})

	var agents []struct {
		ID        string `json:"id"`
		Workspace string `json:"workspace"`
	}
	if err := json.Unmarshal([]byte(raw), &agents); err != nil {
		t.Fatalf("unmarshal agent list %q: %v", raw, err)
	}
	wantWS := filepath.Join("workspaces", agentID)
	if len(agents) != 1 || agents[0].ID != agentID || agents[0].Workspace != wantWS {
		t.Fatalf("agents = %+v, want workspace %q", agents, wantWS)
	}
}
