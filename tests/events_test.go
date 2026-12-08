package tests

import (
	"context"
	"sync"
	"testing"
	"testing/fstest"
	"time"
	"uuid"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
)

// eventTap is a starlink that follows harness.content.delta through bcn.events.
type eventTap struct {
	mu     sync.Mutex
	peer   bcn.Peer
	events []map[string]any
}

func (e *eventTap) plugin() bcn.Option {
	return bcn.WithPlugin(&bcn.GoPlugin{
		Name: "event-tap", Kind: bcn.KindStarlink, Revision: "1",
		New: func(_ context.Context, _ bcn.Instance, peer bcn.Peer) (bcn.Handler, error) {
			e.mu.Lock()
			e.peer = peer
			e.mu.Unlock()
			return e, nil
		},
	})
}

func (e *eventTap) Call(ctx context.Context, command string, args []any) ([]any, error) {
	switch command {
	case "start":
		e.mu.Lock()
		peer := e.peer
		e.mu.Unlock()
		for _, pattern := range []string{"harness.content.delta", "test."} {
			if _, err := peer.Call(ctx, ".events", "subscribe", pattern); err != nil {
				return nil, err
			}
		}
	case "event":
		if record, ok := lualib.UnpackToGo(args[0]).(map[string]any); ok {
			e.mu.Lock()
			e.events = append(e.events, record)
			e.mu.Unlock()
		}
	}
	return nil, nil
}

func (e *eventTap) Close() error { return nil }

func (e *eventTap) received(name string) []map[string]any {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []map[string]any
	for _, ev := range e.events {
		if ev["event_name"] == name {
			out = append(out, ev)
		}
	}
	return out
}

const streamingHarness = `
local bcn = require "bcn"
local agent_addr

bcn.start({
	start = function()
		agent_addr = bcn.caller()
		return { quota = false }
	end,
	start_session = function(request)
		return { status = "confirmed", value = { id = request.id } }
	end,
	start_turn = function(session, turn, stream_id)
		local target = agent_addr
		bcn.fork(function()
			for _, delta in ipairs { { "thinking", "a" }, { "thinking", "b" }, { "reply", "hi" } } do
				bcn.send(target, "turn_event", stream_id, {
					session_id = session.id, turn_id = turn.id, raw = { wire = "blob" },
					payload = { type = "content.delta", kind = delta[1], text = delta[2] },
				})
			end
			bcn.send(target, "turn_event", stream_id, {
				session_id = session.id, turn_id = turn.id, payload = { type = "completed" },
			})
			bcn.send(target, "turn_event", stream_id, nil)
		end)
		return { ok = true }
	end,
	close_turn = function() end,
	stop_session = function(session)
		return { status = "confirmed", value = session }
	end,
})
`

func TestStreamedHarnessEventsGoToEvents(t *testing.T) {
	audit := &auditEventCollector{}
	events := &eventTap{}
	ch := newBCCTestChannel("bot-1")
	socket, _, _ := startNode(t, &memory{data: []byte(auditTapConfig + "[[starlink]]\nkind = \"event-tap\"\n")},
		audit.plugin(),
		events.plugin(),
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(&bcn.LuaPlugin{
			Manifest: bcn.Manifest{Name: "codex", Version: "1.0.0", Kind: bcn.KindHarness, Main: "main.lua"},
			Files:    fstest.MapFS{"main.lua": {Data: []byte(streamingHarness)}},
		}),
	)
	if _, err := remote(socket, "agent-configuration", "add", map[string]any{
		"name": "StreamBot", "mode": "session",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ch.ready)
	now := time.Now().UnixMilli()
	ch.bring(t, map[string]any{
		"id": uuid.NewV7().String(), "provider_message_id": "s1", "channel_session_id": "dm-s", "thread_id": "dm-s",
		"target": map[string]any{"kind": "dm", "thread_id": "dm:s"},
		"sender": map[string]any{"id": "u1", "name": "alice", "kind": "human"},
		"body":   "hello", "occurred_at_ms": now, "received_at_ms": now,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	waitFor(t, func() bool { return len(audit.byName("harness.completed")) == 1 })
	waitFor(t, func() bool { return len(events.received("harness.content.delta")) == 3 })

	got := events.received("harness.content.delta")[2]
	payload, _ := got["payload"].(map[string]any)
	inner, _ := payload["payload"].(map[string]any)
	ctx, _ := got["context"].(map[string]any)
	if got["event_name"] != "harness.content.delta" || inner["text"] != "hi" || payload["raw"] != nil || ctx["turn_id"] == nil {
		t.Fatalf("event = %v", got)
	}
	// audit keeps only the phase changes, without their text
	markers := audit.byName("harness.content.delta")
	if len(markers) != 2 {
		t.Fatalf("harness.content.delta audited %d times, want one per phase", len(markers))
	}
	for i, kind := range []string{"thinking", "reply"} {
		p, _ := markers[i]["payload"].(map[string]any)
		inner, _ := p["payload"].(map[string]any)
		if inner["kind"] != kind || inner["text"] != "" {
			t.Fatalf("phase marker %d = %v", i, inner)
		}
	}
}

// forgingChannel publishes an event claiming another agent.
const forgingChannel = `
local bcn = require "bcn"

bcn.start({
	connect = function()
		bcn.events.publish("test.forged", { agent_id = "someone-else" }, { n = 1 })
		return { id = "bot-1", name = "Forger" }
	end,
	prepare_send = function() return "x", {} end,
	send_part = function() return { status = "confirmed" } end,
	release = function() end,
})
`

func TestChannelEventsCarryTheirOwnAgent(t *testing.T) {
	events := &eventTap{}
	socket, _, _ := startNode(t, &memory{data: []byte("[[starlink]]\nkind = \"event-tap\"\n")},
		events.plugin(),
		bcn.WithPlugin(&bcn.LuaPlugin{Manifest: bcn.Manifest{Name: "forger", Version: "1.0.0", Kind: bcn.KindChannel, Main: "main.lua"},
			Files: fstest.MapFS{"main.lua": {Data: []byte(forgingChannel)}}, Revision: "1"}),
		bcn.WithPlugin(newTestHarness().plugin("claudecode")),
	)
	values := map[string]any{}
	for k, v := range agentValues {
		values[k] = v
	}
	values["channel"] = []any{map[string]any{"kind": "forger"}}
	if _, err := remote(socket, "agent-configuration", "add", values); err != nil {
		t.Fatal(err)
	}
	id := agentIDFor(t, socket)
	waitFor(t, func() bool { return len(events.received("test.forged")) == 1 })
	ctx, _ := events.received("test.forged")[0]["context"].(map[string]any)
	if ctx["agent_id"] != id || ctx["channel"] != "forger" || ctx["connection"] != "forger:0" {
		t.Fatalf("context = %v, want the channel's own agent %s", ctx, id)
	}
}
