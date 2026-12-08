package tests

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"
	"uuid"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/internal/dbtest"
	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
	"github.com/yuchanns/spacenet"
	"github.com/yuchanns/spacenet/runtime/contrib"
)

// TestHostRefactorAuditActivityMultiAgent verifies H1 + N7 + H10 end-to-end:
//   - H1: each agent subscribes to .audit with mode="activity" and its own agent_id,
//     tracks usage/links/events from flat scalars, and never observes another agent's events.
//   - N7/H10: .supervisor set_notice broadcasts non-blockingly with packstring/rawsend
//     across multiple agents.
func TestHostRefactorAuditActivityMultiAgent(t *testing.T) {
	storeDB, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	home := testHome(t)
	agentA := uuid.NewV7().String()
	agentB := uuid.NewV7().String()
	wsA := filepath.Join(home, "workspaces", agentA)
	wsB := filepath.Join(home, "workspaces", agentB)
	for _, ws := range []string{wsA, wsB} {
		if err := os.MkdirAll(ws, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	cfgTOML := fmt.Sprintf(`[[agents]]
id = %q
name = "Alpha"
mode = "session"
workspace = %q

[[agents.channel]]
kind = "telegram"

[[agents.harness]]
kind = "codex"

[[agents]]
id = %q
name = "Beta"
mode = "session"
workspace = %q

[[agents.channel]]
kind = "telegram"

[[agents.harness]]
kind = "codex"
`, agentA, wsA, agentB, wsB)

	ch := newMultiAgentChannel("bot-act")
	h := newTestHarness()
	node, err := bcn.New(
		bcn.WithHome(home),
		bcn.WithConfigSource(&memory{data: []byte(cfgTOML)}),
		bcn.WithDatabase(single{storeDB}, dialect),
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(h.plugin("codex")),
		bcn.WithPlugin(auditPublisherPlugin()),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() { cancel(); _ = node.Close() })
	go func() { _ = node.Run(ctx) }()

	waitForTimeout(t, 10*time.Second, func() bool {
		return ch.ready(agentA) && ch.ready(agentB)
	})

	// N7 + H10: broadcast host notice to both agents non-blockingly.
	node.SetNotice("host.banner", "upgrade notice")

	peer := ch.peerFor(agentA)
	pubStart, err := peerCall(t, peer, ".plugins", "start", "test/audit-pub", "audit-pub", "", "")
	if err != nil || len(pubStart) < 2 || pubStart[0] != "ok" {
		t.Fatalf("start audit-pub = %v %v", pubStart, err)
	}
	pubAddr := pubStart[1].(string)
	publish := func(name string, evCtx, payload map[string]any, occurredAtMs int64, evErr map[string]any) {
		t.Helper()
		if _, err := peerCall(t, peer, pubAddr, "publish", name, evCtx, payload, occurredAtMs, evErr); err != nil {
			t.Fatalf("publish %s: %v", name, err)
		}
	}

	now := time.Now().UnixMilli()
	publish("harness.usage.updated",
		map[string]any{"agent_id": agentA},
		map[string]any{
			"session_id": "sess-a",
			"payload": map[string]any{
				"total": map[string]any{
					"input_tokens":             int64(200),
					"cache_write_input_tokens": int64(50),
					"output_tokens":            int64(75),
					"cached_input_tokens":      int64(30),
				},
				"cost_usd": 0.25,
			},
		},
		now, nil,
	)
	publish("channel.connection.connected",
		map[string]any{"agent_id": agentA, "connection": "telegram:0"},
		nil, now+1, nil,
	)
	publish("channel.connection.failed",
		map[string]any{"agent_id": agentB, "connection": "telegram:0"},
		map[string]any{"retry_in_ms": int64(250)},
		now+2, map[string]any{"kind": "network", "message": "boom"},
	)
	publish("harness.content.delta",
		map[string]any{"agent_id": agentB},
		map[string]any{"delta": "only for B"},
		now+3, nil,
	)

	if _, err := peerCall(t, peer, ".audit", "flush"); err != nil {
		t.Fatal(err)
	}

	socket := ipc.Endpoint(home)
	waitForTimeout(t, 10*time.Second, func() bool {
		_, err := remote(socket, "agent-configuration", "list")
		return err == nil
	})
	readAllActivity := func() map[string]any {
		t.Helper()
		raw, err := remote(socket, "agent-activity", "agents")
		if err != nil {
			t.Fatalf("agent-activity.agents: %v", err)
		}
		m, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("agent-activity.agents = %#v, want map", raw)
		}
		return m
	}

	waitForTimeout(t, 5*time.Second, func() bool {
		all := readAllActivity()
		a, okA := all[agentA].(map[string]any)
		b, okB := all[agentB].(map[string]any)
		return okA && okB && a["event"] == "channel.connection.connected" && b["event"] == "harness.content.delta"
	})

	all := readAllActivity()
	actA := all[agentA].(map[string]any)
	usageA := actA["usage"].(map[string]any)
	if usageA["input"].(int64) != 250 || usageA["output"].(int64) != 75 ||
		usageA["cached"].(int64) != 30 || usageA["cost"].(float64) != 0.25 {
		t.Fatalf("agentA usage = %#v, want input=250 output=75 cached=30 cost=0.25", usageA)
	}
	if actA["event"] != "channel.connection.connected" {
		t.Fatalf("agentA event = %v, want channel.connection.connected (must not see agentB events)", actA["event"])
	}
	chA := actA["channels"].([]any)[0].(map[string]any)
	if chA["state"] != "running" || chA["failures"].(int64) != 0 || chA["connected_at_ms"].(int64) != now+1 {
		t.Fatalf("agentA channel status = %#v, want running failures=0 connected_at_ms=%d", chA, now+1)
	}

	actB := all[agentB].(map[string]any)
	usageB := actB["usage"].(map[string]any)
	if usageB["input"].(int64) != 0 || usageB["output"].(int64) != 0 {
		t.Fatalf("agentB usage = %#v, want zero (must not see agentA usage)", usageB)
	}
	chB := actB["channels"].([]any)[0].(map[string]any)
	if chB["state"] != "reconnecting" || chB["failures"].(int64) != 1 || chB["error"] != "boom" {
		t.Fatalf("agentB channel status = %#v, want reconnecting failures=1 error=boom", chB)
	}
}

// TestHostRefactorStripRawBeforeChannelAnnounce verifies H2: AgentLoop:forward drops
// event.raw up front (including on redacted terminal failed events) so channels never
// receive provider wire data on content.delta, completed, or redacted failed announcements.
func TestHostRefactorStripRawBeforeChannelAnnounce(t *testing.T) {
	const harnessProbe = `
local bcn = require "bcn"
local agent_addr
local session_cap = ""
local turn_no = 0

bcn.start({
	start = function()
		agent_addr = bcn.caller()
		return { steer = false, quota = false }
	end,
	start_session = function(req)
		session_cap = req.environment and req.environment.BCN_COMMAND_CAPABILITY or ""
		return { status = "confirmed", value = { id = req.id, provider_session_id = "p-sess" } }
	end,
	start_turn = function(session, turn, stream_id)
		local target = agent_addr
		turn_no = turn_no + 1
		local n = turn_no
		local cap = session_cap
		bcn.fork(function()
			if n == 1 then
				bcn.send(target, "turn_event", stream_id, {
					session_id = session.id,
					turn_id = turn.id,
					occurred_at_ms = bcn.now(),
					raw = { provider_wire = "huge-raw-blob" },
					payload = { type = "content.delta", delta = "hi" },
				})
				bcn.send(target, "turn_event", stream_id, {
					session_id = session.id,
					turn_id = turn.id,
					occurred_at_ms = bcn.now(),
					raw = { provider_wire = "done-blob" },
					payload = { type = "completed" },
				})
			else
				bcn.send(target, "turn_event", stream_id, {
					session_id = session.id,
					turn_id = turn.id,
					occurred_at_ms = bcn.now(),
					raw = { provider_wire = "failed-redacted-blob" },
					payload = {
						type = "failed",
						failure = {
							reason = "internal",
							message = "provider failed with token=" .. cap,
							needs_reconciliation = false,
						},
					},
				})
			end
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
	var mu sync.Mutex
	var receivedTurns []map[any]any
	turn1Done := make(chan struct{}, 1)

	rawCheckChannel := &bcn.GoPlugin{
		Name: "telegram", Kind: bcn.KindChannel, Revision: "1",
		New: func(_ context.Context, instance bcn.Instance, peer bcn.Peer) (bcn.Handler, error) {
			go func() {
				time.Sleep(50 * time.Millisecond)
				msg1 := inbound("m-raw-1", "ping 1")
				msg1["metadata"] = map[string]any{"review": "approved", "sender_kind": "human"}
				_ = peer.Send(".agent."+instance.Agent, "inbound", msg1)
				select {
				case <-turn1Done:
				case <-time.After(5 * time.Second):
					return
				}
				msg2 := inbound("m-raw-2", "ping 2")
				msg2["metadata"] = map[string]any{"review": "approved", "sender_kind": "human"}
				_ = peer.Send(".agent."+instance.Agent, "inbound", msg2)
			}()
			return handlerFunc(func(_ context.Context, cmd string, args []any) ([]any, error) {
				switch cmd {
				case "connect":
					return []any{map[string]any{"id": "bot-raw", "name": "RawCheckBot"}}, nil
				case "turn":
					if len(args) >= 2 {
						if ev, ok := args[1].(map[any]any); ok {
							mu.Lock()
							receivedTurns = append(receivedTurns, ev)
							mu.Unlock()
							if payload, ok := ev["payload"].(map[any]any); ok && payload["type"] == "completed" {
								select {
								case turn1Done <- struct{}{}:
								default:
								}
							}
						}
					}
					return nil, nil
				case "prepare_send":
					return []any{"p1", []any{}}, nil
				case "release", "stop":
					return nil, nil
				}
				return nil, nil
			}), nil
		},
	}

	storeDB, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	home := testHome(t)
	agentID := uuid.NewV7().String()
	ws := filepath.Join(home, "workspaces", agentID)
	if err := os.MkdirAll(ws, 0o700); err != nil {
		t.Fatal(err)
	}
	cfgTOML := fmt.Sprintf(`[[agents]]
id = %q
name = "RawCheck"
mode = "session"
workspace = %q

[[agents.channel]]
kind = "telegram"

[[agents.harness]]
kind = "raw_harness"
`, agentID, ws)

	node, err := bcn.New(
		bcn.WithHome(home),
		bcn.WithConfigSource(&memory{data: []byte(cfgTOML)}),
		bcn.WithDatabase(single{storeDB}, dialect),
		bcn.WithPlugin(rawCheckChannel),
		bcn.WithPlugin(&bcn.LuaPlugin{
			Manifest: bcn.Manifest{Name: "raw_harness", Version: "1.0.0", Kind: bcn.KindHarness, Main: "main.lua"},
			Files:    fstest.MapFS{"main.lua": {Data: []byte(harnessProbe)}},
			Revision: "1",
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() { cancel(); _ = node.Close() })
	go func() { _ = node.Run(ctx) }()

	waitForTimeout(t, 10*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(receivedTurns) >= 3
	})
	mu.Lock()
	defer mu.Unlock()
	var sawDelta, sawCompleted, sawRedactedFailed bool
	for i, ev := range receivedTurns {
		if _, hasRaw := ev["raw"]; hasRaw {
			t.Fatalf("turn event[%d] leaked raw field to channel: %#v", i, ev)
		}
		payload, _ := ev["payload"].(map[any]any)
		switch payload["type"] {
		case "content.delta":
			sawDelta = true
		case "completed":
			sawCompleted = true
		case "failed":
			failure, _ := payload["failure"].(map[any]any)
			msg, _ := failure["message"].(string)
			if !strings.Contains(msg, "<redacted>") {
				t.Fatalf("terminal failed event was not redacted: %#v", failure)
			}
			sawRedactedFailed = true
		}
	}
	if !sawDelta || !sawCompleted || !sawRedactedFailed {
		t.Fatalf("expected delta/completed/redacted-failed announcements, got delta=%v completed=%v failed=%v",
			sawDelta, sawCompleted, sawRedactedFailed)
	}
}

// TestHostRefactorChannelDeterministicStartupOrder verifies H5: Channels:apply starts
// configured channels in deterministic config order and rejects duplicate identities
// deterministically (keeping the earlier position, failing the later one).
func TestHostRefactorChannelDeterministicStartupOrder(t *testing.T) {
	storeDB, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	home := testHome(t)
	agentID := uuid.NewV7().String()
	ws := filepath.Join(home, "workspaces", agentID)
	if err := os.MkdirAll(ws, 0o700); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var order []string
	makePlugin := func(kind string) bcn.Plugin {
		return &bcn.GoPlugin{
			Name: kind, Kind: bcn.KindChannel, Revision: "1",
			New: func(_ context.Context, instance bcn.Instance, _ bcn.Peer) (bcn.Handler, error) {
				return handlerFunc(func(_ context.Context, cmd string, args []any) ([]any, error) {
					if cmd == "connect" {
						opts, _ := args[1].(map[any]any)
						tag, _ := opts["tag"].(string)
						botID, _ := opts["bot_id"].(string)
						mu.Lock()
						order = append(order, tag)
						mu.Unlock()
						return []any{map[string]any{"id": botID, "name": tag}}, nil
					}
					return nil, nil
				}), nil
			},
		}
	}

	cfgTOML := fmt.Sprintf(`[[agents]]
id = %q
name = "OrderBot"
mode = "session"
workspace = %q

[[agents.channel]]
kind = "ch_a"
tag = "first"
bot_id = "id-1"

[[agents.channel]]
kind = "ch_b"
tag = "second"
bot_id = "id-2"

[[agents.channel]]
kind = "ch_a"
tag = "third"
bot_id = "id-3"

[[agents.channel]]
kind = "ch_c"
tag = "fourth"
bot_id = "id-4"

[[agents.harness]]
kind = "codex"
`, agentID, ws)

	h := newTestHarness()
	node, err := bcn.New(
		bcn.WithHome(home),
		bcn.WithConfigSource(&memory{data: []byte(cfgTOML)}),
		bcn.WithDatabase(single{storeDB}, dialect),
		bcn.WithPlugin(makePlugin("ch_a")),
		bcn.WithPlugin(makePlugin("ch_b")),
		bcn.WithPlugin(makePlugin("ch_c")),
		bcn.WithPlugin(h.plugin("codex")),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() { cancel(); _ = node.Close() })
	go func() { _ = node.Run(ctx) }()

	waitForTimeout(t, 10*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(order) == 4
	})
	mu.Lock()
	got := slices.Clone(order)
	mu.Unlock()
	want := []string{"first", "second", "third", "fourth"}
	if !slices.Equal(got, want) {
		t.Fatalf("channel connect order = %v, want %v", got, want)
	}

	// Verify duplicate identity deterministically keeps earlier position and fails later position.
	socket := ipc.Endpoint(home)
	waitForTimeout(t, 10*time.Second, func() bool {
		_, err := remote(socket, "agent-configuration", "list")
		return err == nil
	})
	_, err = remote(socket, "agent-configuration", "edit", "OrderBot", map[string]any{
		"name":      "OrderBot",
		"mode":      "session",
		"workspace": ws,
		"channel": []any{
			map[string]any{"kind": "ch_a", "tag": "keep-1", "bot_id": "dup-bot"},
			map[string]any{"kind": "ch_a", "tag": "fail-2", "bot_id": "dup-bot"},
		},
		"harness": []any{
			map[string]any{"kind": "codex"},
		},
	})
	var remErr *ipc.RemoteError
	if !errors.As(err, &remErr) || remErr.Type != "CONFIG_APPLY_FAILED" {
		t.Fatalf("duplicate identity update err = %v, want RemoteError{Type: CONFIG_APPLY_FAILED}", err)
	}
	mu.Lock()
	gotAll := slices.Clone(order)
	mu.Unlock()
	wantAll := []string{"first", "second", "third", "fourth", "keep-1", "fail-2"}
	if !slices.Equal(gotAll, wantAll) {
		t.Fatalf("duplicate identity connect order = %v, want %v", gotAll, wantAll)
	}
	rawAct, actErr := remote(socket, "agent-activity", "agents")
	if actErr != nil {
		t.Fatalf("agent-activity.agents: %v", actErr)
	}
	chs := rawAct.(map[string]any)[agentID].(map[string]any)["channels"].([]any)
	if len(chs) != 2 || chs[0].(map[string]any)["state"] != "running" || chs[1].(map[string]any)["state"] != "stopped" {
		t.Fatalf("duplicate identity channel states = %#v, want [running, stopped]", chs)
	}
}

// TestHostRefactorLuaUnitInvariants verifies H3, H7, H10, and N10 directly against
// the real host Lua modules inside SpaceNet/MoeLua:
//   - H3: Unicode whitespace in messages.lua (is_blank, 5-word query split, sender trim)
//     and reminders.lua (status list trim)
//   - H7: Reminders:report_frontier sends report(agent_id, scope) with ZERO get_next_scheduled DB RPCs
//   - H10: Channels:reviewed and Channels:announce packstring + rawsend multi-target delivery
//   - N10: attachment_paths single-pass validation without copying
func TestHostRefactorLuaUnitInvariants(t *testing.T) {
	const harnessScript = `
local bcn = require "bcn"
local messages = require "agent.messages"
local reminders = require "agent.reminders"
local channels_mod = require "agent.channels"

local role, name = ...
local captured = {}

if role == "sink" then
	bcn.start({
		turn = function(target, event)
			captured[#captured + 1] = { cmd = "turn", target = target, event = event }
		end,
		reviewed = function(event)
			captured[#captured + 1] = { cmd = "reviewed", event = event }
		end,
		report = function(...)
			captured[#captured + 1] = table.pack("report", ...)
		end,
		take = function()
			local out = captured
			captured = {}
			return out
		end,
	}, function()
		bcn.register(name)
	end)
	return
end

bcn.start({
	run_all = function()
		-- 1. H3 + N10 in agent.messages
		local last_search = nil
		local stub_db = function(scope, op, ...)
			if op == "get_thread" then
				return { id = "th-1" }
			elseif op == "search" then
				local opts = ...
				last_search = { query = opts.query, sender = opts.sender }
				return { messages = {}, referenced_messages = {}, target_projections = {}, total = 0, has_more = false }
			end
			error("unexpected db op: " .. tostring(op))
		end
		local info = { id = "a-unit", name = "Unit", mode = "session", workspace = "/tmp/ws" }
		local ch = channels_mod.new(info, stub_db)
		local svc = messages.new(info, stub_db, ch)
		svc:bind_session(bcn.actor.thread("th-1"), {
			session_id = "s-1", capability = "cap-1", turn_id = "t-1", scope = nil, scope_key = "",
		})

		local function dispatch(resource, command, extra)
			local req = {
				kind = "command",
				agent_id = "a-unit", actor_id = "th-1",
				runtime_session_id = "s-1", session_capability = "cap-1",
				resource = resource, command = command,
			}
			for k, v in pairs(extra) do req[k] = v end
			return svc:dispatch(req)
		end

		-- H3: blank body with U+3000, U+00A0, U+001C-U+001F must be rejected.
		local r_blank = dispatch("message", "send", {
			target = "dm:t1",
			body = "\u{3000}\u{00a0}\u{001c}\u{001d}\u{001e}\u{001f}\u{2003}",
		})
		assert(r_blank.ok == false and r_blank.code == "INVALID_COMMAND", "unicode blank body not rejected: " .. bcn.json.encode(r_blank))

		-- H3: query split with Unicode whitespace keeps first 5 words joined by ASCII space.
		local r_search = dispatch("message", "search", {
			query = "\u{3000}one\u{00a0}\u{2003}two\u{001f}three\u{0085}四\u{3000}five\u{2028}six seven",
			sender = "\u{3000}\u{00a0}@alice\u{2002}\u{001c}",
		})
		assert(r_search.ok == true, "unicode search failed: " .. bcn.json.encode(r_search))
		assert(last_search.query == "one two three 四 five", "unexpected query: " .. tostring(last_search.query))
		assert(last_search.sender == "@alice", "unexpected sender: " .. tostring(last_search.sender))

		-- H3: verify all 29 Unicode whitespace codepoints across blank, 5-word query split, sender trim, and reminder status.
		local ws_cps = {
			0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x1c, 0x1d, 0x1e, 0x1f, 0x20,
			0x85, 0xa0, 0x1680,
			0x2000, 0x2001, 0x2002, 0x2003, 0x2004, 0x2005, 0x2006, 0x2007, 0x2008, 0x2009, 0x200a,
			0x2028, 0x2029, 0x202f, 0x205f, 0x3000,
		}
		for _, cp in ipairs(ws_cps) do
			local w = utf8.char(cp)
			local rb = dispatch("message", "send", { target = "dm:t1", body = w .. w })
			assert(rb.ok == false and rb.error == "outbound message must not be empty", "cp not blank: " .. cp)
			last_search = nil
			local rs = dispatch("message", "search", {
				query = w .. "a" .. w .. "b" .. w .. "c" .. w .. "d" .. w .. "e" .. w .. "f" .. w,
				sender = w .. "@bob" .. w,
			})
			assert(rs.ok == true and last_search.query == "a b c d e" and last_search.sender == "@bob", "cp search failed: " .. cp)
		end

		-- H3: invalid UTF-8 bytes adjacent to ASCII/UTF-8 whitespace must terminate cleanly without skipping bytes.
		last_search = nil
		local r_inv = dispatch("message", "search", { query = " \x80\u{3000}\x80\xff end" })
		assert(r_inv.ok == true and last_search.query == "\x80 \x80\xff end", "invalid utf8 query mismatch: " .. tostring(last_search and last_search.query))

		-- H3: sender containing only Unicode whitespace + '@' must be rejected.
		local r_bad_sender = dispatch("message", "search", { sender = "\u{3000}@\u{00a0}" })
		assert(r_bad_sender.ok == false and r_bad_sender.code == "INVALID_SENDER", "unicode @ sender not rejected")

		-- N10: attachment_paths single-pass validation rejects sparse/non-int/empty/string-keyed tables.
		local bad_paths = {
			{ [1] = "a.txt", [3] = "b.txt" },
			{ [1.5] = "a.txt" },
			{ foo = "a.txt" },
			{ "" },
			{ [0] = "a.txt", [1] = "b.txt" },
		}
		for i, bad in ipairs(bad_paths) do
			local res = dispatch("message", "send", { target = "dm:t1", body = "hi", attachment_paths = bad })
			assert(res.ok == false and res.code == "INVALID_ATTACHMENTS", "bad attachment_paths #" .. i .. " accepted")
		end

		-- 2. H3 + H7 in agent.reminders
		local rem_db_calls = {}
		local listed_statuses = nil
		local rem_db = function(scope, op, ...)
			rem_db_calls[op] = (rem_db_calls[op] or 0) + 1
			if op == "list" then
				local _, _, statuses = ...
				listed_statuses = statuses
				return {}
			end
			error("unexpected rem_db op: " .. tostring(op))
		end
		local rem_svc = reminders.new(info, stub_db, rem_db, ch, svc)
		local r_list = rem_svc:dispatch({
			kind = "command",
			agent_id = "a-unit", actor_id = "th-1",
			runtime_session_id = "s-1", session_capability = "cap-1",
			resource = "reminder", command = "list",
			status = "\u{3000}scheduled\u{00a0},\u{2003}fired\u{001f}",
		})
		assert(r_list.ok == true, "unicode reminder status failed: " .. bcn.json.encode(r_list))
		assert(#listed_statuses == 2 and listed_statuses[1] == "fired" and listed_statuses[2] == "scheduled",
			"unexpected statuses: " .. bcn.json.encode(listed_statuses))

		-- H7: report_frontier must NOT invoke get_next_scheduled on rem_db.
		bcn.newservice("unitprobe", "sink", ".reminder")
		rem_svc:report_frontier({ tenant = "t1" })
		bcn.sleep(20)
		assert((rem_db_calls["get_next_scheduled"] or 0) == 0,
			"H7 regression: get_next_scheduled called " .. tostring(rem_db_calls["get_next_scheduled"]))
		local reports = bcn.call(".reminder", "take")
		assert(#reports == 1 and reports[1][1] == "report" and reports[1][2] == "a-unit"
			and type(reports[1][3]) == "table" and reports[1][3].tenant == "t1" and reports[1].n == 3,
			"unexpected report payload: " .. bcn.json.encode(reports))

		-- 3. H10: Channels:reviewed & Channels:announce packstring + rawsend multi-target broadcast
		local s1 = bcn.newservice("unitprobe", "sink", ".sink1")
		local s2 = bcn.newservice("unitprobe", "sink", ".sink2")
		ch.connections["c:0"] = { key = "c:0", address = s1, state = "running" }
		ch.connections["c:1"] = { key = "c:1", address = s2, state = "running" }

		local rev_ev = { agent_id = "a-unit", thread_id = "th-1", review = "approved" }
		ch:reviewed(rev_ev)
		rev_ev.review = "mutated_after_send"

		ch:bind("s-1", "t-1", "th-a", "c:0", { kind = "dm", thread_id = "p-a" })
		ch:bind("s-1", "t-1", "th-b", "c:1", { kind = "group", thread_id = "p-b" })
		local turn_ev = {
			session_id = "s-1", turn_id = "t-1",
			payload = { type = "content.delta", delta = "broadcast-ok", nested = { 1, 2, 3 } },
		}
		ch:announce(turn_ev)
		turn_ev.payload.delta = "mutated_after_announce"

		local got1 = bcn.call(".sink1", "take")
		local got2 = bcn.call(".sink2", "take")
		assert(#got1 == 2 and #got2 == 2, "expected 2 messages per sink")
		assert(got1[1].cmd == "reviewed" and got1[1].event.review == "approved", "sink1 reviewed mismatch")
		assert(got2[1].cmd == "reviewed" and got2[1].event.review == "approved", "sink2 reviewed mismatch")
		assert(got1[2].cmd == "turn" and got1[2].target.thread_id == "p-a" and got1[2].event.payload.delta == "broadcast-ok", "sink1 turn mismatch")
		assert(got2[2].cmd == "turn" and got2[2].target.thread_id == "p-b" and got2[2].event.payload.delta == "broadcast-ok", "sink2 turn mismatch")
		assert(got2[2].event.payload.nested[3] == 3, "sink2 nested table mismatch")

		-- Also verify single-target fast path still works cleanly.
		ch.connections["c:1"] = nil
		ch:reviewed({ agent_id = "a-unit", thread_id = "th-1", review = "denied" })
		ch:announce({ session_id = "s-1", turn_id = "t-1", payload = { type = "completed" } })
		local single1 = bcn.call(".sink1", "take")
		assert(#single1 == 2 and single1[1].event.review == "denied" and single1[2].event.payload.type == "completed", "single-target fast path mismatch")

		return "ok"
	end,
}, function()
	bcn.launch("bcn_audit")
	bcn.register(".unitprobe")
end)
`

	discard := slog.New(slog.NewTextHandler(io.Discard, nil))
	contribs, _ := services(discard, nil)
	scripts := contrib.New("unitprobe", contrib.WithFS(fstest.MapFS{
		"service/unitprobe.lua": {Data: []byte(harnessScript)},
	}))
	node, err := spacenet.New(
		spacenet.WithContrib(append(contribs, scripts)...),
		spacenet.WithStart("unitprobe runner"),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })
	if err := node.Start(); err != nil {
		t.Fatal(err)
	}

	var res []any
	waitForTimeout(t, 5*time.Second, func() bool {
		var callErr error
		res, callErr = node.Call(t.Context(), ".unitprobe", "run_all")
		if callErr != nil && (strings.Contains(callErr.Error(), "not found") || strings.Contains(callErr.Error(), "unknown service address")) {
			return false
		}
		if callErr != nil {
			t.Fatalf("unitprobe run_all failed: %v", callErr)
		}
		return true
	})
	if len(res) != 1 || res[0] != "ok" {
		b, _ := json.Marshal(res)
		t.Fatalf("unitprobe result = %s, want ok", b)
	}
}
