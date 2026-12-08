package tests

import (
	"context"
	"errors"
	"fmt"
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
	"github.com/yuchanns/bazaar-compute-node/internal/actor"
	"github.com/yuchanns/bazaar-compute-node/internal/db"
	"github.com/yuchanns/bazaar-compute-node/internal/dbtest"
	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
	"github.com/yuchanns/bazaar-compute-node/internal/messages"
	"github.com/yuchanns/bazaar-compute-node/internal/reminders"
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

// TestHostRefactorPublicAPIInvariants verifies H3, N10, and H10 end-to-end through
// the public bcn.Node API:
//   - H3: Unicode whitespace in message send (blank body), message search (5-word split,
//     sender trim, @-only sender rejection), and reminder list status parsing.
//   - N10: attachment_paths validation rejects empty and non-array inputs.
//   - H10: multi-connection reviewed & turn broadcasts deliver to every channel connection,
//     and removing one connection cleanly keeps the single-target fast path working.
func TestHostRefactorPublicAPIInvariants(t *testing.T) {
	storeDB, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	home := testHome(t)
	agentID := uuid.NewV7().String()
	ws := filepath.Join(home, "workspaces", agentID)
	if err := os.MkdirAll(ws, 0o700); err != nil {
		t.Fatal(err)
	}

	type sinkEvent struct {
		cmd    string
		review string
		thread string
		delta  string
		evType string
	}
	type recordingChannel struct {
		mu     sync.Mutex
		botID  string
		peer   bcn.Peer
		events []sinkEvent
	}
	newRec := func(botID string) *recordingChannel { return &recordingChannel{botID: botID} }
	makeRecPlugin := func(kind string, rec *recordingChannel) bcn.Plugin {
		return &bcn.GoPlugin{
			Name: kind, Kind: bcn.KindChannel, Revision: "1",
			New: func(_ context.Context, _ bcn.Instance, peer bcn.Peer) (bcn.Handler, error) {
				rec.mu.Lock()
				rec.peer = peer
				rec.mu.Unlock()
				return handlerFunc(func(_ context.Context, cmd string, args []any) ([]any, error) {
					switch cmd {
					case "connect":
						return []any{map[string]any{"id": rec.botID, "name": rec.botID}}, nil
					case "reviewed":
						ev, _ := args[0].(map[any]any)
						rev, _ := ev["review"].(string)
						rec.mu.Lock()
						rec.events = append(rec.events, sinkEvent{cmd: "reviewed", review: rev})
						rec.mu.Unlock()
					case "turn":
						target, _ := args[0].(map[any]any)
						ev, _ := args[1].(map[any]any)
						pay, _ := ev["payload"].(map[any]any)
						th, _ := target["thread_id"].(string)
						delta, _ := pay["delta"].(string)
						evType, _ := pay["type"].(string)
						rec.mu.Lock()
						rec.events = append(rec.events, sinkEvent{cmd: "turn", thread: th, delta: delta, evType: evType})
						rec.mu.Unlock()
					}
					return nil, nil
				}), nil
			},
		}
	}

	rec1, rec2 := newRec("bot-rec-1"), newRec("bot-rec-2")
	h := newTestHarness()
	h.onStartTurn = func(h *testHarness, inst bcn.Instance, peer bcn.Peer, session, turn map[any]any, streamID string) (map[string]any, error) {
		sid, _ := session["id"].(string)
		tid, _ := turn["id"].(string)
		go func() {
			target := ".agent." + inst.Agent
			_ = peer.Send(target, "turn_event", streamID, map[string]any{
				"session_id": sid, "turn_id": tid,
				"payload": map[string]any{"type": "content.delta", "delta": "broadcast-ok"},
			})
			_ = peer.Send(target, "turn_event", streamID, map[string]any{
				"session_id": sid, "turn_id": tid,
				"payload": map[string]any{"type": "completed"},
			})
			_ = peer.Send(target, "turn_event", streamID, nil)
			h.mu.Lock()
			h.turnsDone++
			h.mu.Unlock()
		}()
		return map[string]any{"ok": true}, nil
	}

	cfgTOML := fmt.Sprintf(`[[agents]]
id = %q
name = "UnitPublic"
mode = "dangerous_individual"
workspace = %q

[[agents.channel]]
kind = "ch_one"

[[agents.channel]]
kind = "ch_two"

[[agents.harness]]
kind = "codex"
`, agentID, ws)

	// Seed searchable message and scheduled/fired/canceled reminders.
	now := time.Now().UnixMilli()
	anchorID := uuid.NewV7().String()
	tx, err := storeDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	ms := messages.NewStore(t.Context(), tx, dialect, db.DefaultTables(), actor.Agent(agentID), "UnitPublic")
	if _, err := ms.RecordInbound(messages.Message{
		Direction: messages.Inbound, MessageID: anchorID, ThreadID: "th-u1",
		ChannelSessionID: "cs-u1", Target: "dm:cs-u1", Body: "one two three 四 five",
		MessageType: "text", TargetKind: messages.KindDM, Channel: strp("ch_one"),
		ChannelIdentity: strp("bot-rec-1"), ProviderThreadID: strp("p-a"),
		ProviderMessageID: strp("pm-u1"), ReceivedAtMs: intp(now),
		Sender:          &messages.Sender{ID: strp("u-alice"), Name: strp("alice")},
		NotifiesRuntime: false, Metadata: map[string]any{"sender_kind": messages.SenderHuman},
	}, now, messages.ReviewPending); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	rs := reminders.NewStore(t.Context(), tx, dialect, db.DefaultTables(), actor.Agent(agentID))
	future := now + 600_000
	if _, err := rs.SaveNewReminder(reminders.Reminder{
		ReminderID: "pending", OwnerThreadID: "th-u1", AnchorMessageID: anchorID, Title: "sched-r",
		State: reminders.StateScheduled, NextFireAtMs: &future, Timezone: "UTC", Revision: 1, CreatedAtMs: now, UpdatedAtMs: now,
	}); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	fired, err := rs.SaveNewReminder(reminders.Reminder{
		ReminderID: "pending", OwnerThreadID: "th-u1", AnchorMessageID: anchorID, Title: "fired-r",
		State: reminders.StateScheduled, NextFireAtMs: &future, Timezone: "UTC", Revision: 1, CreatedAtMs: now + 1, UpdatedAtMs: now + 1,
	})
	if err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	fired.State = reminders.StateFired
	fired.NextFireAtMs = nil
	fired.LastOccurrenceNo = 1
	fired.LastFiredAtMs = intp(now + 2)
	fired.Revision = 2
	fired.UpdatedAtMs = now + 2
	if _, ok, err := rs.MaterializeOwnedReminderMessage(1, reminders.OwnedReminder{Agent: actor.Agent(agentID), Reminder: fired}, messages.Message{
		Direction: messages.Inbound, MessageID: uuid.NewV7().String(), ThreadID: "th-u1",
		ChannelSessionID: "cs-u1", Target: "dm:cs-u1", Body: "reminder fired",
		MessageType: "text", TargetKind: messages.KindDM, Channel: strp("ch_one"),
		ChannelIdentity: strp("bot-rec-1"), ProviderThreadID: strp("p-a"),
		ReceivedAtMs: intp(now + 2), NotifiesRuntime: false,
		Metadata: map[string]any{"sender_kind": messages.SenderSystem, "system_message_kind": "reminder", "reminder_id": fired.ReminderID},
	}); err != nil || !ok {
		_ = tx.Rollback()
		t.Fatalf("materialize fired reminder: ok=%v err=%v", ok, err)
	}
	canceled, err := rs.SaveNewReminder(reminders.Reminder{
		ReminderID: "pending", OwnerThreadID: "th-u1", AnchorMessageID: anchorID, Title: "canceled-r",
		State: reminders.StateScheduled, NextFireAtMs: &future, Timezone: "UTC", Revision: 1, CreatedAtMs: now + 3, UpdatedAtMs: now + 3,
	})
	if err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	canceled.State = reminders.StateCanceled
	canceled.NextFireAtMs = nil
	canceled.CanceledAtMs = intp(now + 4)
	canceled.Revision = 2
	canceled.UpdatedAtMs = now + 4
	if _, err := rs.SaveReminderTransition(1, canceled); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	node, err := bcn.New(
		bcn.WithHome(home),
		bcn.WithConfigSource(&memory{data: []byte(cfgTOML)}),
		bcn.WithDatabase(single{storeDB}, dialect),
		bcn.WithPlugin(makeRecPlugin("ch_one", rec1), makeRecPlugin("ch_two", rec2), h.plugin("codex")),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() { cancel(); _ = node.Close() })
	go func() { _ = node.Run(ctx) }()

	waitForTimeout(t, 10*time.Second, func() bool {
		rec1.mu.Lock()
		p1 := rec1.peer
		rec1.mu.Unlock()
		rec2.mu.Lock()
		p2 := rec2.peer
		rec2.mu.Unlock()
		return p1 != nil && p2 != nil && supervising(node)
	})
	rec1.mu.Lock()
	p1 := rec1.peer
	rec1.mu.Unlock()
	if _, err := peerCall(t, p1, ".agent."+agentID, "bind_session", "agent:"+agentID, map[string]any{
		"session_id": "s-unit", "capability": "cap-unit",
	}); err != nil {
		t.Fatalf("bind_session: %v", err)
	}

	dispatch := func(svc, resource, command string, extra map[string]any) map[string]any {
		t.Helper()
		req := map[string]any{
			"kind": "command", "resource": resource, "command": command,
			"agent_id": agentID, "actor_id": agentID,
			"runtime_session_id": "s-unit", "session_capability": "cap-unit",
		}
		for k, v := range extra {
			req[k] = v
		}
		res, err := node.Call(t.Context(), bcn.Request{Service: svc, Method: "request", Args: []any{req}})
		if err != nil {
			t.Fatalf("%s.%s IPC error: %v", resource, command, err)
		}
		return res.(map[string]any)
	}

	// 1. H10: multi-connection reviewed broadcast reaches BOTH ch_one and ch_two,
	//    and approving th-u1 makes its seeded message searchable.
	hasEvent := func(rec *recordingChannel, pred func(sinkEvent) bool) bool {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		return slices.ContainsFunc(rec.events, pred)
	}
	if _, err := node.Call(t.Context(), bcn.Request{
		Service: "collaboration", Method: "review_contact", Args: []any{"th-u1", "approved"},
	}); err != nil {
		t.Fatalf("review_contact approved: %v", err)
	}
	waitForTimeout(t, 5*time.Second, func() bool {
		return hasEvent(rec1, func(e sinkEvent) bool { return e.cmd == "reviewed" && e.review == "approved" }) &&
			hasEvent(rec2, func(e sinkEvent) bool { return e.cmd == "reviewed" && e.review == "approved" })
	})

	// 2. H3: all 29 Unicode whitespace codepoints rejected as blank body and trimmed/split in search.
	wsRunes := []rune{
		0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x1c, 0x1d, 0x1e, 0x1f, 0x20,
		0x85, 0xa0, 0x1680,
		0x2000, 0x2001, 0x2002, 0x2003, 0x2004, 0x2005, 0x2006, 0x2007, 0x2008, 0x2009, 0x200a,
		0x2028, 0x2029, 0x202f, 0x205f, 0x3000,
	}
	for _, r := range wsRunes {
		w := string(r)
		rb := dispatch("messages", "message", "send", map[string]any{"target": "dm:cs-u1", "body": w + w})
		if rb["ok"] != false || rb["code"] != "INVALID_COMMAND" || rb["error"] != "outbound message must not be empty" {
			t.Fatalf("cp U+%04X blank body = %#v", r, rb)
		}
	}
	// H3: 7 words separated by Unicode whitespace keeps first 5 ("one two three 四 five") + trimmed sender "@alice".
	rsRes := dispatch("messages", "message", "search", map[string]any{
		"query":  "\u3000one\u00a0\u2003two\u001fthree\u0085四\u3000five\u2028six seven",
		"sender": "\u3000\u00a0@alice\u2002\u001c",
	})
	if rsRes["ok"] != true {
		t.Fatalf("unicode search = %#v", rsRes)
	}
	resData, _ := rsRes["result"].(map[string]any)
	if msgs, _ := resData["messages"].([]any); len(msgs) != 1 {
		t.Fatalf("unicode search messages = %#v, want 1 match", resData["messages"])
	}
	if badSender := dispatch("messages", "message", "search", map[string]any{"sender": "\u3000@\u00a0"}); badSender["ok"] != false || badSender["code"] != "INVALID_SENDER" {
		t.Fatalf("unicode @ sender = %#v, want INVALID_SENDER", badSender)
	}

	// 3. N10: invalid attachment_paths rejected.
	for _, bad := range []any{[]any{""}, map[string]any{"foo": "a.txt"}} {
		res := dispatch("messages", "message", "send", map[string]any{"target": "dm:cs-u1", "body": "hi", "attachment_paths": bad})
		if res["ok"] != false || res["code"] != "INVALID_ATTACHMENTS" {
			t.Fatalf("bad attachment_paths %#v = %#v, want INVALID_ATTACHMENTS", bad, res)
		}
	}

	// 4. H3 in reminder.list: Unicode whitespace around statuses parses scheduled + fired only.
	rl := dispatch("reminder", "reminder", "list", map[string]any{"status": "\u3000scheduled\u00a0,\u2003fired\u001f"})
	if rl["ok"] != true {
		t.Fatalf("unicode reminder list = %#v", rl)
	}
	remData, _ := rl["result"].(map[string]any)
	if items, _ := remData["reminders"].([]any); len(items) != 2 {
		t.Fatalf("unicode reminder list items = %#v, want 2 (scheduled+fired)", items)
	}

	// 5. H10 continued: trigger an inbound on ch_one to verify turn announce delivery, then drop ch_two and
	//    verify single-target reviewed delivery still succeeds.
	if err := p1.Send(".agent."+agentID, "inbound", map[string]any{
		"id": uuid.NewV7().String(), "provider_message_id": "pm-u2",
		"channel_session_id": "cs-u1", "thread_id": "th-u1",
		"target": map[string]any{"kind": "dm", "thread_id": "p-a"},
		"sender": map[string]any{"id": "u-alice", "name": "alice", "kind": "human"},
		"body":   "announce me", "occurred_at_ms": now + 10, "received_at_ms": now + 10,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	}); err != nil {
		t.Fatal(err)
	}
	waitForTimeout(t, 5*time.Second, func() bool {
		return hasEvent(rec1, func(e sinkEvent) bool { return e.cmd == "turn" && e.thread == "p-a" && e.delta == "broadcast-ok" }) &&
			hasEvent(rec1, func(e sinkEvent) bool { return e.cmd == "turn" && e.thread == "p-a" && e.evType == "completed" })
	})

	if _, err := node.Call(t.Context(), bcn.Request{
		Service: "agent-configuration", Method: "edit",
		Args: []any{"UnitPublic", map[string]any{
			"name": "UnitPublic", "mode": "dangerous_individual", "workspace": ws,
			"channel": []any{map[string]any{"kind": "ch_one"}},
			"harness": []any{map[string]any{"kind": "codex"}},
		}},
	}); err != nil {
		t.Fatalf("remove ch_two: %v", err)
	}
	if _, err := node.Call(t.Context(), bcn.Request{
		Service: "collaboration", Method: "review_contact", Args: []any{"th-u1", "denied"},
	}); err != nil {
		t.Fatalf("review_contact denied: %v", err)
	}
	waitForTimeout(t, 5*time.Second, func() bool {
		return hasEvent(rec1, func(e sinkEvent) bool { return e.cmd == "reviewed" && e.review == "denied" })
	})
}
