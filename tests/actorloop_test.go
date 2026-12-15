package tests

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"
	"uuid"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/internal/actor"
	"github.com/yuchanns/bazaar-compute-node/internal/db"
	"github.com/yuchanns/bazaar-compute-node/internal/dbtest"
	"github.com/yuchanns/bazaar-compute-node/internal/ids"
	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
	"github.com/yuchanns/bazaar-compute-node/internal/messages"
	"github.com/yuchanns/bazaar-compute-node/internal/reminders"
)

func waitForTimeout(t *testing.T, timeout time.Duration, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type recordedSession struct {
	ID            string
	Workspace     string
	Instructions  []string
	Environment   map[string]string
	SandboxPolicy string
	Scope         map[string]string
}

type recordedTurn struct {
	SessionID string
	TurnID    string
	InputText string
	StreamID  string
	Scope     map[string]string
}

// testHarness is a real GoPlugin (KindHarness) for core ActorLoop tests.
type testHarness struct {
	mu             sync.Mutex
	peers          map[string]bcn.Peer
	instances      map[string]bcn.Instance
	startCount     int
	sessions       []recordedSession
	envByActor     map[string]map[string]string
	turns          []recordedTurn
	turnsDone      int
	steers         []string
	stopped        []string
	reconciles     int
	bgBusy         bool
	allowStart     chan struct{}
	quotaFn        func() map[string]any
	onStartSession func(h *testHarness, inst bcn.Instance, peer bcn.Peer, req map[any]any, scope map[string]string) (map[string]any, error)
	onStartTurn    func(h *testHarness, inst bcn.Instance, peer bcn.Peer, session, turn map[any]any, streamID string) (map[string]any, error)
	onReconcile    func(h *testHarness, inst bcn.Instance, peer bcn.Peer, session, turn map[any]any, streamID string, hasApproval bool) (map[string]any, error)
	onSteer        func(h *testHarness, session, turn map[any]any, text string) bool
}

func newTestHarness() *testHarness {
	return &testHarness{
		peers:      map[string]bcn.Peer{},
		instances:  map[string]bcn.Instance{},
		envByActor: map[string]map[string]string{},
	}
}

type harnessInstanceHandler struct {
	h    *testHarness
	inst bcn.Instance
	peer bcn.Peer
}

func (h *testHarness) plugin(name string) bcn.Plugin {
	return &bcn.GoPlugin{
		Name:     name,
		Kind:     bcn.KindHarness,
		Revision: "1",
		New: func(ctx context.Context, inst bcn.Instance, peer bcn.Peer) (bcn.Handler, error) {
			h.mu.Lock()
			h.peers[inst.Agent] = peer
			h.instances[inst.Agent] = inst
			h.mu.Unlock()
			return &harnessInstanceHandler{h: h, inst: inst, peer: peer}, nil
		},
	}
}

func (h *testHarness) peerFor(agentID string) bcn.Peer {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.peers[agentID]
}

func (hi *harnessInstanceHandler) Close() error { return nil }

func toStringMap(v any) map[string]string {
	m, ok := v.(map[any]any)
	if !ok {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, val := range m {
		if ks, ok := k.(string); ok {
			if vs, ok := val.(string); ok {
				out[ks] = vs
			}
		}
	}
	return out
}

func toStringSlice(v any) []string {
	m, ok := v.(map[any]any)
	if !ok {
		return nil
	}
	var out []string
	for i := int64(1); ; i++ {
		s, ok := m[i].(string)
		if !ok {
			return out
		}
		out = append(out, s)
	}
}

func (hi *harnessInstanceHandler) Call(ctx context.Context, command string, args []any) ([]any, error) {
	h := hi.h
	switch command {
	case "start":
		h.mu.Lock()
		allow := h.allowStart
		h.mu.Unlock()
		if allow != nil {
			select {
			case <-allow:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		h.mu.Lock()
		h.startCount++
		hasQuota := h.quotaFn != nil
		h.mu.Unlock()
		return []any{map[string]any{"quota": hasQuota}}, nil

	case "start_session":
		req, _ := args[0].(map[any]any)
		var scope map[string]string
		if len(args) > 2 {
			scope = toStringMap(args[2])
		}
		sid, _ := req["id"].(string)
		ws, _ := req["workspace"].(string)
		sp, _ := req["sandbox_policy"].(string)
		env := toStringMap(req["environment"])
		rec := recordedSession{
			ID:            sid,
			Workspace:     ws,
			Instructions:  toStringSlice(req["instructions"]),
			Environment:   env,
			SandboxPolicy: sp,
			Scope:         scope,
		}
		h.mu.Lock()
		h.sessions = append(h.sessions, rec)
		if actorID := env["BCN_ACTOR_ID"]; actorID != "" {
			h.envByActor[actorID] = env
		}
		hook := h.onStartSession
		h.mu.Unlock()
		if hook != nil {
			res, err := hook(h, hi.inst, hi.peer, req, scope)
			return []any{res}, err
		}
		return []any{map[string]any{
			"status": "confirmed",
			"value": map[string]any{
				"id":                 sid,
				"provider_thread_id": "pt-" + sid,
			},
		}}, nil

	case "start_turn":
		session, _ := args[0].(map[any]any)
		turn, _ := args[1].(map[any]any)
		streamID, _ := args[2].(string)
		var scope map[string]string
		if len(args) > 4 {
			scope = toStringMap(args[4])
		}
		sid, _ := session["id"].(string)
		tid, _ := turn["id"].(string)
		input, _ := turn["input_text"].(string)
		h.mu.Lock()
		h.turns = append(h.turns, recordedTurn{
			SessionID: sid,
			TurnID:    tid,
			InputText: input,
			StreamID:  streamID,
			Scope:     scope,
		})
		hook := h.onStartTurn
		h.mu.Unlock()
		if hook != nil {
			res, err := hook(h, hi.inst, hi.peer, session, turn, streamID)
			return []any{res}, err
		}
		go func() {
			target := ".agent." + hi.inst.Agent
			pt, _ := session["provider_thread_id"].(string)
			_ = hi.peer.Send(target, "turn_event", streamID, map[string]any{
				"session_id": sid, "turn_id": tid, "provider": hi.inst.Plugin,
				"provider_session_id": pt, "provider_turn_id": "pturn-" + tid,
				"payload": map[string]any{"type": "started", "event_name": "test.turn.started"},
			})
			_ = hi.peer.Send(target, "turn_event", streamID, map[string]any{
				"session_id": sid, "turn_id": tid, "provider": hi.inst.Plugin,
				"provider_session_id": pt, "provider_turn_id": "pturn-" + tid,
				"payload": map[string]any{"type": "completed", "event_name": "test.turn.completed"},
			})
			_ = hi.peer.Send(target, "turn_event", streamID, nil)
			h.mu.Lock()
			h.turnsDone++
			h.mu.Unlock()
		}()
		return []any{map[string]any{"ok": true}}, nil

	case "reconcile_session":
		session, _ := args[0].(map[any]any)
		var turn map[any]any
		if len(args) > 1 {
			turn, _ = args[1].(map[any]any)
		}
		streamID, _ := args[2].(string)
		hasApproval, _ := args[3].(bool)
		h.mu.Lock()
		h.reconciles++
		hook := h.onReconcile
		h.mu.Unlock()
		if hook != nil {
			res, err := hook(h, hi.inst, hi.peer, session, turn, streamID, hasApproval)
			return []any{res}, err
		}
		return []any{map[string]any{
			"status": "confirmed",
			"value": map[string]any{
				"session":    session,
				"has_stream": false,
			},
		}}, nil

	case "steer_turn":
		session, _ := args[0].(map[any]any)
		turn, _ := args[1].(map[any]any)
		text, _ := args[2].(string)
		h.mu.Lock()
		h.steers = append(h.steers, text)
		hook := h.onSteer
		h.mu.Unlock()
		if hook != nil {
			return []any{hook(h, session, turn, text)}, nil
		}
		return []any{true}, nil

	case "has_background_job":
		h.mu.Lock()
		busy := h.bgBusy
		h.mu.Unlock()
		return []any{busy}, nil

	case "stop_session":
		session, _ := args[0].(map[any]any)
		sid, _ := session["id"].(string)
		h.mu.Lock()
		h.stopped = append(h.stopped, sid)
		h.mu.Unlock()
		return []any{map[string]any{"status": "confirmed", "value": session}}, nil

	case "close_turn":
		return nil, nil

	case "read_quota":
		h.mu.Lock()
		fn := h.quotaFn
		h.mu.Unlock()
		if fn != nil {
			return []any{fn()}, nil
		}
		return []any{nil}, nil

	case "inspect":
		return []any{map[string]any{
			"available":   true,
			"version":     "0.4.0-test",
			"models":      []any{map[string]any{"id": "test-model", "name": "Test Model", "default": true}},
			"skills":      []any{},
			"mcp_servers": []any{},
		}}, nil
	}
	return nil, fmt.Errorf("testHarness: unknown command %s", command)
}

func (h *testHarness) sessionEnv(actorID string) map[string]string {
	h.mu.Lock()
	defer h.mu.Unlock()
	src := h.envByActor[actorID]
	if src == nil {
		return nil
	}
	out := make(map[string]string, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

func (h *testHarness) turnsFinished() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.turnsDone
}

func (h *testHarness) expire(agentID, sessionID string) error {
	h.mu.Lock()
	peer := h.peers[agentID]
	h.mu.Unlock()
	if peer == nil {
		return fmt.Errorf("no peer for agent %s", agentID)
	}
	return peer.Send(".agent."+agentID, "harness_expire", sessionID)
}

type auditEventCollector struct {
	mu      sync.Mutex
	records []map[string]any
	tap     *auditTap
}

// plugin is the audit tap that fills a; the node needs auditTapConfig.
func (a *auditEventCollector) plugin() bcn.Option {
	a.tap = newAuditTap(a)
	return a.tap.plugin()
}

func (a *auditEventCollector) flush(t *testing.T) {
	t.Helper()
	a.tap.flush(t)
}

func (a *auditEventCollector) observe(rec map[string]any) {
	a.mu.Lock()
	a.records = append(a.records, rec)
	a.mu.Unlock()
}

func (a *auditEventCollector) byName(name string) []map[string]any {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out []map[string]any
	for _, r := range a.records {
		if r["event_name"] == name {
			out = append(out, r)
		}
	}
	return out
}

func TestActorLoopMultiTurnRealBCCAndSessionReuse(t *testing.T) {
	auditLog := &auditEventCollector{}
	ch := newBCCTestChannel("bot-1")
	h := newTestHarness()
	var turnWG sync.WaitGroup
	t.Cleanup(turnWG.Wait)
	h.onStartTurn = func(h *testHarness, inst bcn.Instance, peer bcn.Peer, session, turn map[any]any, streamID string) (map[string]any, error) {
		sid, _ := session["id"].(string)
		tid, _ := turn["id"].(string)
		pt, _ := session["provider_thread_id"].(string)
		h.mu.Lock()
		var env map[string]string
		for _, s := range h.sessions {
			if s.ID == sid {
				env = s.Environment
				break
			}
		}
		h.mu.Unlock()
		turnWG.Add(1)
		go func() {
			defer turnWG.Done()
			target := ".agent." + inst.Agent
			_ = peer.Send(target, "turn_event", streamID, map[string]any{
				"session_id": sid, "turn_id": tid, "provider": "codex",
				"provider_session_id": pt, "provider_turn_id": "pturn-" + tid,
				"payload": map[string]any{"type": "started", "event_name": "codex.turn.started"},
			})
			// Execute real bcc message check + send using the exact environment passed to start_session!
			out, errOut, code := runShim(t, inst.Workspace, env, "", "message", "check")
			if code != 0 || errOut != "" {
				t.Errorf("turn %s bcc message check failed: code=%d out=%q err=%q", tid, code, out, errOut)
				_ = peer.Send(target, "turn_event", streamID, map[string]any{
					"session_id": sid, "turn_id": tid, "provider": "codex",
					"payload": map[string]any{
						"type": "failed", "event_name": "test.bcc.failed",
						"failure": map[string]any{"reason": "execution", "message": fmt.Sprintf("check failed: %d %s", code, errOut)},
					},
				})
				_ = peer.Send(target, "turn_event", streamID, nil)
				return
			}
			_, errOut, code = runShim(t, inst.Workspace, env, "echo: "+strings.TrimSpace(out), "message", "send", "--target", "dm:@erin")
			if code != 0 || errOut != "" {
				t.Errorf("turn %s bcc message send failed: code=%d err=%q", tid, code, errOut)
				_ = peer.Send(target, "turn_event", streamID, map[string]any{
					"session_id": sid, "turn_id": tid, "provider": "codex",
					"payload": map[string]any{
						"type": "failed", "event_name": "test.bcc.failed",
						"failure": map[string]any{"reason": "execution", "message": fmt.Sprintf("send failed: %d %s", code, errOut)},
					},
				})
				_ = peer.Send(target, "turn_event", streamID, nil)
				return
			}
			_ = peer.Send(target, "turn_event", streamID, map[string]any{
				"session_id": sid, "turn_id": tid, "provider": "codex",
				"provider_session_id": pt, "provider_turn_id": "pturn-" + tid,
				"payload": map[string]any{
					"type": "usage.updated",
					"total": map[string]any{
						"input_tokens":        int64(120),
						"cached_input_tokens": int64(30),
						"output_tokens":       int64(45),
						"total_tokens":        int64(195),
					},
					"cost_usd": 0.05,
				},
			})
			_ = peer.Send(target, "turn_event", streamID, map[string]any{
				"session_id": sid, "turn_id": tid, "provider": "codex",
				"provider_session_id": pt, "provider_turn_id": "pturn-" + tid,
				"payload": map[string]any{"type": "completed", "event_name": "codex.turn.completed"},
			})
			_ = peer.Send(target, "turn_event", streamID, nil)
			h.mu.Lock()
			h.turnsDone++
			h.mu.Unlock()
		}()
		return []any{map[string]any{"ok": true}}[0].(map[string]any), nil
	}
	h.quotaFn = func() map[string]any {
		return map[string]any{
			"observed_at_ms": time.Now().UnixMilli(),
			"windows": []any{map[string]any{
				"name": "primary", "duration_minutes": int64(300), "remaining_pct": int64(88),
			}},
		}
	}

	socket, node, _, storeDB := startNodeDB(t, &memory{data: []byte(auditTapConfig)},
		auditLog.plugin(),
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(h.plugin("codex")),
	)
	node.SetNotice("maintenance", "Superseded maintenance notice.")
	node.SetNotice("maintenance", "Scheduled maintenance tonight at 02:00 UTC.")
	values := map[string]any{
		"name":    "Kana",
		"mode":    "session",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}
	if _, err := remote(socket, "agent-configuration", "add", values); err != nil {
		t.Fatal(err)
	}
	id := agentIDFor(t, socket)
	waitFor(t, ch.ready)

	// Turn 1
	now := time.Now().UnixMilli()
	m1 := uuid.NewV7().String()
	ch.bring(t, map[string]any{
		"id": m1, "provider_message_id": "p1", "channel_session_id": "dm-erin", "thread_id": "dm-erin",
		"target":              map[string]any{"kind": "dm", "thread_id": "dm:erin"},
		"target_presentation": map[string]any{"handle": "erin", "display_name": "Erin"},
		"sender":              map[string]any{"id": "u-erin", "name": "erin", "kind": "human"},
		"body":                "turn one hello", "occurred_at_ms": now, "received_at_ms": now,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	waitForTimeout(t, 30*time.Second, func() bool { return h.turnsFinished() >= 1 })

	// Turn 2 on same thread must reuse the exact same session!
	m2 := uuid.NewV7().String()
	ch.bring(t, map[string]any{
		"id": m2, "provider_message_id": "p2", "channel_session_id": "dm-erin", "thread_id": "dm-erin",
		"target":              map[string]any{"kind": "dm", "thread_id": "dm:erin"},
		"target_presentation": map[string]any{"handle": "erin", "display_name": "Erin"},
		"sender":              map[string]any{"id": "u-erin", "name": "erin", "kind": "human"},
		"body":                "turn two followup", "occurred_at_ms": now + 100, "received_at_ms": now + 100,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	waitForTimeout(t, 30*time.Second, func() bool { return h.turnsFinished() >= 2 })

	h.mu.Lock()
	sessions := append([]recordedSession(nil), h.sessions...)
	turns := append([]recordedTurn(nil), h.turns...)
	h.mu.Unlock()
	if len(sessions) != 1 {
		t.Fatalf("expected 1 reused session, got %d", len(sessions))
	}
	if len(turns) != 2 || turns[0].SessionID != turns[1].SessionID {
		t.Fatalf("expected 2 turns on same session, got %+v", turns)
	}
	if len(sessions[0].Instructions) != 1 || !strings.Contains(sessions[0].Instructions[0], "A.K.A Kana") {
		t.Fatalf("developer instructions missing agent/bot name: %v", sessions[0].Instructions)
	}
	if !strings.Contains(turns[0].InputText, "[inbox notice:\n") || !strings.Contains(turns[0].InputText, m1[:8]) {
		t.Fatalf("turn 1 input_text missing inbox notice: %q", turns[0].InputText)
	}
	if !strings.Contains(turns[0].InputText, "Scheduled maintenance tonight at 02:00 UTC.") {
		t.Fatalf("turn 1 input_text missing host notice: %q", turns[0].InputText)
	}
	if strings.Contains(turns[0].InputText, "Superseded maintenance notice.") {
		t.Fatalf("turn 1 input_text retained superseded host notice: %q", turns[0].InputText)
	}
	if strings.Contains(turns[1].InputText, "Scheduled maintenance tonight at 02:00 UTC.") {
		t.Fatalf("turn 2 unexpectedly repeated host notice: %q", turns[1].InputText)
	}
	// Verify capability was excluded from harness.session.requested audit payload.
	reqEvents := auditLog.byName("harness.session.requested")
	if len(reqEvents) != 1 {
		t.Fatalf("harness.session.requested count = %d, want 1", len(reqEvents))
	}
	if envMap, ok := reqEvents[0]["payload"].(map[string]any)["environment"].(map[string]any); ok {
		if _, leaked := envMap["BCN_COMMAND_CAPABILITY"]; leaked {
			t.Fatalf("BCN_COMMAND_CAPABILITY leaked into audit payload: %v", envMap)
		}
	}
	// Verify runtime_attempts persisted both turns.
	var attemptCount int
	if err := storeDB.QueryRow(`SELECT COUNT(*) FROM runtime_attempts`).Scan(&attemptCount); err != nil || attemptCount != 2 {
		t.Fatalf("runtime_attempts count = %d err=%v, want 2", attemptCount, err)
	}
	// Verify both replies reached channel via real bcc.
	ch.mu.Lock()
	sentBodies := append([]string(nil), ch.sentBodies...)
	ch.mu.Unlock()
	if len(sentBodies) != 2 || !strings.Contains(sentBodies[0], "turn one hello") || !strings.Contains(sentBodies[1], "turn two followup") {
		t.Fatalf("unexpected channel sends: %v", sentBodies)
	}

	// Verify agent-activity.agents reports usage, last event, channels, runtimes, and quota!
	waitFor(t, func() bool {
		actRes, err := remote(socket, "agent-activity", "agents")
		if err != nil {
			return false
		}
		byAgent, ok := actRes.(map[string]any)
		if !ok {
			return false
		}
		a, ok := byAgent[id].(map[string]any)
		if !ok {
			return false
		}
		u, _ := a["usage"].(map[string]any)
		return u != nil && u["input"] == int64(120) && u["output"] == int64(45) && u["cached"] == int64(30)
	})
	actRes, err := remote(socket, "agent-activity", "agents")
	if err != nil {
		t.Fatal(err)
	}
	a := actRes.(map[string]any)[id].(map[string]any)
	rts := a["runtimes"].([]any)
	if len(rts) != 1 {
		t.Fatalf("activity runtimes = %v", rts)
	}
	rt0 := rts[0].(map[string]any)
	if rt0["in_use"] != true || rt0["quota"] == nil {
		t.Fatalf("expected in_use=true and quota snapshot, got %+v", rt0)
	}
}

func TestActorLoopMidTurnSteering(t *testing.T) {
	auditLog := &auditEventCollector{}
	ch := newBCCTestChannel("bot-1")
	h := newTestHarness()
	turnStarted := make(chan struct{})
	releaseTurn := make(chan struct{})
	h.onStartTurn = func(h *testHarness, inst bcn.Instance, peer bcn.Peer, session, turn map[any]any, streamID string) (map[string]any, error) {
		sid, _ := session["id"].(string)
		tid, _ := turn["id"].(string)
		go func() {
			target := ".agent." + inst.Agent
			_ = peer.Send(target, "turn_event", streamID, map[string]any{
				"session_id": sid, "turn_id": tid, "provider": "codex",
				"payload": map[string]any{"type": "started", "event_name": "codex.turn.started"},
			})
			close(turnStarted)
			<-releaseTurn
			_ = peer.Send(target, "turn_event", streamID, map[string]any{
				"session_id": sid, "turn_id": tid, "provider": "codex",
				"payload": map[string]any{"type": "completed", "event_name": "codex.turn.completed"},
			})
			_ = peer.Send(target, "turn_event", streamID, nil)
			h.mu.Lock()
			h.turnsDone++
			h.mu.Unlock()
		}()
		return map[string]any{"ok": true}, nil
	}

	socket, _, _ := startNode(t, &memory{data: []byte(auditTapConfig)},
		auditLog.plugin(),
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(h.plugin("codex")),
	)
	if _, err := remote(socket, "agent-configuration", "add", map[string]any{
		"name": "SteerBot", "mode": "session",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ch.ready)

	now := time.Now().UnixMilli()
	ch.bring(t, map[string]any{
		"id": uuid.NewV7().String(), "provider_message_id": "sp1", "channel_session_id": "dm-s", "thread_id": "dm-s",
		"target": map[string]any{"kind": "dm", "thread_id": "dm:s"},
		"sender": map[string]any{"id": "u1", "name": "erin", "kind": "human"},
		"body":   "long task", "occurred_at_ms": now, "received_at_ms": now,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	select {
	case <-turnStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("turn did not start")
	}

	// Send mid-turn message 1; wait 1.5s (steer must NOT fire yet), then send mid-turn message 2
	// to reset the 3s quiet-period debounce window; wait 1.8s (3.3s since msg 1, 1.8s since msg 2,
	// steer STILL must NOT fire), then verify both messages coalesce into ONE steer_turn after 3s!
	midID1 := uuid.NewV7().String()
	ch.bring(t, map[string]any{
		"id": midID1, "provider_message_id": "sp2", "channel_session_id": "dm-s", "thread_id": "dm-s",
		"target": map[string]any{"kind": "dm", "thread_id": "dm:s"},
		"sender": map[string]any{"id": "u1", "name": "erin", "kind": "human"},
		"body":   "keep it brief", "occurred_at_ms": now + 100, "received_at_ms": now + 100,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	time.Sleep(1500 * time.Millisecond)
	if len(auditLog.byName("harness.turn.steer.accepted")) != 0 {
		t.Fatal("steer fired before 3s quiet period elapsed")
	}
	midID2 := uuid.NewV7().String()
	ch.bring(t, map[string]any{
		"id": midID2, "provider_message_id": "sp3", "channel_session_id": "dm-s", "thread_id": "dm-s",
		"target": map[string]any{"kind": "dm", "thread_id": "dm:s"},
		"sender": map[string]any{"id": "u1", "name": "erin", "kind": "human"},
		"body":   "also add examples", "occurred_at_ms": now + 1600, "received_at_ms": now + 1600,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	time.Sleep(1800 * time.Millisecond)
	if len(auditLog.byName("harness.turn.steer.accepted")) != 0 {
		t.Fatal("steer did not refresh 3s quiet period when second message arrived")
	}

	waitForTimeout(t, 15*time.Second, func() bool {
		return len(auditLog.byName("harness.turn.steer.accepted")) >= 1
	})
	close(releaseTurn)
	waitFor(t, func() bool { return h.turnsFinished() >= 1 })

	h.mu.Lock()
	steers := append([]string(nil), h.steers...)
	h.mu.Unlock()
	if len(steers) != 1 || !strings.Contains(steers[0], midID1[:8]) || !strings.Contains(steers[0], midID2[:8]) || strings.HasSuffix(steers[0], "\n]") {
		t.Fatalf("unexpected steer text: %q", steers)
	}
	// Steered message was consumed into the active turn, so no 2nd turn should start.
	time.Sleep(150 * time.Millisecond)
	h.mu.Lock()
	turnCount := len(h.turns)
	h.mu.Unlock()
	if turnCount != 1 {
		t.Fatalf("turnCount = %d, want 1", turnCount)
	}
}

func TestActorLoopApprovals(t *testing.T) {
	runCase := func(t *testing.T, sandbox, senderKind, senderID string, channelDecision map[string]any, wantDecision, wantReasonSubstr string, wantChannelCalls int) {
		t.Helper()
		auditLog := &auditEventCollector{}
		var chMu sync.Mutex
		chCalls := 0
		ch := &bcn.GoPlugin{
			Name: "telegram", Kind: bcn.KindChannel, Revision: "1",
			New: func(ctx context.Context, inst bcn.Instance, peer bcn.Peer) (bcn.Handler, error) {
				return &funcHandler{fn: func(ctx context.Context, cmd string, args []any) ([]any, error) {
					switch cmd {
					case "connect":
						return []any{map[string]any{"id": "bot-1", "name": "Bot"}}, nil
					case "request_approval":
						chMu.Lock()
						chCalls++
						chMu.Unlock()
						if channelDecision != nil {
							return []any{channelDecision}, nil
						}
						req := args[0].(map[any]any)["approval"].(map[any]any)
						return []any{map[string]any{
							"request_id": req["request_id"], "decision": "approved", "scope": "session",
						}}, nil
					case "turn":
						return nil, nil
					}
					return nil, nil
				}}, nil
			},
		}

		gotDecision := make(chan map[any]any, 1)
		h := newTestHarness()
		h.onStartTurn = func(h *testHarness, inst bcn.Instance, peer bcn.Peer, session, turn map[any]any, streamID string) (map[string]any, error) {
			sid, _ := session["id"].(string)
			tid, _ := turn["id"].(string)
			go func() {
				target := ".agent." + inst.Agent
				_ = peer.Send(target, "turn_event", streamID, map[string]any{
					"session_id": sid, "turn_id": tid, "provider": "codex",
					"payload": map[string]any{"type": "started", "event_name": "test.started"},
				})
				ans, err := peer.Call(context.Background(), target, "request_approval", map[string]any{
					"request_id":     "req-1",
					"session_id":     sid,
					"turn_id":        tid,
					"action":         "command_execution",
					"details":        map[string]any{"command": "echo hi"},
					"allowed_scopes": []any{"once", "session"},
				}, int64(5000))
				if err == nil && len(ans) > 0 {
					if m, ok := ans[0].(map[any]any); ok {
						gotDecision <- m
					}
				}
				_ = peer.Send(target, "turn_event", streamID, map[string]any{
					"session_id": sid, "turn_id": tid, "provider": "codex",
					"payload": map[string]any{"type": "completed", "event_name": "test.completed"},
				})
				_ = peer.Send(target, "turn_event", streamID, nil)
				h.mu.Lock()
				h.turnsDone++
				h.mu.Unlock()
			}()
			return map[string]any{"ok": true}, nil
		}

		// Need channel peer to send inbound.
		var chPeer bcn.Peer
		var chAgent string
		chWrap := &bcn.GoPlugin{
			Name: "telegram", Kind: bcn.KindChannel, Revision: "1",
			New: func(ctx context.Context, inst bcn.Instance, peer bcn.Peer) (bcn.Handler, error) {
				chMu.Lock()
				chPeer, chAgent = peer, inst.Agent
				chMu.Unlock()
				return ch.New(ctx, inst, peer)
			},
		}

		socket, _, _ := startNode(t, &memory{data: []byte(auditTapConfig)},
			auditLog.plugin(),
			bcn.WithPlugin(chWrap),
			bcn.WithPlugin(h.plugin("codex")),
		)
		if _, err := remote(socket, "agent-configuration", "add", map[string]any{
			"name": "ApproveBot", "mode": "session", "sandbox": sandbox,
			"channel": []any{map[string]any{"kind": "telegram"}},
			"harness": []any{map[string]any{"kind": "codex"}},
		}); err != nil {
			t.Fatal(err)
		}
		waitFor(t, func() bool { chMu.Lock(); defer chMu.Unlock(); return chPeer != nil })
		now := time.Now().UnixMilli()
		_ = chPeer.Send(".agent."+chAgent, "inbound", map[string]any{
			"id": uuid.NewV7().String(), "provider_message_id": "ap1", "channel_session_id": "dm-ap", "thread_id": "dm-ap",
			"target": map[string]any{"kind": "dm", "thread_id": "dm:ap"},
			"sender": map[string]any{"id": senderID, "name": "user", "kind": senderKind},
			"body":   "run cmd", "occurred_at_ms": now, "received_at_ms": now,
			"attachments": []any{}, "metadata": map[string]any{"review": "approved", "sender_kind": senderKind},
		})
		var res map[any]any
		select {
		case res = <-gotDecision:
		case <-time.After(5 * time.Second):
			t.Fatal("approval did not return")
		}
		waitFor(t, func() bool { return h.turnsFinished() >= 1 })
		if res["decision"] != wantDecision {
			t.Fatalf("decision = %v, want %s (full=%v)", res["decision"], wantDecision, res)
		}
		if wantReasonSubstr != "" && !strings.Contains(fmt.Sprint(res["reason"]), wantReasonSubstr) {
			t.Fatalf("reason = %v, want substring %q", res["reason"], wantReasonSubstr)
		}
		chMu.Lock()
		gotCalls := chCalls
		chMu.Unlock()
		if gotCalls != wantChannelCalls {
			t.Fatalf("channel approval calls = %d, want %d", gotCalls, wantChannelCalls)
		}
		waitFor(t, func() bool {
			return len(auditLog.byName("approval.requested")) == 1 && len(auditLog.byName("approval.decided")) == 1
		})
	}

	t.Run("human_channel_approval", func(t *testing.T) {
		runCase(t, "workspace-write", "human", "u-human", nil, "approved", "", 1)
	})
	t.Run("danger_full_access_auto_approves", func(t *testing.T) {
		runCase(t, "danger-full-access", "human", "u-human", nil, "approved", "Full-access", 0)
	})
	t.Run("non_human_rejected_with_template", func(t *testing.T) {
		runCase(t, "workspace-write", "agent", "u-bot", nil, "rejected", "No person can approve tool use here. Explain in your reply.", 0)
	})
	t.Run("mismatched_request_id_rejected", func(t *testing.T) {
		runCase(t, "workspace-write", "human", "u-human",
			map[string]any{"request_id": "wrong-id", "decision": "approved", "scope": "once"},
			"rejected", "could not be matched", 1)
	})
	t.Run("disallowed_scope_rejected", func(t *testing.T) {
		runCase(t, "workspace-write", "human", "u-human",
			map[string]any{"request_id": "req-1", "decision": "approved", "scope": "always"},
			"rejected", "scope is not supported", 1)
	})
}

type funcHandler struct {
	fn func(ctx context.Context, cmd string, args []any) ([]any, error)
}

func (f *funcHandler) Call(ctx context.Context, cmd string, args []any) ([]any, error) {
	return f.fn(ctx, cmd, args)
}
func (f *funcHandler) Close() error { return nil }

func TestActorLoopFailoverBanReconcileExpireAndPriorityReorder(t *testing.T) {
	auditLog := &auditEventCollector{}
	ch := newBCCTestChannel("bot-1")

	primary := newTestHarness()
	primary.onStartTurn = func(h *testHarness, inst bcn.Instance, peer bcn.Peer, session, turn map[any]any, streamID string) (map[string]any, error) {
		sid, _ := session["id"].(string)
		tid, _ := turn["id"].(string)
		h.mu.Lock()
		capSecret := ""
		for _, s := range h.sessions {
			if s.ID == sid {
				capSecret = s.Environment["BCN_COMMAND_CAPABILITY"]
			}
		}
		h.mu.Unlock()
		go func() {
			target := ".agent." + inst.Agent
			_ = peer.Send(target, "turn_event", streamID, map[string]any{
				"session_id": sid, "turn_id": tid, "provider": "primary",
				"payload": map[string]any{
					"type":       "failed",
					"event_name": "primary.failed",
					"failure": map[string]any{
						"reason":               "execution",
						"message":              "exploded with secret=" + capSecret,
						"needs_reconciliation": false,
					},
				},
			})
			_ = peer.Send(target, "turn_event", streamID, nil)
		}()
		return map[string]any{"ok": true}, nil
	}

	secondary := newTestHarness()
	disconnectedOnce := false
	secondary.onStartTurn = func(h *testHarness, inst bcn.Instance, peer bcn.Peer, session, turn map[any]any, streamID string) (map[string]any, error) {
		sid, _ := session["id"].(string)
		tid, _ := turn["id"].(string)
		h.mu.Lock()
		doDrop := !disconnectedOnce
		disconnectedOnce = true
		h.mu.Unlock()
		go func() {
			target := ".agent." + inst.Agent
			_ = peer.Send(target, "turn_event", streamID, map[string]any{
				"session_id": sid, "turn_id": tid, "provider": "secondary",
				"payload": map[string]any{"type": "started", "event_name": "secondary.started"},
			})
			if doDrop {
				// Drop stream without terminal event -> forces reconcile_session!
				_ = peer.Send(target, "turn_event", streamID, nil)
				return
			}
			_ = peer.Send(target, "turn_event", streamID, map[string]any{
				"session_id": sid, "turn_id": tid, "provider": "secondary",
				"payload": map[string]any{"type": "completed", "event_name": "secondary.completed"},
			})
			_ = peer.Send(target, "turn_event", streamID, nil)
			h.mu.Lock()
			h.turnsDone++
			h.mu.Unlock()
		}()
		return map[string]any{"ok": true}, nil
	}
	secondary.onReconcile = func(h *testHarness, inst bcn.Instance, peer bcn.Peer, session, turn map[any]any, streamID string, hasApproval bool) (map[string]any, error) {
		sid, _ := session["id"].(string)
		tid, _ := turn["id"].(string)
		go func() {
			target := ".agent." + inst.Agent
			_ = peer.Send(target, "turn_event", streamID, map[string]any{
				"session_id": sid, "turn_id": tid, "provider": "secondary",
				"payload": map[string]any{"type": "completed", "event_name": "secondary.recovered"},
			})
			_ = peer.Send(target, "turn_event", streamID, nil)
			h.mu.Lock()
			h.turnsDone++
			h.mu.Unlock()
		}()
		return map[string]any{
			"status": "confirmed",
			"value":  map[string]any{"session": session, "has_stream": true},
		}, nil
	}

	socket, _, _ := startNode(t, &memory{data: []byte(auditTapConfig)},
		auditLog.plugin(),
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(primary.plugin("primary")),
		bcn.WithPlugin(secondary.plugin("secondary")),
	)
	if _, err := remote(socket, "agent-configuration", "add", map[string]any{
		"name": "FailoverBot", "mode": "session",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "primary"}, map[string]any{"kind": "secondary"}},
	}); err != nil {
		t.Fatal(err)
	}
	id := agentIDFor(t, socket)
	waitFor(t, ch.ready)

	now := time.Now().UnixMilli()
	ch.bring(t, map[string]any{
		"id": uuid.NewV7().String(), "provider_message_id": "f1", "channel_session_id": "dm-f", "thread_id": "dm-f",
		"target": map[string]any{"kind": "dm", "thread_id": "dm:f"},
		"sender": map[string]any{"id": "u1", "name": "erin", "kind": "human"},
		"body":   "failover test", "occurred_at_ms": now, "received_at_ms": now,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	// Primary fails -> banned -> failover to secondary -> secondary drops stream -> reconciles & completes!
	waitForTimeout(t, 20*time.Second, func() bool { return secondary.turnsFinished() >= 1 })

	bannedEvents := auditLog.byName("harness.pool.banned")
	if len(bannedEvents) != 1 || bannedEvents[0]["payload"].(map[string]any)["fallback"] != "secondary:0" {
		t.Fatalf("unexpected banned events: %+v", bannedEvents)
	}
	secondary.mu.Lock()
	reconciles := secondary.reconciles
	secSess1 := secondary.sessions[0].ID
	secondary.mu.Unlock()
	if reconciles < 1 {
		t.Fatalf("expected reconcile_session call on dropped stream, got %d", reconciles)
	}

	// Verify harness_expire forces a fresh session on the next turn!
	if err := secondary.expire(id, secSess1); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	ch.bring(t, map[string]any{
		"id": uuid.NewV7().String(), "provider_message_id": "f2", "channel_session_id": "dm-f", "thread_id": "dm-f",
		"target": map[string]any{"kind": "dm", "thread_id": "dm:f"},
		"sender": map[string]any{"id": "u1", "name": "erin", "kind": "human"},
		"body":   "after expire", "occurred_at_ms": now + 100, "received_at_ms": now + 100,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	waitFor(t, func() bool { return secondary.turnsFinished() >= 2 })
	secondary.mu.Lock()
	secSessions := len(secondary.sessions)
	secStartCount := secondary.startCount
	secondary.mu.Unlock()
	if secSessions != 2 {
		t.Fatalf("expected fresh session after expire, got %d sessions", secSessions)
	}

	// Reordering harnesses with identical options updates priority in place WITHOUT restarting!
	if _, err := remote(socket, "agent-configuration", "edit", "FailoverBot", map[string]any{
		"name": "FailoverBot", "mode": "session",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "secondary"}, map[string]any{"kind": "primary"}},
	}); err != nil {
		t.Fatal(err)
	}
	secondary.mu.Lock()
	afterReorderStartCount := secondary.startCount
	secondary.mu.Unlock()
	if afterReorderStartCount != secStartCount {
		t.Fatalf("priority reorder restarted harness: before=%d after=%d", secStartCount, afterReorderStartCount)
	}
}

func TestActorLoopAllFailReportsErrorFeedbackRedacted(t *testing.T) {
	ch := newBCCTestChannel("bot-1")
	h := newTestHarness()
	var leakedSecret string
	h.onStartTurn = func(h *testHarness, inst bcn.Instance, peer bcn.Peer, session, turn map[any]any, streamID string) (map[string]any, error) {
		sid, _ := session["id"].(string)
		tid, _ := turn["id"].(string)
		h.mu.Lock()
		for _, s := range h.sessions {
			if s.ID == sid {
				leakedSecret = s.Environment["BCN_COMMAND_CAPABILITY"]
			}
		}
		secret := leakedSecret
		h.mu.Unlock()
		go func() {
			target := ".agent." + inst.Agent
			_ = peer.Send(target, "turn_event", streamID, map[string]any{
				"session_id": sid, "turn_id": tid, "provider": "codex",
				"payload": map[string]any{
					"type":       "failed",
					"event_name": "codex.failed",
					"failure": map[string]any{
						"reason":               "execution",
						"message":              "crash token=" + secret,
						"needs_reconciliation": false,
					},
				},
			})
			_ = peer.Send(target, "turn_event", streamID, nil)
		}()
		return map[string]any{"ok": true}, nil
	}

	socket, _, _ := startNode(t, &memory{},
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(h.plugin("codex")),
	)
	if _, err := remote(socket, "agent-configuration", "add", map[string]any{
		"name": "ErrBot", "mode": "session",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ch.ready)

	now := time.Now().UnixMilli()
	ch.bring(t, map[string]any{
		"id": uuid.NewV7().String(), "provider_message_id": "e1", "channel_session_id": "dm-e", "thread_id": "dm-e",
		"target": map[string]any{"kind": "dm", "thread_id": "dm:e"},
		"sender": map[string]any{"id": "u1", "name": "erin", "kind": "human"},
		"body":   "fail please", "occurred_at_ms": now, "received_at_ms": now,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	waitForTimeout(t, 20*time.Second, func() bool {
		ch.mu.Lock()
		defer ch.mu.Unlock()
		return len(ch.sentBodies) >= 1
	})
	ch.mu.Lock()
	body := ch.sentBodies[0]
	ch.mu.Unlock()
	if body != "Execution failed: crash token=<redacted>" {
		t.Fatalf("error feedback = %q, want redacted failure message", body)
	}
	if leakedSecret != "" && strings.Contains(body, leakedSecret) {
		t.Fatalf("capability secret leaked in channel error feedback!")
	}
}

func TestActorLoopIdleTimeoutAndBackgroundDeferral(t *testing.T) {
	ch := newBCCTestChannel("bot-1")
	h := newTestHarness()
	h.bgBusy = true

	socket, node, _ := startNode(t, &memory{},
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(h.plugin("codex")),
	)
	node.SetNotice("maintenance", "Actor-scoped maintenance notice.")
	if _, err := remote(socket, "agent-configuration", "add", map[string]any{
		"name": "IdleBot", "mode": "session", "idle_timeout": 0.25,
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ch.ready)

	now := time.Now().UnixMilli()
	ch.bring(t, map[string]any{
		"id": uuid.NewV7().String(), "provider_message_id": "i1", "channel_session_id": "dm-i", "thread_id": "dm-i",
		"target": map[string]any{"kind": "dm", "thread_id": "dm:i"},
		"sender": map[string]any{"id": "u1", "name": "erin", "kind": "human"},
		"body":   "start bg", "occurred_at_ms": now, "received_at_ms": now,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	waitFor(t, func() bool { return h.turnsFinished() >= 1 })

	// While has_background_job is true, session MUST NOT be closed across the idle timeout!
	time.Sleep(450 * time.Millisecond)
	h.mu.Lock()
	stoppedWhileBusy := len(h.stopped)
	h.bgBusy = false
	h.mu.Unlock()
	if stoppedWhileBusy != 0 {
		t.Fatalf("session closed while background job active: stopped=%d", stoppedWhileBusy)
	}

	// Once background job clears, next idle expiry closes the session!
	waitFor(t, func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return len(h.stopped) >= 1
	})

	// Repeating the same notice text is a no-op, and a new session after idle expiry
	// must NOT re-announce an already-consumed notice.
	node.SetNotice("maintenance", "Actor-scoped maintenance notice.")
	ch.bring(t, map[string]any{
		"id": uuid.NewV7().String(), "provider_message_id": "i2", "channel_session_id": "dm-i", "thread_id": "dm-i",
		"target": map[string]any{"kind": "dm", "thread_id": "dm:i"},
		"sender": map[string]any{"id": "u1", "name": "erin", "kind": "human"},
		"body":   "after idle", "occurred_at_ms": now + 500, "received_at_ms": now + 500,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	waitFor(t, func() bool { return h.turnsFinished() >= 2 })

	// Updating the same key with new text delivers the new notice on the next turn.
	node.SetNotice("maintenance", "Actor-scoped maintenance notice v2.")
	ch.bring(t, map[string]any{
		"id": uuid.NewV7().String(), "provider_message_id": "i3", "channel_session_id": "dm-i", "thread_id": "dm-i",
		"target": map[string]any{"kind": "dm", "thread_id": "dm:i"},
		"sender": map[string]any{"id": "u1", "name": "erin", "kind": "human"},
		"body":   "after update", "occurred_at_ms": now + 600, "received_at_ms": now + 600,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	waitFor(t, func() bool { return h.turnsFinished() >= 3 })

	h.mu.Lock()
	turns := append([]recordedTurn(nil), h.turns...)
	h.mu.Unlock()
	if len(turns) != 3 || turns[0].SessionID == turns[1].SessionID {
		t.Fatalf("expected 3 turns across 2 distinct sessions, got %+v", turns)
	}
	if !strings.Contains(turns[0].InputText, "Actor-scoped maintenance notice.") {
		t.Fatalf("turn 1 missing initial host notice: %q", turns[0].InputText)
	}
	if strings.Contains(turns[1].InputText, "Actor-scoped maintenance notice.") {
		t.Fatalf("turn 2 after idle expiry unexpectedly repeated consumed host notice: %q", turns[1].InputText)
	}
	if !strings.Contains(turns[2].InputText, "Actor-scoped maintenance notice v2.") {
		t.Fatalf("turn 3 missing updated host notice: %q", turns[2].InputText)
	}
}

func TestLuaHarnessPluginSandboxCallbacks(t *testing.T) {
	// Real sandboxed Lua harness plugin with strict deny-all host_api grant:
	// verifies sandbox allows turn_event, request_approval, and harness_expire to .agent.<id>.
	const luaHarness = `
local bcn = require "bcn"
local sessions = {}
bcn.start {
	start = function(input, options)
		return { quota = false }
	end,
	start_session = function(req)
		sessions[req.id] = req
		return { status = "confirmed", value = { id = req.id, provider_thread_id = "lua-" .. req.id } }
	end,
	start_turn = function(session, turn, stream_id)
		bcn.fork(function()
			local target = ".agent." .. bcn.instance.agent
			bcn.send(target, "turn_event", stream_id, {
				session_id = session.id, turn_id = turn.id, provider = "lua-harness",
				payload = { type = "started", event_name = "lua.started" },
			})
			local dec = bcn.call(target, "request_approval", {
				request_id = "lua-req-1", session_id = session.id, turn_id = turn.id,
				action = "command_execution", details = {}, allowed_scopes = { "once" },
			}, 5000)
			if dec.decision ~= "approved" then
				error("expected approved")
			end
			bcn.send(target, "harness_expire", session.id)
			bcn.send(target, "turn_event", stream_id, {
				session_id = session.id, turn_id = turn.id, provider = "lua-harness",
				payload = { type = "completed", event_name = "lua.completed" },
			})
			bcn.send(target, "turn_event", stream_id, nil)
		end)
		return { ok = true }
	end,
	has_background_job = function() return false end,
	stop_session = function(session)
		sessions[session.id] = nil
		return { status = "confirmed", value = session }
	end,
	close_turn = function() end,
}
`
	type grantedLua struct {
		*bcn.LuaPlugin
	}
	auditLog := &auditEventCollector{}
	ch := newBCCTestChannel("bot-1")
	lp := &bcn.LuaPlugin{
		Manifest: bcn.Manifest{Name: "lua-harness", Version: "0.4.0", Kind: bcn.KindHarness, Main: "main.lua"},
		Files:    fstest.MapFS{"main.lua": {Data: []byte(luaHarness)}},
		Revision: "1",
	}
	// Wrap with a strict Granter that denies all Call() calls — only sandbox's built-in
	// harness callbacks (turn_event, request_approval, harness_expire) to .agent.<id> pass!
	strict := &strictHarnessPlugin{LuaPlugin: lp}
	socket, _, _ := startNode(t, &memory{data: []byte(auditTapConfig)},
		auditLog.plugin(),
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(strict),
	)
	if _, err := remote(socket, "agent-configuration", "add", map[string]any{
		"name": "LuaBot", "mode": "session", "sandbox": "danger-full-access",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "lua-harness"}},
	}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ch.ready)

	now := time.Now().UnixMilli()
	ch.bring(t, map[string]any{
		"id": uuid.NewV7().String(), "provider_message_id": "l1", "channel_session_id": "dm-l", "thread_id": "dm-l",
		"target": map[string]any{"kind": "dm", "thread_id": "dm:l"},
		"sender": map[string]any{"id": "u1", "name": "erin", "kind": "human"},
		"body":   "hello lua", "occurred_at_ms": now, "received_at_ms": now,
		"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
	})
	waitFor(t, func() bool {
		return len(auditLog.byName("harness.completed")) >= 1 && len(auditLog.byName("approval.decided")) >= 1
	})
	// Suppress unused import lint if runtime/filepath/os/messages/ipc not all used here
	_ = runtime.GOOS
	_ = filepath.Separator
	_ = os.PathSeparator
	_ = messages.Inbound
	_ = ipc.Request{}
}

type strictHarnessPlugin struct {
	*bcn.LuaPlugin
}

func (p *strictHarnessPlugin) Grant(bcn.Instance) (bcn.Grant, error) { return denyAllGrant{}, nil }

type denyAllGrant struct{}

func (denyAllGrant) Module(name string) error { return fmt.Errorf("denied module %s", name) }
func (denyAllGrant) Dial(bcn.Endpoint) error  { return fmt.Errorf("denied dial") }
func (denyAllGrant) Exec(bcn.Command) error   { return fmt.Errorf("denied exec") }
func (denyAllGrant) Read(path string) error   { return fmt.Errorf("denied read %s", path) }
func (denyAllGrant) Write(path string) (string, error) {
	return "", fmt.Errorf("denied write %s", path)
}
func (denyAllGrant) Call(svc, method string) error {
	return fmt.Errorf("denied call %s.%s", svc, method)
}
func (denyAllGrant) Env(field string) error { return fmt.Errorf("denied env %s", field) }

func TestActorLoopSandboxChangeCancelUnavailableRedactionAndScopePartition(t *testing.T) {
	t.Run("sandbox_policy_change_recreates_session", func(t *testing.T) {
		ch := newBCCTestChannel("bot-1")
		h := newTestHarness()
		socket, _, _ := startNode(t, &memory{}, bcn.WithPlugin(ch.plugin("telegram")), bcn.WithPlugin(h.plugin("codex")))
		if _, err := remote(socket, "agent-configuration", "add", map[string]any{
			"name": "SandboxBot", "mode": "session", "sandbox": "danger-full-access",
			"channel": []any{map[string]any{"kind": "telegram"}},
			"harness": []any{map[string]any{"kind": "codex"}},
		}); err != nil {
			t.Fatal(err)
		}
		waitFor(t, ch.ready)

		now := time.Now().UnixMilli()
		ch.bring(t, map[string]any{
			"id": uuid.NewV7().String(), "provider_message_id": "sb1", "channel_session_id": "dm-sb", "thread_id": "dm-sb",
			"target": map[string]any{"kind": "dm", "thread_id": "dm:sb"},
			"sender": map[string]any{"id": "u1", "name": "erin", "kind": "human"},
			"body":   "first", "occurred_at_ms": now, "received_at_ms": now,
			"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
		})
		waitFor(t, func() bool { return h.turnsFinished() >= 1 })

		// Edit sandbox from danger-full-access to workspace-write without touching harness options.
		if _, err := remote(socket, "agent-configuration", "edit", "SandboxBot", map[string]any{
			"name": "SandboxBot", "mode": "session", "sandbox": "workspace-write",
			"channel": []any{map[string]any{"kind": "telegram"}},
			"harness": []any{map[string]any{"kind": "codex"}},
		}); err != nil {
			t.Fatal(err)
		}
		ch.bring(t, map[string]any{
			"id": uuid.NewV7().String(), "provider_message_id": "sb2", "channel_session_id": "dm-sb", "thread_id": "dm-sb",
			"target": map[string]any{"kind": "dm", "thread_id": "dm:sb"},
			"sender": map[string]any{"id": "u1", "name": "erin", "kind": "human"},
			"body":   "second", "occurred_at_ms": now + 100, "received_at_ms": now + 100,
			"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
		})
		waitFor(t, func() bool { return h.turnsFinished() >= 2 })

		h.mu.Lock()
		sessions := append([]recordedSession(nil), h.sessions...)
		h.mu.Unlock()
		if len(sessions) != 2 || sessions[0].SandboxPolicy != "danger-full-access" || sessions[1].SandboxPolicy != "workspace-write" {
			t.Fatalf("expected session recreated on sandbox change, got %+v", sessions)
		}
	})

	t.Run("stop_during_start_turn_does_not_hang_on_stream", func(t *testing.T) {
		ch := newBCCTestChannel("bot-1")
		h := newTestHarness()
		inStartTurn := make(chan struct{})
		releaseStartTurn := make(chan struct{})
		h.onStartTurn = func(h *testHarness, inst bcn.Instance, peer bcn.Peer, session, turn map[any]any, streamID string) (map[string]any, error) {
			close(inStartTurn)
			<-releaseStartTurn
			// Deliberately never push turn_event — if consume() fails to check cancellation first, remove() hangs!
			return map[string]any{"ok": true}, nil
		}
		socket, _, _ := startNode(t, &memory{}, bcn.WithPlugin(ch.plugin("telegram")), bcn.WithPlugin(h.plugin("codex")))
		added, err := remote(socket, "agent-configuration", "add", map[string]any{
			"name": "CancelBot", "mode": "session",
			"channel": []any{map[string]any{"kind": "telegram"}},
			"harness": []any{map[string]any{"kind": "codex"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		id := added.(map[string]any)["id"].(string)
		waitFor(t, ch.ready)

		now := time.Now().UnixMilli()
		ch.bring(t, map[string]any{
			"id": uuid.NewV7().String(), "provider_message_id": "c1", "channel_session_id": "dm-c", "thread_id": "dm-c",
			"target": map[string]any{"kind": "dm", "thread_id": "dm:c"},
			"sender": map[string]any{"id": "u1", "name": "erin", "kind": "human"},
			"body":   "cancel me", "occurred_at_ms": now, "received_at_ms": now,
			"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
		})
		select {
		case <-inStartTurn:
		case <-time.After(5 * time.Second):
			t.Fatal("start_turn did not start")
		}
		removed := make(chan error, 1)
		go func() {
			_, err := remote(socket, "agent-configuration", "remove", id)
			removed <- err
		}()
		time.Sleep(100 * time.Millisecond)
		close(releaseStartTurn)
		select {
		case err := <-removed:
			if err != nil {
				t.Fatalf("remove failed: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("remove hung waiting on cancelled stream")
		}
	})

	t.Run("unavailable_audit_redacts_capability", func(t *testing.T) {
		auditLog := &auditEventCollector{}
		ch := newBCCTestChannel("bot-1")
		h := newTestHarness()
		h.onStartTurn = func(h *testHarness, inst bcn.Instance, peer bcn.Peer, session, turn map[any]any, streamID string) (map[string]any, error) {
			h.mu.Lock()
			capSecret := ""
			if len(h.sessions) > 0 {
				capSecret = h.sessions[0].Environment["BCN_COMMAND_CAPABILITY"]
			}
			h.mu.Unlock()
			return map[string]any{"unavailable": true, "message": "dead cap=" + capSecret}, nil
		}
		socket, _, _ := startNode(t, &memory{data: []byte(auditTapConfig)},
			auditLog.plugin(),
			bcn.WithPlugin(ch.plugin("telegram")),
			bcn.WithPlugin(h.plugin("codex")),
		)
		if _, err := remote(socket, "agent-configuration", "add", map[string]any{
			"name": "RedactUnavailBot", "mode": "session",
			"channel": []any{map[string]any{"kind": "telegram"}},
			"harness": []any{map[string]any{"kind": "codex"}},
		}); err != nil {
			t.Fatal(err)
		}
		waitFor(t, ch.ready)

		now := time.Now().UnixMilli()
		ch.bring(t, map[string]any{
			"id": uuid.NewV7().String(), "provider_message_id": "u1", "channel_session_id": "dm-u", "thread_id": "dm-u",
			"target": map[string]any{"kind": "dm", "thread_id": "dm:u"},
			"sender": map[string]any{"id": "u1", "name": "erin", "kind": "human"},
			"body":   "trigger unavailable", "occurred_at_ms": now, "received_at_ms": now,
			"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
		})
		waitForTimeout(t, 15*time.Second, func() bool {
			return len(auditLog.byName("harness.turn.unavailable")) >= 1
		})
		h.mu.Lock()
		secret := h.sessions[0].Environment["BCN_COMMAND_CAPABILITY"]
		h.mu.Unlock()
		for _, ev := range auditLog.byName("harness.turn.unavailable") {
			raw, _ := json.Marshal(ev)
			if secret == "" || strings.Contains(string(raw), secret) {
				t.Fatalf("capability leaked in harness.turn.unavailable audit: %s", string(raw))
			}
			failMsg := ev["payload"].(map[string]any)["failure"].(map[string]any)["message"]
			errMsg := ev["error"].(map[string]any)["message"]
			if failMsg != "dead cap=<redacted>" || errMsg != "dead cap=<redacted>" {
				t.Fatalf("expected redacted unavailable message, got fail=%v err=%v", failMsg, errMsg)
			}
		}
	})

	t.Run("multi_scope_batches_stay_partitioned", func(t *testing.T) {
		dbAlpha, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
		dbBeta, _ := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
		resolver := tenantResolver{dbs: map[string]*sql.DB{"alpha": dbAlpha, "beta": dbBeta}}

		home, err := os.MkdirTemp("", "bcn-scope-part")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.RemoveAll(home) })
		ch := newBCCTestChannel("bot-mt")
		h := newTestHarness()
		firstStarted := make(chan struct{})
		releaseFirst := make(chan struct{})
		var mu sync.Mutex
		startedCount := 0
		h.onStartTurn = func(h *testHarness, inst bcn.Instance, peer bcn.Peer, session, turn map[any]any, streamID string) (map[string]any, error) {
			sid, _ := session["id"].(string)
			tid, _ := turn["id"].(string)
			mu.Lock()
			turnIdx := startedCount
			startedCount++
			mu.Unlock()
			go func() {
				if turnIdx == 0 {
					close(firstStarted)
					<-releaseFirst
				}
				target := ".agent." + inst.Agent
				_ = peer.Send(target, "turn_event", streamID, map[string]any{
					"session_id": sid, "turn_id": tid, "provider": "codex",
					"payload": map[string]any{"type": "started", "event_name": "codex.turn.started"},
				})
				_ = peer.Send(target, "turn_event", streamID, map[string]any{
					"session_id": sid, "turn_id": tid, "provider": "codex",
					"payload": map[string]any{"type": "completed", "event_name": "codex.turn.completed"},
				})
				_ = peer.Send(target, "turn_event", streamID, nil)
				h.mu.Lock()
				h.turnsDone++
				h.mu.Unlock()
			}()
			return map[string]any{"ok": true}, nil
		}

		node, err := bcn.New(
			bcn.WithHome(home),
			bcn.WithConfigSource(&memory{}),
			bcn.WithDatabase(resolver, dialect),
			bcn.WithBackgroundMetadata(func(job string) []map[string]string {
				return []map[string]string{{"tenant": "alpha"}, {"tenant": "beta"}}
			}),
			bcn.WithPlugin(ch.plugin("telegram")),
			bcn.WithPlugin(h.plugin("codex")),
		)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(func() { cancel(); _ = node.Close() })
		go node.Run(ctx)
		socket := ipc.Endpoint(home)
		waitFor(t, func() bool { _, err := remote(socket, "agent-configuration", "list"); return err == nil })

		if _, err := remote(socket, "agent-configuration", "add", map[string]any{
			"name": "MultiScope", "mode": "dangerous_individual",
			"channel": []any{map[string]any{"kind": "telegram"}},
			"harness": []any{map[string]any{"kind": "codex"}},
		}); err != nil {
			t.Fatal(err)
		}
		waitFor(t, ch.ready)

		now := time.Now().UnixMilli()
		mAlpha := uuid.NewV7().String()
		mBeta := uuid.NewV7().String()
		mAlpha2 := uuid.NewV7().String()
		ch.bring(t, map[string]any{
			"id": mAlpha, "provider_message_id": "ma1", "channel_session_id": "s-a", "thread_id": "s-a",
			"target": map[string]any{"kind": "dm", "thread_id": "dm:a"},
			"sender": map[string]any{"id": "u1", "name": "alice", "kind": "human"},
			"body":   "alpha 1", "occurred_at_ms": now, "received_at_ms": now,
			"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
			"channel_metadata": map[string]any{"tenant": "alpha"},
		})
		select {
		case <-firstStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("first turn did not start")
		}
		// Queue both beta and a second alpha notification while turn 1 is active, then release turn 1.
		ch.bring(t, map[string]any{
			"id": mBeta, "provider_message_id": "mb1", "channel_session_id": "s-b", "thread_id": "s-b",
			"target": map[string]any{"kind": "dm", "thread_id": "dm:b"},
			"sender": map[string]any{"id": "u2", "name": "bob", "kind": "human"},
			"body":   "beta 1", "occurred_at_ms": now + 10, "received_at_ms": now + 10,
			"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
			"channel_metadata": map[string]any{"tenant": "beta"},
		})
		ch.bring(t, map[string]any{
			"id": mAlpha2, "provider_message_id": "ma2", "channel_session_id": "s-a", "thread_id": "s-a",
			"target": map[string]any{"kind": "dm", "thread_id": "dm:a"},
			"sender": map[string]any{"id": "u1", "name": "alice", "kind": "human"},
			"body":   "alpha 2", "occurred_at_ms": now + 20, "received_at_ms": now + 20,
			"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
			"channel_metadata": map[string]any{"tenant": "alpha"},
		})
		waitFor(t, func() bool {
			var b, a2 string
			_ = dbBeta.QueryRow(dialect.Rebind(`SELECT message_id FROM messages WHERE message_id = ?`), mBeta).Scan(&b)
			_ = dbAlpha.QueryRow(dialect.Rebind(`SELECT message_id FROM messages WHERE message_id = ?`), mAlpha2).Scan(&a2)
			return b == mBeta && a2 == mAlpha2
		})
		close(releaseFirst)
		// Turn 2 must handle beta and turn 3 must handle alpha 2 separately (or vice-versa, never merged into one scope!).
		waitForTimeout(t, 15*time.Second, func() bool { return h.turnsFinished() >= 3 })
		h.mu.Lock()
		turns := append([]recordedTurn(nil), h.turns...)
		h.mu.Unlock()
		sawAlpha, sawBeta := 0, 0
		alphaSessions := map[string]bool{}
		betaSessions := map[string]bool{}
		for _, turn := range turns {
			switch turn.Scope["tenant"] {
			case "alpha":
				sawAlpha++
				alphaSessions[turn.SessionID] = true
			case "beta":
				sawBeta++
				betaSessions[turn.SessionID] = true
			}
		}
		if sawAlpha < 2 || sawBeta < 1 {
			t.Fatalf("expected partitioned turns across alpha and beta scopes, got %+v", turns)
		}
		if len(alphaSessions) != 1 || len(betaSessions) != 1 {
			t.Fatalf("expected one persistent session per scope: alpha=%v beta=%v", alphaSessions, betaSessions)
		}
		for sid := range alphaSessions {
			if betaSessions[sid] {
				t.Fatalf("alpha and beta scopes must not share runtime session %q", sid)
			}
		}
	})
}

func TestMultiScopeSameThreadConcurrentSessionsAndBCC(t *testing.T) {
	dbAlpha, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	dbBeta, _ := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	resolver := tenantResolver{dbs: map[string]*sql.DB{"alpha": dbAlpha, "beta": dbBeta}}

	home, err := os.MkdirTemp("", "bcn-same-thread")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	ch := newBCCTestChannel("bot-shared")
	h := newTestHarness()

	bothStarted := make(chan struct{})
	var startedCount atomic.Int32
	var checkMu sync.Mutex
	checkByTenant := map[string]string{}
	sessionByTenant := map[string]string{}
	capByTenant := map[string]string{}

	h.onStartTurn = func(h *testHarness, inst bcn.Instance, peer bcn.Peer, session, turn map[any]any, streamID string) (map[string]any, error) {
		sid, _ := session["id"].(string)
		tid, _ := turn["id"].(string)
		h.mu.Lock()
		var env map[string]string
		var tenant string
		for _, s := range h.sessions {
			if s.ID == sid {
				env = s.Environment
				tenant = s.Scope["tenant"]
				break
			}
		}
		h.mu.Unlock()
		go func() {
			target := ".agent." + inst.Agent
			_ = peer.Send(target, "turn_event", streamID, map[string]any{
				"session_id": sid, "turn_id": tid, "provider": "codex",
				"payload": map[string]any{"type": "started", "event_name": "codex.turn.started"},
			})
			// Barrier: both scopes must be active simultaneously on the same thread_id!
			if startedCount.Add(1) == 2 {
				close(bothStarted)
			}
			select {
			case <-bothStarted:
			case <-time.After(10 * time.Second):
				t.Errorf("tenant %s timed out waiting for concurrent peer turn", tenant)
				return
			}
			out, errOut, code := runShim(t, inst.Workspace, env, "", "message", "check")
			if code != 0 || errOut != "" {
				t.Errorf("tenant %s bcc message check failed: code=%d out=%q err=%q", tenant, code, out, errOut)
			}
			_, sendErr, sendCode := runShim(t, inst.Workspace, env, "reply-for-"+tenant, "message", "send", "--target", "dm:@user")
			if sendCode != 0 || sendErr != "" {
				t.Errorf("tenant %s bcc message send failed: code=%d err=%q", tenant, sendCode, sendErr)
			}
			checkMu.Lock()
			checkByTenant[tenant] = out
			sessionByTenant[tenant] = sid
			capByTenant[tenant] = env["BCN_COMMAND_CAPABILITY"]
			checkMu.Unlock()

			_ = peer.Send(target, "turn_event", streamID, map[string]any{
				"session_id": sid, "turn_id": tid, "provider": "codex",
				"payload": map[string]any{"type": "completed", "event_name": "codex.turn.completed"},
			})
			_ = peer.Send(target, "turn_event", streamID, nil)
			h.mu.Lock()
			h.turnsDone++
			h.mu.Unlock()
		}()
		return map[string]any{"ok": true}, nil
	}

	node, err := bcn.New(
		bcn.WithHome(home),
		bcn.WithConfigSource(&memory{}),
		bcn.WithDatabase(resolver, dialect),
		bcn.WithBackgroundMetadata(func(string) []map[string]string {
			return []map[string]string{{"tenant": "alpha"}, {"tenant": "beta"}}
		}),
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(h.plugin("codex")),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() { cancel(); _ = node.Close() })
	go func() { _ = node.Run(ctx) }()
	socket := ipc.Endpoint(home)
	waitFor(t, func() bool { _, err := remote(socket, "agent-configuration", "list"); return err == nil })

	if _, err := remote(socket, "agent-configuration", "add", map[string]any{
		"name": "SameThreadMT", "mode": "session",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ch.ready)

	now := time.Now().UnixMilli()
	// Both tenants deliver to the exact same channel_session_id & thread_id ("shared-dm").
	for _, tenant := range []string{"alpha", "beta"} {
		ch.bring(t, map[string]any{
			"id": uuid.NewV7().String(), "provider_message_id": "pm-" + tenant,
			"channel_session_id": "shared-dm", "thread_id": "shared-dm",
			"target":              map[string]any{"kind": "dm", "thread_id": "dm:shared"},
			"target_presentation": map[string]any{"handle": "user"},
			"sender":              map[string]any{"id": "u1", "name": "user", "kind": "human"},
			"body":                "secret-for-" + tenant, "occurred_at_ms": now, "received_at_ms": now,
			"attachments": []any{}, "metadata": map[string]any{"review": "approved"},
			"channel_metadata": map[string]any{"tenant": tenant},
		})
	}

	waitForTimeout(t, 15*time.Second, func() bool { return h.turnsFinished() >= 2 })

	checkMu.Lock()
	defer checkMu.Unlock()
	if sessionByTenant["alpha"] == "" || sessionByTenant["beta"] == "" || sessionByTenant["alpha"] == sessionByTenant["beta"] {
		t.Fatalf("expected distinct runtime sessions across scopes: %v", sessionByTenant)
	}
	if capByTenant["alpha"] == "" || capByTenant["beta"] == "" || capByTenant["alpha"] == capByTenant["beta"] {
		t.Fatalf("expected distinct command capabilities across scopes: %v", capByTenant)
	}
	if !strings.Contains(checkByTenant["alpha"], "secret-for-alpha") || strings.Contains(checkByTenant["alpha"], "secret-for-beta") {
		t.Fatalf("alpha check leaked cross-scope message: %q", checkByTenant["alpha"])
	}
	if !strings.Contains(checkByTenant["beta"], "secret-for-beta") || strings.Contains(checkByTenant["beta"], "secret-for-alpha") {
		t.Fatalf("beta check leaked cross-scope message: %q", checkByTenant["beta"])
	}

	// Verify outbound replies were written strictly to their own tenant database.
	var alphaOut, betaOut, crossA, crossB int
	if err := dbAlpha.QueryRow(`SELECT COUNT(*) FROM messages WHERE direction = 'outbound' AND body = 'reply-for-alpha'`).Scan(&alphaOut); err != nil {
		t.Fatal(err)
	}
	if err := dbBeta.QueryRow(`SELECT COUNT(*) FROM messages WHERE direction = 'outbound' AND body = 'reply-for-beta'`).Scan(&betaOut); err != nil {
		t.Fatal(err)
	}
	if err := dbAlpha.QueryRow(`SELECT COUNT(*) FROM messages WHERE body = 'reply-for-beta'`).Scan(&crossA); err != nil {
		t.Fatal(err)
	}
	if err := dbBeta.QueryRow(`SELECT COUNT(*) FROM messages WHERE body = 'reply-for-alpha'`).Scan(&crossB); err != nil {
		t.Fatal(err)
	}
	if alphaOut != 1 || betaOut != 1 || crossA != 0 || crossB != 0 {
		t.Fatalf("outbound isolation counts: alphaOut=%d betaOut=%d crossA=%d crossB=%d", alphaOut, betaOut, crossA, crossB)
	}
}

type flakyResolver struct {
	remaining atomic.Int32
	db        *sql.DB
}

func (f *flakyResolver) Resolve(_ context.Context, _ map[string]string) (*sql.DB, error) {
	if f.remaining.Add(-1) >= 0 {
		return nil, errors.New("transient db unavailable")
	}
	return f.db, nil
}

func TestStartupUnreadRecoveryRetriesAfterTransientDBError(t *testing.T) {
	storeDB, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	home, err := os.MkdirTemp("", "bcn-recover-retry")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })

	agentID := uuid.NewV7().String()
	ws := filepath.Join(home, "workspaces", agentID)
	if err := os.MkdirAll(ws, 0o700); err != nil {
		t.Fatal(err)
	}

	// Pre-seed one approved unread message in the database before the node boots.
	tx, err := storeDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	st := messages.NewStore(t.Context(), tx, dialect, db.DefaultTables(), actor.Agent(agentID), "RecoverBot")
	now := time.Now().UnixMilli()
	if _, err := st.RecordInbound(messages.Message{
		Direction: messages.Inbound, MessageID: uuid.NewV7().String(), ThreadID: "th-recover",
		ChannelSessionID: "cs-recover", Target: "dm:cs-recover", Body: "wake me after db recovers",
		MessageType: "text", TargetKind: messages.KindDM, Channel: strp("telegram"),
		ChannelIdentity: strp("bot-rec"), ProviderThreadID: strp("dm:rec"),
		ProviderMessageID: strp("pm-rec"), ReceivedAtMs: intp(now),
		Sender:          &messages.Sender{ID: strp("u1"), Name: strp("alice")},
		NotifiesRuntime: true, Metadata: map[string]any{"sender_kind": messages.SenderHuman},
	}, now, messages.ReviewApproved); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	cfgTOML := fmt.Sprintf(`[[agents]]
id = %q
name = "RecoverBot"
mode = "session"
workspace = %q

[[agents.channel]]
kind = "telegram"

[[agents.harness]]
kind = "codex"
`, agentID, ws)

	resolver := &flakyResolver{db: storeDB}
	resolver.remaining.Store(3) // fail initial startup recovery & reconcile probes, then succeed

	ch := newBCCTestChannel("bot-rec")
	h := newTestHarness()
	node, err := bcn.New(
		bcn.WithHome(home),
		bcn.WithConfigSource(&memory{data: []byte(cfgTOML)}),
		bcn.WithDatabase(resolver, dialect),
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(h.plugin("codex")),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() { cancel(); _ = node.Close() })
	go func() { _ = node.Run(ctx) }()

	// Recovery must retry after the initial DB failures and wake the unread message.
	waitForTimeout(t, 15*time.Second, func() bool { return h.turnsFinished() >= 1 })
}

type failOnceDialect struct {
	dbtest.Dialect
	match   string
	failed  atomic.Int32
	failFor int32
}

func (d *failOnceDialect) Rebind(query string) string {
	if strings.Contains(query, d.match) && d.failed.Add(1) <= d.failFor {
		return "SELECT * FROM nonexistent_transient_fault_table"
	}
	return d.Dialect.Rebind(query)
}

func TestStartupUnreadRecoveryWakeDBErrorDoesNotPoisonNotified(t *testing.T) {
	storeDB, baseDialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	home, err := os.MkdirTemp("", "bcn-recover-wake-err")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })

	agentID := uuid.NewV7().String()
	ws := filepath.Join(home, "workspaces", agentID)
	if err := os.MkdirAll(ws, 0o700); err != nil {
		t.Fatal(err)
	}

	// Pre-seed one approved unread message in the database before the node boots.
	tx, err := storeDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	st := messages.NewStore(t.Context(), tx, baseDialect, db.DefaultTables(), actor.Agent(agentID), "RecoverWakeBot")
	now := time.Now().UnixMilli()
	if _, err := st.RecordInbound(messages.Message{
		Direction: messages.Inbound, MessageID: uuid.NewV7().String(), ThreadID: "th-recover-wake",
		ChannelSessionID: "cs-recover-wake", Target: "dm:cs-recover-wake", Body: "wake after wake db error",
		MessageType: "text", TargetKind: messages.KindDM, Channel: strp("telegram"),
		ChannelIdentity: strp("bot-rec-wake"), ProviderThreadID: strp("dm:rec-wake"),
		ProviderMessageID: strp("pm-rec-wake"), ReceivedAtMs: intp(now),
		Sender:          &messages.Sender{ID: strp("u1"), Name: strp("alice")},
		NotifiesRuntime: true, Metadata: map[string]any{"sender_kind": messages.SenderHuman},
	}, now, messages.ReviewApproved); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	cfgTOML := fmt.Sprintf(`[[agents]]
id = %q
name = "RecoverWakeBot"
mode = "session"
workspace = %q

[[agents.channel]]
kind = "telegram"

[[agents.harness]]
kind = "codex"
`, agentID, ws)

	// Allow unread_owners to succeed immediately, but fail get_channel_session inside wake
	// on the first two attempts. Transient wake errors must not poison self.notified so
	// backoff retries still recover the unread message.
	faultDialect := &failOnceDialect{
		Dialect: baseDialect,
		match:   "FROM channel_sessions WHERE agent_id = ? AND id = ?",
		failFor: 2,
	}

	ch := newBCCTestChannel("bot-rec-wake")
	h := newTestHarness()
	node, err := bcn.New(
		bcn.WithHome(home),
		bcn.WithConfigSource(&memory{data: []byte(cfgTOML)}),
		bcn.WithDatabase(&flakyResolver{db: storeDB}, faultDialect),
		bcn.WithPlugin(ch.plugin("telegram")),
		bcn.WithPlugin(h.plugin("codex")),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() { cancel(); _ = node.Close() })
	go func() { _ = node.Run(ctx) }()

	waitForTimeout(t, 15*time.Second, func() bool { return h.turnsFinished() >= 1 })
	if got := faultDialect.failed.Load(); got < 3 {
		t.Fatalf("expected at least 2 injected get_channel_session failures plus 1 success, got %d calls", got)
	}
}

type gatedAttachmentChannel struct {
	mu                  sync.Mutex
	botID               string
	peer                bcn.Peer
	instance            bcn.Instance
	connected           bool
	downloadStarted     chan struct{}
	releaseDownload     chan struct{}
	downloadStartedOnce sync.Once
	downloadDone        atomic.Bool
}

func newGatedAttachmentChannel(botID string) *gatedAttachmentChannel {
	return &gatedAttachmentChannel{
		botID:           botID,
		downloadStarted: make(chan struct{}),
		releaseDownload: make(chan struct{}),
	}
}

func (c *gatedAttachmentChannel) peerRef() bcn.Peer {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.peer
}

func (c *gatedAttachmentChannel) plugin(name string) bcn.Plugin {
	return &bcn.GoPlugin{
		Name: name, Kind: bcn.KindChannel, Revision: "1",
		New: func(_ context.Context, instance bcn.Instance, peer bcn.Peer) (bcn.Handler, error) {
			c.mu.Lock()
			c.peer, c.instance = peer, instance
			c.mu.Unlock()
			return c, nil
		},
	}
}

func (c *gatedAttachmentChannel) Close() error { return nil }

func (c *gatedAttachmentChannel) ready() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.peer != nil && c.connected
}

func (c *gatedAttachmentChannel) bring(t *testing.T, msg map[string]any) {
	t.Helper()
	c.mu.Lock()
	peer, agent := c.peer, c.instance.Agent
	c.mu.Unlock()
	if err := peer.Send(".agent."+agent, "inbound", msg); err != nil {
		t.Fatal(err)
	}
}

func (c *gatedAttachmentChannel) Call(ctx context.Context, command string, _ []any) ([]any, error) {
	switch command {
	case "connect":
		c.mu.Lock()
		c.connected = true
		c.mu.Unlock()
		return []any{map[string]any{"id": c.botID, "name": "Bot " + c.botID}}, nil
	case "attachment":
		c.downloadStartedOnce.Do(func() { close(c.downloadStarted) })
		select {
		case <-c.releaseDownload:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		c.downloadDone.Store(true)
		return []any{map[string]any{
			"relative_path": "attachments/sample.txt",
			"size_bytes":    int64(5),
			"name":          "sample.txt",
			"media_type":    "text/plain",
		}}, nil
	default:
		return nil, nil
	}
}

func TestInboundAttachmentDownloadSerializesWithUnreadRecovery(t *testing.T) {
	storeDB, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	home := testHome(t)
	agentID := uuid.NewV7().String()
	ws := filepath.Join(home, "workspaces", agentID)
	if err := os.MkdirAll(ws, 0o700); err != nil {
		t.Fatal(err)
	}
	cfgTOML := fmt.Sprintf(`[[agents]]
id = %q
name = "DownloadRaceBot"
mode = "session"
workspace = %q

[[agents.channel]]
kind = "telegram"

[[agents.harness]]
kind = "codex"
`, agentID, ws)

	ch := newGatedAttachmentChannel("bot-dl-race")
	h := newTestHarness()
	h.allowStart = make(chan struct{})
	node, err := bcn.New(
		bcn.WithHome(home),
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

	// Channel connects before harness starts so we can hold an inbound message inside
	// attachment download when harness startup triggers AgentLoop:recover().
	waitForTimeout(t, 10*time.Second, ch.ready)

	now := time.Now().UnixMilli()
	msgID := uuid.NewV7().String()
	ch.bring(t, map[string]any{
		"id": msgID, "provider_message_id": "pm-dl-race-1",
		"channel_session_id": "cs-dl-race", "thread_id": "th-dl-race",
		"target": map[string]any{"kind": "dm", "thread_id": "dm:dl-race"},
		"sender": map[string]any{"id": "u1", "name": "alice", "kind": "human"},
		"body":   "message with attachment", "occurred_at_ms": now, "received_at_ms": now,
		"attachments": []any{map[string]any{
			"name": "sample.txt", "kind": "file", "state": "ready", "media_type": "text/plain", "ref": "att-dl-race",
		}},
		"metadata": map[string]any{"review": "approved"},
	})

	select {
	case <-ch.downloadStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for attachment download to start")
	}

	// Message is committed in DB while Channels:accept is suspended in download.
	// Release harness startup so AgentLoop:recover() scans unread_owners concurrently;
	// recovery must serialize behind the in-flight accept on self.ingress[ik].
	close(h.allowStart)
	waitForTimeout(t, 10*time.Second, func() bool {
		h.mu.Lock()
		started := h.startCount >= 1
		h.mu.Unlock()
		return started
	})
	time.Sleep(150 * time.Millisecond)

	h.mu.Lock()
	turnsWhileDownloading := len(h.turns)
	h.mu.Unlock()
	if turnsWhileDownloading != 0 {
		t.Fatalf("runtime woke before attachment download completed: turns=%d", turnsWhileDownloading)
	}

	close(ch.releaseDownload)

	waitForTimeout(t, 10*time.Second, func() bool { return h.turnsFinished() == 1 })
	if _, err := ch.peerRef().Call(ctx, ".audit", "flush"); err != nil {
		t.Fatal(err)
	}

	h.mu.Lock()
	turns := append([]recordedTurn(nil), h.turns...)
	finished := h.turnsDone
	h.mu.Unlock()
	if !ch.downloadDone.Load() {
		t.Fatal("expected attachment download to have completed")
	}
	if len(turns) != 1 || finished != 1 {
		t.Fatalf("expected exactly 1 turn after serialized recovery, got started=%d finished=%d turns=%#v", len(turns), finished, turns)
	}
	if turns[0].TurnID != "turn-"+msgID {
		t.Fatalf("turn_id = %q, want live wake turn-%s", turns[0].TurnID, msgID)
	}

	tx, err := storeDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	st := messages.NewStore(t.Context(), tx, dialect, db.DefaultTables(), actor.Agent(agentID), "DownloadRaceBot")
	unread, err := st.ListUnreadMessages(10)
	_ = tx.Rollback()
	if err != nil || len(unread) != 1 || len(unread[0].Attachments) != 1 || unread[0].Attachments[0].State != "ready" {
		t.Fatalf("stored unread attachment state = %#v, err = %v", unread, err)
	}
}

func TestUnreadRecoveryNotLostBehindNonWakingInbound(t *testing.T) {
	storeDB, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	home := testHome(t)
	agentID := uuid.NewV7().String()
	ws := filepath.Join(home, "workspaces", agentID)
	if err := os.MkdirAll(ws, 0o700); err != nil {
		t.Fatal(err)
	}
	cfgTOML := fmt.Sprintf(`[[agents]]
id = %q
name = "QuietRaceBot"
mode = "session"
workspace = %q

[[agents.channel]]
kind = "telegram"

[[agents.harness]]
kind = "codex"
`, agentID, ws)

	// Pre-seed an approved unread notifying message on the exact scoped thread
	// that the upcoming quiet (notifies_runtime=false) inbound message targets.
	rawCS, rawTH := "cs-quiet-race", "th-quiet-race"
	localCS := ids.V5(ids.URL, "bcn:"+agentID+":channel-session:"+rawCS)
	localTH := ids.V5(ids.URL, "bcn:"+agentID+":bcn-session:"+rawTH)
	now := time.Now().UnixMilli()
	priorMsgID := uuid.NewV7().String()
	tx, err := storeDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	st := messages.NewStore(t.Context(), tx, dialect, db.DefaultTables(), actor.Agent(agentID), "QuietRaceBot")
	if _, err := st.RecordInbound(messages.Message{
		Direction: messages.Inbound, MessageID: priorMsgID, ThreadID: localTH,
		ChannelSessionID: localCS, Target: "dm:" + localCS, Body: "prior unread message",
		MessageType: "text", TargetKind: messages.KindDM, Channel: strp("telegram"),
		ChannelIdentity: strp("bot-quiet-race"), ProviderThreadID: strp("dm:quiet-race"),
		ProviderMessageID: strp("pm-prior-1"), ReceivedAtMs: intp(now),
		Sender:          &messages.Sender{ID: strp("u1"), Name: strp("alice")},
		NotifiesRuntime: true, Metadata: map[string]any{"sender_kind": messages.SenderHuman},
	}, now, messages.ReviewApproved); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	ch := newGatedAttachmentChannel("bot-quiet-race")
	h := newTestHarness()
	h.allowStart = make(chan struct{})
	node, err := bcn.New(
		bcn.WithHome(home),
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

	waitForTimeout(t, 10*time.Second, ch.ready)

	// Send a quiet (notifies_runtime=false) inbound message on the same thread whose
	// attachment download blocks while holding the thread's ingress queue.
	ch.bring(t, map[string]any{
		"id": uuid.NewV7().String(), "provider_message_id": "pm-quiet-2",
		"channel_session_id": rawCS, "thread_id": rawTH,
		"target": map[string]any{"kind": "dm", "thread_id": "dm:quiet-race"},
		"sender": map[string]any{"id": "u1", "name": "alice", "kind": "human"},
		"body":   "quiet context message", "occurred_at_ms": now + 1, "received_at_ms": now + 1,
		"notifies_runtime": false,
		"attachments": []any{map[string]any{
			"name": "sample.txt", "kind": "file", "state": "ready", "media_type": "text/plain", "ref": "att-quiet",
		}},
		"metadata": map[string]any{"review": "approved"},
	})

	select {
	case <-ch.downloadStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for quiet inbound download to start")
	}

	// Release harness startup so AgentLoop:recover() queues behind the quiet inbound.
	close(h.allowStart)
	waitForTimeout(t, 10*time.Second, func() bool {
		h.mu.Lock()
		started := h.startCount >= 1
		h.mu.Unlock()
		return started
	})
	time.Sleep(150 * time.Millisecond)

	h.mu.Lock()
	turnsWhileBlocked := len(h.turns)
	h.mu.Unlock()
	if turnsWhileBlocked != 0 {
		t.Fatalf("recovery woke while quiet inbound still held ingress queue: turns=%d", turnsWhileBlocked)
	}

	close(ch.releaseDownload)

	// Quiet inbound exits without calling wake; queued recovery must still wake priorMsgID.
	waitForTimeout(t, 10*time.Second, func() bool { return h.turnsFinished() == 1 })
}

func TestDueReminderWakeSerializesWithInboundAttachmentDownload(t *testing.T) {
	storeDB, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	home := testHome(t)
	agentID := uuid.NewV7().String()
	ws := filepath.Join(home, "workspaces", agentID)
	if err := os.MkdirAll(ws, 0o700); err != nil {
		t.Fatal(err)
	}
	cfgTOML := fmt.Sprintf(`[[agents]]
id = %q
name = "DueRemRaceBot"
mode = "session"
workspace = %q

[[agents.channel]]
kind = "telegram"

[[agents.harness]]
kind = "codex"
`, agentID, ws)

	ch := newGatedAttachmentChannel("bot-rem-race")
	h := newTestHarness()
	node, err := bcn.New(
		bcn.WithHome(home),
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

	waitForTimeout(t, 10*time.Second, func() bool {
		h.mu.Lock()
		started := h.startCount >= 1
		h.mu.Unlock()
		return ch.ready() && started
	})

	now := time.Now().UnixMilli()
	rawCS, rawTH := "cs-rem-race", "th-rem-race"
	localTH := ids.V5(ids.URL, "bcn:"+agentID+":bcn-session:"+rawTH)
	msgID := uuid.NewV7().String()
	ch.bring(t, map[string]any{
		"id": msgID, "provider_message_id": "pm-rem-race-1",
		"channel_session_id": rawCS, "thread_id": rawTH,
		"target": map[string]any{"kind": "dm", "thread_id": "dm:rem-race"},
		"sender": map[string]any{"id": "u1", "name": "alice", "kind": "human"},
		"body":   "attachment before due reminder", "occurred_at_ms": now, "received_at_ms": now,
		"attachments": []any{map[string]any{
			"name": "sample.txt", "kind": "file", "state": "ready", "media_type": "text/plain", "ref": "att-rem-race",
		}},
		"metadata": map[string]any{"review": "approved"},
	})

	select {
	case <-ch.downloadStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for inbound download to start")
	}

	// Schedule an already-due reminder anchored to msgID on the exact same thread,
	// then poke .reminder while Channels:accept is still blocked inside download.
	dueAt := now - 1000
	tx, err := storeDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	rs := reminders.NewStore(t.Context(), tx, dialect, db.DefaultTables(), actor.Agent(agentID))
	savedRem, err := rs.SaveNewReminder(reminders.Reminder{
		ReminderID:      "pending",
		OwnerThreadID:   localTH,
		AnchorMessageID: msgID,
		Title:           "due during download",
		State:           reminders.StateScheduled,
		NextFireAtMs:    &dueAt,
		Timezone:        "UTC",
		Revision:        1,
		CreatedAtMs:     dueAt - 1000,
		UpdatedAtMs:     dueAt - 1000,
	})
	if err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := ch.peerRef().Call(ctx, ".reminder", "report", nil, nil); err != nil {
		t.Fatal(err)
	}

	// Wait until fire_due_item has materialized the reminder in DB (state == fired).
	waitForTimeout(t, 10*time.Second, func() bool {
		var state string
		err := storeDB.QueryRow(dialect.Rebind(`SELECT state FROM reminders WHERE reminder_id = ?`), savedRem.ReminderID).Scan(&state)
		return err == nil && state == reminders.StateFired
	})
	time.Sleep(150 * time.Millisecond)

	// Reminder wake must wait on Channels:ingress_queue until attachment download finishes.
	h.mu.Lock()
	turnsWhileDownloading := len(h.turns)
	h.mu.Unlock()
	if turnsWhileDownloading != 0 {
		t.Fatalf("due reminder woke runtime before attachment download completed: turns=%d", turnsWhileDownloading)
	}

	close(ch.releaseDownload)

	waitForTimeout(t, 10*time.Second, func() bool { return h.turnsFinished() >= 1 })
	if !ch.downloadDone.Load() {
		t.Fatal("expected attachment download to have completed before turn")
	}
	tx, err = storeDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	st := messages.NewStore(t.Context(), tx, dialect, db.DefaultTables(), actor.Agent(agentID), "DueRemRaceBot")
	msg, ok, err := st.GetMessage(msgID, messages.Inbound)
	_ = tx.Rollback()
	if err != nil || !ok || len(msg.Attachments) != 1 || msg.Attachments[0].State != "ready" {
		t.Fatalf("stored inbound attachment state = %+v, ok=%v, err=%v", msg, ok, err)
	}
}
