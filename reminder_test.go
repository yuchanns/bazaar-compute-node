package bcn

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"log/slog"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/actor"
	"github.com/yuchanns/bazaar-compute-node/internal/db"
	"github.com/yuchanns/bazaar-compute-node/internal/dbtest"
	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
	"github.com/yuchanns/bazaar-compute-node/internal/messages"
	"github.com/yuchanns/bazaar-compute-node/internal/reminders"
	"github.com/yuchanns/spacenet"
	"github.com/yuchanns/spacenet/runtime/contrib"
)

type auditCapture struct {
	mu     sync.Mutex
	events []map[string]any
}

func (a *auditCapture) Enabled(context.Context, slog.Level) bool { return true }
func (a *auditCapture) WithAttrs([]slog.Attr) slog.Handler       { return a }
func (a *auditCapture) WithGroup(string) slog.Handler            { return a }

func (a *auditCapture) Handle(_ context.Context, r slog.Record) error {
	isAudit := false
	r.Attrs(func(attr slog.Attr) bool {
		if attr.Key == "publisher" && attr.Value.String() == "audit" {
			isAudit = true
			return false
		}
		return true
	})
	if !isAudit {
		return nil
	}
	var ev map[string]any
	if err := json.Unmarshal([]byte(r.Message), &ev); err != nil {
		return nil
	}
	a.mu.Lock()
	a.events = append(a.events, ev)
	a.mu.Unlock()
	return nil
}

func (a *auditCapture) find(eventName, reminderID string) []map[string]any {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out []map[string]any
	for _, ev := range a.events {
		if ev["event_name"] != eventName {
			continue
		}
		if reminderID != "" {
			payload, _ := ev["payload"].(map[string]any)
			meta, _ := payload["metadata"].(map[string]any)
			if meta["reminder_id"] != reminderID {
				continue
			}
		}
		out = append(out, ev)
	}
	return out
}

// multiAgentChannel routes inbound messages to a specific agent instance of one channel plugin.
type multiAgentChannel struct {
	mu       sync.Mutex
	botID    string
	peers    map[string]Peer
	handlers map[string]*bccTestChannel
}

func newMultiAgentChannel(botID string) *multiAgentChannel {
	return &multiAgentChannel{
		botID:    botID,
		peers:    map[string]Peer{},
		handlers: map[string]*bccTestChannel{},
	}
}

func (m *multiAgentChannel) plugin(name string) Plugin {
	return &GoPlugin{
		Name: name, Kind: KindChannel, Revision: "1",
		New: func(_ context.Context, instance Instance, peer Peer) (Handler, error) {
			ch := newBCCTestChannel(m.botID + "-" + instance.Agent)
			ch.peer, ch.instance = peer, instance
			m.mu.Lock()
			m.peers[instance.Agent] = peer
			m.handlers[instance.Agent] = ch
			m.mu.Unlock()
			return ch, nil
		},
	}
}

func (m *multiAgentChannel) ready(agentID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.peers[agentID] != nil
}

func (m *multiAgentChannel) bring(t *testing.T, agentID string, msg map[string]any) {
	t.Helper()
	m.mu.Lock()
	peer := m.peers[agentID]
	m.mu.Unlock()
	if peer == nil {
		t.Fatalf("channel peer for agent %s not ready", agentID)
	}
	if err := peer.Send(".agent."+agentID, "inbound", msg); err != nil {
		t.Fatal(err)
	}
}

var reminderIDRE = regexp.MustCompile(`#([0-9a-f-]{36})`)

func extractReminderID(t *testing.T, output string) string {
	t.Helper()
	m := reminderIDRE.FindStringSubmatch(output)
	if m == nil {
		t.Fatalf("could not extract reminder id from %q", output)
	}
	return m[1]
}

func findAgentByName(t *testing.T, socket, name string) (id, workspace string) {
	t.Helper()
	raw, err := remote(socket, "agent-configuration", "list")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range raw.([]any) {
		m := entry.(map[string]any)
		if m["name"] == name {
			return m["id"].(string), m["workspace"].(string)
		}
	}
	t.Fatalf("agent %q not found in %v", name, raw)
	return "", ""
}

func startReminderNode(t *testing.T, home string, source *memory, store *sql.DB, dialect dbtest.Dialect, opts ...Option) (string, *Node, func()) {
	t.Helper()
	base := []Option{WithHome(home), WithConfigSource(source), WithDatabase(fixed{store}, dialect)}
	node, err := New(append(base, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go node.Run(ctx)
	stop := func() {
		cancel()
		_ = node.Close()
	}
	socket := ipc.Endpoint(home)
	waitFor(t, func() bool { _, err := remote(socket, "agent-configuration", "list"); return err == nil })
	return socket, node, stop
}

func TestReminderRealShimEndToEnd(t *testing.T) {
	home, err := os.MkdirTemp("", "bcn-rem-e2e")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	storeDB, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})

	auditLog := &auditCapture{}
	ch := newMultiAgentChannel("rem-bot")
	h := newTestHarness()
	socket, _, stop := startReminderNode(t, home, &memory{}, storeDB, dialect,
		WithLogger(slog.New(auditLog)),
		WithPlugin(ch.plugin("telegram")),
		WithPlugin(h.plugin("codex")),
	)
	t.Cleanup(stop)

	// Add Cloud (session mode) and Tifa (dangerous_individual mode).
	for _, spec := range []map[string]any{
		{
			"name":    "Cloud",
			"mode":    "session",
			"channel": []any{map[string]any{"kind": "telegram"}},
			"harness": []any{map[string]any{"kind": "codex"}},
		},
		{
			"name":    "Tifa",
			"mode":    "dangerous_individual",
			"channel": []any{map[string]any{"kind": "telegram"}},
			"harness": []any{map[string]any{"kind": "codex"}},
		},
	} {
		if _, err := remote(socket, "agent-configuration", "add", spec); err != nil {
			t.Fatal(err)
		}
	}
	cloudID, cloudWS := findAgentByName(t, socket, "Cloud")
	tifaID, tifaWS := findAgentByName(t, socket, "Tifa")
	waitFor(t, func() bool { return ch.ready(cloudID) && ch.ready(tifaID) })

	// Bring in approved inbound anchor messages with canonical UUIDv7 message IDs.
	t0 := time.Now().UnixMilli()
	cloudAnchorA := uuid.NewV7().String()
	cloudAnchorB := uuid.NewV7().String()
	tifaGroupAnchor := uuid.NewV7().String()

	ch.bring(t, cloudID, map[string]any{
		"id": cloudAnchorA, "provider_message_id": "p-c-a",
		"channel_session_id": "c-dm-a", "thread_id": "c-dm-a",
		"target":              map[string]any{"kind": "dm", "thread_id": "dm:c-a"},
		"target_presentation": map[string]any{"handle": "aerith"},
		"sender":              map[string]any{"id": "u-aerith", "name": "aerith", "kind": "human"},
		"body":                "请到时提醒我确认讲师介绍。", "occurred_at_ms": t0, "received_at_ms": t0,
		"attachments":         []any{}, "metadata": map[string]any{"review": "approved"},
	})
	ch.bring(t, cloudID, map[string]any{
		"id": cloudAnchorB, "provider_message_id": "p-c-b",
		"channel_session_id": "c-dm-b", "thread_id": "c-dm-b",
		"target":              map[string]any{"kind": "dm", "thread_id": "dm:c-b"},
		"target_presentation": map[string]any{"handle": "barret"},
		"sender":              map[string]any{"id": "u-barret", "name": "barret", "kind": "human"},
		"body":                "展台物料明天到货，稍后记得确认。", "occurred_at_ms": t0 + 10, "received_at_ms": t0 + 10,
		"attachments":         []any{}, "metadata": map[string]any{"review": "approved"},
	})
	ch.bring(t, tifaID, map[string]any{
		"id": tifaGroupAnchor, "provider_message_id": "p-t-g",
		"channel_session_id": "t-grp-1", "thread_id": "t-grp-1",
		"target":              map[string]any{"kind": "group", "thread_id": "grp:planning"},
		"target_presentation": map[string]any{"display_name": "planning"},
		"sender":              map[string]any{"id": "u-hanchin", "name": "hanchin", "kind": "human"},
		"body":                "会议纪要需要持续跟进。", "mentions_agent": true,
		"occurred_at_ms":      t0 + 20, "received_at_ms": t0 + 20,
		"attachments":         []any{}, "metadata": map[string]any{"review": "approved"},
	})

	queryThread := func(agentID, msgID string) string {
		var tid string
		_ = storeDB.QueryRow(dialect.Rebind(`SELECT thread_id FROM messages WHERE agent_id = ? AND message_id = ?`), agentID, msgID).Scan(&tid)
		return tid
	}
	var cloudThreadA, cloudThreadB, tifaGroupThread string
	waitFor(t, func() bool {
		cloudThreadA = queryThread(cloudID, cloudAnchorA)
		cloudThreadB = queryThread(cloudID, cloudAnchorB)
		tifaGroupThread = queryThread(tifaID, tifaGroupAnchor)
		return cloudThreadA != "" && cloudThreadB != "" && tifaGroupThread != "" &&
			h.sessionEnv(cloudThreadA) != nil && h.sessionEnv(cloudThreadB) != nil && h.sessionEnv(tifaID) != nil &&
			h.turnsFinished() >= 3
	})

	envA := h.sessionEnv(cloudThreadA)
	envB := h.sessionEnv(cloudThreadB)
	envT := h.sessionEnv(tifaID)
	cloudEnvA := map[string]string{
		"BCN_ENDPOINT": socket, "BCN_ACTOR_ID": cloudThreadA,
		"BCN_RUNTIME_SESSION_ID": envA["BCN_RUNTIME_SESSION_ID"],
		"BCN_COMMAND_CAPABILITY": envA["BCN_COMMAND_CAPABILITY"], "TZ": "UTC",
	}
	cloudEnvB := map[string]string{
		"BCN_ENDPOINT": socket, "BCN_ACTOR_ID": cloudThreadB,
		"BCN_RUNTIME_SESSION_ID": envB["BCN_RUNTIME_SESSION_ID"],
		"BCN_COMMAND_CAPABILITY": envB["BCN_COMMAND_CAPABILITY"], "TZ": "UTC",
	}
	tifaEnv := map[string]string{
		"BCN_ENDPOINT": socket, "BCN_ACTOR_ID": tifaID,
		"BCN_RUNTIME_SESSION_ID": envT["BCN_RUNTIME_SESSION_ID"],
		"BCN_COMMAND_CAPABILITY": envT["BCN_COMMAND_CAPABILITY"], "TZ": "UTC",
	}

	// Drain initial human messages so subsequent `bcc message check` shows only reminder system messages.
	if _, errOut, code := runShim(t, cloudWS, cloudEnvA, "", "message", "check"); code != 0 {
		t.Fatalf("drain cloud A: code=%d err=%q", code, errOut)
	}
	if _, errOut, code := runShim(t, tifaWS, tifaEnv, "", "message", "check"); code != 0 {
		t.Fatalf("drain tifa: code=%d err=%q", code, errOut)
	}

	// 1. Help & validation error codes.
	out, errOut, code := runShim(t, cloudWS, cloudEnvA, "", "reminder", "--help")
	if code != 0 || errOut != "" || !strings.Contains(out, "schedule") || !strings.Contains(out, "snooze") || !strings.Contains(out, "cancel") {
		t.Fatalf("reminder --help: code=%d out=%q err=%q", code, out, errOut)
	}
	errorCases := []struct {
		name     string
		args     []string
		wantCode string
	}{
		{"missing title", []string{"reminder", "schedule", "--message-id", cloudAnchorA, "--delay-seconds", "10"}, "REMINDER_TITLE_REQUIRED"},
		{"missing anchor", []string{"reminder", "schedule", "--title", "hi", "--delay-seconds", "10"}, "REMINDER_ANCHOR_REQUIRED"},
		{"missing time", []string{"reminder", "schedule", "--title", "hi", "--message-id", cloudAnchorA}, "REMINDER_TIME_REQUIRED"},
		{"time conflict", []string{"reminder", "schedule", "--title", "hi", "--message-id", cloudAnchorA, "--delay-seconds", "10", "--fire-at", "2099-01-01T00:00:00Z"}, "REMINDER_TIME_CONFLICT"},
		{"non-uuid anchor", []string{"reminder", "schedule", "--title", "hi", "--message-id", "not-a-uuid", "--delay-seconds", "10"}, "REMINDER_ANCHOR_NOT_FOUND"},
		{"cross-thread anchor", []string{"reminder", "schedule", "--title", "hi", "--message-id", cloudAnchorB, "--delay-seconds", "10"}, "REMINDER_ANCHOR_NOT_FOUND"},
		{"bad timezone", []string{"reminder", "schedule", "--title", "hi", "--message-id", cloudAnchorA, "--repeat", "daily@09:00", "--tz", "Mars/Olympus"}, "REMINDER_TIMEZONE_INVALID"},
		{"bad repeat", []string{"reminder", "schedule", "--title", "hi", "--message-id", cloudAnchorA, "--repeat", "hourly"}, "REMINDER_REPEAT_INVALID"},
		{"list conflict", []string{"reminder", "list", "--all", "--status", "scheduled"}, "INVALID_COMMAND"},
		{"missing snooze id", []string{"reminder", "snooze", "--by", "5m"}, "REMINDER_NOT_FOUND"},
		{"missing snooze by", []string{"reminder", "snooze", "--id", uuid.NewV7().String()}, "INVALID_COMMAND"},
	}
	for _, tc := range errorCases {
		_, errOut, code = runShim(t, cloudWS, cloudEnvA, "", tc.args...)
		if code != 1 || !strings.Contains(errOut, "Code: "+tc.wantCode) {
			t.Fatalf("%s: code=%d err=%q (want Code: %s)", tc.name, code, errOut, tc.wantCode)
		}
	}

	// 2. Schedule a one-time reminder on Cloud thread A -> fires -> appears in bcc message check & audit.
	out, errOut, code = runShim(t, cloudWS, cloudEnvA, "",
		"reminder", "schedule", "--title", "确认讲师介绍", "--message-id", cloudAnchorA, "--delay-seconds", "1")
	if code != 0 || errOut != "" || !strings.Contains(out, "Reminder scheduled: #") || !strings.Contains(out, `(one-time) "确认讲师介绍"`) {
		t.Fatalf("schedule one-time: code=%d out=%q err=%q", code, out, errOut)
	}
	firstID := extractReminderID(t, out)
	waitFor(t, func() bool { return len(auditLog.find("reminder.fired", firstID)) >= 1 })

	firedEv := auditLog.find("reminder.fired", firstID)[0]
	firedMsgID, _ := firedEv["context"].(map[string]any)["message_id"].(string)
	if firedMsgID == "" {
		t.Fatalf("reminder.fired audit missing context.message_id: %#v", firedEv)
	}

	// List shows [fired] (one-time) fired_at=...
	out, errOut, code = runShim(t, cloudWS, cloudEnvA, "", "reminder", "list")
	if code != 0 || errOut != "" || !strings.Contains(out, "#"+firstID+" [fired] (one-time) fired_at=") || !strings.Contains(out, `anchor=`+cloudAnchorA) {
		t.Fatalf("list fired: code=%d out=%q err=%q", code, out, errOut)
	}

	// `bcc message check` drains the fired system message with the one-time reminder footer.
	out, errOut, code = runShim(t, cloudWS, cloudEnvA, "", "message", "check")
	if code != 0 || errOut != "" ||
		!strings.Contains(out, "msg="+firedMsgID) ||
		!strings.Contains(out, "type=system") ||
		!strings.Contains(out, `🔔 Reminder #`+firstID[:8]+` (one-time)`) ||
		!strings.Contains(out, `"确认讲师介绍"`) ||
		!strings.Contains(out, "(to snooze/cancel: bcc reminder --help)") {
		t.Fatalf("check fired system message: code=%d out=%q err=%q", code, out, errOut)
	}

	// Updating a fired reminder fails with REMINDER_UPDATE_FAILED and snooze guidance.
	_, errOut, code = runShim(t, cloudWS, cloudEnvA, "", "reminder", "update", "--id", firstID, "--title", "too late")
	if code != 1 || !strings.Contains(errOut, "Code: REMINDER_UPDATE_FAILED") || !strings.Contains(errOut, "Run `bcc reminder snooze` first") {
		t.Fatalf("update fired: code=%d err=%q", code, errOut)
	}

	// 3. Snooze fired reminder back to scheduled -> update --fire-at to +800ms -> fires a 2nd time!
	out, errOut, code = runShim(t, cloudWS, cloudEnvA, "", "reminder", "snooze", "--id", firstID, "--by", "1m")
	if code != 0 || errOut != "" || !strings.Contains(out, "Reminder snoozed: #"+firstID) {
		t.Fatalf("snooze: code=%d out=%q err=%q", code, out, errOut)
	}
	soon := reminders.FormatUTCTimestamp(time.Now().UnixMilli() + 800)
	updResp, err := remote(socket, "reminder", "request", map[string]any{
		"kind":               "command",
		"resource":           "reminder",
		"command":            "update",
		"agent_id":           cloudID,
		"actor_id":           cloudThreadA,
		"runtime_session_id": envA["BCN_RUNTIME_SESSION_ID"],
		"session_capability": envA["BCN_COMMAND_CAPABILITY"],
		"reminder_id":        firstID,
		"fire_at":            soon,
	})
	if err != nil || updResp.(map[string]any)["ok"] != true {
		t.Fatalf("update fire_at rpc = %v, %v", updResp, err)
	}
	waitFor(t, func() bool { return len(auditLog.find("reminder.fired", firstID)) >= 2 })
	out, errOut, code = runShim(t, cloudWS, cloudEnvA, "", "message", "check")
	if code != 0 || !strings.Contains(out, "🔔 Reminder #"+firstID[:8]) {
		t.Fatalf("second fire check: code=%d out=%q err=%q", code, out, errOut)
	}

	// 4. Update title / --fire-at / --in / --cadence -> cancel -> verify list filters & terminal errors.
	out, errOut, code = runShim(t, cloudWS, cloudEnvA, "",
		"reminder", "schedule", "--title", "核对展台清单", "--message-id", cloudAnchorA, "--delay-seconds", "60")
	if code != 0 || errOut != "" {
		t.Fatalf("schedule second: code=%d out=%q err=%q", code, out, errOut)
	}
	canceledID := extractReminderID(t, out)
	if _, errOut, code := runShim(t, cloudWS, cloudEnvA, "", "reminder", "update", "--id", canceledID, "--title", "核对最终展台清单"); code != 0 {
		t.Fatalf("update title: code=%d err=%q", code, errOut)
	}
	farFuture := reminders.FormatUTCTimestamp(time.Now().Add(10 * time.Minute).UnixMilli())
	if _, errOut, code := runShim(t, cloudWS, cloudEnvA, "", "reminder", "update", "--id", canceledID, "--fire-at", farFuture); code != 0 {
		t.Fatalf("update --fire-at: code=%d err=%q", code, errOut)
	}
	if _, errOut, code := runShim(t, cloudWS, cloudEnvA, "", "reminder", "update", "--id", canceledID, "--in", "2m"); code != 0 {
		t.Fatalf("update --in: code=%d err=%q", code, errOut)
	}
	if _, errOut, code := runShim(t, cloudWS, cloudEnvA, "", "reminder", "update", "--id", canceledID, "--cadence", "daily@09:00"); code != 0 {
		t.Fatalf("update --cadence: code=%d err=%q", code, errOut)
	}
	// Thread B in session mode cannot see or cancel Thread A's reminder!
	if outB, _, codeB := runShim(t, cloudWS, cloudEnvB, "", "reminder", "list", "--all"); codeB != 0 || outB != "No reminders.\n" {
		t.Fatalf("thread B isolation list: code=%d out=%q", codeB, outB)
	}
	if _, errB, codeB := runShim(t, cloudWS, cloudEnvB, "", "reminder", "cancel", "--id", canceledID); codeB != 1 || !strings.Contains(errB, "Code: REMINDER_NOT_FOUND") {
		t.Fatalf("thread B cross-cancel: code=%d err=%q", codeB, errB)
	}
	out, errOut, code = runShim(t, cloudWS, cloudEnvA, "", "reminder", "cancel", "--id", canceledID)
	if code != 0 || errOut != "" || out != "Reminder canceled: #"+canceledID+"\n" {
		t.Fatalf("cancel: code=%d out=%q err=%q", code, out, errOut)
	}
	if _, errOut, code := runShim(t, cloudWS, cloudEnvA, "", "reminder", "snooze", "--id", canceledID, "--by", "5m"); code != 1 || !strings.Contains(errOut, "Code: REMINDER_NOT_SCHEDULED") || !strings.Contains(errOut, "Next action:") {
		t.Fatalf("snooze canceled: code=%d err=%q", code, errOut)
	}
	if _, errOut, code := runShim(t, cloudWS, cloudEnvA, "", "reminder", "cancel", "--id", canceledID); code != 1 || !strings.Contains(errOut, "Code: REMINDER_NOT_SCHEDULED") {
		t.Fatalf("double cancel: code=%d err=%q", code, errOut)
	}
	out, errOut, code = runShim(t, cloudWS, cloudEnvA, "", "reminder", "list")
	if code != 0 || strings.Contains(out, canceledID) {
		t.Fatalf("default list should hide canceled: out=%q", out)
	}
	out, errOut, code = runShim(t, cloudWS, cloudEnvA, "", "reminder", "list", "--all")
	if code != 0 || !strings.Contains(out, "#"+canceledID+" [canceled] (daily@09:00) canceled_at=") || !strings.Contains(out, `"核对最终展台清单"`) {
		t.Fatalf("list --all: code=%d out=%q err=%q", code, out, errOut)
	}
	out, errOut, code = runShim(t, cloudWS, cloudEnvA, "", "reminder", "list", "--status", "canceled")
	if code != 0 || !strings.Contains(out, canceledID) || strings.Contains(out, firstID) {
		t.Fatalf("list --status canceled: code=%d out=%q err=%q", code, out, errOut)
	}

	// 5. Recurring reminder on Tifa (dangerous_individual, group anchor, Asia/Shanghai).
	out, errOut, code = runShim(t, tifaWS, tifaEnv, "",
		"reminder", "schedule",
		"--title", "继续跟进会议记录",
		"--message-id", tifaGroupAnchor,
		"--repeat", "every:1m",
		"--delay-seconds", "1",
		"--tz", "Asia/Shanghai",
	)
	if code != 0 || errOut != "" || !strings.Contains(out, "(every:1m)") {
		t.Fatalf("schedule recurring: code=%d out=%q err=%q", code, out, errOut)
	}
	recID := extractReminderID(t, out)
	waitFor(t, func() bool { return len(auditLog.find("reminder.fired", recID)) >= 1 })

	// Recurring reminder stays [scheduled] with next fire pushed forward, and check shows update/snooze/cancel suffix.
	out, errOut, code = runShim(t, tifaWS, tifaEnv, "", "reminder", "list")
	if code != 0 || !strings.Contains(out, "#"+recID+" [scheduled] (every:1m) next=") {
		t.Fatalf("recurring list after fire: code=%d out=%q err=%q", code, out, errOut)
	}
	out, errOut, code = runShim(t, tifaWS, tifaEnv, "", "message", "check")
	if code != 0 || errOut != "" ||
		!strings.Contains(out, "(recurring · every:1m)") ||
		!strings.Contains(out, "Next iteration: ") ||
		!strings.Contains(out, "(to snooze/update/cancel: bcc reminder --help)") {
		t.Fatalf("recurring check: code=%d out=%q err=%q", code, out, errOut)
	}
	if _, errOut, code := runShim(t, tifaWS, tifaEnv, "", "reminder", "cancel", "--id", recID); code != 0 {
		t.Fatalf("cancel recurring: code=%d err=%q", code, errOut)
	}
}

func TestReminderNodeRestartFrontierRecovery(t *testing.T) {
	source := &memory{}
	home, err := os.MkdirTemp("", "bcn-rem-restart")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	store, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})

	// --- Run 1: schedule an overdue reminder (fires while offline) and a future reminder (fires after restart). ---
	ch1 := newMultiAgentChannel("restart-bot")
	audit1 := &auditCapture{}
	h1 := newTestHarness()
	socket1, _, stop1 := startReminderNode(t, home, source, store, dialect,
		WithLogger(slog.New(audit1)),
		WithPlugin(ch1.plugin("telegram")),
		WithPlugin(h1.plugin("codex")),
	)

	if _, err := remote(socket1, "agent-configuration", "add", map[string]any{
		"name":    "Tifa",
		"mode":    "dangerous_individual",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}); err != nil {
		t.Fatal(err)
	}
	agentID, ws := findAgentByName(t, socket1, "Tifa")
	waitFor(t, func() bool { return ch1.ready(agentID) })

	anchorID := uuid.NewV7().String()
	now := time.Now().UnixMilli()
	ch1.bring(t, agentID, map[string]any{
		"id": anchorID, "provider_message_id": "p-restart-1",
		"channel_session_id": "s-restart", "thread_id": "s-restart",
		"target":              map[string]any{"kind": "dm", "thread_id": "dm:restart"},
		"target_presentation": map[string]any{"handle": "yuchanns"},
		"sender":              map[string]any{"id": "u-y", "name": "yuchanns", "kind": "human"},
		"body":                "restart anchor", "occurred_at_ms": now, "received_at_ms": now,
		"attachments":         []any{}, "metadata": map[string]any{"review": "approved"},
	})
	waitFor(t, func() bool {
		var found string
		_ = store.QueryRow(dialect.Rebind(`SELECT message_id FROM messages WHERE agent_id = ? AND message_id = ?`), agentID, anchorID).Scan(&found)
		return found == anchorID && h1.sessionEnv(agentID) != nil && h1.turnsFinished() >= 1
	})

	env1Sess := h1.sessionEnv(agentID)
	env1 := map[string]string{
		"BCN_ENDPOINT": socket1, "BCN_ACTOR_ID": agentID,
		"BCN_RUNTIME_SESSION_ID": env1Sess["BCN_RUNTIME_SESSION_ID"],
		"BCN_COMMAND_CAPABILITY": env1Sess["BCN_COMMAND_CAPABILITY"], "TZ": "UTC",
	}
	if _, errOut, code := runShim(t, ws, env1, "", "message", "check"); code != 0 {
		t.Fatalf("drain before restart: code=%d err=%q", code, errOut)
	}

	scheduleRPC := func(title string, delaySec int64, repeatRule, tz string) string {
		req := map[string]any{
			"kind":               "command",
			"resource":           "reminder",
			"command":            "schedule",
			"agent_id":           agentID,
			"actor_id":           agentID,
			"runtime_session_id": env1Sess["BCN_RUNTIME_SESSION_ID"],
			"session_capability": env1Sess["BCN_COMMAND_CAPABILITY"],
			"title":              title,
			"message_id":         anchorID,
			"delay_seconds":      delaySec,
		}
		if repeatRule != "" {
			req["repeat_rule"] = repeatRule
		}
		if tz != "" {
			req["timezone"] = tz
		}
		resp, err := remote(socket1, "reminder", "request", req)
		if err != nil || resp.(map[string]any)["ok"] != true {
			t.Fatalf("schedule %s: resp=%v err=%v", title, resp, err)
		}
		return resp.(map[string]any)["result"].(map[string]any)["reminder"].(map[string]any)["reminder_id"].(string)
	}
	overdueID := scheduleRPC("offline overdue", 1, "", "")
	monthlyID := scheduleRPC("offline monthly", 1, "monthly:31,1,15@09:00", "Asia/Shanghai")
	futureID := scheduleRPC("recovered future", 3, "", "")

	var overdueAt, monthlyAt int64
	if err := store.QueryRow(dialect.Rebind(`SELECT next_fire_at_ms FROM reminders WHERE reminder_id = ?`), overdueID).Scan(&overdueAt); err != nil {
		t.Fatal(err)
	}
	if err := store.QueryRow(dialect.Rebind(`SELECT next_fire_at_ms FROM reminders WHERE reminder_id = ?`), monthlyID).Scan(&monthlyAt); err != nil {
		t.Fatal(err)
	}
	waitUntil := max(overdueAt, monthlyAt)

	// Stop Node 1 before any reminder fires, then sleep past overdueAt/monthlyAt.
	stop1()
	if len(audit1.find("reminder.fired", overdueID)) != 0 || len(audit1.find("reminder.fired", monthlyID)) != 0 || len(audit1.find("reminder.fired", futureID)) != 0 {
		t.Fatal("reminders should not have fired before node 1 stopped")
	}
	if sleepFor := time.Until(time.UnixMilli(waitUntil + 200)); sleepFor > 0 {
		time.Sleep(sleepFor)
	}

	// --- Run 2: restart node on same DB + config; overdue fires immediately, future fires on recovered frontier! ---
	ch2 := newMultiAgentChannel("restart-bot")
	h2 := newTestHarness()
	audit2 := &auditCapture{}
	socket2, _, stop2 := startReminderNode(t, home, source, store, dialect,
		WithLogger(slog.New(audit2)),
		WithPlugin(ch2.plugin("telegram")),
		WithPlugin(h2.plugin("codex")),
	)
	t.Cleanup(stop2)
	waitFor(t, func() bool { return ch2.ready(agentID) })

	waitFor(t, func() bool {
		return len(audit2.find("reminder.fired", overdueID)) >= 1 &&
			len(audit2.find("reminder.fired", monthlyID)) >= 1 &&
			len(audit2.find("reminder.fired", futureID)) >= 1 &&
			h2.sessionEnv(agentID) != nil
	})
	var monthlyState, monthlyRule string
	var monthlyNext int64
	if err := store.QueryRow(dialect.Rebind(`SELECT state, repeat_rule, next_fire_at_ms FROM reminders WHERE reminder_id = ?`), monthlyID).Scan(&monthlyState, &monthlyRule, &monthlyNext); err != nil {
		t.Fatal(err)
	}
	wantMonthlyNext, err := reminders.NextRecurrenceMs(monthlyAt, "monthly:1,15,31@09:00", "Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	if monthlyState != "scheduled" || monthlyRule != "monthly:1,15,31@09:00" || monthlyNext != wantMonthlyNext {
		t.Fatalf("recovered monthly = state=%q rule=%q next=%d, want scheduled / monthly:1,15,31@09:00 / %d", monthlyState, monthlyRule, monthlyNext, wantMonthlyNext)
	}
	env2Sess := h2.sessionEnv(agentID)
	env2 := map[string]string{
		"BCN_ENDPOINT": socket2, "BCN_ACTOR_ID": agentID,
		"BCN_RUNTIME_SESSION_ID": env2Sess["BCN_RUNTIME_SESSION_ID"],
		"BCN_COMMAND_CAPABILITY": env2Sess["BCN_COMMAND_CAPABILITY"], "TZ": "UTC",
	}
	out, errOut, code := runShim(t, ws, env2, "", "message", "check")
	if code != 0 || errOut != "" || !strings.Contains(out, `"offline overdue"`) || !strings.Contains(out, `"offline monthly"`) || !strings.Contains(out, `"recovered future"`) {
		t.Fatalf("post-restart message check: code=%d out=%q err=%q", code, out, errOut)
	}
}

func TestReminderMultiTenantBackgroundFrontier(t *testing.T) {
	dbAlpha, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	dbBeta, _ := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	resolver := tenantResolver{dbs: map[string]*sql.DB{"alpha": dbAlpha, "beta": dbBeta}}

	home, err := os.MkdirTemp("", "bcn-rem-mt")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	auditLog := &auditCapture{}
	ch := newMultiAgentChannel("mt-bot")
	source := &memory{}

	h := newTestHarness()
	node, err := New(
		WithHome(home),
		WithConfigSource(source),
		WithDatabase(resolver, dialect),
		WithBackgroundMetadata(func(job string) []map[string]string {
			return []map[string]string{{"tenant": "alpha"}, {"tenant": "beta"}}
		}),
		WithLogger(slog.New(auditLog)),
		WithPlugin(ch.plugin("telegram")),
		WithPlugin(h.plugin("codex")),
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
		"name":    "MultiTenant",
		"mode":    "dangerous_individual",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}); err != nil {
		t.Fatal(err)
	}
	agentID, ws := findAgentByName(t, socket, "MultiTenant")
	waitFor(t, func() bool { return ch.ready(agentID) })

	// Bring inbound anchors into BOTH tenant DBs with channel_metadata.
	anchorAlpha := uuid.NewV7().String()
	anchorBeta := uuid.NewV7().String()
	now := time.Now().UnixMilli()
	ch.bring(t, agentID, map[string]any{
		"id": anchorAlpha, "provider_message_id": "p-alpha",
		"channel_session_id": "s-alpha", "thread_id": "s-alpha",
		"target":              map[string]any{"kind": "dm", "thread_id": "dm:alpha"},
		"target_presentation": map[string]any{"handle": "alice"},
		"sender":              map[string]any{"id": "u-a", "name": "alice", "kind": "human"},
		"body":                "alpha msg", "occurred_at_ms": now, "received_at_ms": now,
		"attachments":         []any{}, "metadata": map[string]any{"review": "approved"},
		"channel_metadata":    map[string]any{"tenant": "alpha"},
	})
	waitFor(t, func() bool {
		var a string
		_ = dbAlpha.QueryRow(dialect.Rebind(`SELECT message_id FROM messages WHERE message_id = ?`), anchorAlpha).Scan(&a)
		return a == anchorAlpha && h.turnsFinished() >= 1
	})
	ch.bring(t, agentID, map[string]any{
		"id": anchorBeta, "provider_message_id": "p-beta",
		"channel_session_id": "s-beta", "thread_id": "s-beta",
		"target":              map[string]any{"kind": "dm", "thread_id": "dm:beta"},
		"target_presentation": map[string]any{"handle": "bob"},
		"sender":              map[string]any{"id": "u-b", "name": "bob", "kind": "human"},
		"body":                "beta msg", "occurred_at_ms": now + 1, "received_at_ms": now + 1,
		"attachments":         []any{}, "metadata": map[string]any{"review": "approved"},
		"channel_metadata":    map[string]any{"tenant": "beta"},
	})
	waitFor(t, func() bool {
		var b string
		_ = dbBeta.QueryRow(dialect.Rebind(`SELECT message_id FROM messages WHERE message_id = ?`), anchorBeta).Scan(&b)
		if b != anchorBeta || h.turnsFinished() < 2 {
			return false
		}
		// Wait for ActorLoop to finish post-turn session rebinding so it cannot race scheduleForTenant.
		act, err := remote(socket, "agent-activity", "agents")
		if err != nil {
			return false
		}
		entry, _ := act.(map[string]any)[agentID].(map[string]any)
		if entry == nil {
			return false
		}
		turns, _ := entry["turns"].([]any)
		return len(turns) == 0 && entry["working"] == nil
	})

	// Schedule one reminder on alpha and one on beta via real bcc with scoped bindings.
	scheduleForTenant := func(tenant, anchor, title string) string {
		if _, err := nodeCall(t, node, ".agent."+agentID, "bind_session", "agent:"+agentID, map[string]any{
			"session_id": "sess-" + tenant, "capability": "cap-" + tenant,
			"scope": map[string]any{"tenant": tenant},
		}); err != nil {
			t.Fatal(err)
		}
		env := map[string]string{
			"BCN_ENDPOINT": socket, "BCN_ACTOR_ID": agentID,
			"BCN_RUNTIME_SESSION_ID": "sess-" + tenant, "BCN_COMMAND_CAPABILITY": "cap-" + tenant, "TZ": "UTC",
		}
		out, errOut, code := runShim(t, ws, env, "", "reminder", "schedule",
			"--title", title, "--message-id", anchor, "--delay-seconds", "1")
		if code != 0 {
			t.Fatalf("schedule(%s): code=%d err=%q", tenant, code, errOut)
		}
		return extractReminderID(t, out)
	}

	remAlpha := scheduleForTenant("alpha", anchorAlpha, "Alpha followup")
	remBeta := scheduleForTenant("beta", anchorBeta, "Beta followup")

	waitFor(t, func() bool {
		return len(auditLog.find("reminder.fired", remAlpha)) >= 1 &&
			len(auditLog.find("reminder.fired", remBeta)) >= 1
	})

	// Verify tenant isolation: alpha system message only in dbAlpha, beta only in dbBeta.
	var alphaSys, betaSys, crossA, crossB int
	if err := dbAlpha.QueryRow(`SELECT COUNT(*) FROM messages WHERE sender = 'system' AND body LIKE '%Alpha followup%'`).Scan(&alphaSys); err != nil {
		t.Fatalf("query alphaSys: %v", err)
	}
	if err := dbBeta.QueryRow(`SELECT COUNT(*) FROM messages WHERE sender = 'system' AND body LIKE '%Beta followup%'`).Scan(&betaSys); err != nil {
		t.Fatalf("query betaSys: %v", err)
	}
	if err := dbAlpha.QueryRow(`SELECT COUNT(*) FROM messages WHERE body LIKE '%Beta followup%'`).Scan(&crossA); err != nil {
		t.Fatalf("query crossA: %v", err)
	}
	if err := dbBeta.QueryRow(`SELECT COUNT(*) FROM messages WHERE body LIKE '%Alpha followup%'`).Scan(&crossB); err != nil {
		t.Fatalf("query crossB: %v", err)
	}
	if alphaSys != 1 || betaSys != 1 || crossA != 0 || crossB != 0 {
		t.Fatalf("tenant isolation counts: alphaSys=%d betaSys=%d crossA=%d crossB=%d", alphaSys, betaSys, crossA, crossB)
	}
}

func TestReminderUnusableAutoRetirement(t *testing.T) {
	home, err := os.MkdirTemp("", "bcn-rem-retire")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	storeDB, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})

	auditLog := &auditCapture{}
	ch := newMultiAgentChannel("retire-bot")
	h := newTestHarness()
	socket, _, stop := startReminderNode(t, home, &memory{}, storeDB, dialect,
		WithLogger(slog.New(auditLog)),
		WithPlugin(ch.plugin("telegram")),
		WithPlugin(h.plugin("codex")),
	)
	t.Cleanup(stop)

	if _, err := remote(socket, "agent-configuration", "add", map[string]any{
		"name":    "RetireAgent",
		"mode":    "dangerous_individual",
		"channel": []any{map[string]any{"kind": "telegram"}},
		"harness": []any{map[string]any{"kind": "codex"}},
	}); err != nil {
		t.Fatal(err)
	}
	agentID, ws := findAgentByName(t, socket, "RetireAgent")
	waitFor(t, func() bool { return ch.ready(agentID) })

	// Bring in an approved anchor for a healthy reminder.
	anchorID := uuid.NewV7().String()
	now := time.Now().UnixMilli()
	ch.bring(t, agentID, map[string]any{
		"id": anchorID, "provider_message_id": "p-ret-1",
		"channel_session_id": "s-ret", "thread_id": "s-ret",
		"target":              map[string]any{"kind": "dm", "thread_id": "dm:ret"},
		"target_presentation": map[string]any{"handle": "erin"},
		"sender":              map[string]any{"id": "u-e", "name": "erin", "kind": "human"},
		"body":                "healthy anchor", "occurred_at_ms": now, "received_at_ms": now,
		"attachments":         []any{}, "metadata": map[string]any{"review": "approved"},
	})
	var threadID string
	waitFor(t, func() bool {
		_ = storeDB.QueryRow(dialect.Rebind(`SELECT thread_id FROM messages WHERE agent_id = ? AND message_id = ?`), agentID, anchorID).Scan(&threadID)
		return threadID != "" && h.sessionEnv(agentID) != nil && h.turnsFinished() >= 1
	})

	// Insert an unusable scheduled reminder (missing anchor message) due BEFORE a healthy reminder.
	badID := uuid.NewV7().String()
	missingAnchor := uuid.NewV7().String()
	duePast := now - 500
	if _, err := storeDB.Exec(dialect.Rebind(`INSERT INTO reminders (agent_id, reminder_id, owner_thread_id, anchor_message_id, title, state,
		next_fire_at_ms, repeat_rule, timezone, revision, last_occurrence_no, created_at_ms, updated_at_ms, last_fired_at_ms, canceled_at_ms)
		VALUES (?, ?, ?, ?, ?, 'scheduled', ?, NULL, 'UTC', 1, 0, ?, ?, NULL, NULL)`),
		agentID, badID, threadID, missingAnchor, "orphan reminder", duePast, duePast-1000, duePast-1000); err != nil {
		t.Fatal(err)
	}

	// Schedule a healthy reminder (which also pokes .reminder) and verify badID is auto-canceled without blocking healthyID.
	retEnv := h.sessionEnv(agentID)
	env := map[string]string{
		"BCN_ENDPOINT": socket, "BCN_ACTOR_ID": agentID,
		"BCN_RUNTIME_SESSION_ID": retEnv["BCN_RUNTIME_SESSION_ID"],
		"BCN_COMMAND_CAPABILITY": retEnv["BCN_COMMAND_CAPABILITY"], "TZ": "UTC",
	}
	out, errOut, code := runShim(t, ws, env, "", "reminder", "schedule",
		"--title", "healthy reminder", "--message-id", anchorID, "--delay-seconds", "1")
	if code != 0 {
		t.Fatalf("schedule healthy: code=%d err=%q", code, errOut)
	}
	healthyID := extractReminderID(t, out)

	waitFor(t, func() bool {
		return len(auditLog.find("reminder.canceled", badID)) >= 1 &&
			len(auditLog.find("reminder.fired", healthyID)) >= 1
	})

	cancelEv := auditLog.find("reminder.canceled", badID)[0]
	if cancelEv["level"] != "error" {
		t.Fatalf("expected error level on unusable retirement audit: %#v", cancelEv)
	}
	var state string
	if err := storeDB.QueryRow(dialect.Rebind(`SELECT state FROM reminders WHERE reminder_id = ?`), badID).Scan(&state); err != nil || state != reminders.StateCanceled {
		t.Fatalf("unusable reminder state = %q, err=%v", state, err)
	}

	// Verify ResolveReminderAnchor maps the fired healthy system message back to anchorID.
	firedMsgID, _ := auditLog.find("reminder.fired", healthyID)[0]["context"].(map[string]any)["message_id"].(string)
	tx, err := storeDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	ms := messages.NewStore(context.Background(), tx, dialect, db.DefaultTables(), actor.Agent(agentID), "RetireAgent")
	sysMsg, ok, err := ms.GetMessage(firedMsgID, messages.Inbound)
	if err != nil || !ok {
		t.Fatalf("GetMessage(%s): ok=%v err=%v", firedMsgID, ok, err)
	}
	rs := reminders.NewStore(context.Background(), tx, dialect, db.DefaultTables(), actor.Agent(agentID))
	resolved, ok, err := rs.ResolveReminderAnchor(actor.Agent(agentID), sysMsg)
	if err != nil || !ok || resolved.MessageID != anchorID {
		t.Fatalf("ResolveReminderAnchor = %+v, ok=%v, err=%v (want %s)", resolved, ok, err, anchorID)
	}
}

func TestReminderRecoveryPreservesAgentReadyDuringInflightSelect(t *testing.T) {
	storeDB, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})

	slowID := uuid.NewV7().String()
	lateID := uuid.NewV7().String()
	laterID := uuid.NewV7().String()

	// Seed three approved unread messages in the same default scope for three distinct agents:
	// - slowID: registered before .reminder boots; spawns lateID and sends agent_ready(lateID)
	//   while its own recover_unread reply is still in flight (so .reminder is yielded in req:select()).
	// - lateID: unregistered on wave 1, becomes ready mid-select; MUST NOT be lost to state overwrite.
	// - laterID: remains unregistered until after waves 1 & 2 settle; scope must NOT be marked done
	//   while waiting on laterID, and a later agent_ready(laterID) must recover it.
	tx, err := storeDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UnixMilli()
	seed := func(agentID, name, threadID, csID, pmsgID string) {
		st := messages.NewStore(t.Context(), tx, dialect, db.DefaultTables(), actor.Agent(agentID), name)
		if _, err := st.RecordInbound(messages.Message{
			Direction: messages.Inbound, MessageID: uuid.NewV7().String(), ThreadID: threadID,
			ChannelSessionID: csID, Target: "dm:" + csID, Body: "unread for " + name,
			MessageType: "text", TargetKind: messages.KindDM, Channel: strp("telegram"),
			ChannelIdentity: strp("bot-" + name), ProviderThreadID: strp("dm:" + name),
			ProviderMessageID: strp(pmsgID), ReceivedAtMs: intp(now),
			Sender: &messages.Sender{ID: strp("u1"), Name: strp("alice")},
			NotifiesRuntime: true, Metadata: map[string]any{"sender_kind": messages.SenderHuman},
		}, now, messages.ReviewApproved); err != nil {
			_ = tx.Rollback()
			t.Fatal(err)
		}
	}
	seed(slowID, "SlowBot", "th-slow", "cs-slow", "pm-slow")
	seed(lateID, "LateBot", "th-late", "cs-late", "pm-late")
	seed(laterID, "LaterBot", "th-later", "cs-later", "pm-later")
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	const fakeAgentLua = `
local bcn = require "bcn"
local aid, mode, late_id = ...
local hits = 0
local last_thread = ""
local triggered = false

bcn.start({
	recover_unread = function(msg, _scope)
		hits = hits + 1
		if type(msg) == "table" and type(msg.thread_id) == "string" then
			last_thread = msg.thread_id
		end
		if mode == "slow" and not triggered then
			triggered = true
			-- Spawn & register late_id, then send agent_ready WHILE .reminder is yielded in req:select().
			bcn.newservice("rem_fake_agent", late_id, "passive", "")
			bcn.send(".reminder", "agent_ready", late_id)
			-- Yield so .reminder processes agent_ready before this recover_unread call replies true.
			bcn.sleep(40)
		end
		return true
	end,
	stats = function()
		return hits, last_thread
	end,
}, function()
	bcn.register(".agent." .. aid)
end)
`

	const bootLua = `
local bcn = require "bcn"
local slow_id = bcn.getenv("test_slow_id")
local late_id = bcn.getenv("test_late_id")
local later_id = bcn.getenv("test_later_id")
local rem_addr

bcn.start({
	stats = function()
		local sh, st = bcn.call(".agent." .. slow_id, "stats")
		local lh, lt = 0, ""
		if bcn.localname(".agent." .. late_id) ~= nil then
			lh, lt = bcn.call(".agent." .. late_id, "stats")
		end
		local ah, at = 0, ""
		if bcn.localname(".agent." .. later_id) ~= nil then
			ah, at = bcn.call(".agent." .. later_id, "stats")
		end
		return sh, st, lh, lt, ah, at
	end,
	start_later = function()
		bcn.newservice("rem_fake_agent", later_id, "passive", "")
		bcn.send(".reminder", "agent_ready", later_id)
		return true
	end,
	shutdown = function()
		if rem_addr ~= nil then
			pcall(bcn.call, rem_addr, "quit")
			rem_addr = nil
		end
		return true
	end,
}, function()
	bcn.launch("bcn_audit")
	bcn.launch("bcn_db")
	bcn.newservice("rem_fake_agent", slow_id, "slow", late_id)
	rem_addr = bcn.newservice("reminder")
	bcn.register(".rem_harness")
end)
`

	contribs, _ := services(slog.Default(), nil)
	contribs = append(contribs,
		db.Contrib(&flakyResolver{db: storeDB}, dialect, slices.Concat(messages.Ops(db.DefaultTables()), reminders.Ops(db.DefaultTables()))),
		contrib.New("rem_ready_test", contrib.WithFS(fstest.MapFS{
			"service/rem_ready_boot.lua": {Data: []byte(bootLua)},
			"service/rem_fake_agent.lua": {Data: []byte(fakeAgentLua)},
		})),
	)
	sn, err := spacenet.New(
		spacenet.WithContrib(contribs...),
		spacenet.WithEnv("bcn_db", "on"),
		spacenet.WithEnv("bcn_log_level", "error"),
		spacenet.WithEnv("test_slow_id", slowID),
		spacenet.WithEnv("test_late_id", lateID),
		spacenet.WithEnv("test_later_id", laterID),
		spacenet.WithStart("rem_ready_boot"),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_, _ = sn.Call(ctx, ".rem_harness", "shutdown")
		cancel()
		_ = sn.Close()
	})
	if err := sn.Start(); err != nil {
		t.Fatal(err)
	}

	callHarness := func(args ...any) ([]any, error) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		return sn.Call(ctx, ".rem_harness", args...)
	}

	// Wave 1->2: lateID became ready while .reminder was awaiting slowID's recover_unread reply.
	// .reminder must preserve the ready signal and immediately recover lateID on the next pass.
	waitForTimeout(t, 5*time.Second, func() bool {
		res, err := callHarness("stats")
		if err != nil || len(res) < 6 {
			return false
		}
		sh, _ := res[0].(int64)
		lh, _ := res[2].(int64)
		lt, _ := res[3].(string)
		return sh >= 1 && lh >= 1 && lt == "th-late"
	})

	// Wave 3: laterID starts only after wave 2 settled. Because the scope was still waiting on
	// laterID, .reminder must not have marked it complete, and agent_ready(laterID) must recover it.
	if _, err := callHarness("start_later"); err != nil {
		t.Fatalf("start_later: %v", err)
	}
	waitForTimeout(t, 5*time.Second, func() bool {
		res, err := callHarness("stats")
		if err != nil || len(res) < 6 {
			return false
		}
		ah, _ := res[4].(int64)
		at, _ := res[5].(string)
		return ah >= 1 && at == "th-later"
	})
}
