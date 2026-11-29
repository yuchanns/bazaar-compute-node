package reminder_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bcc"
	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/node/ipc"
	"github.com/yuchanns/bazaar-compute-node/internal/node/reminder"
	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

// Verifies 0.3 reminder parity:
// 1) Broader ISO-8601 ParseFireAt formats (minute precision, +0800 offset, comma fractional seconds).
// 2) SetAuditFunc emits all 5 lifecycle events (scheduled, updated, fired, snoozed, canceled).
// 3) Extra positional/unknown CLI arguments on reminder subcommands are rejected.
func TestReminderISO8601AuditEventsAndArgValidation03Parity(t *testing.T) {
	ctx := t.Context()

	// 1. Broader ISO-8601 ParseFireAt inputs that agents write (T required per 0.3 reminder_schedule.py).
	validFireAts := []string{
		"2026-12-01T09:00+08:00",
		"2026-12-01T09:00+0800",
		"2026-12-01T09:00:00+0800",
		"2026-12-01T01:00:00,500Z",
		"20261201T090000+0800",
	}
	for _, raw := range validFireAts {
		ms, err := reminder.ParseFireAt(raw)
		if err != nil {
			t.Fatalf("ParseFireAt(%q) unexpected error: %v", raw, err)
		}
		if ms <= 0 {
			t.Fatalf("ParseFireAt(%q) returned non-positive ms: %d", raw, ms)
		}
	}
	// Missing T separator fails with REMINDER_TIME_REQUIRED.
	if _, err := reminder.ParseFireAt("2026-12-01 09:00+08:00"); err == nil {
		t.Fatal("expected space-separated fire_at without T to fail")
	} else {
		var cmdErr *conversation.CommandError
		if !errors.As(err, &cmdErr) || cmdErr.Code != "REMINDER_TIME_REQUIRED" {
			t.Fatalf("expected REMINDER_TIME_REQUIRED, got %v", err)
		}
	}

	// Naive fire-at (missing timezone) fails with REMINDER_TIME_REQUIRED (0.3 dispatch.py, F20).
	if _, err := reminder.ParseFireAt("2026-12-01T09:00:00"); err == nil {
		t.Fatal("expected naive ParseFireAt without timezone to fail")
	} else {
		var cmdErr *conversation.CommandError
		if !errors.As(err, &cmdErr) || cmdErr.Code != "REMINDER_TIME_REQUIRED" {
			t.Fatalf("expected REMINDER_TIME_REQUIRED, got %v", err)
		}
	}
	// Lowercase 't' and surrounding whitespace are rejected per 0.3 reminder_schedule.py:174-188 (F20).
	for _, bad := range []string{"2026-12-01t09:00+08:00", " 2026-12-01T09:00+08:00 "} {
		if _, err := reminder.ParseFireAt(bad); err == nil {
			t.Fatalf("expected ParseFireAt(%q) to fail", bad)
		}
	}
	// RenderFireBody preserves HTML characters verbatim without escaping (0.3 ensure_ascii=False, F25).
	body := reminder.RenderFireBody(reminder.Reminder{
		ID:    "01950000-0000-7000-8000-000000000001",
		Title: `Check <prod> & "logs"`,
	}, "dm:@alice", 0)
	if !strings.Contains(body, `"Check <prod> & \"logs\""`) {
		t.Fatalf("expected RenderFireBody without HTML escaping (F25), got %q", body)
	}

	// 2. Audit events emitted across the full reminder lifecycle.
	baseMs := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC).UnixMilli()
	cs, rs, clk := setupReminderEnv(t, baseMs)

	var (
		mu     sync.Mutex
		events []string
	)
	rs.SetAuditFunc(func(_ context.Context, eventName, _, _ string, _ map[string]any) {
		mu.Lock()
		events = append(events, eventName)
		mu.Unlock()
	})

	rec, err := cs.RecordInbound(ctx, "ag-1", "ch-1", "bot1", channel.InboundEvent{
		ConversationKey: "dm:rem-audit",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "m1",
		SenderType:      conversation.SenderHuman,
		SenderID:        "u1",
		SenderHandle:    "alice",
		Body:            "remind me later",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}

	delay := 60
	created, err := rs.Schedule(ctx, reminder.ScheduleRequest{
		AgentID:             "ag-1",
		ScopeConversationID: rec.Conversation.ID,
		MessageID:           rec.Message.ID,
		Title:               "check deploy",
		DelaySeconds:        &delay,
		Timezone:            "UTC",
	})
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}

	newTitle := "check deploy v2"
	if _, err := rs.Update(ctx, reminder.UpdateRequest{
		AgentID:             "ag-1",
		ScopeConversationID: rec.Conversation.ID,
		ReminderID:          created.ID,
		Title:               &newTitle,
	}); err != nil {
		t.Fatalf("Update: %v", err)
	}

	// Advance clock past fire time and materialize due reminders via Scheduler -> emits reminder.fired.
	clk.Store(baseMs + 120_000)
	w := timerwheel.StartNew()
	t.Cleanup(func() { _ = w.Close() })
	woke := make(chan struct{}, 1)
	sched := reminder.NewScheduler(rs, w, func(_ context.Context, _, _ string, _ conversation.Message) {
		select {
		case woke <- struct{}{}:
		default:
		}
	})
	if err := sched.Start(ctx); err != nil {
		t.Fatalf("sched.Start: %v", err)
	}
	defer sched.Stop()
	select {
	case <-woke:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for due reminder to fire")
	}

	// Snooze fired reminder back to scheduled -> emits reminder.snoozed.
	if _, err := rs.Snooze(ctx, reminder.SnoozeRequest{
		AgentID:             "ag-1",
		ScopeConversationID: rec.Conversation.ID,
		ReminderID:          created.ID,
		By:                  "5m",
	}); err != nil {
		t.Fatalf("Snooze: %v", err)
	}

	// Cancel scheduled reminder -> emits reminder.canceled.
	if _, err := rs.Cancel(ctx, reminder.CancelRequest{
		AgentID:             "ag-1",
		ScopeConversationID: rec.Conversation.ID,
		ReminderID:          created.ID,
	}); err != nil {
		t.Fatalf("Cancel: %v", err)
	}

	mu.Lock()
	gotEvents := append([]string(nil), events...)
	mu.Unlock()
	wantOrder := []string{
		"reminder.scheduled",
		"reminder.updated",
		"reminder.fired",
		"reminder.snoozed",
		"reminder.canceled",
	}
	if strings.Join(gotEvents, ",") != strings.Join(wantOrder, ",") {
		t.Fatalf("unexpected reminder audit sequence: got %v, want %v", gotEvents, wantOrder)
	}

	// 3. Extra CLI arguments rejected on reminder subcommands.
	home := t.TempDir()
	srv, err := ipc.NewServer(home)
	if err != nil {
		t.Fatal(err)
	}
	reminder.RegisterIPC(srv, rs)
	srv.Start(ctx)
	defer srv.Close()
	tok := srv.IssueToken(ipc.SessionClaims{AgentID: "ag-1", ActorID: "ag-1", WorkspaceDir: home, Mode: config.ModeDangerousIndividual})
	client := &bcc.Client{Endpoint: srv.Endpoint(), Token: tok}
	cliOpts := bcc.CLIOptions{
		Extra: map[string]bcc.SubcommandHandler{
			"reminder": reminder.CLISubcommand(),
		},
	}
	for _, argv := range [][]string{
		{"reminder", "list", "--bogus"},
		{"reminder", "list", "unexpected-positional"},
		{"reminder", "cancel", "--id", created.ID, "extra"},
	} {
		var out, stderr bytes.Buffer
		if code := bcc.RunCLI(ctx, client, argv, strings.NewReader(""), &out, &stderr, cliOpts); code == 0 {
			t.Fatalf("expected non-zero exit for %v, got stdout=%q", argv, out.String())
		}
	}
}
