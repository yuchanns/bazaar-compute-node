package reminder_test

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bcc"
	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/node/ipc"
	"github.com/yuchanns/bazaar-compute-node/internal/node/reminder"
	"github.com/yuchanns/bazaar-compute-node/internal/sqlitetest"
	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

func setupReminderEnv(t *testing.T, initialMs int64) (*conversation.Store, *reminder.Store, *atomic.Int64) {
	t.Helper()
	db, err := sqlitetest.Open(context.Background(), filepath.Join(t.TempDir(), "rem.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	var clk atomic.Int64
	clk.Store(initialMs)
	nowFn := func() int64 { return clk.Load() }

	cs := conversation.NewStore(db)
	cs.SetClock(nowFn)
	rs := reminder.NewStore(db, cs)
	rs.SetClock(nowFn)
	return cs, rs, &clk
}

func TestRecurrenceDSTSpringForwardFallBackAndCanonicalization(t *testing.T) {
	// 1. Weekly rule canonicalizes deduplicated sorted weekdays.
	rec, err := reminder.ParseRepeatRule("weekly:fri,mon,mon@09:00")
	if err != nil {
		t.Fatalf("ParseRepeatRule weekly: %v", err)
	}
	if rec.Canonical != "weekly:mon,fri@09:00" {
		t.Fatalf("expected canonical weekly:mon,fri@09:00, got %q", rec.Canonical)
	}

	// 2. DST spring-forward: 2026-03-08 02:30 in America/New_York does not exist;
	// 0.3 advances minute-by-minute to first valid instant on the SAME day (03:00 EDT = 07:00Z).
	beforeSpring := time.Date(2026, 3, 8, 6, 0, 0, 0, time.UTC).UnixMilli() // 01:00 EST
	springMs, err := reminder.NextRecurrenceMs(beforeSpring, "daily@02:30", "America/New_York")
	if err != nil {
		t.Fatalf("spring-forward NextRecurrenceMs: %v", err)
	}
	wantSpring := "2026-03-08T07:00:00.000Z"
	if got := reminder.FormatUTCTimestamp(springMs); got != wantSpring {
		t.Fatalf("DST spring-forward mismatch: got %s, want %s", got, wantSpring)
	}

	// 3. DST fall-back: 2026-11-01 01:30 in America/New_York happens twice (EDT -04:00 then EST -05:00);
	// 0.3 fold=0 picks the earlier EDT instant (05:30Z).
	beforeFall := time.Date(2026, 11, 1, 4, 30, 0, 0, time.UTC).UnixMilli() // 00:30 EDT
	fallMs, err := reminder.NextRecurrenceMs(beforeFall, "daily@01:30", "America/New_York")
	if err != nil {
		t.Fatalf("fall-back NextRecurrenceMs: %v", err)
	}
	wantFall := "2026-11-01T05:30:00.000Z"
	if got := reminder.FormatUTCTimestamp(fallMs); got != wantFall {
		t.Fatalf("DST fall-back fold=0 mismatch: got %s, want %s", got, wantFall)
	}
}

func TestReminderDynamicModeVisibilitySnoozeUpdateCancel(t *testing.T) {
	ctx := context.Background()
	baseMs := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC).UnixMilli()
	cs, rs, clk := setupReminderEnv(t, baseMs)

	r1, err := cs.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:101",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "m101",
		SenderID:        "101",
		SenderHandle:    "alice",
		Body:            "remind me about CI",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	r2, err := cs.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:202",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "m202",
		SenderID:        "202",
		SenderHandle:    "bob",
		Body:            "other chat",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}

	// Reject non-positive delay_seconds and empty title (0.3 permits whitespace-only titles without Cc, F20).
	zeroDelay := 0
	if _, err := rs.Schedule(ctx, reminder.ScheduleRequest{
		AgentID:      "ag-1",
		Title:        "check",
		MessageID:    r1.Message.ID,
		DelaySeconds: &zeroDelay,
	}); err == nil {
		t.Fatal("expected zero delay_seconds to be rejected")
	}
	d60 := 60
	if _, err := rs.Schedule(ctx, reminder.ScheduleRequest{
		AgentID:      "ag-1",
		Title:        "",
		MessageID:    r1.Message.ID,
		DelaySeconds: &d60,
	}); err == nil {
		t.Fatal("expected empty title to be rejected")
	}
	if _, err := rs.Schedule(ctx, reminder.ScheduleRequest{
		AgentID:      "ag-1",
		Title:        "bad\ntitle",
		MessageID:    r1.Message.ID,
		DelaySeconds: &d60,
	}); err == nil {
		t.Fatal("expected title with Cc control character to be rejected")
	}

	// Schedule in session mode (conv1).
	sched, err := rs.Schedule(ctx, reminder.ScheduleRequest{
		AgentID:             "ag-1",
		ScopeConversationID: r1.Conversation.ID,
		Title:               "Check CI status",
		MessageID:           r1.Message.ID,
		DelaySeconds:        &d60,
	})
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	origFireAt := baseMs + 60_000
	if sched.FireAt != origFireAt {
		t.Fatalf("expected fire_at=%d, got %d", origFireAt, sched.FireAt)
	}

	// Dynamic mode visibility: switching to dangerous_individual (scope="") MUST still see it,
	// while session mode on conv2 MUST NOT see it!
	allVisible, err := rs.List(ctx, reminder.ListRequest{AgentID: "ag-1", ScopeConversationID: ""})
	if err != nil || len(allVisible) != 1 || allVisible[0].ID != sched.ID {
		t.Fatalf("dangerous_individual mode must see session-created reminder: %+v err=%v", allVisible, err)
	}
	otherConvVisible, err := rs.List(ctx, reminder.ListRequest{AgentID: "ag-1", ScopeConversationID: r2.Conversation.ID})
	if err != nil || len(otherConvVisible) != 0 {
		t.Fatalf("other session must not see conv1 reminder: %+v err=%v", otherConvVisible, err)
	}

	// Advance clock by 20s: snoozing a SCHEDULED reminder by 10m MUST add to fire_at (NOT now!).
	clk.Add(20_000)
	snoozed, err := rs.Snooze(ctx, reminder.SnoozeRequest{
		AgentID:    "ag-1",
		ReminderID: sched.ID,
		By:         "10m",
	})
	if err != nil {
		t.Fatalf("Snooze scheduled: %v", err)
	}
	wantSnoozed := origFireAt + 10*60_000
	if snoozed.FireAt != wantSnoozed {
		t.Fatalf("scheduled snooze must compute fire_at + by (%d), got %d (now+by would be %d)", wantSnoozed, snoozed.FireAt, clk.Load()+10*60_000)
	}

	// Update --in, --cadence, --title, and reject past --fire-at or multi-field update.
	in30m := "30m"
	upd1, err := rs.Update(ctx, reminder.UpdateRequest{
		AgentID:    "ag-1",
		ReminderID: sched.ID,
		InDuration: &in30m,
	})
	if err != nil || upd1.FireAt != clk.Load()+30*60_000 {
		t.Fatalf("update --in failed: %+v err=%v", upd1, err)
	}
	cad := "every:15m"
	upd2, err := rs.Update(ctx, reminder.UpdateRequest{
		AgentID:    "ag-1",
		ReminderID: sched.ID,
		Cadence:    &cad,
	})
	if err != nil || upd2.RepeatRule != "every:15m" {
		t.Fatalf("update --cadence failed: %+v err=%v", upd2, err)
	}
	pastISO := "2020-01-01T00:00:00Z"
	if _, err := rs.Update(ctx, reminder.UpdateRequest{
		AgentID:    "ag-1",
		ReminderID: sched.ID,
		FireAt:     &pastISO,
	}); err == nil {
		t.Fatal("expected past --fire-at update to be rejected")
	}
	newTitle := "Updated CI check"
	if _, err := rs.Update(ctx, reminder.UpdateRequest{
		AgentID:    "ag-1",
		ReminderID: sched.ID,
		Title:      &newTitle,
		Cadence:    &cad,
	}); err == nil {
		t.Fatal("expected multi-field update to be rejected")
	}

	// Cancel -> status=canceled, visible only with --all or --status canceled; cannot snooze/cancel again.
	canceled, err := rs.Cancel(ctx, reminder.CancelRequest{AgentID: "ag-1", ReminderID: sched.ID})
	if err != nil || canceled.Status != reminder.StatusCanceled || canceled.CanceledAt == 0 {
		t.Fatalf("Cancel failed: %+v err=%v", canceled, err)
	}
	defList, err := rs.List(ctx, reminder.ListRequest{AgentID: "ag-1"})
	if err != nil || len(defList) != 0 {
		t.Fatalf("default list must exclude canceled reminders: %+v err=%v", defList, err)
	}
	allList, err := rs.List(ctx, reminder.ListRequest{AgentID: "ag-1", All: true})
	if err != nil || len(allList) != 1 {
		t.Fatalf("--all list must include canceled reminder: %+v err=%v", allList, err)
	}
	_, err = rs.Snooze(ctx, reminder.SnoozeRequest{AgentID: "ag-1", ReminderID: sched.ID, By: "5m"})
	var cmdErr *conversation.CommandError
	if !errors.As(err, &cmdErr) || cmdErr.Code != "REMINDER_NOT_SCHEDULED" {
		t.Fatalf("expected REMINDER_NOT_SCHEDULED snoozing canceled reminder, got %v", err)
	}
}

func TestSchedulerDriftFreeFiringAnchorResolutionAndCLIEndToEnd(t *testing.T) {
	ctx := context.Background()
	baseMs := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC).UnixMilli()
	cs, rs, clk := setupReminderEnv(t, baseMs)

	inb, err := cs.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:303",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "prov-anchor-303",
		SenderID:        "303",
		SenderHandle:    "yuchanns",
		Body:            "ping me later",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var woken []conversation.Message
	wheel := timerwheel.StartNew()
	defer wheel.Close()
	sched := reminder.NewScheduler(rs, wheel, func(_ context.Context, _, _ string, msg conversation.Message) {
		mu.Lock()
		woken = append(woken, msg)
		mu.Unlock()
	})

	home := t.TempDir()
	srv, err := ipc.NewServer(home)
	if err != nil {
		t.Fatal(err)
	}
	reminder.RegisterIPC(srv, rs)
	srv.Start(ctx)
	defer srv.Close()

	tok := srv.IssueToken(ipc.SessionClaims{
		AgentID: "ag-1",
		ActorID: "ag-1",
		Mode:    config.ModeDangerousIndividual,
	})
	client := &bcc.Client{Endpoint: srv.Endpoint(), Token: tok}
	cliOpts := bcc.CLIOptions{
		Extra: map[string]bcc.SubcommandHandler{
			"reminder": reminder.CLISubcommand(),
		},
	}
	run := func(args ...string) (int, string, string) {
		var out, errBuf bytes.Buffer
		code := bcc.RunCLI(ctx, client, args, nil, &out, &errBuf, cliOpts)
		return code, out.String(), errBuf.String()
	}

	// 1. Schedule one-time reminder (at 10:01) and recurring every:15m reminder (first at 10:15).
	code, out, errOut := run("reminder", "schedule", "--title", "One-shot check", "--message-id", inb.Message.ID, "--delay-seconds", "60")
	if code != 0 || !strings.Contains(out, "Reminder scheduled: #") || !strings.Contains(out, "(one-time)") {
		t.Fatalf("CLI schedule one-time failed: code=%d out=%q err=%q", code, out, errOut)
	}
	code, out, errOut = run("reminder", "schedule", "--title", "Recurring check", "--message-id", inb.Message.ID, "--repeat", "every:15m")
	if code != 0 || !strings.Contains(out, "(every:15m)") {
		t.Fatalf("CLI schedule recurring failed: code=%d out=%q err=%q", code, out, errOut)
	}

	// 2. Simulate late firing at 10:22:00 (7 minutes past recurring 10:15:00 slot!).
	clk.Store(baseMs + 22*60_000)
	if err := sched.MaterializeDue(ctx); err != nil {
		t.Fatalf("MaterializeDue: %v", err)
	}

	mu.Lock()
	firedMsgs := append([]conversation.Message(nil), woken...)
	mu.Unlock()
	if len(firedMsgs) != 2 {
		t.Fatalf("expected 2 fired system messages, got %d", len(firedMsgs))
	}
	// ResolveAnchor must recover the original inbound message with ProviderMsgID!
	anchor, err := rs.ResolveAnchor(ctx, "ag-1", firedMsgs[0])
	if err != nil || anchor == nil || anchor.ProviderMsgID != "prov-anchor-303" {
		t.Fatalf("ResolveAnchor failed: anchor=%+v err=%v", anchor, err)
	}

	// Recurring reminder must have advanced DRIFT-FREE to 10:30:00 (10:15 + 15m), NOT 10:37:00!
	rems, err := rs.List(ctx, reminder.ListRequest{AgentID: "ag-1"})
	if err != nil || len(rems) != 2 {
		t.Fatalf("List after fire: %+v err=%v", rems, err)
	}
	var oneShot, recurring reminder.Reminder
	for _, r := range rems {
		if r.RepeatRule == "" {
			oneShot = r
		} else {
			recurring = r
		}
	}
	if oneShot.Status != reminder.StatusFired || oneShot.LastOccurrenceNo != 1 {
		t.Fatalf("expected one-shot status=fired occ=1, got %+v", oneShot)
	}
	wantNext := baseMs + 30*60_000
	if recurring.Status != reminder.StatusScheduled || recurring.FireAt != wantNext || recurring.LastOccurrenceNo != 1 {
		t.Fatalf("expected recurring drift-free next=%s, got status=%s next=%s occ=%d",
			reminder.FormatUTCTimestamp(wantNext), recurring.Status, reminder.FormatUTCTimestamp(recurring.FireAt), recurring.LastOccurrenceNo)
	}

	// 3. Updating a FIRED one-shot reminder must fail with REMINDER_UPDATE_FAILED and snooze hint;
	// snoozing it reschedules to now + by!
	code, _, errOut = run("reminder", "update", "--id", oneShot.ID, "--title", "nope")
	if code != 1 || !strings.Contains(errOut, "Code: REMINDER_UPDATE_FAILED") || !strings.Contains(errOut, "bcc reminder snooze") {
		t.Fatalf("expected fired update rejection + snooze hint, got code=%d err=%q", code, errOut)
	}
	code, out, errOut = run("reminder", "snooze", "--id", oneShot.ID, "--by", "5m")
	if code != 0 || !strings.Contains(out, "Reminder snoozed: #"+oneShot.ID) || !strings.Contains(out, reminder.FormatUTCTimestamp(clk.Load()+5*60_000)) {
		t.Fatalf("snooze fired reminder failed: code=%d out=%q err=%q", code, out, errOut)
	}

	// 4. CLI list renders next=, anchor=, and repeat cadence matching 0.3 reminder_list.tpl.
	code, out, errOut = run("reminder", "list", "--status", "scheduled")
	if code != 0 || !strings.Contains(out, "anchor="+inb.Message.ID) || !strings.Contains(out, "(every:15m)") || !strings.Contains(out, "next=") {
		t.Fatalf("CLI list mismatch: code=%d out=%q err=%q", code, out, errOut)
	}
}

func TestLordHowe30MinDSTOverlapSelectsFold0(t *testing.T) {
	// Australia/Lord_Howe falls back by 30 minutes on 2026-04-05 at 02:00 (+11:00 -> +10:30),
	// so 01:45 occurs twice: fold=0 at 2026-04-04T14:45:00Z (+11:00) and fold=1 at 15:15:00Z (+10:30).
	loc, err := time.LoadLocation("Australia/Lord_Howe")
	if err != nil {
		t.Skipf("Australia/Lord_Howe tzdata unavailable: %v", err)
	}
	baseMs := time.Date(2026, 4, 4, 10, 0, 0, 0, time.UTC).UnixMilli()
	gotMs, err := reminder.NextRecurrenceMs(baseMs, "daily@01:45", loc.String())
	if err != nil {
		t.Fatalf("NextRecurrenceMs(Australia/Lord_Howe): %v", err)
	}
	wantMs := time.Date(2026, 4, 4, 14, 45, 0, 0, time.UTC).UnixMilli()
	if gotMs != wantMs {
		t.Fatalf("expected fold=0 instant %s, got %s",
			reminder.FormatUTCTimestamp(wantMs), reminder.FormatUTCTimestamp(gotMs))
	}
}

func TestMaterializeDueCommitsTransitionAndSystemMessageAtomically(t *testing.T) {
	ctx := context.Background()
	db, err := sqlitetest.Open(ctx, filepath.Join(t.TempDir(), "atomic-rem.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	var clk atomic.Int64
	baseMs := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC).UnixMilli()
	clk.Store(baseMs)

	cs := conversation.NewStore(db)
	cs.SetClock(func() int64 { return clk.Load() })
	rs := reminder.NewStore(db, cs)
	rs.SetClock(func() int64 { return clk.Load() })

	inb, err := cs.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:888",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "atom-rem-1",
		SenderID:        "888",
		SenderHandle:    "atom_user",
		Body:            "remind me atomically",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}

	delay := 60
	rem, err := rs.Schedule(ctx, reminder.ScheduleRequest{
		AgentID:      "ag-1",
		Title:        "atomic check",
		MessageID:    inb.Message.ID,
		DelaySeconds: &delay,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Inject a failure during system message INSERT so the reminder UPDATE must roll back atomically!
	if _, err := db.ExecContext(ctx,
		`CREATE TRIGGER fail_sys_msg BEFORE INSERT ON messages
		 WHEN NEW.sender_type = 'system'
		 BEGIN SELECT RAISE(ABORT, 'injected message insert failure'); END;`,
	); err != nil {
		t.Fatal(err)
	}

	clk.Store(baseMs + 120_000)
	sched := reminder.NewScheduler(rs, nil, nil)
	if err := sched.MaterializeDue(ctx); err == nil {
		t.Fatal("expected MaterializeDue to fail when system message insert aborts")
	}

	// Reminder MUST still be scheduled at revision=1, last_occurrence_no=0!
	rems, err := rs.List(ctx, reminder.ListRequest{AgentID: "ag-1", All: true})
	if err != nil || len(rems) != 1 {
		t.Fatalf("list after failed fire: %+v err=%v", rems, err)
	}
	if rems[0].ID != rem.ID || rems[0].Status != reminder.StatusScheduled || rems[0].Revision != 1 || rems[0].LastOccurrenceNo != 0 {
		t.Fatalf("reminder transition was not rolled back atomically: %+v", rems[0])
	}

	// Drop the trigger and retry: now BOTH transition and system message commit cleanly!
	if _, err := db.ExecContext(ctx, `DROP TRIGGER fail_sys_msg`); err != nil {
		t.Fatal(err)
	}
	if err := sched.MaterializeDue(ctx); err != nil {
		t.Fatalf("retry MaterializeDue failed: %v", err)
	}
	rems, err = rs.List(ctx, reminder.ListRequest{AgentID: "ag-1", All: true})
	if err != nil || len(rems) != 1 || rems[0].Status != reminder.StatusFired || rems[0].LastOccurrenceNo != 1 {
		t.Fatalf("expected fired reminder after retry, got %+v err=%v", rems, err)
	}
	checked, err := cs.CheckMessages(ctx, "ag-1", "")
	if err != nil || len(checked.Messages) != 2 {
		t.Fatalf("expected inbound + fired system message after retry, got %+v err=%v", checked, err)
	}
}

func TestSchedulerStartRecoversPersistedUnreadReminderWake(t *testing.T) {
	ctx := context.Background()
	db, err := sqlitetest.Open(ctx, filepath.Join(t.TempDir(), "recover-rem.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	var clk atomic.Int64
	baseMs := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC).UnixMilli()
	clk.Store(baseMs)

	cs := conversation.NewStore(db)
	cs.SetClock(func() int64 { return clk.Load() })
	rs := reminder.NewStore(db, cs)
	rs.SetClock(func() int64 { return clk.Load() })

	inb, err := cs.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:901",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "rec-in-1",
		SenderID:        "901",
		SenderHandle:    "rec_user",
		Body:            "remind me before crash",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	// Drain initial inbound so only the fired reminder system message will be unread after firing.
	if _, err := cs.CheckMessages(ctx, "ag-1", ""); err != nil {
		t.Fatal(err)
	}

	delay := 30
	if _, err := rs.Schedule(ctx, reminder.ScheduleRequest{
		AgentID:      "ag-1",
		Title:        "crash recovery check",
		MessageID:    inb.Message.ID,
		DelaySeconds: &delay,
	}); err != nil {
		t.Fatal(err)
	}

	// Simulate firing with nil wake (as if process crashed right after DB commit before wake ran).
	clk.Store(baseMs + 60_000)
	firstSched := reminder.NewScheduler(rs, nil, nil)
	if err := firstSched.MaterializeDue(ctx); err != nil {
		t.Fatalf("first MaterializeDue: %v", err)
	}

	// Restart scheduler with a live wake callback: Start must recover and wake the unread reminder!
	var (
		mu    sync.Mutex
		woken []conversation.Message
	)
	restarted := reminder.NewScheduler(rs, nil, func(_ context.Context, _, _ string, msg conversation.Message) {
		mu.Lock()
		woken = append(woken, msg)
		mu.Unlock()
	})
	if err := restarted.Start(ctx); err != nil {
		t.Fatalf("restarted Start: %v", err)
	}
	restarted.Stop()

	mu.Lock()
	defer mu.Unlock()
	if len(woken) != 1 || woken[0].SenderType != conversation.SenderSystem || !strings.Contains(woken[0].Body, "crash recovery check") {
		t.Fatalf("expected startup recovery to wake persisted reminder notification, got %+v", woken)
	}
}

func TestDurationAndRepeatOverflowRejected(t *testing.T) {
	if _, err := reminder.ParseRepeatRule("every:9223372036854775807d"); err == nil {
		t.Fatal("expected overflow error for max-int64 days repeat rule")
	}
	if _, err := reminder.ParseRepeatRule("every:153722867280913m"); err == nil {
		t.Fatal("expected overflow error for overflowing minutes repeat rule")
	}
	if _, _, err := reminder.ParseDuration("9223372036854775807d"); err == nil {
		t.Fatal("expected overflow error for max-int64 days duration")
	}
	if _, err := reminder.NextRecurrenceMs(1<<62, "every:100000000000d", "UTC"); err == nil {
		t.Fatal("expected overflow error when advancing recurrence past MaxInt64")
	}
}
