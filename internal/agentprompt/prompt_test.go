package agentprompt

import (
	"strings"
	"testing"
	"time"

	"github.com/yuchanns/moelua"
)

func TestDeveloperInstructionsParity(t *testing.T) {
	got, err := RenderDeveloperInstructions(DeveloperInstructionInput{
		AgentName: "有马佳奈",
		BotNames:  []string{"armslave_bot"},
		AgentID:   "agent-1",
		Workspace: "/tmp/ws",
		Mode:      "session",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(got, "You're armslave_bot, A.K.A 有马佳奈, an AI agent in bcn") {
		t.Fatalf("line 1 = %q", strings.SplitN(got, "\n", 2)[0])
	}
	if !strings.Contains(got, "- Workspace: /tmp/ws\n") {
		t.Fatalf("workspace line missing")
	}
	if !strings.Contains(got, "call `bcc message check` and use `bcc message read`") {
		t.Fatalf("session mode notice rule missing")
	}
	if !strings.HasSuffix(got, "continue your current work.\n\n") {
		t.Fatalf("expected trailing blank line, got suffix %q", got[len(got)-40:])
	}

	gotMulti, err := RenderDeveloperInstructions(DeveloperInstructionInput{
		AgentName: "Kana",
		BotNames:  []string{"BotA", "BotB", "BotC"},
		AgentID:   "agent-1",
		Workspace: "/tmp/ws",
		Mode:      "dangerous_individual",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(gotMulti, "You're BotA, BotB and BotC, A.K.A Kana, an AI agent in bcn") {
		t.Fatalf("multi bot line 1 = %q", strings.SplitN(gotMulti, "\n", 2)[0])
	}
	if !strings.Contains(gotMulti, "call `bcc inbox check`; use `bcc message check` / `bcc message read`") {
		t.Fatalf("dangerous_individual notice rule missing")
	}

	gotZero, err := RenderDeveloperInstructions(DeveloperInstructionInput{
		AgentName: "Kana",
		AgentID:   "agent-1",
		Workspace: "/tmp/ws",
		Mode:      "session",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(gotZero, "You're Kana, an AI agent in bcn") {
		t.Fatalf("zero bot line 1 = %q", strings.SplitN(gotZero, "\n", 2)[0])
	}
}

func TestInboxNoticeParity(t *testing.T) {
	msgs := []NoticeMessage{
		{
			Target:      "dm:cs-1",
			Seq:         10,
			MessageID:   "019a0000-0000-7000-8000-000000000001",
			TargetKind:  "dm",
			HasSender:   true,
			SenderLabel: "erin",
		},
		{
			Target:        "group:cs-2",
			Seq:           20,
			MessageID:     "019a0000-0000-7000-8000-000000000002",
			TargetKind:    "group",
			MentionsAgent: true,
			Threaded:      true,
			HasSender:     true,
			SenderLabel:   "alice",
		},
		{
			Target:      "dm:cs-1",
			Seq:         15,
			MessageID:   "019a0000-0000-7000-8000-000000000003",
			TargetKind:  "dm",
			HasSender:   true,
			SenderLabel: "bob",
		},
	}

	got, err := RenderInboxNotice(msgs, 5, true, []string{
		"Scheduled maintenance tonight at 02:00 UTC.",
		"Keep replies concise.",
	})
	if err != nil {
		t.Fatal(err)
	}
	want := "[inbox notice:\n" +
		"Inbox update: 5 unread messages total; 2 changed targets\n" +
		"group:cs-2  pending: 1 message · first msg=019a0000 · latest sender @alice · latest msg=019a0000 · you were mentioned · thread\n" +
		"dm:cs-1  pending: 2 messages · first msg=019a0000 · latest sender @bob · latest msg=019a0000 · dm\n" +
		"Scheduled maintenance tonight at 02:00 UTC.\n" +
		"Keep replies concise.\n" +
		"]"
	if got != want {
		t.Fatalf("inbox notice:\ngot:\n%q\nwant:\n%q", got, want)
	}

	steer, err := RenderInboxNotice(msgs[:1], 1, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	wantSteer := "[inbox notice:\n" +
		"Inbox update: 1 unread message total; 1 changed target\n" +
		"dm:cs-1  pending: 1 message · first msg=019a0000 · latest sender @erin · latest msg=019a0000 · dm]"
	if steer != wantSteer {
		t.Fatalf("steer notice:\ngot:\n%q\nwant:\n%q", steer, wantSteer)
	}
}

func TestInboxNoticeOrdersTargetsByTimestampBeforeSeq(t *testing.T) {
	msgs := []NoticeMessage{
		{
			Target:       "group:old",
			Seq:          50,
			ReceivedAtMs: 1000,
			MessageID:    "019a0000-0000-7000-8000-000000000010",
			TargetKind:   "group",
			HasSender:    true,
			SenderLabel:  "alice",
		},
		{
			Target:       "dm:new",
			Seq:          1,
			ReceivedAtMs: 5000,
			MessageID:    "019a0000-0000-7000-8000-000000000020",
			TargetKind:   "dm",
			HasSender:    true,
			SenderLabel:  "bob",
		},
	}
	got, err := RenderInboxNotice(msgs, 2, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	newIdx := strings.Index(got, "dm:new")
	oldIdx := strings.Index(got, "group:old")
	if newIdx < 0 || oldIdx < 0 || newIdx >= oldIdx {
		t.Fatalf("expected dm:new (at=5000, seq=1) before group:old (at=1000, seq=50), got:\n%s", got)
	}
}

func TestRuntimeFailedAndApprovalNoPersonAndLocalDay(t *testing.T) {
	failed, err := RenderRuntimeFailed("boom", false)
	if err != nil || failed != "Execution failed: boom" {
		t.Fatalf("failed = %q %v", failed, err)
	}
	unknown, err := RenderRuntimeFailed("lost connection", true)
	if err != nil || unknown != "Execution status is unknown: lost connection" {
		t.Fatalf("unknown = %q %v", unknown, err)
	}
	noPerson, err := RenderApprovalNoPerson()
	if err != nil || noPerson != "No person can approve tool use here. Explain in your reply." {
		t.Fatalf("noPerson = %q %v", noPerson, err)
	}
	ts := time.Date(2026, 12, 1, 23, 30, 0, 0, time.UTC).UnixMilli()
	day, startMs, endMs := LocalDayBounds(ts, time.UTC)
	if day != "2026-12-01" ||
		startMs != time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixMilli() ||
		endMs != time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC).UnixMilli() {
		t.Fatalf("LocalDayBounds = (%q, %d, %d)", day, startMs, endMs)
	}
	if LocalDay(ts, time.UTC) != "2026-12-01" {
		t.Fatalf("LocalDay = %q", LocalDay(ts, time.UTC))
	}
	if la, err := time.LoadLocation("America/Los_Angeles"); err == nil {
		// 2026-03-08 is a 23-hour spring-forward DST day in Los Angeles.
		dstTs := time.Date(2026, 3, 8, 12, 0, 0, 0, la).UnixMilli()
		d, s, e := LocalDayBounds(dstTs, la)
		if d != "2026-03-08" || e-s != 23*int64(time.Hour/time.Millisecond) {
			t.Fatalf("DST LocalDayBounds = (%q, %d, %d), diff=%d", d, s, e, e-s)
		}
	}
}

func TestPreloadDeveloperInstructionsParityAndAccounting(t *testing.T) {
	want, err := RenderDeveloperInstructions(DeveloperInstructionInput{
		AgentName: "有马佳奈",
		BotNames:  []string{"armslave_bot", "kana"},
		AgentID:   "agent-1",
		Workspace: "/tmp/ws",
		Mode:      "session",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(want) < 8192 {
		t.Fatalf("expected substantial developer instructions, got len=%d", len(want))
	}

	for _, limit := range []int64{0, 64 << 20} {
		s, err := moelua.New()
		if err != nil {
			t.Fatal(err)
		}
		mods, err := Preload(s, nil)
		if err != nil {
			s.Close()
			t.Fatal(err)
		}
		if err := s.Globals().SetString("prompt", mods[0]); err != nil {
			s.Close()
			t.Fatal(err)
		}
		if limit > 0 {
			s.SetMemoryLimit(limit)
		}
		if _, err := s.DoString(`collectgarbage("collect")`); err != nil {
			s.Close()
			t.Fatal(err)
		}
		before := s.MemoryStats().Budget()
		vals, err := s.DoString(`
			_G.inst = prompt.render_developer_instructions("有马佳奈", { "armslave_bot", "kana" }, "agent-1", "/tmp/ws", "session")
			collectgarbage("collect")
			return _G.inst
		`)
		if err != nil {
			s.Close()
			t.Fatalf("limit=%d: %v", limit, err)
		}
		got, _ := s.ToString(vals[0])
		if got != want {
			s.Close()
			t.Fatalf("limit=%d output mismatch (got len=%d want len=%d)", limit, len(got), len(want))
		}
		delta := s.MemoryStats().Budget() - before
		if limit > 0 && delta < int64(len(want)) {
			s.Close()
			t.Fatalf("limited VM bypassed accounting: delta=%d want>=%d", delta, len(want))
		}
		if limit == 0 && delta >= int64(len(want)) {
			s.Close()
			t.Fatalf("unrestricted VM did not use external string: delta=%d len=%d", delta, len(want))
		}
		s.Close()
	}
}
