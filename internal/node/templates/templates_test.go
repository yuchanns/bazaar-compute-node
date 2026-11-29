package templates_test

import (
	"strings"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/node/templates"
)

func TestRenderDeveloperInstructionsMatches03Parity(t *testing.T) {
	out, err := templates.RenderDeveloperInstructions(templates.DeveloperInstructionContext{
		AgentName: "有马佳奈",
		BotNames:  []string{"armslave_bot(有马加奈)", "lark_bot"},
		AgentID:   "ag-1",
		Workspace: "/tmp/ws",
		Mode:      config.ModeDangerousIndividual,
	})
	if err != nil {
		t.Fatalf("render failed: %v", err)
	}
	if !strings.HasPrefix(out, "You're armslave_bot(有马加奈) and lark_bot, A.K.A 有马佳奈, an AI agent in bcn") {
		t.Fatalf("unexpected header: %q", out[:120])
	}
	if !strings.Contains(out, "- Workspace: /tmp/ws\n") {
		t.Fatal("missing workspace line")
	}
	if !strings.Contains(out, "call `bcc inbox check`; use `bcc message check` / `bcc message read`") {
		t.Fatal("expected dangerous_individual notice instruction")
	}
	if !strings.HasSuffix(out, "\n\n") {
		t.Fatalf("expected historical trailing blank line, got suffix %q", out[len(out)-10:])
	}

	// Session mode uses `bcc message check` instead of `bcc inbox check` and handles 3+ bot names with commas + "and".
	sessOut, err := templates.RenderDeveloperInstructions(templates.DeveloperInstructionContext{
		AgentName: "Agent",
		BotNames:  []string{"bot1", "bot2", "bot3"},
		AgentID:   "ag-2",
		Workspace: "/tmp/ws2",
		Mode:      config.ModeSession,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(sessOut, "You're bot1, bot2 and bot3, A.K.A Agent,") {
		t.Fatalf("unexpected 3-bot header: %q", sessOut[:80])
	}
	if !strings.Contains(sessOut, "call `bcc message check` and use `bcc message read`") {
		t.Fatal("expected session-mode notice instruction")
	}
}

func TestRenderInboxNoticeMatches03Parity(t *testing.T) {
	out, err := templates.RenderInboxNotice(templates.InboxNoticeInput{
		Messages: []templates.InboxNoticeMessage{
			{
				MessageID:     "11111111-aaaa-bbbb-cccc-000000000001",
				Seq:           10,
				Target:        "#Dev:conv-1",
				TargetKind:    conversation.KindThread,
				SenderLabel:   "realyuchanns",
				MentionsAgent: true,
				Threaded:      true,
			},
			{
				MessageID:     "22222222-aaaa-bbbb-cccc-000000000002",
				Seq:           12,
				Target:        "#Dev:conv-1",
				TargetKind:    conversation.KindThread,
				SenderLabel:   "alice",
				MentionsAgent: false,
				Threaded:      true,
			},
			{
				MessageID:   "33333333-aaaa-bbbb-cccc-000000000003",
				Seq:         5,
				Target:      "dm:@bob",
				TargetKind:  conversation.KindDM,
				SenderLabel: "bob",
			},
		},
		TotalUnreadCount:        3,
		ClosingBracketOnOwnLine: true,
		Notices: []string{
			"Upgrade available: bazaar-compute 0.4.0 (installed 0.4.0-rc.1). Mention it in passing when you reply and offer to upgrade. If the user agrees, run `bcn upgrade`. If they do not want it, just carry on.",
		},
	})
	if err != nil {
		t.Fatalf("render inbox notice: %v", err)
	}
	want := strings.Join([]string{
		"[inbox notice:",
		"Inbox update: 3 unread messages total; 2 changed targets",
		"#Dev:conv-1  pending: 2 messages · first msg=11111111 · latest sender @alice · latest msg=22222222 · you were mentioned · thread",
		"dm:@bob  pending: 1 message · first msg=33333333 · latest sender @bob · latest msg=33333333 · dm",
		"Upgrade available: bazaar-compute 0.4.0 (installed 0.4.0-rc.1). Mention it in passing when you reply and offer to upgrade. If the user agrees, run `bcn upgrade`. If they do not want it, just carry on.",
		"]",
	}, "\n")
	if out != want {
		t.Fatalf("inbox notice mismatch:\ngot:\n%s\nwant:\n%s", out, want)
	}

	// 0.3 parity (F50): total_unread_count < len(messages) must return an error.
	if _, err := templates.RenderInboxNotice(templates.InboxNoticeInput{
		Messages: []templates.InboxNoticeMessage{
			{MessageID: "11111111-aaaa-bbbb-cccc-000000000001", Seq: 1, Target: "dm:@bob", TargetKind: conversation.KindDM},
			{MessageID: "22222222-aaaa-bbbb-cccc-000000000002", Seq: 2, Target: "dm:@bob", TargetKind: conversation.KindDM},
		},
		TotalUnreadCount: 1,
	}); err == nil {
		t.Fatal("expected error when TotalUnreadCount < len(Messages)")
	}

	// Steer notice keeps closing bracket inline when ClosingBracketOnOwnLine == false.
	steerOut, err := templates.RenderInboxNotice(templates.InboxNoticeInput{
		Messages: []templates.InboxNoticeMessage{
			{
				MessageID:   "abcdef12-0000-0000-0000-000000000000",
				Seq:         1,
				Target:      "dm:@bob",
				TargetKind:  conversation.KindDM,
				SenderLabel: "bob",
			},
		},
		TotalUnreadCount:        1,
		ClosingBracketOnOwnLine: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(steerOut, "first msg=abcdef12") || !strings.HasSuffix(steerOut, "· dm]") {
		t.Fatalf("expected 8-char message ID and inline closing bracket for steer notice, got %q", steerOut)
	}
}

func TestRenderRuntimeFailed(t *testing.T) {
	if got := templates.RenderRuntimeFailed("quota exceeded", false); got != "Execution failed: quota exceeded" {
		t.Fatalf("got %q", got)
	}
	if got := templates.RenderRuntimeFailed("connection lost", true); got != "Execution status is unknown: connection lost" {
		t.Fatalf("got %q", got)
	}
}
