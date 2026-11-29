package bcc_test

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bcc"
	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/node/ipc"
	"github.com/yuchanns/bazaar-compute-node/internal/sqlitetest"
)

// Independent audit verification tests from @gobugobot (I04, I05, I06):
// Verify --help never drains unread, provider metadata survives SQLite persistence,
// and system messages format with the @system: sender prefix.
func TestIndependent03HelpDoesNotConsumeUnread(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	db, err := sqlitetest.Open(ctx, filepath.Join(home, "audit.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	st := conversation.NewStore(db)
	rec, err := st.RecordInbound(ctx, "audit", "channel", "bot", channel.InboundEvent{
		ConversationKey: "dm:reader", Kind: conversation.KindDM, ProviderMsgID: "original", SenderType: "human", SenderID: "reader", Body: "Keep this message unread while I inspect help.",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	srv, err := ipc.NewServer(home)
	if err != nil {
		t.Fatal(err)
	}
	bcc.NewDispatcher(st, nil, bcc.DispatcherOptions{}).Register(srv)
	srv.Start(ctx)
	defer srv.Close()
	token := srv.IssueToken(ipc.SessionClaims{AgentID: "audit", ActorID: "audit", WorkspaceDir: home, Mode: config.ModeDangerousIndividual})
	var out, stderr bytes.Buffer
	code := bcc.RunCLI(ctx, &bcc.Client{Endpoint: srv.Endpoint(), Token: token}, []string{"message", "check", "--help"}, strings.NewReader(""), &out, &stderr, bcc.CLIOptions{})
	if code != 0 {
		t.Fatalf("help exit=%d stderr=%s", code, stderr.String())
	}
	after, err := st.GetConversation(ctx, "audit", rec.Conversation.ID)
	if err != nil {
		t.Fatal(err)
	}
	if after.DeliveredSeq != rec.Conversation.DeliveredSeq {
		t.Fatalf("--help consumed unread: delivered cursor %d -> %d; output=%q", rec.Conversation.DeliveredSeq, after.DeliveredSeq, out.String())
	}
}

func TestIndependent03InboundMetadataSurvivesPersistence(t *testing.T) {
	db, err := sqlitetest.Open(t.Context(), filepath.Join(t.TempDir(), "audit.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	st := conversation.NewStore(db)
	rec, err := st.RecordInbound(t.Context(), "audit", "channel", "bot", channel.InboundEvent{
		ConversationKey: "dm:reader", Kind: conversation.KindDM, ProviderMsgID: "original", SenderType: "human", SenderID: "reader", Body: "A threaded message", Meta: map[string]any{"threaded": true, "provider_annotation": "kept"},
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	msg, err := st.GetMessage(t.Context(), "audit", rec.Message.ID)
	if err != nil {
		t.Fatal(err)
	}
	if msg.Metadata["threaded"] != true || msg.Metadata["provider_annotation"] != "kept" {
		t.Fatalf("provider metadata lost: %#v", msg.Metadata)
	}
}

func TestIndependent03SystemSenderFormatting(t *testing.T) {
	db, err := sqlitetest.Open(t.Context(), filepath.Join(t.TempDir(), "audit.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	st := conversation.NewStore(db)
	rec, err := st.RecordInbound(t.Context(), "audit", "channel", "bot", channel.InboundEvent{
		ConversationKey: "dm:reader", Kind: conversation.KindDM, ProviderMsgID: "original", SenderType: "human", SenderID: "reader", Body: "Remind me to check this.",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.CheckMessages(t.Context(), "audit", rec.Conversation.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := st.RecordSystemMessage(t.Context(), "audit", rec.Conversation.ID, "Reminder: check this", map[string]any{"system_message_kind": "reminder"}); err != nil {
		t.Fatal(err)
	}
	res, err := st.CheckMessages(t.Context(), "audit", rec.Conversation.ID)
	if err != nil {
		t.Fatal(err)
	}
	output := bcc.FormatCheck(res)
	if !strings.Contains(output, "@system:") {
		t.Fatalf("system sender prefix missing: %q", output)
	}
}

// Strict argument validation, session-mode inbox hiding, broader ISO-8601 search bounds,
// root help wording (`node (version)`), and HTML-unescaped JSON formatting.
func TestBCCCLIArgValidationModeAndISO860103Parity(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	db, err := sqlitetest.Open(ctx, filepath.Join(home, "cli.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	st := conversation.NewStore(db)
	_, err = st.RecordInbound(ctx, "ag-1", "ch-1", "bot1", channel.InboundEvent{
		ConversationKey: "dm:alice",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "m1",
		SenderType:      conversation.SenderHuman,
		SenderID:        "u1",
		SenderHandle:    "alice",
		Body:            "release notes for <v0.4>&beta",
		TimestampMs:     1_796_115_600_000, // 2026-12-01T09:00:00Z
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	srv, err := ipc.NewServer(home)
	if err != nil {
		t.Fatal(err)
	}
	bcc.NewDispatcher(st, nil, bcc.DispatcherOptions{}).Register(srv)
	srv.Start(ctx)
	defer srv.Close()

	token := srv.IssueToken(ipc.SessionClaims{AgentID: "ag-1", ActorID: "ag-1", WorkspaceDir: home, Mode: config.ModeDangerousIndividual})
	client := &bcc.Client{Endpoint: srv.Endpoint(), Token: token}

	// 1. Extra flags/args must fail with non-zero exit code on zero-arg commands.
	for _, argv := range [][]string{
		{"message", "check", "--bogus"},
		{"message", "check", "extra-pos"},
		{"inbox", "check", "--bogus"},
	} {
		var out, stderr bytes.Buffer
		if code := bcc.RunCLI(ctx, client, argv, strings.NewReader(""), &out, &stderr, bcc.CLIOptions{}); code == 0 {
			t.Fatalf("expected non-zero exit for %v, got stdout=%q", argv, out.String())
		}
	}

	// 2. Root --help lists node (version) and omits upgrade; session mode hides inbox.
	var rootHelp, rootErr bytes.Buffer
	if code := bcc.RunCLI(ctx, client, []string{"--help"}, strings.NewReader(""), &rootHelp, &rootErr, bcc.CLIOptions{Mode: config.ModeSession}); code != 0 {
		t.Fatalf("root --help failed: %d %s", code, rootErr.String())
	}
	if strings.Contains(rootHelp.String(), "upgrade") {
		t.Fatalf("root --help must not advertise removed node upgrade: %s", rootHelp.String())
	}
	if strings.Contains(rootHelp.String(), "inbox") {
		t.Fatalf("session mode root --help must hide inbox: %s", rootHelp.String())
	}

	// 3. Session mode rejects `bcc inbox check`.
	var inboxOut, inboxErr bytes.Buffer
	if code := bcc.RunCLI(ctx, client, []string{"inbox", "check"}, strings.NewReader(""), &inboxOut, &inboxErr, bcc.CLIOptions{Mode: config.ModeSession}); code == 0 {
		t.Fatalf("session mode must reject inbox check, got stdout=%q", inboxOut.String())
	}

	// 4. Broader ISO-8601 search bounds (minute-precision + compact offset) succeed.
	var searchOut, searchErr bytes.Buffer
	if code := bcc.RunCLI(ctx, client, []string{
		"message", "search",
		"--query", "release",
		"--after", "2026-12-01T16:00+08:00",
		"--before", "2026-12-01T18:00+0800",
	}, strings.NewReader(""), &searchOut, &searchErr, bcc.CLIOptions{}); code != 0 {
		t.Fatalf("ISO-8601 search failed: %d stderr=%s", code, searchErr.String())
	}
	if !strings.Contains(searchOut.String(), "<v0.4>&beta") {
		t.Fatalf("expected search output to contain message body, got: %q", searchOut.String())
	}

	// 5. QuoteJSONString does not HTML-escape <, >, &.
	if got := bcc.QuoteJSONString("<a&b>"); got != `"<a&b>"` {
		t.Fatalf("expected HTML-unescaped JSON string, got %q", got)
	}
}
