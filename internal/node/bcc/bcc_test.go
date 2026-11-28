package bcc_test

import (
	"bytes"
	"context"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bcc"
	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/node/ipc"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

type stubTransport struct {
	sent   []channel.SendRequest
	sendFn func(ctx context.Context, channelID string, req channel.SendRequest) (channel.SendResult, error)
}

func (s *stubTransport) Send(ctx context.Context, chID string, req channel.SendRequest) (channel.SendResult, error) {
	s.sent = append(s.sent, req)
	if s.sendFn != nil {
		return s.sendFn(ctx, chID, req)
	}
	return channel.SendResult{Status: "sent", IDs: []string{"p-out-1"}}, nil
}

func (s *stubTransport) ResolveDM(_ context.Context, _, _ string, c channel.DMResolveContact) (string, string, error) {
	return "dm:" + c.SenderID, "dm:" + c.SenderID, nil
}

func TestBCCEndToEndCLIAndIPCParity(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	ws := t.TempDir()

	db, err := storage.Open(ctx, storage.Target{
		Driver: storage.DialectSQLite,
		DSN:    filepath.Join(home, "node.sqlite3"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var clk atomic.Int64
	clk.Store(time.Date(2026, 11, 28, 12, 0, 0, 0, time.Local).UnixMilli())
	st := conversation.NewStore(db)
	st.SetClock(func() int64 { return clk.Add(1000) })

	tr := &stubTransport{}
	disp := bcc.NewDispatcher(st, tr, bcc.DispatcherOptions{
		AgentName: func(string) string { return "armslave_bot" },
	})

	srv, err := ipc.NewServer(home)
	if err != nil {
		t.Fatal(err)
	}
	disp.Register(srv)
	srv.Start(ctx)
	defer srv.Close()

	// Record a group conversation with a mention + reply reference + system reminder message.
	r1, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:-10042",
		Kind:            conversation.KindGroup,
		DisplayName:     "BCN Dev",
		ProviderMsgID:   "g1",
		SenderID:        "u1",
		SenderHandle:    "realyuchanns",
		SenderName:      "Hanchin",
		Body:            "Please check @realyuchanns #dev dm:@alice task #42 <result>tag</result>",
		MentionsAgent:   true,
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	target := r1.Conversation.Target

	tok := srv.IssueToken(ipc.SessionClaims{
		AgentID:      "ag-1",
		ActorID:      "ag-1",
		WorkspaceDir: ws,
		Mode:         config.ModeDangerousIndividual,
	})
	client := &bcc.Client{Endpoint: srv.Endpoint(), Token: tok}

	run := func(stdin string, args ...string) (int, string, string) {
		var out, errBuf bytes.Buffer
		code := bcc.RunCLI(ctx, client, args, strings.NewReader(stdin), &out, &errBuf, bcc.CLIOptions{})
		return code, out.String(), errBuf.String()
	}

	// 1. bcc inbox check (non-destructive)
	code, out, errOut := run("", "inbox", "check")
	if code != 0 || !strings.Contains(out, "Pending inbox targets: 1.") || !strings.Contains(out, "pending=1") {
		t.Fatalf("inbox check failed: code=%d out=%q err=%q", code, out, errOut)
	}

	// 2. bcc message send before check -> freshness hold + draft saved
	code, out, errOut = run("Draft reply body", "message", "send", "--target", target)
	if code != 0 || !strings.Contains(out, "Unreviewed synced context for this target: 1 message.") || !strings.Contains(out, "bcc message send --send-draft --target") {
		t.Fatalf("expected freshness hold output, got code=%d out=%q err=%q", code, out, errOut)
	}
	if len(tr.sent) != 0 {
		t.Fatal("freshness hold must not transmit")
	}

	// 3. bcc message send --send-draft delivers saved draft
	code, out, errOut = run("", "message", "send", "--send-draft", "--target", target)
	if code != 0 || !strings.Contains(out, "Message sent to "+target+". Message ID:") {
		t.Fatalf("send-draft failed: code=%d out=%q err=%q", code, out, errOut)
	}
	if len(tr.sent) != 1 || tr.sent[0].Body != "Draft reply body" {
		t.Fatalf("unexpected sent request: %+v", tr.sent)
	}

	// 4. bcc message check drains unread message and formats RFC 5424 header
	code, out, errOut = run("", "message", "check")
	if code != 0 || !strings.Contains(out, "[target="+target+" msg="+r1.Message.ID) || !strings.Contains(out, "@realyuchanns(Hanchin):") {
		t.Fatalf("message check failed: code=%d out=%q err=%q", code, out, errOut)
	}
	code, out, _ = run("", "message", "check")
	if code != 0 || strings.TrimSpace(out) != "No more new messages." {
		t.Fatalf("expected empty second check, got code=%d out=%q", code, out)
	}

	// 5. System reminder message formatting in bcc message check
	if _, err := st.RecordSystemMessage(ctx, "ag-1", r1.Conversation.ID, "Reminder: check CI\nNext iteration: tomorrow", map[string]any{
		"system_message_kind": "reminder",
	}); err != nil {
		t.Fatal(err)
	}
	code, out, _ = run("", "message", "check")
	if code != 0 || !strings.Contains(out, "(to snooze/update/cancel: bcc reminder --help)") {
		t.Fatalf("expected repeating reminder footer, got code=%d out=%q", code, out)
	}

	// 6. bcc message read renders window + seq range
	code, out, errOut = run("", "message", "read", "--target", target, "--limit", "10")
	if code != 0 || !strings.Contains(out, "Read window: 3 returned, seq 1-3, oldest to newest.") {
		t.Fatalf("message read failed: code=%d out=%q err=%q", code, out, errOut)
	}

	// 7. bcc message search with --after/--before date + reference/tag escaping
	code, out, errOut = run("", "message", "search", "--query", "Please", "--after", "2026-11-28", "--before", "2026-11-28")
	if code != 0 ||
		!strings.Contains(out, `<result ref="msg:`+r1.Message.ID+`">`) ||
		!strings.Contains(out, `<match>Please</match>`) ||
		!strings.Contains(out, `user:realyuchanns`) ||
		!strings.Contains(out, `channel:dev`) ||
		!strings.Contains(out, `dm:user:alice`) ||
		!strings.Contains(out, `task:42`) ||
		!strings.Contains(out, `&lt;result&gt;`) ||
		!strings.Contains(out, `Search: shown=1 offset=0 sort=time has_more=false`) {
		t.Fatalf("message search formatting mismatch: code=%d out=%q err=%q", code, out, errOut)
	}

	// 8. bcc message search with no filter in dangerous_individual -> structured stderr error
	code, _, errOut = run("", "message", "search")
	if code != 1 || !strings.Contains(errOut, "Code: SEARCH_FILTER_REQUIRED") {
		t.Fatalf("expected SEARCH_FILTER_REQUIRED on stderr, got code=%d err=%q", code, errOut)
	}

	// 9. bcc thread unfollow twice -> changed then already unfollowed
	code, out, errOut = run("", "thread", "unfollow", "--target", target)
	if code != 0 || strings.TrimSpace(out) != "Thread unfollowed: "+target {
		t.Fatalf("unfollow 1 failed: code=%d out=%q err=%q", code, out, errOut)
	}
	code, out, errOut = run("", "thread", "unfollow", "--target", target)
	if code != 0 || strings.TrimSpace(out) != "Thread was already unfollowed: "+target {
		t.Fatalf("unfollow 2 failed: code=%d out=%q err=%q", code, out, errOut)
	}

	// 10. StopAccepting / Drain returns SERVICE_NOT_READY
	if err := disp.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	code, _, errOut = run("", "message", "check")
	if code != 1 || !strings.Contains(errOut, "Code: SERVICE_NOT_READY") {
		t.Fatalf("expected SERVICE_NOT_READY after Drain, got code=%d err=%q", code, errOut)
	}
}

func TestDispatcherDrainWaitsForInFlightHandler(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	ws := t.TempDir()

	db, err := storage.Open(ctx, storage.Target{
		Driver: storage.DialectSQLite,
		DSN:    filepath.Join(home, "node.sqlite3"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	st := conversation.NewStore(db)
	r1, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:1001",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "m1",
		SenderID:        "1001",
		SenderHandle:    "alice",
		Body:            "hi",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.CheckMessages(ctx, "ag-1", ""); err != nil {
		t.Fatal(err)
	}

	started := make(chan struct{})
	release := make(chan struct{})
	tr := &stubTransport{
		sendFn: func(context.Context, string, channel.SendRequest) (channel.SendResult, error) {
			close(started)
			<-release
			return channel.SendResult{Status: "sent", IDs: []string{"out-slow"}}, nil
		},
	}

	disp := bcc.NewDispatcher(st, tr, bcc.DispatcherOptions{})
	srv, err := ipc.NewServer(home)
	if err != nil {
		t.Fatal(err)
	}
	disp.Register(srv)
	srv.Start(ctx)
	defer srv.Close()

	tok := srv.IssueToken(ipc.SessionClaims{
		AgentID:      "ag-1",
		ActorID:      "ag-1",
		WorkspaceDir: ws,
		Mode:         config.ModeDangerousIndividual,
	})
	client := &bcc.Client{Endpoint: srv.Endpoint(), Token: tok}

	sendDone := make(chan int, 1)
	go func() {
		var out, errBuf bytes.Buffer
		sendDone <- bcc.RunCLI(ctx, client, []string{"message", "send", "--target", r1.Conversation.Target}, strings.NewReader("slow reply"), &out, &errBuf, bcc.CLIOptions{})
	}()

	<-started

	drainDone := make(chan error, 1)
	go func() {
		drainDone <- disp.Drain(ctx)
	}()

	// Poll briefly until Drain flips accepting=false; a new request must be rejected while Drain is waiting.
	deadline := time.Now().Add(2 * time.Second)
	rejected := false
	for time.Now().Before(deadline) {
		var out, errBuf bytes.Buffer
		code := bcc.RunCLI(ctx, client, []string{"message", "check"}, strings.NewReader(""), &out, &errBuf, bcc.CLIOptions{})
		if code == 1 && strings.Contains(errBuf.String(), "Code: SERVICE_NOT_READY") {
			rejected = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !rejected {
		close(release)
		t.Fatal("expected Drain to reject new requests with SERVICE_NOT_READY while waiting on in-flight handler")
	}

	// Drain must NOT have returned yet because the in-flight send is still blocked.
	select {
	case err := <-drainDone:
		close(release)
		t.Fatalf("Drain returned prematurely while handler was still in flight: %v", err)
	default:
	}

	close(release)

	if code := <-sendDone; code != 0 {
		t.Fatalf("in-flight send failed with exit code %d", code)
	}
	if err := <-drainDone; err != nil {
		t.Fatalf("Drain failed: %v", err)
	}
}
