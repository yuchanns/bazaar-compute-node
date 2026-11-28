package conversation_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

func newTestStore(t *testing.T) (*conversation.Store, *atomic.Int64) {
	t.Helper()
	db, err := storage.Open(context.Background(), storage.Target{
		Driver: storage.DialectSQLite,
		DSN:    filepath.Join(t.TempDir(), "test.sqlite3"),
	})
	if err != nil {
		t.Fatalf("open test sqlite: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	var now atomic.Int64
	now.Store(1_700_000_000_000)
	st := conversation.NewStore(db)
	st.SetClock(func() int64 { return now.Add(1000) })
	return st, &now
}

type fakeTransport struct {
	sendFn      func(ctx context.Context, channelID string, req channel.SendRequest) (channel.SendResult, error)
	resolveDMFn func(ctx context.Context, channelID, query string, contact channel.DMResolveContact) (string, string, error)
	sendCalls   int
	lastReq     channel.SendRequest
}

func (f *fakeTransport) Send(ctx context.Context, channelID string, req channel.SendRequest) (channel.SendResult, error) {
	f.sendCalls++
	f.lastReq = req
	if f.sendFn != nil {
		return f.sendFn(ctx, channelID, req)
	}
	return channel.SendResult{Status: "sent", IDs: []string{"prov-out-1"}}, nil
}

func (f *fakeTransport) ResolveDM(ctx context.Context, channelID, query string, contact channel.DMResolveContact) (string, string, error) {
	if f.resolveDMFn != nil {
		return f.resolveDMFn(ctx, channelID, query, contact)
	}
	return "dm-target:" + contact.SenderID, "dm-key:" + contact.SenderID, nil
}

func TestGroupFollowingDefaultsMentionRefollowAndUnfollow(t *testing.T) {
	ctx := context.Background()
	st, _ := newTestStore(t)

	// 1. Unmentioned group message -> following=false, notifies_runtime=false even when approved.
	r1, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:-1001",
		Kind:            conversation.KindGroup,
		DisplayName:     "Dev Group",
		ProviderMsgID:   "m1",
		SenderID:        "u1",
		SenderHandle:    "alice",
		SenderName:      "Alice",
		Body:            "ambient chatter",
		MentionsAgent:   false,
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatalf("record m1: %v", err)
	}
	if r1.Conversation.Following {
		t.Fatal("new unmentioned group must default to following=false")
	}
	if r1.NotifiesRuntime {
		t.Fatal("unmentioned message in unfollowed group must not notify runtime")
	}

	// 2. @mention immediately flips following=true and notifies runtime.
	r2, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:-1001",
		Kind:            conversation.KindGroup,
		DisplayName:     "Dev Group",
		ProviderMsgID:   "m2",
		SenderID:        "u1",
		SenderHandle:    "alice",
		SenderName:      "Alice",
		Body:            "@bot please help",
		MentionsAgent:   true,
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatalf("record m2: %v", err)
	}
	if !r2.Conversation.Following || !r2.NotifiesRuntime {
		t.Fatalf("expected @mention to re-follow and notify, got following=%v notifies=%v", r2.Conversation.Following, r2.NotifiesRuntime)
	}

	// 3. Subsequent unmentioned message notifies while following=true.
	r3, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:-1001",
		Kind:            conversation.KindGroup,
		DisplayName:     "Dev Group",
		ProviderMsgID:   "m3",
		SenderID:        "u1",
		SenderHandle:    "alice",
		Body:            "follow up detail",
		MentionsAgent:   false,
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatalf("record m3: %v", err)
	}
	if !r3.NotifiesRuntime {
		t.Fatal("expected unmentioned message in followed group to notify runtime")
	}

	// CheckMessages should only return m2 and m3 (NOT m1!).
	chk, err := st.CheckMessages(ctx, "ag-1", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(chk.Messages) != 2 || chk.Messages[0].ID != r2.Message.ID || chk.Messages[1].ID != r3.Message.ID {
		t.Fatalf("expected only m2 and m3 drained, got %d messages", len(chk.Messages))
	}

	// 4. UnfollowThread stops notifications for future unmentioned group messages.
	uf1, err := st.UnfollowThread(ctx, "ag-1", "", r1.Conversation.Target)
	if err != nil {
		t.Fatalf("unfollow 1: %v", err)
	}
	if !uf1.Changed {
		t.Fatal("expected first unfollow on followed group to report changed=true")
	}
	uf2, err := st.UnfollowThread(ctx, "ag-1", "", r1.Conversation.Target)
	if err != nil {
		t.Fatalf("unfollow 2: %v", err)
	}
	if uf2.Changed {
		t.Fatal("expected second unfollow to report changed=false")
	}

	r4, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:-1001",
		Kind:            conversation.KindGroup,
		ProviderMsgID:   "m4",
		SenderID:        "u1",
		SenderHandle:    "alice",
		Body:            "after unfollow",
		MentionsAgent:   false,
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	if r4.NotifiesRuntime {
		t.Fatal("unmentioned message after unfollow must not notify runtime")
	}

	// 5. UnfollowThread on DM is a no-op (changed=false, DM stays following=true).
	dmRes, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:9001",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "dm1",
		SenderID:        "9001",
		SenderHandle:    "bob",
		SenderName:      "Bob",
		Body:            "hi",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	if !dmRes.Conversation.Following || !dmRes.NotifiesRuntime {
		t.Fatal("DM must default to following=true and notify runtime")
	}
	ufDM, err := st.UnfollowThread(ctx, "ag-1", "", dmRes.Conversation.Target)
	if err != nil {
		t.Fatalf("unfollow DM: %v", err)
	}
	if ufDM.Changed {
		t.Fatal("unfollowing a DM must return changed=false")
	}
	dmAfter, _ := st.GetConversation(ctx, "ag-1", dmRes.Conversation.ID)
	if !dmAfter.Following {
		t.Fatal("DM must remain following=true after unfollow attempt")
	}
}

func TestReviewLifecycleDeniedReopenAndActivatePendingInbound(t *testing.T) {
	ctx := context.Background()
	st, _ := newTestStore(t)

	// New DM defaults to pending: buffered message must NOT notify yet, and ShouldReviewReply=true.
	r1, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:2001",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "p1",
		SenderID:        "2001",
		SenderHandle:    "carol",
		SenderName:      "Carol",
		Body:            "hello please approve me",
	}, conversation.ReviewPending)
	if err != nil {
		t.Fatal(err)
	}
	if r1.NotifiesRuntime || !r1.ShouldReviewReply {
		t.Fatalf("expected notifies=false and shouldReviewReply=true on pending DM, got notifies=%v reviewReply=%v", r1.NotifiesRuntime, r1.ShouldReviewReply)
	}

	// Silent backfill message while pending must stay non-notifying even after approval.
	if _, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:2001",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "p-silent",
		SenderID:        "2001",
		SenderHandle:    "carol",
		Body:            "silent historical context",
		Silent:          true,
	}, conversation.ReviewPending); err != nil {
		t.Fatal(err)
	}

	// Pending conversation must be invisible to CheckInbox, CheckMessages, and ListUnreadOwners.
	if pending, err := st.CheckInbox(ctx, "ag-1", ""); err != nil || len(pending) != 0 {
		t.Fatalf("pending conversation leaked into CheckInbox: %+v err=%v", pending, err)
	}
	if owners, err := st.ListUnreadOwners(ctx, "ag-1"); err != nil || len(owners) != 0 {
		t.Fatalf("pending conversation leaked into ListUnreadOwners: %+v err=%v", owners, err)
	}

	// Deny using "rejected" alias -> stored as "denied".
	deniedConv, changed, _, err := st.SetReviewStatus(ctx, "ag-1", r1.Conversation.ID, "rejected")
	if err != nil || !changed || deniedConv.ReviewStatus != conversation.ReviewDenied {
		t.Fatalf("expected denied status, got conv=%+v changed=%v err=%v", deniedConv, changed, err)
	}

	// New inbound message on denied conversation reopens it to "pending" (0.3 parity).
	r2, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:2001",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "p2",
		SenderID:        "2001",
		SenderHandle:    "carol",
		Body:            "trying again",
	}, conversation.ReviewPending)
	if err != nil {
		t.Fatal(err)
	}
	if r2.Conversation.ReviewStatus != conversation.ReviewPending {
		t.Fatalf("expected denied conversation to reopen as pending, got %q", r2.Conversation.ReviewStatus)
	}

	// Approving activates p1 and p2 (NOT p-silent!) so they immediately become unread.
	approvedConv, changed, activated, err := st.SetReviewStatus(ctx, "ag-1", r1.Conversation.ID, conversation.ReviewApproved)
	if err != nil || !changed || approvedConv.ReviewStatus != conversation.ReviewApproved {
		t.Fatalf("approve failed: conv=%+v changed=%v err=%v", approvedConv, changed, err)
	}
	if activated != 2 {
		t.Fatalf("expected 2 pending non-silent messages activated, got %d", activated)
	}
	chk, err := st.CheckMessages(ctx, "ag-1", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(chk.Messages) != 2 || chk.Messages[0].ID != r1.Message.ID || chk.Messages[1].ID != r2.Message.ID {
		t.Fatalf("expected p1 and p2 drained after approval (excluding silent), got %+v", chk.Messages)
	}
}

func TestParentGroupAutoCreationAndReviewInheritance(t *testing.T) {
	ctx := context.Background()
	st, _ := newTestStore(t)

	// Topic message arrives first -> parent group is auto-created as pending.
	r1, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey:       "telegram:1:-10055:42",
		ParentConversationKey: "telegram:1:-10055",
		ParentDisplayName:     "Forum Group",
		Kind:                  conversation.KindThread,
		DisplayName:           "Forum Group / Topic 42",
		ProviderMsgID:         "tm1",
		SenderID:              "u1",
		SenderHandle:          "alice",
		Body:                  "topic hello",
		MentionsAgent:         true,
	}, conversation.ReviewPending)
	if err != nil {
		t.Fatal(err)
	}
	if r1.Conversation.ParentConversationID == "" {
		t.Fatal("expected parent_conversation_id to be populated")
	}
	if r1.Conversation.ReviewStatus != conversation.ReviewPending {
		t.Fatalf("expected pending topic under pending parent, got %q", r1.Conversation.ReviewStatus)
	}

	// Approve parent group -> newly seen topic 99 inherits approved status!
	if _, _, _, err := st.SetReviewStatus(ctx, "ag-1", r1.Conversation.ParentConversationID, conversation.ReviewApproved); err != nil {
		t.Fatal(err)
	}
	r2, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey:       "telegram:1:-10055:99",
		ParentConversationKey: "telegram:1:-10055",
		ParentDisplayName:     "Forum Group",
		Kind:                  conversation.KindThread,
		DisplayName:           "Forum Group / Topic 99",
		ProviderMsgID:         "tm2",
		SenderID:              "u1",
		SenderHandle:          "alice",
		Body:                  "topic 99 ping",
		MentionsAgent:         true,
	}, conversation.ReviewPending)
	if err != nil {
		t.Fatal(err)
	}
	if r2.Conversation.ReviewStatus != conversation.ReviewApproved || !r2.NotifiesRuntime {
		t.Fatalf("expected topic 99 to inherit approved status and notify, got review=%q notifies=%v", r2.Conversation.ReviewStatus, r2.NotifiesRuntime)
	}
}

func TestReadHistoryNeverAdvancesDeliveredSeqAndCentersAround(t *testing.T) {
	ctx := context.Background()
	st, _ := newTestStore(t)

	var target string
	var msgIDs []string
	for i := range 5 {
		res, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
			ConversationKey: "telegram:1:3001",
			Kind:            conversation.KindDM,
			ProviderMsgID:   "rm-" + string(rune('a'+i)),
			SenderID:        "3001",
			SenderHandle:    "dave",
			Body:            "msg-" + string(rune('1'+i)),
		}, conversation.ReviewApproved)
		if err != nil {
			t.Fatal(err)
		}
		target = res.Conversation.Target
		msgIDs = append(msgIDs, res.Message.ID)
	}

	// ReadHistory MUST NOT advance delivered_seq (P0 #4).
	hist, err := st.ReadHistory(ctx, "ag-1", "", target, msgIDs[2], 3, conversation.ReviewApproved)
	if err != nil {
		t.Fatalf("ReadHistory around: %v", err)
	}
	if len(hist.Messages) != 3 || hist.Messages[0].ID != msgIDs[1] || hist.Messages[1].ID != msgIDs[2] || hist.Messages[2].ID != msgIDs[3] {
		t.Fatalf("unexpected around window: %+v", hist.Messages)
	}
	if !hist.HasBefore {
		t.Fatal("expected HasBefore=true when starting at seq 2")
	}

	// All 5 messages must STILL be unread in CheckInbox and CheckMessages!
	pending, err := st.CheckInbox(ctx, "ag-1", "")
	if err != nil || len(pending) != 1 || pending[0].PendingCount != 5 {
		t.Fatalf("ReadHistory mutated delivered_seq! pending=%+v err=%v", pending, err)
	}
	chk, err := st.CheckMessages(ctx, "ag-1", "")
	if err != nil || len(chk.Messages) != 5 {
		t.Fatalf("expected all 5 messages drained after ReadHistory, got %d err=%v", len(chk.Messages), err)
	}
}

func TestCheckMessagesPaginationCapsAt100(t *testing.T) {
	ctx := context.Background()
	st, _ := newTestStore(t)

	for i := range 105 {
		if _, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
			ConversationKey: "telegram:1:4001",
			Kind:            conversation.KindDM,
			ProviderMsgID:   "pg-" + string(rune('a'+i/26)) + string(rune('a'+i%26)),
			SenderID:        "4001",
			SenderHandle:    "eve",
			Body:            "hello",
		}, conversation.ReviewApproved); err != nil {
			t.Fatal(err)
		}
	}

	p1, err := st.CheckMessages(ctx, "ag-1", "")
	if err != nil || len(p1.Messages) != 100 {
		t.Fatalf("expected page 1 size 100, got %d err=%v", len(p1.Messages), err)
	}
	p2, err := st.CheckMessages(ctx, "ag-1", "")
	if err != nil || len(p2.Messages) != 5 {
		t.Fatalf("expected page 2 size 5, got %d err=%v", len(p2.Messages), err)
	}
	p3, err := st.CheckMessages(ctx, "ag-1", "")
	if err != nil || len(p3.Messages) != 0 {
		t.Fatalf("expected empty page 3, got %d err=%v", len(p3.Messages), err)
	}
}

func TestTwoPhaseFreshnessHoldDraftSendDraftAndOutcomes(t *testing.T) {
	ctx := context.Background()
	st, _ := newTestStore(t)
	tr := &fakeTransport{}

	r1, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:5001",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "f1",
		SenderID:        "5001",
		SenderHandle:    "frank",
		Body:            "first message",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	target := r1.Conversation.Target

	// Sending before observing f1 must trigger a freshness hold and save draft without calling transport!
	out1, err := st.SendMessage(ctx, conversation.SendInput{
		AgentID:   "ag-1",
		AgentName: "bot",
		RawTarget: target,
		Body:      "my reply",
	}, tr)
	if err != nil {
		t.Fatalf("SendMessage hold: %v", err)
	}
	if out1.Status != "freshness_hold" || !out1.DraftSaved || out1.FreshnessHold == nil || out1.FreshnessHold.NewerTotal != 1 {
		t.Fatalf("expected freshness hold with 1 newer msg, got %+v", out1)
	}
	if tr.sendCalls != 0 {
		t.Fatalf("transport must not be called on freshness hold, got %d calls", tr.sendCalls)
	}

	// A silent inbound backfill must NOT trigger another freshness hold.
	if _, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:5001",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "f-silent",
		SenderID:        "5001",
		SenderHandle:    "frank",
		Body:            "silent note",
		Silent:          true,
	}, conversation.ReviewApproved); err != nil {
		t.Fatal(err)
	}

	// Now --send-draft delivers the saved draft and clears it.
	out2, err := st.SendMessage(ctx, conversation.SendInput{
		AgentID:   "ag-1",
		AgentName: "bot",
		RawTarget: target,
		SendDraft: true,
	}, tr)
	if err != nil {
		t.Fatalf("send-draft failed: %v", err)
	}
	if out2.Status != conversation.DeliverySent || tr.sendCalls != 1 || tr.lastReq.Body != "my reply" {
		t.Fatalf("unexpected send-draft outcome: %+v calls=%d body=%q", out2, tr.sendCalls, tr.lastReq.Body)
	}

	// Repeating --send-draft after successful send must fail with NO_DRAFT.
	_, err = st.SendMessage(ctx, conversation.SendInput{
		AgentID:   "ag-1",
		RawTarget: target,
		SendDraft: true,
	}, tr)
	var cmdErr *conversation.CommandError
	if !errors.As(err, &cmdErr) || cmdErr.Code != "NO_DRAFT" {
		t.Fatalf("expected NO_DRAFT, got %v", err)
	}

	// Partial send outcome returns SEND_PARTIAL with NextAction warning not to retry blindly.
	tr.sendFn = func(context.Context, string, channel.SendRequest) (channel.SendResult, error) {
		return channel.SendResult{Status: "partial", IDs: []string{"chunk-1"}}, &channel.SendOutcomeError{
			Code:       "SEND_PARTIAL",
			Status:     "partial",
			Message:    "chunk 2 failed",
			NextAction: "Do not retry blindly.",
			IDs:        []string{"chunk-1"},
		}
	}
	_, err = st.SendMessage(ctx, conversation.SendInput{
		AgentID:   "ag-1",
		AgentName: "bot",
		RawTarget: target,
		Body:      "multi-part message",
	}, tr)
	if !errors.As(err, &cmdErr) || cmdErr.Code != "SEND_PARTIAL" {
		t.Fatalf("expected SEND_PARTIAL, got %v", err)
	}
}

func TestReplyToEditOfMultiChunkIDsAndSilentEchoSuppression(t *testing.T) {
	ctx := context.Background()
	st, _ := newTestStore(t)

	r1, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:6001",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "in-1",
		SenderID:        "6001",
		SenderHandle:    "grace",
		Body:            "original question",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.CheckMessages(ctx, "ag-1", ""); err != nil {
		t.Fatal(err)
	}

	// Outbound send returns 3 chunk provider IDs.
	tr := &fakeTransport{
		sendFn: func(context.Context, string, channel.SendRequest) (channel.SendResult, error) {
			return channel.SendResult{Status: "sent", IDs: []string{"out-c1", "out-c2", "out-c3"}}, nil
		},
	}
	sent, err := st.SendMessage(ctx, conversation.SendInput{
		AgentID:   "ag-1",
		AgentName: "bot",
		RawTarget: r1.Conversation.Target,
		Body:      "long chunked answer",
		ReplyToID: r1.Message.ID,
	}, tr)
	if err != nil {
		t.Fatal(err)
	}
	if tr.lastReq.ReplyToID != "in-1" {
		t.Fatalf("expected outbound replyToId translated to provider ID in-1, got %q", tr.lastReq.ReplyToID)
	}

	// Silent echo matching secondary chunk ID "out-c2" must be suppressed!
	echo, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:6001",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "out-c2",
		SenderID:        "bot1",
		SenderType:      conversation.SenderAgent,
		Body:            "chunk 2 echo",
		Silent:          true,
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	if !echo.Deduplicated || echo.MessageCreated {
		t.Fatalf("expected silent echo on secondary chunk ID to be suppressed, got %+v", echo)
	}

	// User replies to chunk 3 ("out-c3") -> ReplyToID resolves to our outbound host UUID!
	r2, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:6001",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "in-2",
		ReplyToID:       "out-c3",
		SenderID:        "6001",
		SenderHandle:    "grace",
		Body:            "thanks for part 3!",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	if r2.Message.ReplyToID != sent.MessageID {
		t.Fatalf("expected reply to secondary chunk out-c3 to resolve to %s, got %q", sent.MessageID, r2.Message.ReplyToID)
	}

	// User edits in-1 -> EditOfID resolves to r1.Message.ID, and duplicate edit is deduplicated.
	edit1, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:6001",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "in-1",
		EditVersion:     1,
		SenderID:        "6001",
		SenderHandle:    "grace",
		Body:            "edited question",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	if edit1.Message.EditOfID != r1.Message.ID {
		t.Fatalf("expected edit_of_id=%s, got %q", r1.Message.ID, edit1.Message.EditOfID)
	}
	editDup, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:6001",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "in-1",
		EditVersion:     1,
		SenderID:        "6001",
		SenderHandle:    "grace",
		Body:            "edited question",
	}, conversation.ReviewApproved)
	if err != nil || !editDup.Deduplicated || editDup.MessageCreated {
		t.Fatalf("expected duplicate edit to be deduplicated, got %+v err=%v", editDup, err)
	}

	// CheckMessages must include ReferencedMessages for both sent.MessageID (reply_to) and r1.Message.ID (edit_of).
	chk, err := st.CheckMessages(ctx, "ag-1", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(chk.Messages) != 2 || len(chk.ReferencedMessages) != 2 {
		t.Fatalf("expected 2 new messages + 2 referenced messages, got msgs=%d refs=%d", len(chk.Messages), len(chk.ReferencedMessages))
	}
}

func TestBotToBotDMOpeningAndDeferredPersistence(t *testing.T) {
	ctx := context.Background()
	st, _ := newTestStore(t)

	// Observe another bot ("bkaiBot") speaking in a shared group.
	grp, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:-10099",
		Kind:            conversation.KindGroup,
		DisplayName:     "Multi-Bot Room",
		ProviderMsgID:   "bm1",
		SenderID:        "777001",
		SenderHandle:    "bkaiBot",
		SenderName:      "BKAI Bot",
		SenderType:      conversation.SenderAgent,
		Body:            "hello peer bot",
		MentionsAgent:   true,
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}

	// FindKnownSender must match agent/bot senders (P0 #10).
	known, err := st.FindKnownSender(ctx, "ag-1", "bkaiBot")
	if err != nil || known == nil || known.SenderType != conversation.SenderAgent {
		t.Fatalf("expected known agent sender bkaiBot, got %+v err=%v", known, err)
	}

	// Session-scoped actor must NOT open new DMs.
	tr := &fakeTransport{}
	if _, err := st.SendMessage(ctx, conversation.SendInput{
		AgentID:             "ag-1",
		ScopeConversationID: grp.Conversation.ID,
		RawTarget:           "dm:@bkaiBot",
		Body:                "hi",
	}, tr); err == nil {
		t.Fatal("session-scoped actor must not open new dm:@handle")
	}

	// Failed DM open must NOT persist a ghost DM conversation!
	tr.sendFn = func(context.Context, string, channel.SendRequest) (channel.SendResult, error) {
		return channel.SendResult{Status: "failed", Error: "bot blocked"}, errors.New("bot blocked")
	}
	if _, err := st.SendMessage(ctx, conversation.SendInput{
		AgentID:   "ag-1",
		AgentName: "armslave_bot",
		RawTarget: "dm:@bkaiBot",
		Body:      "ping",
	}, tr); err == nil {
		t.Fatal("expected failed DM open error")
	}
	if _, err := st.ResolveTarget(ctx, "ag-1", "dm:@bkaiBot"); err == nil {
		t.Fatal("failed DM open must NOT persist a conversation row")
	}

	// Successful DM open passes SenderType="agent" to ResolveDM and persists auto-approved DM.
	var seenContact channel.DMResolveContact
	tr.resolveDMFn = func(_ context.Context, _, _ string, c channel.DMResolveContact) (string, string, error) {
		seenContact = c
		return "telegram:1:777001", "telegram:1:777001", nil
	}
	tr.sendFn = func(context.Context, string, channel.SendRequest) (channel.SendResult, error) {
		return channel.SendResult{Status: "sent", IDs: []string{"dm-out-1"}}, nil
	}
	opened, err := st.SendMessage(ctx, conversation.SendInput{
		AgentID:   "ag-1",
		AgentName: "armslave_bot",
		RawTarget: "dm:@bkaiBot",
		Body:      "v0.1.3 released!",
	}, tr)
	if err != nil {
		t.Fatalf("bot-to-bot DM open failed: %v", err)
	}
	if seenContact.SenderType != conversation.SenderAgent {
		t.Fatalf("expected ResolveDM contact SenderType=agent, got %+v", seenContact)
	}
	if opened.Target != "dm:@bkaiBot" {
		t.Fatalf("expected display target dm:@bkaiBot, got %q", opened.Target)
	}
	conv, err := st.ResolveTarget(ctx, "ag-1", "dm:@bkaiBot")
	if err != nil || conv.ReviewStatus != conversation.ReviewApproved {
		t.Fatalf("expected persisted auto-approved DM conversation, got conv=%+v err=%v", conv, err)
	}
}

func TestAttachmentValidationSecurity(t *testing.T) {
	ws := t.TempDir()
	outside := t.TempDir()

	goodFile := filepath.Join(ws, "report.txt")
	if err := os.WriteFile(goodFile, []byte("hello world"), 0o600); err != nil {
		t.Fatal(err)
	}
	outsideFile := filepath.Join(outside, "secret.txt")
	if err := os.WriteFile(outsideFile, []byte("nope"), 0o600); err != nil {
		t.Fatal(err)
	}
	linkPath := filepath.Join(ws, "escape.txt")
	if err := os.Symlink(outsideFile, linkPath); err != nil {
		t.Skip("symlink creation unavailable")
	}

	specs, err := conversation.ValidateAttachments(ws, []string{goodFile})
	if err != nil || len(specs) != 1 || specs[0].RelativePath != "report.txt" || specs[0].SizeBytes != 11 || specs[0].SHA256 == "" {
		t.Fatalf("valid attachment failed: specs=%+v err=%v", specs, err)
	}

	badCases := [][]string{
		{"relative.txt"},
		{outsideFile},
		{linkPath},
		{ws},
		{goodFile, goodFile},
	}
	for _, tc := range badCases {
		if _, err := conversation.ValidateAttachments(ws, tc); err == nil {
			t.Fatalf("expected validation error for %v", tc)
		}
	}
}

func TestSearchMessagesFiltersRelevancePaginationAndUnicodeSnippets(t *testing.T) {
	ctx := context.Background()
	st, _ := newTestStore(t)

	// Guard: dangerous_individual without any filter must return SEARCH_FILTER_REQUIRED.
	_, err := st.SearchMessages(ctx, conversation.SearchRequest{AgentID: "ag-1"})
	var cmdErr *conversation.CommandError
	if !errors.As(err, &cmdErr) || cmdErr.Code != "SEARCH_FILTER_REQUIRED" {
		t.Fatalf("expected SEARCH_FILTER_REQUIRED, got %v", err)
	}
	if _, err := st.SearchMessages(ctx, conversation.SearchRequest{AgentID: "ag-1", Sender: "@"}); !errors.As(err, &cmdErr) || cmdErr.Code != "INVALID_SENDER" {
		t.Fatalf("expected INVALID_SENDER, got %v", err)
	}
	after, before := int64(2000), int64(1000)
	if _, err := st.SearchMessages(ctx, conversation.SearchRequest{AgentID: "ag-1", AfterMs: &after, BeforeMs: &before}); !errors.As(err, &cmdErr) || cmdErr.Code != "INVALID_TIME_RANGE" {
		t.Fatalf("expected INVALID_TIME_RANGE, got %v", err)
	}

	// Populate messages with differing timestamps & relevance.
	bodies := []struct {
		id     string
		sender string
		body   string
		ts     int64
	}{
		{"s1", "alice", "moelua benchmark baseline run", 10_000},
		{"s2", "bob", "moelua moelua moelua benchmark release v0.1.3 İstanbul 中文测试", 20_000},
		{"s3", "alice", "unrelated chat", 30_000},
	}
	var convID string
	for _, b := range bodies {
		r, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
			ConversationKey: "telegram:1:8001",
			Kind:            conversation.KindDM,
			ProviderMsgID:   b.id,
			SenderID:        b.sender,
			SenderHandle:    b.sender,
			Body:            b.body,
			TimestampMs:     b.ts,
		}, conversation.ReviewApproved)
		if err != nil {
			t.Fatal(err)
		}
		convID = r.Conversation.ID
	}

	// Relevance sort puts denser "moelua" match (s2) first and builds matched SnippetParts safely over Unicode!
	rel, err := st.SearchMessages(ctx, conversation.SearchRequest{
		AgentID: "ag-1",
		Query:   "moelua benchmark",
		Sort:    "relevance",
		Limit:   1,
	})
	if err != nil {
		t.Fatalf("relevance search: %v", err)
	}
	if len(rel.Hits) != 1 || !rel.HasMore || rel.NextOffset == nil || *rel.NextOffset != 1 {
		t.Fatalf("unexpected pagination: %+v", rel)
	}
	if !strings.Contains(rel.Hits[0].Body, "v0.1.3") {
		t.Fatalf("expected denser match s2 ranked first, got %q", rel.Hits[0].Body)
	}
	matchedCount := 0
	for _, p := range rel.Hits[0].Parts {
		if p.Matched {
			matchedCount++
		}
	}
	if matchedCount < 4 {
		t.Fatalf("expected highlighted match spans in snippet parts, got %+v", rel.Hits[0].Parts)
	}

	// Session-scoped search with no filter succeeds and stays scoped to convID.
	scoped, err := st.SearchMessages(ctx, conversation.SearchRequest{
		AgentID:             "ag-1",
		ScopeConversationID: convID,
		Sender:              "@alice",
	})
	if err != nil {
		t.Fatalf("scoped sender search: %v", err)
	}
	if len(scoped.Hits) != 2 {
		t.Fatalf("expected 2 alice hits, got %d", len(scoped.Hits))
	}
}
