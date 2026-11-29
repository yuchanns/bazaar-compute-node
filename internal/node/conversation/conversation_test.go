package conversation_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/sqlitetest"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

func newTestStore(t *testing.T) (*conversation.Store, *atomic.Int64) {
	t.Helper()
	db, err := sqlitetest.Open(context.Background(), filepath.Join(t.TempDir(), "test.sqlite3"))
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

type testSendStep struct {
	kind   string
	part   map[string]any
	result map[string]any
	errMsg string
}

type testSendCall struct {
	channelID   string
	hasOnDeliv  bool
	steps       chan testSendStep
	ack         chan struct{}
}

// testChannelTransport drives a real Lua test-channel plugin through channel.Adapter
// (matching 0.3 contrib/messages/tests/installed_smoke.py TestChannel without any memory stub).
type testChannelTransport struct {
	adapter     *channel.Adapter
	mu          sync.Mutex
	sendFn      func(ctx context.Context, channelID string, req channel.SendRequest) (channel.SendResult, error)
	afterSend   func()
	resolveDMFn func(ctx context.Context, channelID, query string, contact channel.DMResolveContact) (string, string, error)
	sendCalls   int
	lastReq     channel.SendRequest

	callsMu  sync.Mutex
	nextCall int64
	calls    map[string]*testSendCall
	dmChID   string
	dmKeys   map[string]string
}

type testChannelOpts struct {
	sendFn      func(ctx context.Context, channelID string, req channel.SendRequest) (channel.SendResult, error)
	afterSend   func()
	resolveDMFn func(ctx context.Context, channelID, query string, contact channel.DMResolveContact) (string, string, error)
}

func newTestChannel(t *testing.T, opts testChannelOpts) *testChannelTransport {
	t.Helper()
	tr := newTestChannelTransport(t, opts.sendFn, opts.resolveDMFn)
	tr.afterSend = opts.afterSend
	return tr
}

func newTestChannelTransport(
	t *testing.T,
	sendFn func(ctx context.Context, channelID string, req channel.SendRequest) (channel.SendResult, error),
	resolveDMFn func(ctx context.Context, channelID, query string, contact channel.DMResolveContact) (string, string, error),
) *testChannelTransport {
	t.Helper()
	tr := &testChannelTransport{
		sendFn:      sendFn,
		resolveDMFn: resolveDMFn,
		calls:       make(map[string]*testSendCall),
		dmKeys:      make(map[string]string),
	}

	const luaSrc = `
local ch = require("test.channel")
local M = {}

function M.connect(_ctx, _cfg, _emit)
	return {}
end

function M.disconnect()
	return {}
end

function M.send(req, onDelivery)
	local callId = ""
	if type(req) == "table" and type(req.meta) == "table" and type(req.meta._testCallId) == "string" then
		callId = req.meta._testCallId
	end
	ch.beginSend(callId, req)
	while true do
		local step = ch.nextStep(callId)
		if step.kind == "part" then
			if onDelivery then
				onDelivery(step.part)
			end
			ch.ackPart(callId)
		else
			if step.err and step.err ~= "" then
				error(step.err, 0)
			end
			return step.result
		end
	end
end

function M.resolveDM(query, contact)
	return ch.resolveDM(query, contact)
end

function M.conversationKey(target)
	return ch.conversationKey(target)
end

return M
`
	src, err := plugin.NewMemorySource(plugin.PluginSpec{
		ID:           "test-channel",
		Name:         "Test Channel",
		Kind:         plugin.KindChannel,
		Version:      "0.4.0",
		Capabilities: []string{"dm_resolve", "conversation_key"},
		Files:        map[string][]byte{"index.lua": []byte(luaSrc)},
	})
	if err != nil {
		t.Fatalf("NewMemorySource(test-channel): %v", err)
	}
	inst, err := plugin.StartFromSource(t.Context(), src, "test-channel", plugin.InstanceConfig{
		InstanceID: "test-channel-1",
		HostModules: map[string]plugin.HostModule{
			"test.channel": {
				Sync: map[string]plugin.HostSyncFunc{
					"beginSend": func(callCtx context.Context, _ plugin.PluginInfo, args []any) (any, error) {
						callID, _ := args[0].(string)
						tr.callsMu.Lock()
						tc := tr.calls[callID]
						tr.callsMu.Unlock()
						if tc == nil {
							return nil, fmt.Errorf("unknown test channel call %q", callID)
						}
						var req channel.SendRequest
						if len(args) > 1 && args[1] != nil {
							b, _ := json.Marshal(args[1])
							_ = json.Unmarshal(b, &req)
						}
						if req.Meta != nil {
							delete(req.Meta, "_testCallId")
							if len(req.Meta) == 0 {
								req.Meta = nil
							}
						}
						tr.mu.Lock()
						tr.sendCalls++
						tr.lastReq = req
						fn := tr.sendFn
						tr.mu.Unlock()

						if tc.hasOnDeliv {
							req.OnDelivery = func(part channel.DeliveredPart) error {
								b, _ := json.Marshal(part)
								var pm map[string]any
								_ = json.Unmarshal(b, &pm)
								select {
								case tc.steps <- testSendStep{kind: "part", part: pm}:
								case <-callCtx.Done():
									return callCtx.Err()
								}
								select {
								case <-tc.ack:
									return nil
								case <-callCtx.Done():
									return callCtx.Err()
								}
							}
						}
						go func() {
							var res channel.SendResult
							var serr error
							if fn != nil {
								res, serr = fn(callCtx, tc.channelID, req)
							} else {
								res = channel.SendResult{Status: "sent", IDs: []string{"prov-out-1"}}
							}
							var step testSendStep
							step.kind = "done"
							if res.Status != "" {
								if res.Error == "" && serr != nil {
									res.Error = serr.Error()
								}
								b, _ := json.Marshal(res)
								var rm map[string]any
								_ = json.Unmarshal(b, &rm)
								step.result = rm
							} else if serr != nil {
								step.errMsg = serr.Error()
							}
							select {
							case tc.steps <- step:
							case <-callCtx.Done():
							}
						}()
						return true, nil
					},
					"ackPart": func(_ context.Context, _ plugin.PluginInfo, args []any) (any, error) {
						callID, _ := args[0].(string)
						tr.callsMu.Lock()
						tc := tr.calls[callID]
						tr.callsMu.Unlock()
						if tc != nil {
							select {
							case tc.ack <- struct{}{}:
							default:
							}
						}
						return true, nil
					},
					"resolveDM": func(callCtx context.Context, _ plugin.PluginInfo, args []any) (any, error) {
						query, _ := args[0].(string)
						var contact channel.DMResolveContact
						if len(args) > 1 && args[1] != nil {
							b, _ := json.Marshal(args[1])
							_ = json.Unmarshal(b, &contact)
						}
						tr.mu.Lock()
						fn := tr.resolveDMFn
						tr.mu.Unlock()
						tr.callsMu.Lock()
						chID := tr.dmChID
						tr.callsMu.Unlock()
						var target, convKey string
						var rerr error
						if fn != nil {
							target, convKey, rerr = fn(callCtx, chID, query, contact)
						} else {
							target = "dm-target:" + contact.SenderID
							convKey = "dm-key:" + contact.SenderID
						}
						if rerr != nil {
							return nil, rerr
						}
						tr.callsMu.Lock()
						tr.dmKeys[target] = convKey
						tr.callsMu.Unlock()
						return target, nil
					},
					"conversationKey": func(_ context.Context, _ plugin.PluginInfo, args []any) (any, error) {
						target, _ := args[0].(string)
						tr.callsMu.Lock()
						key := tr.dmKeys[target]
						tr.callsMu.Unlock()
						if key != "" {
							return key, nil
						}
						return target, nil
					},
				},
				Async: map[string]plugin.HostAsyncFunc{
					"nextStep": func(callCtx context.Context, _ plugin.PluginInfo, args []any) (any, error) {
						callID, _ := args[0].(string)
						tr.callsMu.Lock()
						tc := tr.calls[callID]
						tr.callsMu.Unlock()
						if tc == nil {
							return nil, fmt.Errorf("unknown test channel call %q", callID)
						}
						select {
						case step := <-tc.steps:
							out := map[string]any{"kind": step.kind}
							if step.part != nil {
								out["part"] = step.part
							}
							if step.result != nil {
								out["result"] = step.result
							}
							if step.errMsg != "" {
								out["err"] = step.errMsg
							}
							return out, nil
						case <-callCtx.Done():
							return nil, callCtx.Err()
						}
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("StartFromSource(test-channel): %v", err)
	}
	t.Cleanup(func() { _ = inst.Stop() })

	ad, err := channel.NewAdapter("test-channel-1", inst, nil)
	if err != nil {
		t.Fatalf("channel.NewAdapter(test-channel): %v", err)
	}
	if err := ad.Connect(t.Context(), func(channel.InboundEvent) {}); err != nil {
		t.Fatalf("channel.Adapter.Connect(test-channel): %v", err)
	}
	t.Cleanup(func() { _ = ad.Disconnect(context.Background()) })
	tr.adapter = ad
	return tr
}

func (f *testChannelTransport) Send(ctx context.Context, channelID string, req channel.SendRequest) (channel.SendResult, error) {
	f.callsMu.Lock()
	f.nextCall++
	callID := fmt.Sprintf("c-%d", f.nextCall)
	tc := &testSendCall{
		channelID:  channelID,
		hasOnDeliv: req.OnDelivery != nil,
		steps:      make(chan testSendStep),
		ack:        make(chan struct{}),
	}
	f.calls[callID] = tc
	f.callsMu.Unlock()
	defer func() {
		f.callsMu.Lock()
		delete(f.calls, callID)
		f.callsMu.Unlock()
	}()

	cloned := req
	cloned.Meta = make(map[string]any, len(req.Meta)+1)
	maps.Copy(cloned.Meta, req.Meta)
	cloned.Meta["_testCallId"] = callID

	res, err := f.adapter.Send(ctx, cloned)
	f.mu.Lock()
	after := f.afterSend
	f.mu.Unlock()
	if after != nil {
		after()
	}
	return res, err
}

func (f *testChannelTransport) ResolveDM(ctx context.Context, channelID, query string, contact channel.DMResolveContact) (string, string, error) {
	f.callsMu.Lock()
	f.dmChID = channelID
	f.callsMu.Unlock()
	target, err := f.adapter.ResolveDM(ctx, query, contact)
	if err != nil {
		return "", "", err
	}
	return target, f.adapter.ConversationKey(ctx, target), nil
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

	// Add an explicitly denied sibling topic 43 under the same pending parent.
	rDenied, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey:       "telegram:1:-10055:43",
		ParentConversationKey: "telegram:1:-10055",
		ParentDisplayName:     "Forum Group",
		Kind:                  conversation.KindThread,
		DisplayName:           "Forum Group / Topic 43",
		ProviderMsgID:         "tm-denied",
		SenderID:              "u2",
		SenderHandle:          "bob",
		Body:                  "noisy topic",
		MentionsAgent:         true,
	}, conversation.ReviewPending)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := st.SetReviewStatus(ctx, "ag-1", rDenied.Conversation.ID, conversation.ReviewDenied); err != nil {
		t.Fatal(err)
	}

	// 0.3 parity (F47): approving parent group updates ONLY the parent group — it does NOT
	// cascade-approve already-existing pending topic 42 (nor denied topic 43); only NEW topics
	// created after parent approval inherit approved status.
	_, changed, activated, err := st.SetReviewStatus(ctx, "ag-1", r1.Conversation.ParentConversationID, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	if !changed || activated != 0 {
		t.Fatalf("expected parent approval to change without cascading topic 42, got changed=%v activated=%d", changed, activated)
	}

	t42, err := st.GetConversation(ctx, "ag-1", r1.Conversation.ID)
	if err != nil || t42 == nil || t42.ReviewStatus != conversation.ReviewPending {
		t.Fatalf("expected existing pending topic 42 to stay pending on parent approval (F47), got %+v (err=%v)", t42, err)
	}
	t43, err := st.GetConversation(ctx, "ag-1", rDenied.Conversation.ID)
	if err != nil || t43 == nil || t43.ReviewStatus != conversation.ReviewDenied {
		t.Fatalf("expected explicitly denied topic 43 to stay denied, got %+v (err=%v)", t43, err)
	}

	// Explicitly approving topic 42 activates its buffered message.
	_, changed42, activated42, err := st.SetReviewStatus(ctx, "ag-1", r1.Conversation.ID, conversation.ReviewApproved)
	if err != nil || !changed42 || activated42 != 1 {
		t.Fatalf("expected explicit topic 42 approval to activate 1 message, got changed=%v activated=%d err=%v", changed42, activated42, err)
	}
	chk, err := st.CheckMessages(ctx, "ag-1", "")
	if err != nil {
		t.Fatalf("CheckMessages: %v", err)
	}
	if len(chk.Messages) != 1 || chk.Messages[0].ID != r1.Message.ID {
		t.Fatalf("expected topic 42's buffered message activated on explicit approval, got %+v", chk.Messages)
	}

	// An explicitly denied child that writes again under an approved parent re-enters pending (NOT auto-approved).
	rDeniedAgain, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey:       "telegram:1:-10055:43",
		ParentConversationKey: "telegram:1:-10055",
		ParentDisplayName:     "Forum Group",
		Kind:                  conversation.KindThread,
		DisplayName:           "Forum Group / Topic 43",
		ProviderMsgID:         "tm-denied-2",
		SenderID:              "u2",
		SenderHandle:          "bob",
		Body:                  "retry after deny",
		MentionsAgent:         true,
	}, conversation.ReviewPending)
	if err != nil {
		t.Fatal(err)
	}
	if rDeniedAgain.Conversation.ReviewStatus != conversation.ReviewPending || rDeniedAgain.NotifiesRuntime {
		t.Fatalf("expected denied topic 43 writing again to re-enter pending (not auto-approved), got review=%q notifies=%v",
			rDeniedAgain.Conversation.ReviewStatus, rDeniedAgain.NotifiesRuntime)
	}
	// A second message on reopened topic 43 must STILL stay pending (never bypassing explicit denial).
	rDeniedSecond, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey:       "telegram:1:-10055:43",
		ParentConversationKey: "telegram:1:-10055",
		ParentDisplayName:     "Forum Group",
		Kind:                  conversation.KindThread,
		DisplayName:           "Forum Group / Topic 43",
		ProviderMsgID:         "tm-denied-3",
		SenderID:              "u2",
		SenderHandle:          "bob",
		Body:                  "second retry after deny",
		MentionsAgent:         true,
	}, conversation.ReviewPending)
	if err != nil {
		t.Fatal(err)
	}
	if rDeniedSecond.Conversation.ReviewStatus != conversation.ReviewPending || rDeniedSecond.NotifiesRuntime {
		t.Fatalf("expected second message on previously denied topic 43 to stay pending, got review=%q notifies=%v",
			rDeniedSecond.Conversation.ReviewStatus, rDeniedSecond.NotifiesRuntime)
	}
	// Re-approving an already-approved parent must NOT auto-approve reopened topic 43.
	if _, reChanged, reAct, err := st.SetReviewStatus(ctx, "ag-1", r1.Conversation.ParentConversationID, conversation.ReviewApproved); err != nil {
		t.Fatal(err)
	} else if reChanged || reAct != 0 {
		t.Fatalf("expected re-approving already-approved parent to be a no-op, got changed=%v activated=%d", reChanged, reAct)
	}
	t43After, err := st.GetConversation(ctx, "ag-1", rDenied.Conversation.ID)
	if err != nil || t43After == nil || t43After.ReviewStatus != conversation.ReviewPending {
		t.Fatalf("expected reopened topic 43 to remain pending after parent re-approve, got %+v (err=%v)", t43After, err)
	}

	// A pre-existing untouched unlinked pending child (e.g. migrated from 0.3) under an approved parent
	// inherits approved on first link — even via a silent backfill event — and reports ActivatedCount!
	rExistingPending, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:-10055:77",
		Kind:            conversation.KindThread,
		DisplayName:     "Forum Group / Topic 77",
		ProviderMsgID:   "tm-mig-1",
		SenderID:        "u1",
		SenderHandle:    "alice",
		Body:            "migrated pending buffered",
		MentionsAgent:   true,
	}, conversation.ReviewPending)
	if err != nil {
		t.Fatal(err)
	}
	if rExistingPending.Conversation.ReviewStatus != conversation.ReviewPending {
		t.Fatalf("expected standalone migrated topic 77 pending, got %q", rExistingPending.Conversation.ReviewStatus)
	}
	rExistingPromoted, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey:       "telegram:1:-10055:77",
		ParentConversationKey: "telegram:1:-10055",
		ParentDisplayName:     "Forum Group",
		Kind:                  conversation.KindThread,
		DisplayName:           "Forum Group / Topic 77",
		ProviderMsgID:         "tm-mig-silent",
		SenderID:              "u1",
		SenderHandle:          "alice",
		Body:                  "silent quoted backfill",
		Silent:                true,
	}, conversation.ReviewPending)
	if err != nil {
		t.Fatal(err)
	}
	// 0.3 parity (F47): linking an ALREADY-existing pending child to an approved parent MUST NOT
	// auto-upgrade the existing pending child; only brand-new child topics inherit parent approval.
	if rExistingPromoted.Conversation.ReviewStatus != conversation.ReviewPending || rExistingPromoted.NotifiesRuntime || rExistingPromoted.ActivatedCount != 0 {
		t.Fatalf("expected existing pending topic 77 to remain pending when linked to approved parent (F47), got review=%q notifies=%v activated=%d",
			rExistingPromoted.Conversation.ReviewStatus, rExistingPromoted.NotifiesRuntime, rExistingPromoted.ActivatedCount)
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
	tr := newTestChannelTransport(t, nil, nil)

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
	tr := newTestChannel(t, testChannelOpts{
		sendFn: func(context.Context, string, channel.SendRequest) (channel.SendResult, error) {
			return channel.SendResult{Status: "sent", IDs: []string{"out-c1", "out-c2", "out-c3"}}, nil
		},
	})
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
		EditVersion:     "1",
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
		EditVersion:     "1",
		SenderID:        "6001",
		SenderHandle:    "grace",
		Body:            "edited question",
	}, conversation.ReviewApproved)
	if err != nil || !editDup.Deduplicated || editDup.MessageCreated {
		t.Fatalf("expected duplicate edit to be deduplicated, got %+v err=%v", editDup, err)
	}

	// 0.3 parity (F38 / operations.py:439-463): CheckMessages includes ReferencedMessages
	// ONLY for reply_to (sent.MessageID), NOT edit_of.
	chk, err := st.CheckMessages(ctx, "ag-1", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(chk.Messages) != 2 || len(chk.ReferencedMessages) != 1 || chk.ReferencedMessages[0].ID != sent.MessageID {
		t.Fatalf("expected 2 new messages + 1 reply_to referenced message (%s), got msgs=%d refs=%+v", sent.MessageID, len(chk.Messages), chk.ReferencedMessages)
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
	tr := newTestChannelTransport(t, nil, nil)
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
		{"s1", "alice", "moelua benchmark baseline run with extra background notes and padding", 10_000},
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

func TestProviderTargetPreservedSeparatelyFromConversationKey(t *testing.T) {
	ctx := context.Background()
	st, _ := newTestStore(t)

	// 1. Inbound event with distinct Target vs ConversationKey delivers replies to Target.
	r1, err := st.RecordInbound(ctx, "ag-1", "lark-1", "bot-lark", channel.InboundEvent{
		Target:          "chat:oc_delivery_dest",
		ConversationKey: "lark:bot:ou_bot:chat:oc_canonical_key",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "lm-1",
		SenderID:        "ou_alice",
		SenderHandle:    "alice_lark",
		SenderName:      "Alice Lark",
		Body:            "hello lark",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	if r1.Conversation.ProviderTarget != "chat:oc_delivery_dest" {
		t.Fatalf("expected persisted ProviderTarget, got %q", r1.Conversation.ProviderTarget)
	}
	if _, err := st.CheckMessages(ctx, "ag-1", ""); err != nil {
		t.Fatal(err)
	}

	var sentTargets []string
	tr := newTestChannel(t, testChannelOpts{
		sendFn: func(_ context.Context, _ string, req channel.SendRequest) (channel.SendResult, error) {
			sentTargets = append(sentTargets, req.Target)
			return channel.SendResult{Status: "sent", IDs: []string{fmt.Sprintf("out-%d", len(sentTargets))}}, nil
		},
		resolveDMFn: func(_ context.Context, _, _ string, c channel.DMResolveContact) (string, string, error) {
			return "open_id:" + c.SenderID, "lark:bot:ou_bot:dm:" + c.SenderID, nil
		},
	})
	if _, err := st.SendMessage(ctx, conversation.SendInput{
		AgentID:   "ag-1",
		AgentName: "bot",
		RawTarget: r1.Conversation.Target,
		Body:      "reply 1",
	}, tr); err != nil {
		t.Fatalf("send 1 failed: %v", err)
	}
	if len(sentTargets) != 1 || sentTargets[0] != "chat:oc_delivery_dest" {
		t.Fatalf("expected send to use ev.Target, got %v", sentTargets)
	}

	// 2. tryOpenDM with distinct resolvedTarget vs convKey uses resolvedTarget on BOTH initial and subsequent sends.
	if _, err := st.RecordInbound(ctx, "ag-1", "lark-1", "bot-lark", channel.InboundEvent{
		Target:          "chat:oc_group_dest",
		ConversationKey: "lark:bot:ou_bot:chat:oc_group_key",
		Kind:            conversation.KindGroup,
		DisplayName:     "Team",
		ProviderMsgID:   "lg-1",
		SenderID:        "ou_bob",
		SenderHandle:    "bob_lark",
		SenderName:      "Bob Lark",
		Body:            "@bot hi",
		MentionsAgent:   true,
	}, conversation.ReviewApproved); err != nil {
		t.Fatal(err)
	}
	if _, err := st.SendMessage(ctx, conversation.SendInput{
		AgentID:   "ag-1",
		AgentName: "bot",
		RawTarget: "dm:@bob_lark",
		Body:      "opening DM",
	}, tr); err != nil {
		t.Fatalf("open DM failed: %v", err)
	}
	if _, err := st.SendMessage(ctx, conversation.SendInput{
		AgentID:   "ag-1",
		AgentName: "bot",
		RawTarget: "dm:@bob_lark",
		Body:      "second DM",
	}, tr); err != nil {
		t.Fatalf("second DM send failed: %v", err)
	}
	if len(sentTargets) != 3 || sentTargets[1] != "open_id:ou_bob" || sentTargets[2] != "open_id:ou_bob" {
		t.Fatalf("expected both initial and subsequent DM sends to use resolvedTarget open_id:ou_bob, got %v", sentTargets)
	}
}

func TestMultiBotFanOutFreshnessOnlyAdvancesPresentedHold(t *testing.T) {
	ctx := context.Background()
	st, _ := newTestStore(t)

	// Two approved DMs on different bots sharing the same handle @shared_alice, both with unreviewed inbound messages.
	rA, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot-tg", channel.InboundEvent{
		ConversationKey: "telegram:1:9001",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "tg-in-1",
		SenderID:        "9001",
		SenderHandle:    "shared_alice",
		SenderName:      "Alice",
		Body:            "message on telegram",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	rB, err := st.RecordInbound(ctx, "ag-1", "lark-1", "bot-lark", channel.InboundEvent{
		ConversationKey: "lark:1:ou_9001",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "lark-in-1",
		SenderID:        "ou_9001",
		SenderHandle:    "shared_alice",
		SenderName:      "Alice",
		Body:            "message on lark",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}

	var sentMu sync.Mutex
	var sentTo []string
	tr := newTestChannel(t, testChannelOpts{
		sendFn: func(_ context.Context, chID string, req channel.SendRequest) (channel.SendResult, error) {
			sentMu.Lock()
			sentTo = append(sentTo, chID+":"+req.Target)
			sentMu.Unlock()
			return channel.SendResult{Status: "sent", IDs: []string{"out-" + chID}}, nil
		},
	})

	// 1st send: 0.3 parity (F26 / service.py:1094-1111): hold returns the first target's hold
	// while advancing freshness snapshots for EVERY held target in the broadcast.
	out1, err := st.SendMessage(ctx, conversation.SendInput{
		AgentID:   "ag-1",
		AgentName: "bot",
		RawTarget: "dm:@shared_alice",
		Body:      "fanout reply",
	}, tr)
	if err != nil {
		t.Fatalf("fanout send 1: %v", err)
	}
	if out1.Status != "freshness_hold" || out1.FreshnessHold == nil || len(out1.HeldTargets) != 2 || len(sentTo) != 0 {
		t.Fatalf("expected 1st freshness hold advancing both targets without sending, got %+v sentTo=%v", out1, sentTo)
	}
	if (out1.HeldTargets[0].ConversationID != rA.Conversation.ID && out1.HeldTargets[0].ConversationID != rB.Conversation.ID) ||
		(out1.HeldTargets[1].ConversationID != rA.Conversation.ID && out1.HeldTargets[1].ConversationID != rB.Conversation.ID) ||
		out1.HeldTargets[0].ConversationID == out1.HeldTargets[1].ConversationID {
		t.Fatalf("unexpected held target IDs: %+v", out1.HeldTargets)
	}

	// 2nd send (--send-draft): both conversations had their freshness snapshots advanced in the
	// broadcast hold, so delivery succeeds cleanly to BOTH bots without a redundant 2nd hold!
	out2, err := st.SendMessage(ctx, conversation.SendInput{
		AgentID:   "ag-1",
		AgentName: "bot",
		RawTarget: "dm:@shared_alice",
		SendDraft: true,
	}, tr)
	if err != nil {
		t.Fatalf("fanout send 2: %v", err)
	}
	if out2.Status != conversation.DeliverySent || len(sentTo) != 2 {
		t.Fatalf("expected delivery to both bots after broadcast hold, got out=%+v sentTo=%v", out2, sentTo)
	}
}

func TestConcurrentInboundCheckAndSendSerialization(t *testing.T) {
	ctx := context.Background()
	st, _ := newTestStore(t)

	seed, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:7777",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "seed",
		SenderID:        "7777",
		SenderHandle:    "conc_user",
		Body:            "seed",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	convID := seed.Conversation.ID
	target := seed.Conversation.Target

	tr := newTestChannel(t, testChannelOpts{
		sendFn: func(_ context.Context, _ string, _ channel.SendRequest) (channel.SendResult, error) {
			return channel.SendResult{Status: "sent", IDs: []string{"prov-conc"}}, nil
		},
	})

	var wg sync.WaitGroup
	errCh := make(chan error, 64)
	var maxDelivered atomic.Int64

	// Concurrent inbound writers
	for i := range 12 {
		wg.Go(func() {
			if _, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
				ConversationKey: "telegram:1:7777",
				Kind:            conversation.KindDM,
				ProviderMsgID:   fmt.Sprintf("in-%d", i),
				SenderID:        "7777",
				SenderHandle:    "conc_user",
				Body:            fmt.Sprintf("msg-%d", i),
			}, conversation.ReviewApproved); err != nil {
				errCh <- fmt.Errorf("inbound %d: %w", i, err)
			}
		})
	}
	// Concurrent system message writers
	for i := range 4 {
		wg.Go(func() {
			if _, err := st.RecordSystemMessage(ctx, "ag-1", convID, fmt.Sprintf("sys-%d", i), nil); err != nil {
				errCh <- fmt.Errorf("sys %d: %w", i, err)
			}
		})
	}
	// Concurrent CheckMessages readers + cursor monotonicity check
	for range 6 {
		wg.Go(func() {
			if _, err := st.CheckMessages(ctx, "ag-1", convID); err != nil {
				errCh <- fmt.Errorf("check: %w", err)
				return
			}
			c, err := st.GetConversation(ctx, "ag-1", convID)
			if err != nil || c == nil {
				errCh <- fmt.Errorf("get conv: %v", err)
				return
			}
			for {
				prev := maxDelivered.Load()
				if c.DeliveredSeq <= prev || maxDelivered.CompareAndSwap(prev, c.DeliveredSeq) {
					break
				}
			}
		})
	}
	// Concurrent outbound sends (may hold or send, must never error)
	for i := range 4 {
		wg.Go(func() {
			if _, err := st.SendMessage(ctx, conversation.SendInput{
				AgentID:   "ag-1",
				AgentName: "bot",
				RawTarget: target,
				Body:      fmt.Sprintf("out-%d", i),
			}, tr); err != nil {
				errCh <- fmt.Errorf("send %d: %w", i, err)
			}
		})
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Verify delivered_seq never regressed below highest observed value and all seqs are strictly unique & contiguous.
	convAfter, err := st.GetConversation(ctx, "ag-1", convID)
	if err != nil {
		t.Fatal(err)
	}
	if convAfter.DeliveredSeq < maxDelivered.Load() {
		t.Fatalf("delivered_seq regressed: current=%d < previously observed %d", convAfter.DeliveredSeq, maxDelivered.Load())
	}
	hist, err := st.ReadHistory(ctx, "ag-1", convID, target, "", 100, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	for idx, m := range hist.Messages {
		wantSeq := int64(idx + 1)
		if m.Seq != wantSeq {
			t.Fatalf("non-contiguous or duplicate seq at index %d: got %d, want %d", idx, m.Seq, wantSeq)
		}
	}
}

func TestBroadcastDraftIsolatedFromSingleConversationDraft(t *testing.T) {
	ctx := context.Background()
	st, _ := newTestStore(t)

	rA, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot-tg", channel.InboundEvent{
		ConversationKey: "telegram:1:9501",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "tg-iso-1",
		SenderID:        "9501",
		SenderHandle:    "iso_alice",
		Body:            "hello on tg",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	rB, err := st.RecordInbound(ctx, "ag-1", "lark-1", "bot-lark", channel.InboundEvent{
		ConversationKey: "lark:1:ou_9501",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "lark-iso-1",
		SenderID:        "ou_9501",
		SenderHandle:    "iso_alice",
		Body:            "hello on lark",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}

	var sentMu sync.Mutex
	sentBodies := make(map[string]string)
	tr := newTestChannel(t, testChannelOpts{
		sendFn: func(_ context.Context, chID string, req channel.SendRequest) (channel.SendResult, error) {
			sentMu.Lock()
			sentBodies[chID] = req.Body
			sentMu.Unlock()
			return channel.SendResult{Status: "sent", IDs: []string{"iso-out-" + chID}}, nil
		},
	})

	// 1. Hold a broadcast draft targeting dm:@iso_alice (spans both A and B).
	out1, err := st.SendMessage(ctx, conversation.SendInput{
		AgentID:   "ag-1",
		AgentName: "bot",
		RawTarget: "dm:@iso_alice",
		Body:      "broadcast message",
	}, tr)
	if err != nil || out1.Status != "freshness_hold" {
		t.Fatalf("expected broadcast hold 1, got %+v err=%v", out1, err)
	}

	// 2. Separately hold a revised single-target draft addressed only to A's canonical target!
	// First send another inbound to A so A also holds on the single-target draft.
	if _, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot-tg", channel.InboundEvent{
		ConversationKey: "telegram:1:9501",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "tg-iso-2",
		SenderID:        "9501",
		SenderHandle:    "iso_alice",
		Body:            "extra note on tg",
	}, conversation.ReviewApproved); err != nil {
		t.Fatal(err)
	}
	singleHold, err := st.SendMessage(ctx, conversation.SendInput{
		AgentID:   "ag-1",
		AgentName: "bot",
		RawTarget: rA.Conversation.CanonicalTarget(),
		Body:      "single-target message for A only",
	}, tr)
	if err != nil || singleHold.Status != "freshness_hold" {
		t.Fatalf("expected single-target hold on A, got %+v err=%v", singleHold, err)
	}

	// 3. Observe B's freshness via ReadHistory, then send the broadcast draft unchanged!
	if _, err := st.ReadHistory(ctx, "ag-1", "", rB.Conversation.CanonicalTarget(), "", 10, conversation.ReviewApproved); err != nil {
		t.Fatal(err)
	}
	outSend, err := st.SendMessage(ctx, conversation.SendInput{
		AgentID:   "ag-1",
		AgentName: "bot",
		RawTarget: "dm:@iso_alice",
		SendDraft: true,
	}, tr)
	if err != nil || outSend.Status != conversation.DeliverySent {
		t.Fatalf("expected broadcast --send-draft to succeed, got %+v err=%v", outSend, err)
	}
	if sentBodies["tg-1"] != "broadcast message" || sentBodies["lark-1"] != "broadcast message" {
		t.Fatalf("broadcast draft was corrupted by single-target draft! got %+v", sentBodies)
	}

	// 4. Single-target draft for A must STILL be intact and sendable independently!
	outSingle, err := st.SendMessage(ctx, conversation.SendInput{
		AgentID:   "ag-1",
		AgentName: "bot",
		RawTarget: rA.Conversation.CanonicalTarget(),
		SendDraft: true,
	}, tr)
	if err != nil || outSingle.Status != conversation.DeliverySent || sentBodies["tg-1"] != "single-target message for A only" {
		t.Fatalf("expected independent single-target draft on A to remain intact, got out=%+v bodies=%+v err=%v", outSingle, sentBodies, err)
	}
}

func TestSearchAndProviderIDLikeEscapingSpecialCharacters(t *testing.T) {
	ctx := context.Background()
	st, _ := newTestStore(t)

	// Insert messages containing LIKE metacharacters (%, _, !, \) to verify literal matching via ESCAPE '!'.
	r1, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:9601",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "esc-1",
		SenderID:        "9601",
		SenderHandle:    "esc_user",
		Body:            "discount 100%_real!deal \\path",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:9601",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "esc-2",
		SenderID:        "9601",
		SenderHandle:    "esc_user",
		Body:            "discount 100XXreal!deal",
	}, conversation.ReviewApproved); err != nil {
		t.Fatal(err)
	}

	res, err := st.SearchMessages(ctx, conversation.SearchRequest{
		AgentID: "ag-1",
		Query:   "100%_real!",
	})
	if err != nil {
		t.Fatalf("search with special chars: %v", err)
	}
	if len(res.Hits) != 1 || res.Hits[0].MessageID != r1.Message.ID {
		t.Fatalf("expected literal match only for 100%%_real!, got %+v", res.Hits)
	}

	// Verify secondary chunk provider ID lookup works with %, _, ! characters too.
	if _, err := st.CheckMessages(ctx, "ag-1", ""); err != nil {
		t.Fatal(err)
	}
	tr := newTestChannel(t, testChannelOpts{
		sendFn: func(context.Context, string, channel.SendRequest) (channel.SendResult, error) {
			return channel.SendResult{Status: "sent", IDs: []string{"chunk-1", "chunk_2%special!id"}}, nil
		},
	})
	sent, err := st.SendMessage(ctx, conversation.SendInput{
		AgentID:   "ag-1",
		AgentName: "bot",
		RawTarget: r1.Conversation.Target,
		Body:      "multi-chunk special IDs",
	}, tr)
	if err != nil {
		t.Fatal(err)
	}
	reply, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:9601",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "esc-3",
		ReplyToID:       "chunk_2%special!id",
		SenderID:        "9601",
		SenderHandle:    "esc_user",
		Body:            "replying to special chunk id",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	if reply.Message.ReplyToID != sent.MessageID {
		t.Fatalf("expected reply to special secondary chunk ID to resolve to %s, got %q", sent.MessageID, reply.Message.ReplyToID)
	}
}

func TestReadHistorySnapshotMatchesReturnedWindowUnderConcurrency(t *testing.T) {
	ctx := context.Background()
	st, _ := newTestStore(t)

	seed, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:9701",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "snap-seed",
		SenderID:        "9701",
		SenderHandle:    "snap_user",
		Body:            "seed",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	target := seed.Conversation.Target

	var wg sync.WaitGroup
	errCh := make(chan error, 64)
	wg.Go(func() {
		for i := range 25 {
			if _, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
				ConversationKey: "telegram:1:9701",
				Kind:            conversation.KindDM,
				ProviderMsgID:   fmt.Sprintf("snap-in-%d", i),
				SenderID:        "9701",
				SenderHandle:    "snap_user",
				Body:            fmt.Sprintf("msg-%d", i),
			}, conversation.ReviewApproved); err != nil {
				errCh <- err
				return
			}
		}
	})
	wg.Go(func() {
		for range 25 {
			res, err := st.ReadHistory(ctx, "ag-1", "", target, "", 100, conversation.ReviewApproved)
			if err != nil {
				errCh <- err
				return
			}
			// For tail history reads (around==""), SnapshotSeq MUST equal LastSeq of returned Messages!
			if res.SnapshotSeq != res.LastSeq {
				errCh <- fmt.Errorf("inconsistent ReadHistory snapshot: SnapshotSeq=%d != LastSeq=%d", res.SnapshotSeq, res.LastSeq)
				return
			}
		}
	})
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestAutoCreatedParentPreservesParentTarget(t *testing.T) {
	ctx := context.Background()
	st, _ := newTestStore(t)

	res, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		Target:                "group:-100123:topic:42",
		ConversationKey:       "telegram:1:-100123:42",
		ParentConversationKey: "telegram:1:-100123:0",
		ParentTarget:          "group:-100123",
		ParentDisplayName:     "Engineering",
		Kind:                  conversation.KindThread,
		DisplayName:           "Engineering / Deploy",
		ProviderMsgID:         "topic-msg-1",
		SenderID:              "501",
		SenderHandle:          "alice",
		Body:                  "hello topic",
		MentionsAgent:         true,
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	parent, err := st.GetConversationByKey(ctx, "ag-1", "tg-1", "telegram:1:-100123:0")
	if err != nil || parent == nil {
		t.Fatalf("expected auto-created parent, got %+v err=%v", parent, err)
	}
	if parent.ID != res.Conversation.ParentConversationID {
		t.Fatalf("parent id mismatch: %s vs %s", parent.ID, res.Conversation.ParentConversationID)
	}
	if parent.ProviderTarget != "group:-100123" || parent.DeliveryTarget() != "group:-100123" {
		t.Fatalf("expected parent DeliveryTarget=group:-100123, got ProviderTarget=%q DeliveryTarget=%q", parent.ProviderTarget, parent.DeliveryTarget())
	}

	var sentTo string
	tr := newTestChannel(t, testChannelOpts{
		sendFn: func(_ context.Context, _ string, req channel.SendRequest) (channel.SendResult, error) {
			sentTo = req.Target
			return channel.SendResult{Status: "sent", IDs: []string{"p-out-1"}}, nil
		},
	})
	if _, err := st.SendMessage(ctx, conversation.SendInput{
		AgentID:   "ag-1",
		AgentName: "bot",
		RawTarget: parent.CanonicalTarget(),
		Body:      "hello parent group",
	}, tr); err != nil {
		t.Fatal(err)
	}
	if sentTo != "group:-100123" {
		t.Fatalf("expected outbound delivery to group:-100123, got %q", sentTo)
	}
}

func TestSendDraftRevalidatesAttachmentsBeforeDelivery(t *testing.T) {
	ctx := context.Background()
	st, _ := newTestStore(t)

	ws := t.TempDir()
	attPath := filepath.Join(ws, "report.txt")
	if err := os.WriteFile(attPath, []byte("original-bytes"), 0o600); err != nil {
		t.Fatal(err)
	}

	rec, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:9801",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "att-1",
		SenderID:        "9801",
		SenderHandle:    "att_user",
		Body:            "send me the report",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}

	called := false
	tr := newTestChannel(t, testChannelOpts{
		sendFn: func(context.Context, string, channel.SendRequest) (channel.SendResult, error) {
			called = true
			return channel.SendResult{Status: "sent", IDs: []string{"att-out-1"}}, nil
		},
	})

	// First send holds on freshness and saves the draft with original SHA-256.
	hold, err := st.SendMessage(ctx, conversation.SendInput{
		AgentID:         "ag-1",
		AgentName:       "bot",
		WorkspaceDir:    ws,
		RawTarget:       rec.Conversation.Target,
		Body:            "attached",
		AttachmentPaths: []string{attPath},
	}, tr)
	if err != nil || hold.Status != "freshness_hold" {
		t.Fatalf("expected freshness_hold, got %+v err=%v", hold, err)
	}

	// Mutate the attachment file while draft is waiting.
	if err := os.WriteFile(attPath, []byte("tampered-bytes!!"), 0o600); err != nil {
		t.Fatal(err)
	}

	_, err = st.SendMessage(ctx, conversation.SendInput{
		AgentID:      "ag-1",
		AgentName:    "bot",
		WorkspaceDir: ws,
		RawTarget:    rec.Conversation.Target,
		SendDraft:    true,
	}, tr)
	var cmdErr *conversation.CommandError
	if !errors.As(err, &cmdErr) || cmdErr.Code != "INVALID_ATTACHMENTS" {
		t.Fatalf("expected INVALID_ATTACHMENTS on mutated draft attachment, got %v", err)
	}
	if called {
		t.Fatal("transport.Send must not be invoked when draft attachment changed")
	}

	// Restoring exact original bytes allows --send-draft to succeed.
	if err := os.WriteFile(attPath, []byte("original-bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := st.SendMessage(ctx, conversation.SendInput{
		AgentID:      "ag-1",
		AgentName:    "bot",
		WorkspaceDir: ws,
		RawTarget:    rec.Conversation.Target,
		SendDraft:    true,
	}, tr)
	if err != nil || out.Status != conversation.DeliverySent || !called {
		t.Fatalf("expected --send-draft to succeed after restoring original bytes, got %+v err=%v", out, err)
	}
}

func TestSearchUnicodeCaseInsensitiveOnSQLite(t *testing.T) {
	ctx := context.Background()
	st, _ := newTestStore(t)

	r1, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:9851",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "uni-1",
		SenderID:        "9851",
		SenderHandle:    "ÜberUser",
		Body:            "Überprüfung im CAFÉ abgeschlossen",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}

	res, err := st.SearchMessages(ctx, conversation.SearchRequest{
		AgentID: "ag-1",
		Query:   "überprüfung café",
		Sender:  "@überuser",
		Sort:    "relevance",
	})
	if err != nil {
		t.Fatalf("unicode search failed: %v", err)
	}
	if len(res.Hits) != 1 || res.Hits[0].MessageID != r1.Message.ID {
		t.Fatalf("expected 1 Unicode case-folded hit (%s), got %+v", r1.Message.ID, res.Hits)
	}
}

func TestCheckMessagesRollsBackAtomicallyOnMidLoopError(t *testing.T) {
	ctx := context.Background()
	db, err := sqlitetest.Open(ctx, filepath.Join(t.TempDir(), "atomic-check.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	var now atomic.Int64
	now.Store(1_700_000_000_000)
	st := conversation.NewStore(db)
	st.SetClock(func() int64 { return now.Add(1000) })

	rA, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:9901",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "atom-a",
		SenderID:        "9901",
		SenderHandle:    "atom_a",
		Body:            "msg in A",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	rB, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:9902",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "atom-b",
		SenderID:        "9902",
		SenderHandle:    "atom_b",
		Body:            "msg in B",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}

	// Determine the second conversation in ORDER BY id ASC so a trigger fires AFTER the first
	// conversation's UPDATE succeeds inside CheckMessages, proving the first UPDATE rolls back too.
	secondID := rB.Conversation.ID
	if rA.Conversation.ID > rB.Conversation.ID {
		secondID = rA.Conversation.ID
	}
	if _, err := db.ExecContext(ctx,
		`CREATE TRIGGER fail_second_check BEFORE UPDATE OF delivered_seq ON conversations
		 WHEN NEW.id = '`+secondID+`'
		 BEGIN SELECT RAISE(ABORT, 'injected failure'); END;`,
	); err != nil {
		t.Fatal(err)
	}

	if _, err := st.CheckMessages(ctx, "ag-1", ""); err == nil {
		t.Fatal("expected CheckMessages to fail on injected trigger")
	}

	// Drop the trigger and verify BOTH messages are still unread (neither delivered_seq committed!).
	if _, err := db.ExecContext(ctx, `DROP TRIGGER fail_second_check`); err != nil {
		t.Fatal(err)
	}
	res, err := st.CheckMessages(ctx, "ag-1", "")
	if err != nil {
		t.Fatalf("retry CheckMessages failed: %v", err)
	}
	if len(res.Messages) != 2 {
		t.Fatalf("expected both unread messages preserved after atomic rollback, got %d (%+v)", len(res.Messages), res.Messages)
	}
}

func TestSearchBM25UsesCorpusDocumentFrequencies(t *testing.T) {
	ctx := context.Background()
	st, _ := newTestStore(t)

	// Populate 10 background messages containing the common term "commonword" (no "rareterm").
	for i := range 10 {
		if _, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
			ConversationKey: "telegram:1:9950",
			Kind:            conversation.KindDM,
			ProviderMsgID:   fmt.Sprintf("bg-%d", i),
			SenderID:        "9950",
			SenderHandle:    "bm25_user",
			Body:            "commonword filler context",
		}, conversation.ReviewApproved); err != nil {
			t.Fatal(err)
		}
	}

	// Older message emphasizes rareterm (2x rareterm, 1x commonword).
	rareHeavy, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:9950",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "bm25-rare",
		SenderID:        "9950",
		SenderHandle:    "bm25_user",
		Body:            "commonword rareterm rareterm",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}

	// Newer equal-length message emphasizes commonword (2x commonword, 1x rareterm).
	commonHeavy, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:9950",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "bm25-common",
		SenderID:        "9950",
		SenderHandle:    "bm25_user",
		Body:            "commonword commonword rareterm",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}

	res, err := st.SearchMessages(ctx, conversation.SearchRequest{
		AgentID: "ag-1",
		Query:   "commonword rareterm",
		Sort:    "relevance",
	})
	if err != nil {
		t.Fatalf("bm25 search failed: %v", err)
	}
	if len(res.Hits) != 2 {
		t.Fatalf("expected 2 hits, got %d", len(res.Hits))
	}
	if res.Hits[0].MessageID != rareHeavy.Message.ID || res.Hits[1].MessageID != commonHeavy.Message.ID {
		t.Fatalf("expected rareterm-heavy older message (%s) ranked ahead of commonword-heavy newer message (%s), got [%s, %s]",
			rareHeavy.Message.ID, commonHeavy.Message.ID, res.Hits[0].MessageID, res.Hits[1].MessageID)
	}
}

func TestValidateAttachmentsRejectsDirectoryBeforeOpen(t *testing.T) {
	ws := t.TempDir()
	subDir := filepath.Join(ws, "subdir")
	if err := os.Mkdir(subDir, 0o700); err != nil {
		t.Fatal(err)
	}
	_, err := conversation.ValidateAttachments(ws, []string{subDir})
	var cmdErr *conversation.CommandError
	if !errors.As(err, &cmdErr) || cmdErr.Code != "INVALID_ATTACHMENTS" {
		t.Fatalf("expected INVALID_ATTACHMENTS for directory, got %v", err)
	}
}

func TestSendMessagePersistsDeliveredMessageAfterContextCanceled(t *testing.T) {
	ctx := context.Background()
	st, _ := newTestStore(t)

	// 1. Existing conversation send: caller context cancels right after provider accepts delivery.
	rec, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:9970",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "cancel-in-1",
		SenderID:        "9970",
		SenderHandle:    "cancel_user",
		Body:            "please reply",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.CheckMessages(ctx, "ag-1", ""); err != nil {
		t.Fatal(err)
	}

	reqCtx1, cancel1 := context.WithCancel(ctx)
	tr1 := newTestChannel(t, testChannelOpts{
		sendFn: func(context.Context, string, channel.SendRequest) (channel.SendResult, error) {
			return channel.SendResult{Status: "sent", IDs: []string{"prov-cancel-1"}}, nil
		},
		afterSend: cancel1,
	})
	out1, err := st.SendMessage(reqCtx1, conversation.SendInput{
		AgentID:   "ag-1",
		AgentName: "bot",
		RawTarget: rec.Conversation.Target,
		Body:      "delivered right as deadline hit",
	}, tr1)
	if err != nil || out1 == nil || out1.MessageID == "" {
		t.Fatalf("expected delivered message to persist despite canceled caller ctx, got out=%+v err=%v", out1, err)
	}
	hist1, err := st.ReadHistory(ctx, "ag-1", "", rec.Conversation.Target, "", 10, conversation.ReviewApproved)
	if err != nil || len(hist1.Messages) != 2 || hist1.Messages[1].ProviderMsgID != "prov-cancel-1" {
		t.Fatalf("expected persisted outbound message in history, got %+v err=%v", hist1, err)
	}
	// Draft must also have been deleted so --send-draft cannot resend the delivered message.
	if _, err := st.SendMessage(ctx, conversation.SendInput{
		AgentID:   "ag-1",
		AgentName: "bot",
		RawTarget: rec.Conversation.Target,
		SendDraft: true,
	}, tr1); err == nil {
		t.Fatal("expected draft to be cleared after confirmed send with canceled caller ctx")
	}

	// 2. First-time dm:@handle open (tryOpenDM): caller context cancels right after provider accepts delivery.
	if _, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:-1009971:0",
		Kind:            conversation.KindGroup,
		ProviderMsgID:   "cancel-grp-1",
		SenderID:        "9971",
		SenderHandle:    "cancel_dm_peer",
		SenderName:      "Cancel Peer",
		Body:            "hi in group",
		MentionsAgent:   true,
	}, conversation.ReviewApproved); err != nil {
		t.Fatal(err)
	}
	reqCtx2, cancel2 := context.WithCancel(ctx)
	tr2 := newTestChannel(t, testChannelOpts{
		sendFn: func(context.Context, string, channel.SendRequest) (channel.SendResult, error) {
			return channel.SendResult{Status: "sent", IDs: []string{"prov-cancel-dm-1"}}, nil
		},
		afterSend: cancel2,
	})
	out2, err := st.SendMessage(reqCtx2, conversation.SendInput{
		AgentID:   "ag-1",
		AgentName: "bot",
		RawTarget: "dm:@cancel_dm_peer",
		Body:      "first dm delivered at deadline",
	}, tr2)
	if err != nil || out2 == nil || out2.MessageID == "" {
		t.Fatalf("expected tryOpenDM to persist conversation+message despite canceled caller ctx, got out=%+v err=%v", out2, err)
	}
	conv2, err := st.GetConversationByKey(ctx, "ag-1", "tg-1", "dm-key:9971")
	if err != nil || conv2 == nil {
		t.Fatalf("expected newly opened DM conversation to be committed, got %+v err=%v", conv2, err)
	}
}

func TestSearchMessagesFTS5PreservesUnicodeLoweringSemantics(t *testing.T) {
	ctx := t.Context()
	db, err := sqlitetest.Open(ctx, filepath.Join(t.TempDir(), "fts.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	st := conversation.NewStore(db)

	// Confirm FTS5 prefilter is active on this SQLiteDialect.
	if _, _, ok := db.Dialect.(storage.TextSearchDialect).TextSearchPredicate("m", "body", []string{"istanbul"}); !ok {
		t.Fatal("expected SQLiteDialect FTS5 TextSearchPredicate to be active")
	}

	bodies := []string{
		"Greeting from İSTANBUL terminal",
		"Meeting in ÜBER alles room",
		"Привет мир из Москвы",
		"東京タワーで待ち合わせ",
	}
	for i, body := range bodies {
		if _, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
			ConversationKey: "telegram:1:uni-fts",
			Kind:            conversation.KindDM,
			ProviderMsgID:   "uni-fts-" + string(rune('a'+i)),
			SenderID:        "u-uni",
			SenderHandle:    "uni",
			Body:            body,
		}, conversation.ReviewApproved); err != nil {
			t.Fatal(err)
		}
	}

	cases := []struct {
		query string
		want  string
	}{
		{"istanbul", "İSTANBUL"},
		{"İSTANBUL", "İSTANBUL"},
		{"über", "ÜBER"},
		{"ПРИВЕТ", "Привет"},
		{"東京タワー", "東京タワー"},
	}
	for _, tc := range cases {
		res, err := st.SearchMessages(ctx, conversation.SearchRequest{
			AgentID: "ag-1",
			Query:   tc.query,
			Limit:   10,
		})
		if err != nil {
			t.Fatalf("SearchMessages(%q): %v", tc.query, err)
		}
		if len(res.Hits) != 1 || !strings.Contains(res.Hits[0].Body, tc.want) {
			t.Fatalf("SearchMessages(%q) with FTS5 = %+v, want 1 hit containing %q", tc.query, res.Hits, tc.want)
		}
	}
}
