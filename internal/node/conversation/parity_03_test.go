package conversation_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/sqlitetest"
)

// Ported from 0.3 contrib/messages/tests/installed_smoke.py:394-451 (I01):
// Per-part immediate persistence via OnDelivery while conv:<id> is NOT held across network I/O,
// allowing a human quoted reply to chunk 1 to persist and link reply_to_message_id while chunk 2
// is still blocked in flight, with all parts sharing a single outbound_send_id == outcome.MessageID.
func TestSendPerPartImmediatePersistenceAndMidSendQuotedReply03Parity(t *testing.T) {
	ctx := t.Context()
	st, _ := newTestStore(t)

	wsDir := t.TempDir()
	attPath := filepath.Join(wsDir, "poster-brief.txt")
	if err := os.WriteFile(attPath, []byte("release time: 15:00"), 0o600); err != nil {
		t.Fatal(err)
	}

	rec, err := st.RecordInbound(ctx, "ag-1", "ch-1", "bot1", channel.InboundEvent{
		ConversationKey: "dm:hanchin",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "in-1",
		SenderID:        "u1",
		SenderHandle:    "hanchin",
		SenderType:      conversation.SenderHuman,
		Body:            "send the full report",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatalf("RecordInbound: %v", err)
	}
	if _, err := st.CheckMessages(ctx, "ag-1", rec.Conversation.ID); err != nil {
		t.Fatalf("CheckMessages: %v", err)
	}

	chunk1Delivered := make(chan struct{})
	allowChunk2 := make(chan struct{})

	tr := newTestChannel(t, testChannelOpts{
		sendFn: func(_ context.Context, _ string, req channel.SendRequest) (channel.SendResult, error) {
			if req.OnDelivery == nil {
				t.Error("expected non-nil OnDelivery callback")
			}
			// Chunk 1 delivered immediately.
			_ = req.OnDelivery(channel.DeliveredPart{
				Index:         0,
				ID:            "prov-part-1",
				ProviderMsgID: "prov-part-1",
				Status:        conversation.DeliverySent,
				Body:          "Part one: summary. ",
			})
			close(chunk1Delivered)

			// Block before chunk 2 so a human can quote chunk 1 while SendMessage is still in flight!
			<-allowChunk2

			_ = req.OnDelivery(channel.DeliveredPart{
				Index:         1,
				ID:            "prov-part-2",
				ProviderMsgID: "prov-part-2",
				Status:        conversation.DeliverySent,
				Body:          "Part two: details. ",
			})
			_ = req.OnDelivery(channel.DeliveredPart{
				Index:           2,
				ID:              "prov-part-3",
				ProviderMsgID:   "prov-part-3",
				Status:          conversation.DeliverySent,
				Body:            "Part three: attachment.",
				AttachmentPaths: req.AttachmentPaths,
			})
			return channel.SendResult{
				Status: conversation.DeliverySent,
				IDs:    []string{"prov-part-1", "prov-part-2", "prov-part-3"},
			}, nil
		},
	})

	fullReport := "Part one: summary. Part two: details. Part three: attachment."
	type sendRes struct {
		outcome *conversation.SendOutcome
		err     error
	}
	doneCh := make(chan sendRes, 1)
	go func() {
		out, serr := st.SendMessage(ctx, conversation.SendInput{
			AgentID:         "ag-1",
			AgentName:       "Cloud",
			WorkspaceDir:    wsDir,
			RawTarget:       rec.Conversation.Target,
			Body:            fullReport,
			AttachmentPaths: []string{attPath},
		}, tr)
		doneCh <- sendRes{outcome: out, err: serr}
	}()

	select {
	case <-chunk1Delivered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for chunk 1 delivery")
	}

	// While chunk 2 is STILL blocked in flight, verify chunk 1 is ALREADY persisted in SQLite
	// via a concurrent snapshot read (SearchMessages does not take conv:<id>!) AND that
	// concurrent RecordInbound serializes behind the shared conv:<id> lock held across transport.Send (F45).
	midSearch, err := st.SearchMessages(ctx, conversation.SearchRequest{
		AgentID:   "ag-1",
		RawTarget: rec.Conversation.Target,
		Query:     "Part one",
	})
	if err != nil {
		t.Fatalf("mid-send SearchMessages: %v", err)
	}
	if len(midSearch.Hits) != 1 {
		t.Fatalf("expected chunk 1 persisted immediately during in-flight send, got %+v", midSearch.Hits)
	}

	quoteDone := make(chan *conversation.RecordInboundResult, 1)
	quoteErr := make(chan error, 1)
	go func() {
		qrec, qerr := st.RecordInbound(ctx, "ag-1", "ch-1", "bot1", channel.InboundEvent{
			ConversationKey: "dm:hanchin",
			Kind:            conversation.KindDM,
			ProviderMsgID:   "in-quote-part1",
			ReplyToID:       "prov-part-1",
			SenderID:        "u1",
			SenderHandle:    "hanchin",
			SenderType:      conversation.SenderHuman,
			Body:            "quoting part 1 mid-send!",
		}, conversation.ReviewApproved)
		if qerr != nil {
			quoteErr <- qerr
			return
		}
		quoteDone <- qrec
	}()

	// Under 0.3 F45 (shared ThreadConcurrency lock across _deliver), RecordInbound MUST wait
	// until SendMessage finishes instead of interleaving mid-send.
	select {
	case q := <-quoteDone:
		t.Fatalf("expected RecordInbound to serialize behind in-flight SendMessage (F45), but completed early: %+v", q)
	case qerr := <-quoteErr:
		t.Fatalf("RecordInbound failed unexpectedly: %v", qerr)
	case <-time.After(80 * time.Millisecond):
	}

	close(allowChunk2)

	var sr sendRes
	select {
	case sr = <-doneCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for SendMessage completion")
	}
	if sr.err != nil {
		t.Fatalf("SendMessage failed: %v", sr.err)
	}
	if sr.outcome == nil || sr.outcome.Status != conversation.DeliverySent || sr.outcome.MessageID == "" {
		t.Fatalf("unexpected SendOutcome: %+v", sr.outcome)
	}

	var quoted *conversation.RecordInboundResult
	select {
	case err := <-quoteErr:
		t.Fatalf("serialized RecordInbound failed: %v", err)
	case quoted = <-quoteDone:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for serialized RecordInbound after SendMessage completed")
	}

	readRes, err := st.ReadHistory(ctx, "ag-1", "", rec.Conversation.Target, "", 20, conversation.ReviewApproved)
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	var parts []conversation.Message
	for _, m := range readRes.Messages {
		if m.IsOutbound {
			parts = append(parts, m)
		}
	}
	if len(parts) != 3 {
		t.Fatalf("expected 3 persisted outbound part rows, got %d: %+v", len(parts), parts)
	}

	// Verify 0.3 assertions:
	// 1. Mid-send quoted reply links directly to chunk 1's local message ID.
	if quoted.Message.ReplyToID != parts[0].ID {
		t.Fatalf("expected quoted reply_to_message_id=%q (chunk 1), got %q", parts[0].ID, quoted.Message.ReplyToID)
	}
	// 2. All 3 parts share one unified outbound_send_id == sr.outcome.MessageID and have distinct IDs.
	seenIDs := make(map[string]bool)
	sendIDs := make(map[string]bool)
	var concat strings.Builder
	for _, p := range parts {
		if seenIDs[p.ID] {
			t.Fatalf("duplicate local message ID across parts: %q", p.ID)
		}
		seenIDs[p.ID] = true
		sid, _ := p.Metadata["outbound_send_id"].(string)
		sendIDs[sid] = true
		concat.WriteString(p.Body)
	}
	if len(sendIDs) != 1 || !sendIDs[sr.outcome.MessageID] {
		t.Fatalf("expected all parts to share outbound_send_id=%q, got %v", sr.outcome.MessageID, sendIDs)
	}
	if concat.String() != fullReport {
		t.Fatalf("part bodies concatenation mismatch: got %q, want %q", concat.String(), fullReport)
	}
	// 3. Attachment persisted on part 3 only.
	if len(parts[0].Attachments) != 0 || len(parts[1].Attachments) != 0 || len(parts[2].Attachments) != 1 {
		t.Fatalf("expected attachment only on part 3, got counts [%d, %d, %d]",
			len(parts[0].Attachments), len(parts[1].Attachments), len(parts[2].Attachments))
	}
}

// Ported from 0.3 contrib/messages/tests/installed_smoke.py:541-572 + I03 (_reached_the_peer):
// 1) Partial delivery persists delivered part as delivery_state="sent" with metadata.outbound_delivery.state="partial",
//    keeping it visible in history/search/reply-linking, while preserving the draft and returning SEND_PARTIAL.
// 2) Failed pre-peer delivery writes ZERO rows to messages table and preserves draft.
func TestPartialReceiptAndPrePeerFailure03Parity(t *testing.T) {
	ctx := t.Context()
	st, _ := newTestStore(t)

	rec, err := st.RecordInbound(ctx, "ag-1", "ch-1", "bot1", channel.InboundEvent{
		ConversationKey: "dm:partial",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "in-p1",
		SenderID:        "u1",
		SenderHandle:    "alice",
		SenderType:      conversation.SenderHuman,
		Body:            "send update",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.CheckMessages(ctx, "ag-1", rec.Conversation.ID); err != nil {
		t.Fatal(err)
	}

	// 1. Pre-peer failure: nothing delivered -> ZERO outbound rows in messages, draft saved.
	failTr := newTestChannel(t, testChannelOpts{
		sendFn: func(_ context.Context, _ string, _ channel.SendRequest) (channel.SendResult, error) {
			return channel.SendResult{Status: "failed", Error: "network refused"}, errors.New("network refused")
		},
	})
	_, err = st.SendMessage(ctx, conversation.SendInput{
		AgentID:   "ag-1",
		AgentName: "Cloud",
		RawTarget: rec.Conversation.Target,
		Body:      "never left the node",
	}, failTr)
	var cmdErr *conversation.CommandError
	if !errors.As(err, &cmdErr) || cmdErr.Code != "SEND_FAILED" {
		t.Fatalf("expected SEND_FAILED, got %v", err)
	}
	readAfterFail, err := st.ReadHistory(ctx, "ag-1", "", rec.Conversation.Target, "", 20, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range readAfterFail.Messages {
		if m.IsOutbound {
			t.Fatalf("failed pre-peer send must NOT pollute messages history, found %+v", m)
		}
	}

	// 2. Partial delivery: part 1 reaches peer via OnDelivery, part 2 fails.
	partialTr := newTestChannel(t, testChannelOpts{
		sendFn: func(_ context.Context, _ string, req channel.SendRequest) (channel.SendResult, error) {
			if req.OnDelivery != nil {
				_ = req.OnDelivery(channel.DeliveredPart{
					Index:         0,
					ID:            "prov-partial-1",
					ProviderMsgID: "prov-partial-1",
					Status:        conversation.DeliverySent,
					Body:          "Confirmed poster date and time",
				})
			}
			return channel.SendResult{Status: "partial", IDs: []string{"prov-partial-1"}, Error: "chunk 2 failed"},
				&channel.SendOutcomeError{Status: "partial", Message: "chunk 2 failed"}
		},
	})
	_, err = st.SendMessage(ctx, conversation.SendInput{
		AgentID:   "ag-1",
		AgentName: "Cloud",
		RawTarget: rec.Conversation.Target,
		Body:      "Confirmed poster date and time + second chunk",
	}, partialTr)
	cmdErr = nil
	if !errors.As(err, &cmdErr) || cmdErr.Code != "SEND_PARTIAL" {
		t.Fatalf("expected SEND_PARTIAL, got %v", err)
	}

	readAfterPartial, err := st.ReadHistory(ctx, "ag-1", "", rec.Conversation.Target, "", 20, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	var accepted *conversation.Message
	for i := range readAfterPartial.Messages {
		if readAfterPartial.Messages[i].IsOutbound {
			accepted = &readAfterPartial.Messages[i]
			break
		}
	}
	if accepted == nil {
		t.Fatalf("delivered part 1 vanished from ReadHistory after SEND_PARTIAL: %+v", readAfterPartial.Messages)
	}
	if accepted.DeliveryState != conversation.DeliverySent {
		t.Fatalf("expected delivered part DeliveryState=sent, got %q", accepted.DeliveryState)
	}
	od, _ := accepted.Metadata["outbound_delivery"].(map[string]any)
	if od == nil || od["state"] != conversation.DeliveryPartial {
		t.Fatalf("expected metadata.outbound_delivery.state=partial, got %#v", accepted.Metadata)
	}

	// Verify delivered part is also searchable!
	searchRes, err := st.SearchMessages(ctx, conversation.SearchRequest{
		AgentID: "ag-1",
		Query:   "Confirmed poster",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(searchRes.Hits) != 1 || searchRes.Hits[0].MessageID != accepted.ID {
		t.Fatalf("expected delivered partial chunk to be searchable, got %+v", searchRes.Hits)
	}
}

// Ported from 0.3 collaboration/tests/installed_smoke.py:322-327 + service.py:119:
// 1) ev.Meta["review"] == "approved" auto-approves the conversation on inbound.
// 2) Direct DENIED -> APPROVED does NOT reactivate old denied messages; only PENDING -> APPROVED does.
func TestTrustedInboundReviewAndDeniedToApprovedNoReactivation03Parity(t *testing.T) {
	ctx := t.Context()
	st, _ := newTestStore(t)

	// 1. Channel-trusted metadata.review == "approved" overrides ReviewPending.
	trustedRec, err := st.RecordInbound(ctx, "ag-1", "wecom-1", "bot1", channel.InboundEvent{
		ConversationKey: "wecom:topic:bot-created",
		Kind:            conversation.KindGroup,
		ProviderMsgID:   "wc-1",
		SenderID:        "u1",
		SenderHandle:    "alice",
		SenderType:      conversation.SenderHuman,
		Body:            "reply on bot-created topic",
		MentionsAgent:   true,
		Meta:            map[string]any{"review": "approved"},
	}, conversation.ReviewPending)
	if err != nil {
		t.Fatalf("RecordInbound trusted: %v", err)
	}
	if trustedRec.Conversation.ReviewStatus != conversation.ReviewApproved {
		t.Fatalf("expected auto-approved from meta.review=approved, got %q", trustedRec.Conversation.ReviewStatus)
	}
	if !trustedRec.NotifiesRuntime {
		t.Fatal("expected trusted inbound to notify runtime immediately")
	}

	// 2. Denied -> Approved directly must NOT reactivate old denied messages.
	pendRec, err := st.RecordInbound(ctx, "ag-1", "tg-1", "bot1", channel.InboundEvent{
		ConversationKey: "dm:stranger",
		Kind:            conversation.KindDM,
		ProviderMsgID:   "s-1",
		SenderID:        "u2",
		SenderHandle:    "stranger",
		SenderType:      conversation.SenderHuman,
		Body:            "spam before denial",
	}, conversation.ReviewPending)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := st.SetReviewStatus(ctx, "ag-1", pendRec.Conversation.ID, conversation.ReviewDenied); err != nil {
		t.Fatal(err)
	}
	_, changed, activated, err := st.SetReviewStatus(ctx, "ag-1", pendRec.Conversation.ID, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Fatal("expected DENIED -> APPROVED transition to mark changed=true")
	}
	if activated != 0 {
		t.Fatalf("direct DENIED -> APPROVED must NOT reactivate old denied messages, activated=%d", activated)
	}
	chk, err := st.CheckMessages(ctx, "ag-1", pendRec.Conversation.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(chk.Messages) != 0 {
		t.Fatalf("expected 0 unread messages after direct DENIED -> APPROVED, got %d", len(chk.Messages))
	}
}

// Ported from 0.3 messages/node/service.py:938-943:
// Multi-target broadcast executes transports concurrently rather than sequentially.
func TestMultiTargetBroadcastRunsConcurrently03Parity(t *testing.T) {
	ctx := t.Context()
	st, _ := newTestStore(t)

	if _, err := st.RecordInbound(ctx, "ag-1", "ch-1", "bot1", channel.InboundEvent{
		ConversationKey: "telegram:1:5001", Kind: conversation.KindDM, ProviderMsgID: "a1",
		SenderID: "u1", SenderHandle: "shared_peer", SenderType: conversation.SenderHuman, Body: "hi on tg",
	}, conversation.ReviewApproved); err != nil {
		t.Fatal(err)
	}
	if _, err := st.RecordInbound(ctx, "ag-1", "ch-2", "bot2", channel.InboundEvent{
		ConversationKey: "lark:1:5001", Kind: conversation.KindDM, ProviderMsgID: "b1",
		SenderID: "u2", SenderHandle: "shared_peer", SenderType: conversation.SenderHuman, Body: "hi on lark",
	}, conversation.ReviewApproved); err != nil {
		t.Fatal(err)
	}
	if _, err := st.CheckMessages(ctx, "ag-1", ""); err != nil {
		t.Fatal(err)
	}

	var inFlight atomic.Int32
	var maxInFlight atomic.Int32
	bothArrived := make(chan struct{})
	var once sync.Once

	tr := newTestChannel(t, testChannelOpts{
		sendFn: func(_ context.Context, _ string, req channel.SendRequest) (channel.SendResult, error) {
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			if cur >= 2 {
				once.Do(func() { close(bothArrived) })
			}
			select {
			case <-bothArrived:
			case <-time.After(2 * time.Second):
				t.Error("multi-target sends did not enter transport concurrently")
			}
			inFlight.Add(-1)
			return channel.SendResult{Status: conversation.DeliverySent, IDs: []string{"ok-" + req.Target}}, nil
		},
	})

	out, err := st.SendMessage(ctx, conversation.SendInput{
		AgentID:   "ag-1",
		AgentName: "Cloud",
		RawTarget: "dm:@shared_peer",
		Body:      "broadcast hello",
	}, tr)
	if err != nil {
		t.Fatalf("broadcast SendMessage: %v", err)
	}
	if out == nil || out.Status != conversation.DeliverySent {
		t.Fatalf("unexpected broadcast outcome: %+v", out)
	}
	if maxInFlight.Load() < 2 {
		t.Fatalf("expected maxInFlight >= 2 for concurrent broadcast, got %d", maxInFlight.Load())
	}
}

type realAdapterTransport struct{ ad *channel.Adapter }

func (tr realAdapterTransport) Send(ctx context.Context, _ string, req channel.SendRequest) (channel.SendResult, error) {
	return tr.ad.Send(ctx, req)
}
func (tr realAdapterTransport) ResolveDM(context.Context, string, string, channel.DMResolveContact) (string, string, error) {
	return "", "", fmt.Errorf("unused")
}

func startRealLuaChannel(t *testing.T, src string) *channel.Adapter {
	t.Helper()
	source, err := plugin.NewMemorySource(plugin.PluginSpec{
		ID:    "audit-delivery",
		Kind:  plugin.KindChannel,
		Files: map[string][]byte{"index.lua": []byte(src)},
	})
	if err != nil {
		t.Fatal(err)
	}
	inst, err := plugin.StartFromSource(t.Context(), source, "audit-delivery", plugin.InstanceConfig{InstanceID: "audit-delivery-1"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = inst.Stop() })
	ad, err := channel.NewAdapter("audit-delivery-1", inst, nil)
	if err != nil {
		t.Fatal(err)
	}
	return ad
}

// Independent audit verification tests from @gobugobot (R01, R02, R03):
// Real Lua runtime + channel.Adapter + local HTTP + SQLite.
func TestIndependentPR212UnconfirmedPOSTIsNotReplayed(t *testing.T) {
	var accepted atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		accepted.Add(1)
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			_ = conn.Close()
		}
	}))
	defer srv.Close()
	ad := startRealLuaChannel(t, fmt.Sprintf(`
local http=require("bazaar.http")
local M={}
function M.connect() end
function M.disconnect() end
function M.send(req)
  http.request({method="POST",url=%q,body=req.body})
  return {status="sent"}
end
return M
`, srv.URL))
	_, err := channel.SendWithRetry(t.Context(), nil, channel.RetryPolicy{
		AttemptTimeout: time.Second,
		MaxAttempts:    3,
		InitialBackoff: time.Millisecond,
		MaxBackoff:     time.Millisecond,
	}, channel.SendRequest{Target: "dm:local", Body: "ordinary delivery contract"}, ad.Send)
	if err == nil {
		t.Fatal("expected lost receipt error")
	}
	if got := accepted.Load(); got != 1 {
		t.Fatalf("ambiguous non-idempotent POST was accepted %d times; want exactly 1", got)
	}
}

func TestIndependentPR212PersistenceFailureStopsLaterParts(t *testing.T) {
	db, err := sqlitetest.Open(t.Context(), filepath.Join(t.TempDir(), "audit.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	st := conversation.NewStore(db)
	rec, err := st.RecordInbound(t.Context(), "audit", "channel", "bot", channel.InboundEvent{
		ConversationKey: "dm:local", Kind: conversation.KindDM, ProviderMsgID: "in-1",
		SenderID: "local", SenderType: conversation.SenderHuman, Body: "seed",
	}, conversation.ReviewApproved)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = st.CheckMessages(t.Context(), "audit", rec.Conversation.ID); err != nil {
		t.Fatal(err)
	}
	_, err = db.SQL.ExecContext(t.Context(), `CREATE TRIGGER reject_outbound BEFORE INSERT ON messages WHEN NEW.is_outbound=1 BEGIN SELECT RAISE(ABORT,'audit persistence unavailable'); END;`)
	if err != nil {
		t.Fatal(err)
	}
	var accepted atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		accepted.Add(1)
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()
	ad := startRealLuaChannel(t, fmt.Sprintf(`
local http=require("bazaar.http")
local M={}
function M.connect() end
function M.disconnect() end
function M.send(req,onDelivery)
  for i=1,2 do
    http.request({method="POST",url=%q,body="part "..i})
    onDelivery({index=i-1,id="part-"..i,providerMsgId="part-"..i,status="sent",body="part "..i})
  end
  return {status="sent",ids={"part-1","part-2"}}
end
return M
`, srv.URL))
	_, err = st.SendMessage(t.Context(), conversation.SendInput{
		AgentID: "audit", AgentName: "audit", RawTarget: rec.Conversation.Target, Body: "two parts",
	}, realAdapterTransport{ad})
	if err == nil || !strings.Contains(err.Error(), "audit persistence unavailable") {
		t.Fatalf("expected SQLite persistence error, got %v", err)
	}
	if got := accepted.Load(); got != 1 {
		t.Fatalf("sent %d visible parts despite first-part SQLite failure; want stop after 1", got)
	}
}

func TestIndependentPR212EachOperationGetsItsOwnTimeout(t *testing.T) {
	var accepted atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		select {
		case <-time.After(150 * time.Millisecond):
		case <-r.Context().Done():
			return
		}
		accepted.Add(1)
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()
	ad := startRealLuaChannel(t, fmt.Sprintf(`
local http=require("bazaar.http")
local M={}
function M.connect() end
function M.disconnect() end
function M.send(req,onDelivery)
  for i=1,2 do
    http.request({method="POST",url=%q,body="part "..i})
    onDelivery({index=i-1,providerMsgId="part-"..i,status="sent",body="part "..i})
  end
  return {status="sent",ids={"part-1","part-2"}}
end
return M
`, srv.URL))
	result, err := channel.SendWithRetry(t.Context(), nil, channel.RetryPolicy{
		AttemptTimeout: 250 * time.Millisecond,
		MaxAttempts:    1,
	}, channel.SendRequest{
		Target:     "dm:local",
		Body:       "two parts",
		OnDelivery: func(channel.DeliveredPart) error { return nil },
	}, ad.Send)
	if err != nil || result.Status != "sent" {
		t.Fatalf("two 150ms operations should each fit a 250ms attempt budget; accepted=%d status=%q err=%v", accepted.Load(), result.Status, err)
	}
}

// Independent audit verification test from @gobugobot (R02a / I02):
// Upload (no OnDelivery receipt) + send message each get their own AttemptTimeout budget.
func TestIndependentPR212UploadAndMessageHaveIndependentBudgets(t *testing.T) {
	var accepted atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		select {
		case <-time.After(150 * time.Millisecond):
		case <-r.Context().Done():
			return
		}
		accepted.Add(1)
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	ad := startRealLuaChannel(t, fmt.Sprintf(`
local http = require("bazaar.http")
local M = {}
function M.connect() end
function M.disconnect() end
function M.send(req, onDelivery)
  local baseUrl = %q
  http.request({method = "POST", url = baseUrl .. "/upload", body = "ordinary attachment bytes"})
  http.request({method = "POST", url = baseUrl .. "/send", body = req.body})
  onDelivery({index = 1, providerMsgId = "message-1", status = "sent", body = req.body})
  return {status = "sent", ids = {"message-1"}}
end
return M
`, srv.URL))

	result, err := channel.SendWithRetry(t.Context(), nil, channel.RetryPolicy{
		AttemptTimeout: 250 * time.Millisecond,
		MaxAttempts:    1,
	}, channel.SendRequest{
		Target:     "dm:local",
		Body:       "upload then message",
		OnDelivery: func(channel.DeliveredPart) error { return nil },
	}, ad.Send)
	if err != nil || result.Status != "sent" || accepted.Load() != 2 {
		t.Fatalf("150ms upload and 150ms message should each fit a 250ms budget; accepted=%d status=%q err=%v", accepted.Load(), result.Status, err)
	}
}

// Independent audit verification test from @gobugobot (R02a / I02 per-operation retry):
// Part 1 is sent exactly once (never replayed); part 2 hits a retryable not_sent failure (429)
// and recovers independently via ResumeFromIndex/NextPartIndex.
func TestIndependentPR212Part1NotReplayedPart2IndependentRetry(t *testing.T) {
	var part1Hits, part2Hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		switch r.URL.Path {
		case "/part1":
			part1Hits.Add(1)
			_, _ = w.Write([]byte("m1"))
		case "/part2":
			n := part2Hits.Add(1)
			if n == 1 {
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte("rate limited"))
				return
			}
			_, _ = w.Write([]byte("m2"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	ad := startRealLuaChannel(t, fmt.Sprintf(`
local http = require("bazaar.http")
local M = {}
function M.connect() end
function M.disconnect() end
function M.send(req, onDelivery)
  local baseUrl = %q
  local resumeFrom = tonumber(req.resumeFromIndex) or 0
  local ids = {}
  if resumeFrom < 1 then
    local r1 = http.request({method = "POST", url = baseUrl .. "/part1", body = "part-1"})
    if r1.status ~= 200 then
      return {status = "failed", retryable = true, error = "part1 failed"}
    end
    onDelivery({index = 1, providerMsgId = "m1", status = "sent", body = "part-1"})
    ids[#ids + 1] = "m1"
  end
  if resumeFrom < 2 then
    local r2 = http.request({method = "POST", url = baseUrl .. "/part2", body = "part-2"})
    if r2.status == 429 then
      return {status = "partial", ids = ids, retryable = true, retryAfterMs = 15, nextPartIndex = 1, error = "part2 rate limited"}
    end
    if r2.status ~= 200 then
      return {status = "partial", ids = ids, error = "part2 rejected"}
    end
    onDelivery({index = 2, providerMsgId = "m2", status = "sent", body = "part-2"})
    ids[#ids + 1] = "m2"
  end
  return {status = "sent", ids = ids}
end
return M
`, srv.URL))

	var delivered []string
	result, err := channel.SendWithRetry(t.Context(), nil, channel.RetryPolicy{
		AttemptTimeout: 2 * time.Second,
		MaxAttempts:    3,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     50 * time.Millisecond,
	}, channel.SendRequest{
		Target: "dm:local",
		Body:   "two parts",
		OnDelivery: func(part channel.DeliveredPart) error {
			delivered = append(delivered, part.ProviderMsgID)
			return nil
		},
	}, ad.Send)
	if err != nil || result.Status != "sent" {
		t.Fatalf("expected part 2 to recover independently without replaying part 1; status=%q err=%v ids=%v", result.Status, err, result.IDs)
	}
	if part1Hits.Load() != 1 {
		t.Fatalf("part 1 must be sent exactly once (never replayed), got %d", part1Hits.Load())
	}
	if part2Hits.Load() != 2 {
		t.Fatalf("expected part 2 to run twice (429 then 200), got %d", part2Hits.Load())
	}
	if len(result.IDs) != 2 || result.IDs[0] != "m1" || result.IDs[1] != "m2" {
		t.Fatalf("expected combined delivered IDs [m1 m2], got %v (callbacks=%v)", result.IDs, delivered)
	}
}

// Codex P2 & @gobugobot regression: partial send with explicit retryable=false AND
// positive retryAfterMs MUST honor the explicit refusal and NEVER invoke the plugin again.
func TestIndependentPR212PartialExplicitRetryableFalseOverridesRetryAfter(t *testing.T) {
	var part2Hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		if r.URL.Path == "/part2" {
			part2Hits.Add(1)
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		_, _ = w.Write([]byte("m1"))
	}))
	defer srv.Close()

	ad := startRealLuaChannel(t, fmt.Sprintf(`
local http = require("bazaar.http")
local M = {}
function M.connect() end
function M.disconnect() end
function M.send(req, onDelivery)
  local baseUrl = %q
  local resumeFrom = tonumber(req.resumeFromIndex) or 0
  local ids = {}
  if resumeFrom < 1 then
    http.request({method = "POST", url = baseUrl .. "/part1", body = "p1"})
    onDelivery({index = 1, providerMsgId = "m1", status = "sent", body = "p1"})
    ids[#ids + 1] = "m1"
  end
  http.request({method = "POST", url = baseUrl .. "/part2", body = "p2"})
  return {status = "partial", ids = ids, retryable = false, retryAfterMs = 15, nextPartIndex = 1, error = "do not retry"}
end
return M
`, srv.URL))

	result, err := channel.SendWithRetry(t.Context(), nil, channel.RetryPolicy{
		AttemptTimeout: 2 * time.Second,
		MaxAttempts:    3,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     50 * time.Millisecond,
	}, channel.SendRequest{
		Target:     "dm:local",
		Body:       "two parts",
		OnDelivery: func(channel.DeliveredPart) error { return nil },
	}, ad.Send)
	if err == nil || result.Status != "partial" {
		t.Fatalf("expected non-retryable partial outcome, got status=%q err=%v", result.Status, err)
	}
	if part2Hits.Load() != 1 {
		t.Fatalf("explicit retryable=false MUST NOT be overridden by retryAfterMs; part2 hits=%d want 1", part2Hits.Load())
	}
}

// Independent audit verification test from @gobugobot (R02c / I02):
// 1) 3-part send where part 2 returns 429 twice with unmarked Lua `local ids = {}` and
//    part 3 returns 429 twice must hit HTTP endpoints [1, 3, 3] and deliver [p0, p1, p2].
// 2) An undecodable non-nil send() return must NEVER be coerced to Status="sent", err=nil.
func TestIndependentPR212ResumeEmptyLuaTableIDsAndInvalidReturn(t *testing.T) {
	var hits [3]atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		switch r.URL.Path {
		case "/p0":
			hits[0].Add(1)
			_, _ = w.Write([]byte("p0"))
		case "/p1":
			if hits[1].Add(1) <= 2 {
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			_, _ = w.Write([]byte("p1"))
		case "/p2":
			if hits[2].Add(1) <= 2 {
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			_, _ = w.Write([]byte("p2"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	ad := startRealLuaChannel(t, fmt.Sprintf(`
local http = require("bazaar.http")
local M = {}
function M.connect() end
function M.disconnect() end
function M.send(req, onDelivery)
  local baseUrl = %q
  local resumeFrom = tonumber(req.resumeFromIndex) or 0
  local ids = {}
  for idx = 0, 2 do
    if idx >= resumeFrom then
      local r = http.request({method = "POST", url = baseUrl .. "/p" .. tostring(idx), body = "part-" .. tostring(idx)})
      if r.status == 429 then
        if idx == 0 then
          return {status = "failed", retryable = true, retryAfterMs = 5, error = "p0 429"}
        end
        return {status = "partial", ids = ids, retryable = true, retryAfterMs = 5, nextPartIndex = idx, error = "p" .. tostring(idx) .. " 429"}
      end
      local pid = "p" .. tostring(idx)
      onDelivery({index = idx, providerMsgId = pid, status = "sent", body = "part-" .. tostring(idx)})
      ids[#ids + 1] = pid
    end
  end
  return {status = "sent", ids = ids}
end
return M
`, srv.URL))

	var delivered []string
	res, err := channel.SendWithRetry(t.Context(), nil, channel.RetryPolicy{
		AttemptTimeout: 2 * time.Second,
		MaxAttempts:    3,
		InitialBackoff: 5 * time.Millisecond,
		MaxBackoff:     20 * time.Millisecond,
	}, channel.SendRequest{
		Target: "dm:local",
		Body:   "three parts",
		OnDelivery: func(part channel.DeliveredPart) error {
			delivered = append(delivered, part.ProviderMsgID)
			return nil
		},
	}, ad.Send)
	if err != nil || res.Status != "sent" {
		t.Fatalf("expected 3-part resume with empty Lua ids={} to succeed; status=%q err=%v ids=%v hits=[%d,%d,%d]",
			res.Status, err, res.IDs, hits[0].Load(), hits[1].Load(), hits[2].Load())
	}
	if hits[0].Load() != 1 || hits[1].Load() != 3 || hits[2].Load() != 3 {
		t.Fatalf("expected HTTP hit counts [1,3,3], got [%d,%d,%d]", hits[0].Load(), hits[1].Load(), hits[2].Load())
	}
	if len(res.IDs) != 3 || res.IDs[0] != "p0" || res.IDs[1] != "p1" || res.IDs[2] != "p2" {
		t.Fatalf("expected combined IDs [p0 p1 p2], got %v (callbacks=%v)", res.IDs, delivered)
	}

	// Undecodable non-nil send() return must NOT be silently coerced to sent/nil.
	badAd := startRealLuaChannel(t, `
local M = {}
function M.connect() end
function M.disconnect() end
function M.send()
  return {status = "partial", ids = {bad = 1}}
end
return M
`)
	badRes, badErr := badAd.Send(t.Context(), channel.SendRequest{Target: "dm:local", Body: "x"})
	if badErr == nil || badRes.Status != "unknown" {
		t.Fatalf("undecodable send result must return status=unknown + error, got status=%q err=%v", badRes.Status, badErr)
	}
}
