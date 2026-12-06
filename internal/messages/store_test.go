package messages

import (
	"context"
	"database/sql"
	_ "embed"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/actor"
	"github.com/yuchanns/bazaar-compute-node/internal/db"
	"github.com/yuchanns/bazaar-compute-node/internal/dbtest"
	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
)

// Test schemas for SQLite (without FTS5 shadow tables), PostgreSQL, and MySQL.
var (
	//go:embed testdata/v03_schema.sql
	v03SQLite string
	//go:embed testdata/v03_schema_postgres.sql
	v03Postgres string
	//go:embed testdata/v03_schema_mysql.sql
	v03MySQL string
)

const agent = "agent-1"

type fixture struct {
	t       *testing.T
	db      *sql.DB
	dialect dbtest.Dialect
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	d, dialect := dbtest.Open(t, dbtest.Schemas{SQLite: v03SQLite, Postgres: v03Postgres, MySQL: v03MySQL})
	return &fixture{t, d, dialect}
}

// tx runs fn in one transaction as agent, like a .db operation.
func (f *fixture) tx(fn func(*Store) error) {
	f.t.Helper()
	tx, err := f.db.Begin()
	if err != nil {
		f.t.Fatal(err)
	}
	if err := fn(NewStore(context.Background(), tx, f.dialect, db.DefaultTables(), agent, "有马佳奈")); err != nil {
		tx.Rollback()
		f.t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		f.t.Fatal(err)
	}
}

type inbound struct {
	kind, chat, id, body, sender string
	mentions                     bool
	replyTo                      *string
	edit                         *string
	at                           int64
	presentation                 *TargetPresentation
}

// record writes one provider message the way a channel hands it over.
func (f *fixture) record(in inbound, opening string) RecordResult {
	f.t.Helper()
	providerThread := "telegram:bot:" + in.chat + ":0"
	m := Message{
		Direction: Inbound, MessageID: "provider-" + in.chat + "-" + in.id,
		ThreadID: "thread-" + in.chat, ChannelSessionID: "session-" + in.chat, Target: in.kind + ":session-" + in.chat,
		Body: in.body, Sender: &Sender{ID: ptr("id-" + in.sender), Name: ptr(in.sender)}, MessageType: "text",
		TargetKind: in.kind, Channel: ptr("telegram"), ChannelIdentity: ptr("bot"), ProviderThreadID: &providerThread,
		ProviderMessageID: &in.id, EditVersion: in.edit, ReceivedAtMs: &in.at, MentionsAgent: in.mentions,
		NotifiesRuntime: true, ReplyToMessageID: in.replyTo, TargetPresentation: in.presentation,
		Metadata: map[string]any{"sender_kind": SenderHuman},
	}
	var r RecordResult
	f.tx(func(s *Store) (err error) { r, err = s.RecordInbound(m, in.at, opening); return })
	return r
}

func TestRecordInboundOpensConversationsAndDeduplicates(t *testing.T) {
	f := newFixture(t)
	dm := f.record(inbound{kind: KindDM, chat: "100", id: "1", body: "hello", sender: "alice", at: 10,
		presentation: &TargetPresentation{Handle: ptr("Alice")}}, ReviewApproved)
	if !dm.SessionCreated || !dm.ThreadCreated || !dm.MessageCreated || !dm.Session.Following || !dm.Message.NotifiesRuntime {
		t.Fatalf("first DM %+v", dm)
	}
	if dm.Message.Target != "dm:session-100" || *dm.Session.TargetHandleKey != "alice" || dm.Message.Seq != 1 {
		t.Fatalf("dm target %q key %v seq %d", dm.Message.Target, *dm.Session.TargetHandleKey, dm.Message.Seq)
	}
	again := f.record(inbound{kind: KindDM, chat: "100", id: "1", body: "hello", sender: "alice", at: 11}, ReviewApproved)
	if again.MessageCreated || again.Message.MessageID != dm.Message.MessageID {
		t.Fatalf("redelivery created %+v", again.Message)
	}

	group := f.record(inbound{kind: KindGroup, chat: "200", id: "1", body: "chatter", sender: "bob", at: 20}, ReviewApproved)
	if group.Session.Following || group.Message.NotifiesRuntime {
		t.Fatalf("unmentioned group message notified: following=%v", group.Session.Following)
	}
	mention := f.record(inbound{kind: KindGroup, chat: "200", id: "2", body: "@bot hi", sender: "bob", mentions: true, at: 21}, ReviewApproved)
	if !mention.Session.Following || !mention.Message.NotifiesRuntime {
		t.Fatal("a mention did not make the group followed")
	}
	reply := f.record(inbound{kind: KindGroup, chat: "200", id: "3", body: "re", sender: "bob", at: 22, replyTo: &group.Message.MessageID}, ReviewApproved)
	if *reply.Message.ReplyToMessageID != group.Message.MessageID {
		t.Fatalf("reply resolved to %v", *reply.Message.ReplyToMessageID)
	}
	edited := f.record(inbound{kind: KindGroup, chat: "200", id: "2", body: "@bot hi!", sender: "bob", mentions: true, at: 23, edit: ptr("1")}, ReviewApproved)
	if edited.Message.EditOfMessageID == nil || *edited.Message.EditOfMessageID != mention.Message.MessageID {
		t.Fatalf("edit of %v", edited.Message.EditOfMessageID)
	}
}

func TestPendingConversationsStayQuietUntilApproved(t *testing.T) {
	f := newFixture(t)
	first := f.record(inbound{kind: KindDM, chat: "300", id: "1", body: "may I?", sender: "carol", at: 30}, ReviewPending)
	if first.Message.NotifiesRuntime || first.Session.Review != ReviewPending {
		t.Fatalf("pending DM notified: %+v", first.Message)
	}
	f.tx(func(s *Store) error {
		first.Session.Review, first.Session.UpdatedAtMs = ReviewApproved, 31
		if err := s.SaveChannelSession(first.Session); err != nil {
			return err
		}
		return s.ActivatePendingInbound(actor.Thread(first.Thread.ID))
	})
	f.tx(func(s *Store) error {
		summary, err := s.ReadUnreadSummary(ptr(actor.Thread(first.Thread.ID)), 10)
		if err != nil {
			return err
		}
		if summary.Total != 1 || summary.Messages[0].Body != "may I?" {
			return fmt.Errorf("after approval unread = %+v", summary)
		}
		return nil
	})

	denied := f.record(inbound{kind: KindDM, chat: "301", id: "1", body: "x", sender: "dave", at: 40}, ReviewPending)
	f.tx(func(s *Store) error {
		denied.Session.Review, denied.Session.UpdatedAtMs = ReviewDenied, 41
		return s.SaveChannelSession(denied.Session)
	})
	again := f.record(inbound{kind: KindDM, chat: "301", id: "2", body: "please", sender: "dave", at: 42}, ReviewPending)
	if again.Session.Review != ReviewPending {
		t.Fatalf("a denied contact who wrote again is %s", again.Session.Review)
	}
}

func TestCheckAdvancesTheCursorAndHistoryReadsAround(t *testing.T) {
	f := newFixture(t)
	var thread actor.Thread
	for i := range 5 {
		r := f.record(inbound{kind: KindDM, chat: "400", id: fmt.Sprint(i), body: fmt.Sprintf("m%d", i), sender: "erin", at: int64(50 + i)}, ReviewApproved)
		thread = actor.Thread(r.Thread.ID)
	}
	f.tx(func(s *Store) error {
		results, err := s.CheckMessages([]actor.Thread{thread}, 100)
		if err != nil {
			return err
		}
		if len(results[0].Messages) != 5 || results[0].DeliveredThroughSeq != 5 {
			return fmt.Errorf("check = %d messages through %d", len(results[0].Messages), results[0].DeliveredThroughSeq)
		}
		if again, err := s.CheckMessages([]actor.Thread{thread}, 101); err != nil || len(again[0].Messages) != 0 {
			return fmt.Errorf("second check = %v, %v", again, err)
		}
		history, err := s.ReadHistory("dm:session-400", "provider-400-2", 3, ReviewApproved)
		if err != nil {
			return err
		}
		var bodies []string
		for _, m := range history.Messages {
			bodies = append(bodies, m.Body)
		}
		if strings.Join(bodies, ",") != "m1,m2,m3" || !history.HasBefore || history.SnapshotSeq != 5 {
			return fmt.Errorf("history around m2 = %v before=%v snapshot=%d", bodies, history.HasBefore, history.SnapshotSeq)
		}
		latest, err := s.ReadHistory("dm:session-400", "", 3, ReviewApproved)
		if err != nil {
			return err
		}
		bodies = nil
		for _, m := range latest.Messages {
			bodies = append(bodies, m.Body)
		}
		if strings.Join(bodies, ",") != "m2,m3,m4" || !latest.HasBefore {
			return fmt.Errorf("latest history = %v before=%v", bodies, latest.HasBefore)
		}
		return nil
	})
}

func TestTargetsResolveByLabelHandleAndId(t *testing.T) {
	f := newFixture(t)
	f.record(inbound{kind: KindGroup, chat: "500", id: "1", body: "x", sender: "f", at: 60, presentation: &TargetPresentation{DisplayName: ptr("ops")}}, ReviewApproved)
	f.record(inbound{kind: KindDM, chat: "501", id: "1", body: "x", sender: "g", at: 61, presentation: &TargetPresentation{Handle: ptr("Grace")}}, ReviewApproved)
	f.tx(func(s *Store) error {
		for raw, display := range map[string]string{
			"#anything:session-500": "#ops:session-500", "group:session-500": "#ops:session-500",
			"dm:@grace": "dm:@Grace", "dm:session-501": "dm:@Grace",
		} {
			r, err := s.ResolveTarget(raw)
			if err != nil {
				return fmt.Errorf("%s: %w", raw, err)
			}
			if r.DisplayTarget() != display {
				return fmt.Errorf("%s displays as %s", raw, r.DisplayTarget())
			}
		}
		if _, err := s.ResolveTarget("dm:@nobody"); err != ErrTargetNotFound {
			return fmt.Errorf("unknown handle: %v", err)
		}
		return nil
	})
	f.record(inbound{kind: KindDM, chat: "502", id: "1", body: "x", sender: "g2", at: 62, presentation: &TargetPresentation{Handle: ptr("grace")}}, ReviewApproved)
	f.tx(func(s *Store) error {
		if _, err := s.ResolveTarget("dm:@grace"); err != ErrAmbiguousTarget {
			return fmt.Errorf("shared handle: %v", err)
		}
		r, err := s.ResolveTarget("dm:session-501")
		if err != nil || r.DisplayTarget() != "dm:session-501" {
			return fmt.Errorf("shared handle displays as %v, %v", r.DisplayTarget(), err)
		}
		return nil
	})
}

func TestOutboundHoldsWhenTheTargetMovedAndRecordsDelivery(t *testing.T) {
	f := newFixture(t)
	r := f.record(inbound{kind: KindDM, chat: "600", id: "1", body: "question", sender: "h", at: 70}, ReviewApproved)
	draft := Draft{Target: "dm:session-600", Thread: actor.Thread(r.Thread.ID), Body: "answer", CreatedAtMs: 80, ReplyTo: &r.Message.MessageID}
	f.tx(func(s *Store) error {
		current, hold, err := s.CheckOutboundFreshness(actor.Thread(r.Thread.ID), nil, draft, false)
		if err != nil || hold == nil || current != 1 || hold.NewerTotal != 1 {
			return fmt.Errorf("unseen message did not hold: %d %+v %v", current, hold, err)
		}
		if _, hold, err := s.CheckOutboundFreshness(actor.Thread(r.Thread.ID), &current, draft, false); err != nil || hold != nil {
			return fmt.Errorf("seen message held: %+v %v", hold, err)
		}
		out, err := s.MaterializeOutbound(actor.Thread(r.Thread.ID), current, draft, 81)
		if err != nil || out.Outbound == nil || out.ReplyToProviderID == nil || *out.ReplyToProviderID != "1" {
			return fmt.Errorf("materialize = %+v %v", out, err)
		}
		saved, err := s.SaveMessage(*out.Outbound)
		if err != nil {
			return err
		}
		sent := *saved.transition(DeliverySent, 82, ptr("p-9"), nil, nil, nil).DeliveryState
		saved.DeliveryState, saved.ProviderMessageID, saved.CompletedAtMs = &sent, ptr("p-9"), ptr(int64(82))
		if _, err := s.SaveMessage(saved); err != nil {
			return err
		}
		got, ok, err := s.GetMessage(saved.MessageID, Outbound)
		if err != nil || !ok || *got.DeliveryState != DeliverySent || *got.Sender.Name != "有马佳奈" || got.Seq != 2 {
			return fmt.Errorf("stored outbound %+v %v", got, err)
		}
		return nil
	})
	f.record(inbound{kind: KindDM, chat: "600", id: "2", body: "wait", sender: "h", at: 90}, ReviewApproved)
	f.tx(func(s *Store) error {
		out, err := s.MaterializeOutbound(actor.Thread(r.Thread.ID), 1, draft, 91)
		if err != nil || out.Hold == nil || out.Hold.Messages[0].Body != "wait" {
			return fmt.Errorf("stale send did not hold: %+v %v", out, err)
		}
		return nil
	})
}

func TestInboxCatalogAndSearch(t *testing.T) {
	f := newFixture(t)
	f.record(inbound{kind: KindDM, chat: "700", id: "1", body: "部署计划在周五", sender: "ivy", at: 100}, ReviewApproved)
	f.record(inbound{kind: KindDM, chat: "701", id: "1", body: "lunch at noon", sender: "jack", at: 101}, ReviewApproved)
	f.record(inbound{kind: KindDM, chat: "702", id: "1", body: "hi", sender: "kim", at: 102}, ReviewPending)
	f.tx(func(s *Store) error {
		page, err := s.ReadInboxCatalog(nil, 0, ReviewApproved, nil, false)
		if err != nil {
			return err
		}
		if page.Total != 2 || page.PendingReview != 1 || page.Targets[0].CanonicalTarget != "dm:session-701" || page.Targets[0].PendingCount != 1 {
			return fmt.Errorf("catalog %+v", page)
		}
		res, err := s.SearchMessages(SearchRequest{Query: "部署计", Sort: "relevance", Limit: 10}, nil, ReviewApproved)
		if err != nil {
			return err
		}
		if len(res.Hits) != 1 || res.Hits[0].Body != "部署计划在周五" || res.Sort != "relevance" {
			return fmt.Errorf("search %+v", res)
		}
		res, err = s.SearchMessages(SearchRequest{Query: "at", Sender: ptr("@jack"), Sort: "relevance", Limit: 10}, nil, ReviewApproved)
		if err != nil || len(res.Hits) != 1 || res.Sort != "time" {
			return fmt.Errorf("short fragment search %+v %v", res, err)
		}
		if res, err := s.SearchMessages(SearchRequest{Query: "hi", Limit: 10}, nil, ReviewApproved); err != nil || len(res.Hits) != 0 {
			return fmt.Errorf("pending conversation searchable: %+v %v", res, err)
		}
		known, ok, err := s.FindKnownSender("IVY")
		if err != nil || !ok || known.Channel != "telegram" || *known.Sender.ID != "id-ivy" {
			return fmt.Errorf("known sender %+v %v %v", known, ok, err)
		}
		return nil
	})
}

func TestSnippetCutsAroundTheFirstMatch(t *testing.T) {
	body := strings.Repeat("前", 100) + "关键" + strings.Repeat("后", 300)
	got := []rune(snippet(body, []string{"关键"}))
	if got[0] != '…' || got[len(got)-1] != '…' || len(got) != 240 || !strings.Contains(string(got), "关键") {
		t.Fatalf("snippet %d runes: %q", len(got), string(got))
	}
}

func TestSaveMessageValidatesRequiredFieldsWithoutPanicking(t *testing.T) {
	f := newFixture(t)
	r := f.record(inbound{kind: KindDM, chat: "800", id: "1", body: "hello", sender: "h", at: 70}, ReviewApproved)

	f.tx(func(s *Store) error {
		base := Message{
			Direction:        Outbound,
			MessageID:        "out-validate-1",
			ThreadID:         r.Thread.ID,
			ChannelSessionID: r.Session.ID,
			Target:           r.Session.CanonicalTarget(),
			Body:             "reply",
			MessageType:      "text",
		}
		// Missing delivery_state must return an error rather than panicking.
		if _, err := s.SaveMessage(base); err == nil {
			return fmt.Errorf("expected error for outbound message without delivery_state")
		}
		// Invalid delivery_state must return an error.
		badState := base
		badState.DeliveryState = ptr("bogus")
		badState.CreatedAtMs = ptr(int64(80))
		badState.AttemptedAtMs = ptr(int64(81))
		if _, err := s.SaveMessage(badState); err == nil {
			return fmt.Errorf("expected error for invalid delivery_state")
		}
		// Missing created_at_ms or provider_attempted_at_ms must return an error.
		noCreated := base
		noCreated.DeliveryState = ptr(DeliveryPending)
		noCreated.AttemptedAtMs = ptr(int64(81))
		if _, err := s.SaveMessage(noCreated); err == nil {
			return fmt.Errorf("expected error for missing created_at_ms")
		}
		noAttempted := base
		noAttempted.DeliveryState = ptr(DeliveryPending)
		noAttempted.CreatedAtMs = ptr(int64(80))
		if _, err := s.SaveMessage(noAttempted); err == nil {
			return fmt.Errorf("expected error for missing provider_attempted_at_ms")
		}

		// Valid pending insert succeeds, then terminal transition missing timestamps must error instead of panicking.
		valid := base
		valid.DeliveryState = ptr(DeliveryPending)
		valid.CreatedAtMs = ptr(int64(80))
		valid.AttemptedAtMs = ptr(int64(81))
		saved, err := s.SaveMessage(valid)
		if err != nil {
			return fmt.Errorf("valid outbound insert failed: %v", err)
		}
		noTimestampTransition := saved
		noTimestampTransition.DeliveryState = ptr(DeliverySent)
		noTimestampTransition.AttemptedAtMs = nil
		noTimestampTransition.CompletedAtMs = nil
		if _, err := s.SaveMessage(noTimestampTransition); err == nil {
			return fmt.Errorf("expected error for terminal outbound transition without timestamp")
		}

		// Invalid direction must return an error.
		badDir := base
		badDir.Direction = "sideways"
		if _, err := s.SaveMessage(badDir); err == nil {
			return fmt.Errorf("expected error for invalid direction")
		}

		// Inbound attachment missing attachment_id must return an error instead of panicking.
		badAtt := Message{
			Direction:         Inbound,
			MessageID:         "in-missing-att-id",
			ThreadID:          r.Thread.ID,
			ChannelSessionID:  r.Session.ID,
			Channel:           ptr("telegram"),
			ProviderThreadID:  ptr("800"),
			ProviderMessageID: ptr("2"),
			ReceivedAtMs:      ptr(int64(90)),
			Target:            r.Session.CanonicalTarget(),
			TargetKind:        KindDM,
			MessageType:       "text",
			Body:              "file",
			Attachments:       []Attachment{{Name: "a.txt", Kind: "file", State: "pending"}},
		}
		if _, err := s.SaveMessage(badAtt); err == nil {
			return fmt.Errorf("expected error for inbound attachment missing attachment_id")
		}
		return nil
	})
}

func TestUpdateOutboundRejectsAttachmentChanges(t *testing.T) {
	f := newFixture(t)
	r := f.record(inbound{kind: KindDM, chat: "801", id: "1", body: "send file", sender: "h", at: 70}, ReviewApproved)

	f.tx(func(s *Store) error {
		att := Attachment{
			Name:         "report.txt",
			Kind:         "file",
			State:        "ready",
			RelativePath: ptr("report.txt"),
			MediaType:    ptr("text/plain"),
			SizeBytes:    ptr(int64(12)),
			SHA256:       ptr("abc123"),
		}
		orig := Message{
			Direction:        Outbound,
			MessageID:        "out-att-1",
			ThreadID:         r.Thread.ID,
			ChannelSessionID: r.Session.ID,
			Target:           r.Session.CanonicalTarget(),
			Body:             "attached",
			MessageType:      "text",
			Attachments:      []Attachment{att},
			DeliveryState:    ptr(DeliveryPending),
			CreatedAtMs:      ptr(int64(80)),
			AttemptedAtMs:    ptr(int64(81)),
		}
		saved, err := s.SaveMessage(orig)
		if err != nil {
			return fmt.Errorf("insert outbound with attachment: %v", err)
		}

		// Mutating attachment fields or dropping/adding attachments must fail.
		mutated := saved
		mutated.DeliveryState = ptr(DeliverySent)
		mutated.CompletedAtMs = ptr(int64(82))
		mutated.Attachments = []Attachment{{
			Name:         "other.txt",
			RelativePath: ptr("other.txt"),
			MediaType:    ptr("text/plain"),
			SizeBytes:    ptr(int64(12)),
			SHA256:       ptr("abc123"),
		}}
		if _, err := s.SaveMessage(mutated); err == nil {
			return fmt.Errorf("expected error when outbound attachment changes")
		}

		dropped := saved
		dropped.DeliveryState = ptr(DeliverySent)
		dropped.CompletedAtMs = ptr(int64(82))
		dropped.Attachments = nil
		if _, err := s.SaveMessage(dropped); err == nil {
			return fmt.Errorf("expected error when outbound attachments are removed")
		}

		// Unchanged attachments succeed even if non-persisted kind/state fields are omitted.
		same := saved
		same.DeliveryState = ptr(DeliverySent)
		same.CompletedAtMs = ptr(int64(82))
		same.Attachments = []Attachment{{
			Name:         "report.txt",
			RelativePath: ptr("report.txt"),
			MediaType:    ptr("text/plain"),
			SizeBytes:    ptr(int64(12)),
			SHA256:       ptr("abc123"),
		}}
		if _, err := s.SaveMessage(same); err != nil {
			return fmt.Errorf("update with identical outbound attachments failed: %v", err)
		}
		return nil
	})
}

func TestSearchAndListRejectInvalidPagination(t *testing.T) {
	f := newFixture(t)
	r := f.record(inbound{kind: KindDM, chat: "802", id: "1", body: "searchable text", sender: "h", at: 70}, ReviewApproved)

	f.tx(func(s *Store) error {
		if _, err := s.SearchMessages(SearchRequest{Query: "searchable", Limit: -1}, nil, ReviewApproved); err == nil {
			return fmt.Errorf("expected error for negative search limit")
		}
		if _, err := s.SearchMessages(SearchRequest{Query: "searchable", Limit: math.MaxInt64}, nil, ReviewApproved); err == nil {
			return fmt.Errorf("expected error for overflowing search limit")
		}
		if _, err := s.SearchMessages(SearchRequest{Query: "searchable", Limit: 10, Offset: -1}, nil, ReviewApproved); err == nil {
			return fmt.Errorf("expected error for negative search offset")
		}
		neg := int64(-1)
		if _, err := s.ListInboxTargets(&neg, 0, ReviewApproved, nil, false); err == nil {
			return fmt.Errorf("expected error for negative inbox limit")
		}
		if _, err := s.ListInboxTargets(nil, -1, ReviewApproved, nil, false); err == nil {
			return fmt.Errorf("expected error for negative inbox offset")
		}
		if _, err := s.ReadHistory(r.Session.CanonicalTarget(), "", -1, ReviewApproved); err == nil {
			return fmt.Errorf("expected error for negative history limit")
		}
		if _, err := s.ReadUnreadSummary(nil, -1); err == nil {
			return fmt.Errorf("expected error for negative unread limit")
		}
		return nil
	})
}

func TestReviewContactWakesQuietMessagesAndSettingsPersist(t *testing.T) {
	f := newFixture(t)
	r := f.record(inbound{kind: KindDM, chat: "800", id: "1", body: "hi?", sender: "lee", at: 10}, ReviewPending)
	f.tx(func(s *Store) error {
		session, previous, err := s.ReviewContact(actor.Thread(r.Thread.ID), ReviewApproved, 20)
		if err != nil || previous != ReviewPending || session.Review != ReviewApproved {
			return fmt.Errorf("review = %+v %s %v", session, previous, err)
		}
		if summary, err := s.ReadUnreadSummary(ptr(actor.Thread(r.Thread.ID)), 5); err != nil || summary.Total != 1 {
			return fmt.Errorf("approved conversation unread = %+v %v", summary, err)
		}
		if v, err := s.GetSetting("review.reply"); err != nil || v != nil {
			return fmt.Errorf("unset setting = %v %v", v, err)
		}
		for _, value := range []string{"稍等", "please wait", "please wait"} {
			if err := s.SetSetting("review.reply", value, 30); err != nil {
				return err
			}
		}
		if v, err := s.GetSetting("review.reply"); err != nil || *v != "please wait" {
			return fmt.Errorf("setting = %v %v", v, err)
		}
		return nil
	})
}

func TestRuntimeAttempts(t *testing.T) {
	f := newFixture(t)
	f.tx(func(s *Store) error {
		has, err := s.HasRuntimeAttempt("turn-1")
		if err != nil || has {
			return fmt.Errorf("before record: has=%v err=%v", has, err)
		}
		if err := s.RecordRuntimeAttempt("turn-1", "sess-1", "msg-1", 12345); err != nil {
			return err
		}
		has, err = s.HasRuntimeAttempt("turn-1")
		if err != nil || !has {
			return fmt.Errorf("after record: has=%v err=%v", has, err)
		}
		hasOther, err := s.HasRuntimeAttempt("turn-2")
		if err != nil || hasOther {
			return fmt.Errorf("other turn: has=%v err=%v", hasOther, err)
		}
		return nil
	})
}

func TestMetadataPrecisionNullAndCorruptionErrors(t *testing.T) {
	f := newFixture(t)

	// Record inbound message via MessageFromLua carrying explicit JSON null and >2^53 int64.
	const bigID int64 = 9007199254740993 // 2^53 + 1
	rawLua := map[any]any{
		"direction":           Inbound,
		"message_id":          "msg-meta-1",
		"thread_id":           "thread-meta-1",
		"channel_session_id":  "cs-meta-1",
		"channel":             "telegram",
		"channel_identity":    "bot-1",
		"provider_thread_id":  "chat-meta-1",
		"provider_message_id": "p-meta-1",
		"received_at_ms":      int64(100),
		"sender":              map[any]any{"id": "u1", "name": "alice"},
		"message_type":        "text",
		"target":              "dm:@alice",
		"target_kind":         "dm",
		"body":                "hello",
		"metadata": map[any]any{
			"snowflake":     bigID,
			"explicit_null": lualib.NullToken,
			"nested":        map[any]any{"empty_obj": map[any]any{}},
		},
	}
	msg := MessageFromLua(rawLua)
	if v, ok := msg.Metadata["explicit_null"]; !ok || v != nil {
		t.Fatalf("MessageFromLua dropped explicit null: %#v", msg.Metadata)
	}
	var threadID, canonicalTarget string
	f.tx(func(s *Store) error {
		res, err := s.RecordInbound(msg, 100, ReviewApproved)
		if err != nil {
			return err
		}
		threadID = res.Thread.ID
		canonicalTarget = res.Session.CanonicalTarget()
		loaded, ok, err := s.GetMessage("msg-meta-1", Inbound)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("loaded message not found")
		}
		if got, ok := loaded.Metadata["snowflake"].(int64); !ok || got != bigID {
			return fmt.Errorf("snowflake = %T(%v), want int64(%d)", loaded.Metadata["snowflake"], loaded.Metadata["snowflake"], bigID)
		}
		if v, ok := loaded.Metadata["explicit_null"]; !ok || v != nil {
			return fmt.Errorf("explicit_null not preserved on roundtrip: %#v", loaded.Metadata)
		}

		// Unserializable metadata must fail instead of silently encoding "{}".
		badMsg := msg
		badMsg.MessageID = "msg-meta-bad"
		badMsg.ProviderMessageID = ptr("p-meta-bad")
		badMsg.Metadata = map[string]any{"bad": math.NaN()}
		if _, err := s.RecordInbound(badMsg, 101, ReviewApproved); err == nil {
			return fmt.Errorf("expected error for NaN metadata, got nil")
		}
		return nil
	})

	// Corrupted metadata_json on read must return an error rather than silently returning {}.
	if _, err := f.db.Exec(f.dialect.Rebind(`UPDATE messages SET metadata_json = ? WHERE message_id = ?`), "{corrupt", "msg-meta-1"); err != nil {
		t.Fatal(err)
	}
	tx, err := f.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	s := NewStore(context.Background(), tx, f.dialect, db.DefaultTables(), agent, "Ada")
	if _, _, err := s.GetMessage("msg-meta-1", Inbound); err == nil {
		_ = tx.Rollback()
		t.Fatal("expected error reading corrupted metadata_json, got nil")
	}
	_ = tx.Rollback()

	// Restore valid metadata_json and verify corrupted attachments_json on outbound message returns an error.
	if _, err := f.db.Exec(f.dialect.Rebind(`UPDATE messages SET metadata_json = ? WHERE message_id = ?`), "{}", "msg-meta-1"); err != nil {
		t.Fatal(err)
	}
	var outID string
	f.tx(func(s *Store) error {
		mat, err := s.MaterializeOutbound(actor.Thread(threadID), 1, Draft{
			Target: canonicalTarget, Thread: actor.Thread(threadID), Body: "reply", CreatedAtMs: 102,
		}, 102)
		if err != nil {
			return err
		}
		saved, err := s.SaveMessage(*mat.Outbound)
		if err != nil {
			return err
		}
		outID = saved.MessageID
		return nil
	})
	if _, err := f.db.Exec(f.dialect.Rebind(`UPDATE messages SET attachments_json = ? WHERE message_id = ?`), "[corrupt", outID); err != nil {
		t.Fatal(err)
	}
	tx, err = f.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	s = NewStore(context.Background(), tx, f.dialect, db.DefaultTables(), agent, "Ada")
	if _, _, err := s.GetMessage(outID, Outbound); err == nil {
		_ = tx.Rollback()
		t.Fatal("expected error reading corrupted attachments_json, got nil")
	}
	_ = tx.Rollback()
}

func TestStorePrefixedTables(t *testing.T) {
	conn, dialect := dbtest.Open(t, dbtest.Schemas{
		SQLite:   v03SQLite,
		Postgres: v03Postgres,
		MySQL:    v03MySQL,
		Prefix:   "app_",
	})
	tables, err := db.NewTables("app_")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(`SELECT 1 FROM messages LIMIT 1`); err == nil {
		t.Fatal("expected unprefixed messages table to be absent")
	}

	runTx := func(fn func(*Store) error) {
		t.Helper()
		tx, err := conn.BeginTx(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := fn(NewStore(t.Context(), tx, dialect, tables, agent, "Ada")); err != nil {
			_ = tx.Rollback()
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}

	ch, pt := "telegram", "chat-prefixed"
	literalBody := "check messages reminders settings consumer_cursors threads deployment"
	runTx(func(s *Store) error {
		attID := "att-prefixed-1"
		res, err := s.RecordInbound(Message{
			Direction: Inbound, MessageID: "msg-pref-1", ThreadID: "thread-pref-1", ChannelSessionID: "cs-pref-1",
			Target: "dm:cs-pref-1", Body: literalBody, Sender: &Sender{ID: ptr("u1"), Name: ptr("alice")},
			MessageType: "text", TargetKind: KindDM, TargetPresentation: &TargetPresentation{Handle: ptr("Alice")},
			Channel: &ch, ProviderThreadID: &pt, ProviderMessageID: ptr("pm-pref-1"), ReceivedAtMs: ptr(int64(100)),
			NotifiesRuntime: true, Metadata: map[string]any{"sender_kind": SenderHuman},
			Attachments: []Attachment{{AttachmentID: &attID, Name: "doc.txt", Kind: "file", State: "downloading"}},
		}, 100, ReviewApproved)
		if err != nil {
			return err
		}
		thread := actor.Thread(res.Thread.ID)
		firstMsgID, firstSeq := res.Message.MessageID, res.Message.Seq
		if err := s.UpdateInboundAttachments(firstMsgID, []Attachment{{
			AttachmentID: &attID, Name: "doc.txt", Kind: "file", State: "ready", RelativePath: ptr("attachments/doc.txt"),
		}}); err != nil {
			return err
		}
		if paths, err := s.ListReadyAttachmentPaths(); err != nil || len(paths) != 1 || paths[0] != "attachments/doc.txt" {
			return fmt.Errorf("ready paths = %v, %v", paths, err)
		}
		if err := s.SetSetting("review.reply", "please wait", 101); err != nil {
			return err
		}
		if val, err := s.GetSetting("review.reply"); err != nil || val == nil || *val != "please wait" {
			return fmt.Errorf("setting = %v, %v", val, err)
		}
		if err := s.RecordRuntimeAttempt("turn-pref-1", "sess-1", firstMsgID, 102); err != nil {
			return err
		}
		if ok, err := s.HasRuntimeAttempt("turn-pref-1"); err != nil || !ok {
			return fmt.Errorf("runtime attempt = %v, %v", ok, err)
		}
		if owners, err := ListUnreadOwners(s, nil); err != nil || len(owners) != 1 || owners[0].Trigger.MessageID != firstMsgID {
			return fmt.Errorf("unread owners = %+v, %v", owners, err)
		}
		if page, err := s.ReadInboxCatalog(nil, 0, ReviewApproved, nil, false); err != nil || page.Total != 1 || page.Targets[0].PendingCount != 1 {
			return fmt.Errorf("catalog = %+v, %v", page, err)
		}
		if searchRes, err := s.SearchMessages(SearchRequest{Query: "deployment", Sort: "relevance", Limit: 10}, nil, ReviewApproved); err != nil || len(searchRes.Hits) != 1 || searchRes.Hits[0].Body != literalBody {
			return fmt.Errorf("search = %+v, %v", searchRes, err)
		}
		checked, err := s.CheckMessages([]actor.Thread{thread}, 110)
		if err != nil || len(checked[0].Messages) != 1 || checked[0].DeliveredThroughSeq != firstSeq || checked[0].Messages[0].Body != literalBody {
			return fmt.Errorf("check = %+v, %v", checked, err)
		}
		mat, err := s.MaterializeOutbound(thread, firstSeq, Draft{
			Target: "dm:cs-pref-1", Thread: thread, Body: "ack", CreatedAtMs: 120, ReplyTo: &firstMsgID,
		}, 120)
		if err != nil || mat.Outbound == nil {
			return fmt.Errorf("materialize = %+v, %v", mat, err)
		}
		savedOut, err := s.SaveMessage(*mat.Outbound)
		if err != nil || savedOut.Seq <= firstSeq {
			return fmt.Errorf("save outbound = %+v, %v", savedOut, err)
		}
		return nil
	})
}

func TestThreadScopedSeqAndCrossThreadOrdering(t *testing.T) {
	f := newFixture(t)
	// Thread A accumulates 3 messages (seq 1..3) at older timestamps.
	a1 := f.record(inbound{kind: KindGroup, chat: "900", id: "1", body: "alpha group chatter", sender: "shared", mentions: true, at: 100}, ReviewApproved)
	a2 := f.record(inbound{kind: KindGroup, chat: "900", id: "2", body: "alpha follow up", sender: "shared", mentions: true, at: 101}, ReviewApproved)
	a3 := f.record(inbound{kind: KindGroup, chat: "900", id: "3", body: "alpha third note", sender: "shared", mentions: true, at: 102}, ReviewApproved)
	if a1.Message.Seq != 1 || a2.Message.Seq != 2 || a3.Message.Seq != 3 {
		t.Fatalf("thread A seqs = %d,%d,%d, want 1,2,3", a1.Message.Seq, a2.Message.Seq, a3.Message.Seq)
	}

	// Thread B starts independently at seq 1 on a different channel with a newer timestamp and same sender.
	var b1 RecordResult
	f.tx(func(s *Store) error {
		ch := "lark"
		pt := "chat-901"
		var err error
		b1, err = s.RecordInbound(Message{
			Direction: Inbound, MessageID: "provider-901-1", ThreadID: "thread-901", ChannelSessionID: "session-901",
			Target: "dm:session-901", Body: "beta deploy target",
			Sender:      &Sender{ID: ptr("id-shared-lark"), Name: ptr("shared"), DisplayName: ptr("Shared Newer")},
			MessageType: "text", TargetKind: KindDM, Channel: &ch, ProviderThreadID: &pt,
			ProviderMessageID: ptr("1"), ProviderTimeMs: ptr(int64(500)), ReceivedAtMs: ptr(int64(500)),
			NotifiesRuntime: true, Metadata: map[string]any{"sender_kind": SenderHuman},
		}, 500, ReviewApproved)
		return err
	})
	if b1.Message.Seq != 1 {
		t.Fatalf("thread B first seq = %d, want 1", b1.Message.Seq)
	}

	f.tx(func(s *Store) error {
		// Outbound reply on thread B gets seq 2, colliding with thread A's seq 2 across threads.
		draft := Draft{Target: "dm:session-901", Thread: actor.Thread(b1.Thread.ID), Body: "copy beta", CreatedAtMs: 510}
		out, err := s.MaterializeOutbound(actor.Thread(b1.Thread.ID), b1.Message.Seq, draft, 511)
		if err != nil || out.Outbound == nil {
			return fmt.Errorf("materialize B = %+v %v", out, err)
		}
		savedOut, err := s.SaveMessage(*out.Outbound)
		if err != nil || savedOut.Seq != 2 {
			return fmt.Errorf("thread B outbound seq = %d err = %v, want 2", savedOut.Seq, err)
		}

		// Full-text search matching thread B's seq=1 row must not leak thread A's seq=1 row.
		res, err := s.SearchMessages(SearchRequest{Query: "beta deploy", Sort: "time", Limit: 10}, nil, ReviewApproved)
		if err != nil {
			return err
		}
		if len(res.Hits) != 1 || res.Hits[0].MessageID != b1.Message.MessageID {
			return fmt.Errorf("search hits = %+v, want only %s", res.Hits, b1.Message.MessageID)
		}

		// Agent-wide unread listing must rank thread B's newer seq=1 ahead of thread A's older seq=3.
		unread, err := s.ListUnreadMessages(1)
		if err != nil {
			return err
		}
		if len(unread) != 1 || unread[0].MessageID != b1.Message.MessageID {
			return fmt.Errorf("latest unread = %+v, want %s", unread, b1.Message.MessageID)
		}

		// Known-sender lookup must prefer the most recently received message across threads
		// (thread B on lark, seq=1, at=500), not thread A (telegram, seq=3, at=102).
		known, ok, err := s.FindKnownSender("shared")
		if err != nil || !ok || known.Channel != "lark" || known.Sender.ID == nil || *known.Sender.ID != "id-shared-lark" {
			return fmt.Errorf("known sender = %+v %v %v, want lark/id-shared-lark", known, ok, err)
		}

		// Checking thread A advances only thread A's cursor; thread B stays unread.
		checkedA, err := s.CheckMessages([]actor.Thread{actor.Thread(a1.Thread.ID)}, 600)
		if err != nil || len(checkedA[0].Messages) != 3 || checkedA[0].DeliveredThroughSeq != 3 {
			return fmt.Errorf("check A = %+v %v", checkedA, err)
		}
		unreadAfter, err := s.ListUnreadMessages(10)
		if err != nil || len(unreadAfter) != 1 || unreadAfter[0].MessageID != b1.Message.MessageID {
			return fmt.Errorf("unread after check A = %+v %v", unreadAfter, err)
		}
		return nil
	})
}
