package messages

import (
	"context"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/actor"
	"github.com/yuchanns/bazaar-compute-node/internal/db"
	"github.com/yuchanns/bazaar-compute-node/internal/dbtest"
)

func makeTestUUIDv7(tsMs uint64, randA uint16, tail uint64) uuid.UUID {
	var u uuid.UUID
	var tsBuf [8]byte
	binary.BigEndian.PutUint64(tsBuf[:], tsMs)
	copy(u[0:6], tsBuf[2:8])
	u[6] = 0x70 | byte((randA>>8)&0x0f)
	u[7] = byte(randA)
	binary.BigEndian.PutUint64(u[8:16], tail)
	u[8] = (u[8] & 0x3f) | 0x80
	return u
}

func assertValidUUIDv7(t *testing.T, seq string) {
	t.Helper()
	u, err := uuid.Parse(seq)
	if err != nil {
		t.Fatalf("seq %q is not a valid UUID: %v", seq, err)
	}
	if !isUUIDv7(u) {
		t.Fatalf("seq %q is not RFC 9562 UUIDv7 (ver=%d var=%d)", seq, u[6]>>4, u[8]>>6)
	}
}

func TestNextThreadSeqMonotonicBurstOverflowAndRollback(t *testing.T) {
	const baseMs = uint64(1_765_000_000_000)

	// 1. First message in an empty thread uses the generated UUIDv7 directly.
	first, err := nextThreadSeq("", func() uuid.UUID {
		return makeTestUUIDv7(baseMs, 0x0001, 0x1111)
	})
	if err != nil {
		t.Fatal(err)
	}
	assertValidUUIDv7(t, first)

	// 2. Same-millisecond burst with lower rand_a still advances strictly past prev.
	prev := first
	for i := range 64 {
		next, err := nextThreadSeq(prev, func() uuid.UUID {
			return makeTestUUIDv7(baseMs, 0x0000, uint64(0x2000+i))
		})
		if err != nil {
			t.Fatalf("burst %d: %v", i, err)
		}
		assertValidUUIDv7(t, next)
		if next <= prev {
			t.Fatalf("burst %d did not advance: %q <= %q", i, next, prev)
		}
		prev = next
	}

	// 3. Overflowing 12-bit rand_a (0x0fff -> 0x0000) increments unix_ts_ms by +1.
	atMaxRandA := makeTestUUIDv7(baseMs, 0x0fff, 0x9999).String()
	overflowed, err := nextThreadSeq(atMaxRandA, func() uuid.UUID {
		return makeTestUUIDv7(baseMs, 0x0001, 0xabcd)
	})
	if err != nil {
		t.Fatal(err)
	}
	assertValidUUIDv7(t, overflowed)
	if overflowed <= atMaxRandA {
		t.Fatalf("overflow did not advance: %q <= %q", overflowed, atMaxRandA)
	}
	wantPrefix := makeTestUUIDv7(baseMs+1, 0x0000, 0).String()[:18]
	if !strings.HasPrefix(overflowed, wantPrefix) {
		t.Fatalf("overflowed seq = %q, want timestamp+rand_a prefix %q", overflowed, wantPrefix)
	}

	// 4. Clock rollback (e.g. 1 hour earlier) still advances strictly past prev while
	// preserving fresh rand_b bits from the generator.
	rolledBack, err := nextThreadSeq(overflowed, func() uuid.UUID {
		return makeTestUUIDv7(baseMs-3_600_000, 0x0005, 0xfeedfacecafebeef)
	})
	if err != nil {
		t.Fatal(err)
	}
	assertValidUUIDv7(t, rolledBack)
	if rolledBack <= overflowed {
		t.Fatalf("rollback did not advance: %q <= %q", rolledBack, overflowed)
	}
	if !strings.HasSuffix(rolledBack, "feedfacecafebeef"[4:]) {
		t.Fatalf("rollback did not keep fresh rand_b tail: %q", rolledBack)
	}
}

func TestStoreInterleavedSeqRestartRollbackAndCollisionAvoidance(t *testing.T) {
	f := newFixture(t)
	const baseMs = uint64(1_765_100_000_000)

	// Record an initial inbound message on thread-1 with a fixed generator.
	var seqs []string
	var threadID, sessionID, anchorID string
	var ch, pt = "telegram", "chat-mono"
	fixedGen := func() uuid.UUID { return makeTestUUIDv7(baseMs, 0x0100, 0x1111) }

	f.tx(func(s *Store) error {
		s.newSeq = fixedGen
		m := Message{
			Direction: Inbound, MessageID: "m-in-1", ThreadID: "thread-mono", ChannelSessionID: "cs-mono",
			Target: "dm:cs-mono", Body: "hello", Sender: &Sender{Name: ptr("alice")}, MessageType: "text",
			TargetKind: KindDM, Channel: &ch, ProviderThreadID: &pt, ProviderMessageID: ptr("pm-1"),
			ReceivedAtMs: ptr(int64(100)), NotifiesRuntime: true, Metadata: map[string]any{"sender_kind": SenderHuman},
		}
		res, err := s.RecordInbound(m, 100, ReviewApproved)
		if err != nil {
			return err
		}
		threadID, sessionID, anchorID = res.Thread.ID, res.Session.ID, res.Message.MessageID
		seqs = append(seqs, res.Message.Seq)
		return nil
	})

	// Consume up to the first message.
	f.tx(func(s *Store) error {
		checked, err := s.CheckMessages([]actor.Thread{actor.Thread(threadID)}, 110)
		if err != nil {
			return err
		}
		if len(checked[0].Messages) != 1 || checked[0].DeliveredThroughSeq != seqs[0] {
			return fmt.Errorf("check1 = %+v", checked[0])
		}
		return nil
	})

	// Simulate restart / ownership handoff + clock rollback (new Store, clock 10 minutes earlier):
	// interleave system reminder -> outbound -> inbound burst on the same thread.
	rollbackGen := func() uuid.UUID { return makeTestUUIDv7(baseMs-600_000, 0x0001, 0x2222) }

	f.tx(func(s *Store) error {
		s.newSeq = rollbackGen
		sysMsg := Message{
			Direction: Inbound, MessageID: "m-sys-1", ThreadID: threadID, ChannelSessionID: sessionID,
			Target: "dm:" + sessionID, Body: "Reminder fired", Sender: &Sender{Name: ptr("system")},
			MessageType: "text", TargetKind: KindDM, Channel: &ch, ProviderThreadID: &pt,
			ReceivedAtMs: ptr(int64(120)), NotifiesRuntime: true,
			Metadata: map[string]any{"sender_kind": SenderSystem, "system_message_kind": "reminder"},
		}
		savedSys, err := s.SaveMessage(sysMsg)
		if err != nil {
			return err
		}
		seqs = append(seqs, savedSys.Seq)

		outDraft := Draft{Target: "dm:" + sessionID, Thread: actor.Thread(threadID), Body: "reply", CreatedAtMs: 130, ReplyTo: &anchorID}
		mat, err := s.MaterializeOutbound(actor.Thread(threadID), savedSys.Seq, outDraft, 130)
		if err != nil || mat.Outbound == nil {
			return fmt.Errorf("materialize outbound: %+v %v", mat, err)
		}
		savedOut, err := s.SaveMessage(*mat.Outbound)
		if err != nil {
			return err
		}
		seqs = append(seqs, savedOut.Seq)

		for i := range 10 {
			m := Message{
				Direction: Inbound, MessageID: fmt.Sprintf("m-burst-%d", i), ThreadID: threadID, ChannelSessionID: sessionID,
				Target: "dm:" + sessionID, Body: fmt.Sprintf("burst-%d", i), Sender: &Sender{Name: ptr("alice")},
				MessageType: "text", TargetKind: KindDM, Channel: &ch, ProviderThreadID: &pt,
				ProviderMessageID: ptr(fmt.Sprintf("pm-burst-%d", i)), ReceivedAtMs: ptr(int64(140 + i)),
				NotifiesRuntime: true, Metadata: map[string]any{"sender_kind": SenderHuman},
			}
			res, err := s.RecordInbound(m, int64(140+i), ReviewApproved)
			if err != nil {
				return err
			}
			seqs = append(seqs, res.Message.Seq)
		}
		return nil
	})

	// Every sequence must be a valid UUIDv7 strictly greater than the previous one.
	for i, s := range seqs {
		assertValidUUIDv7(t, s)
		if i > 0 && s <= seqs[i-1] {
			t.Fatalf("seq[%d]=%q did not advance past seq[%d]=%q", i, s, i-1, seqs[i-1])
		}
	}

	// None of the new notifying messages may land at or before the consumed cursor (seqs[0]):
	// unread count must equal 1 system message + 10 burst inbound messages = 11.
	f.tx(func(s *Store) error {
		summary, err := s.ReadUnreadSummary(ptr(actor.Thread(threadID)), 20)
		if err != nil {
			return err
		}
		if summary.Total != 11 {
			return fmt.Errorf("unread total = %d, want 11", summary.Total)
		}
		return nil
	})

	// Collision avoidance: another thread whose generator initially emits an already-taken
	// sequence (seqs[0]) must retry and allocate a distinct valid UUIDv7.
	f.tx(func(s *Store) error {
		colliding := uuid.MustParse(seqs[0])
		calls := 0
		s.newSeq = func() uuid.UUID {
			calls++
			return colliding
		}
		otherPt := "chat-other"
		m := Message{
			Direction: Inbound, MessageID: "m-other-1", ThreadID: "thread-other", ChannelSessionID: "cs-other",
			Target: "dm:cs-other", Body: "other thread", Sender: &Sender{Name: ptr("bob")}, MessageType: "text",
			TargetKind: KindDM, Channel: &ch, ProviderThreadID: &otherPt, ProviderMessageID: ptr("pm-other-1"),
			ReceivedAtMs: ptr(int64(200)), NotifiesRuntime: true, Metadata: map[string]any{"sender_kind": SenderHuman},
		}
		res, err := s.RecordInbound(m, 200, ReviewApproved)
		if err != nil {
			return err
		}
		assertValidUUIDv7(t, res.Message.Seq)
		if res.Message.Seq == seqs[0] {
			return fmt.Errorf("collision was not avoided: got duplicate seq %q", res.Message.Seq)
		}
		if calls < 2 {
			return fmt.Errorf("expected retry on collision, calls=%d", calls)
		}
		return nil
	})
}

func TestStorePrefixedTables(t *testing.T) {
	const prefix = "app_"
	tables, err := db.NewTables(prefix)
	if err != nil {
		t.Fatal(err)
	}
	conn, dialect := dbtest.OpenWithPrefix(t, dbtest.Schemas{
		SQLite:   v03SQLite,
		Postgres: v03Postgres,
		MySQL:    v03MySQL,
	}, prefix)

	runTx := func(fn func(*Store) error) {
		t.Helper()
		tx, err := conn.Begin()
		if err != nil {
			t.Fatal(err)
		}
		if err := fn(NewStoreWithTables(context.Background(), tx, dialect, tables, "agent-prefixed", "Ada")); err != nil {
			tx.Rollback()
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}

	// Verify unprefixed tables do not exist in this database.
	if _, err := conn.Exec(`SELECT 1 FROM messages LIMIT 1`); err == nil {
		t.Fatal("expected unprefixed messages table to be absent")
	}

	var thread actor.Thread
	var firstMsgID, firstSeq string
	ch, pt := "telegram", "chat-prefixed"
	// Body deliberately includes literal Core table names to prove prefixing only
	// touches SQL identifiers, never message bodies, parameters, or column names.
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
		thread = actor.Thread(res.Thread.ID)
		firstMsgID = res.Message.MessageID
		firstSeq = res.Message.Seq
		assertValidUUIDv7(t, firstSeq)

		if err := s.UpdateInboundAttachments(firstMsgID, []Attachment{{
			AttachmentID: &attID, Name: "doc.txt", Kind: "file", State: "ready", RelativePath: ptr("attachments/doc.txt"),
		}}); err != nil {
			return err
		}
		paths, err := s.ListReadyAttachmentPaths()
		if err != nil || len(paths) != 1 || paths[0] != "attachments/doc.txt" {
			return fmt.Errorf("ready paths = %v, %v", paths, err)
		}
		if err := s.SetSetting("review.reply", "please wait", 101); err != nil {
			return err
		}
		val, err := s.GetSetting("review.reply")
		if err != nil || val == nil || *val != "please wait" {
			return fmt.Errorf("setting = %v, %v", val, err)
		}
		if err := s.RecordRuntimeAttempt("turn-pref-1", "sess-1", firstMsgID, 102); err != nil {
			return err
		}
		if ok, err := s.HasRuntimeAttempt("turn-pref-1"); err != nil || !ok {
			return fmt.Errorf("runtime attempt = %v, %v", ok, err)
		}
		owners, err := ListUnreadOwners(s, nil)
		if err != nil || len(owners) != 1 || owners[0].Trigger.MessageID != firstMsgID {
			return fmt.Errorf("unread owners = %+v, %v", owners, err)
		}
		page, err := s.ReadInboxCatalog(nil, 0, ReviewApproved, nil, false)
		if err != nil || page.Total != 1 || page.Targets[0].PendingCount != 1 {
			return fmt.Errorf("catalog = %+v, %v", page, err)
		}
		searchRes, err := s.SearchMessages(SearchRequest{Query: "deployment", Sort: "relevance", Limit: 10}, nil, ReviewApproved)
		if err != nil || len(searchRes.Hits) != 1 || searchRes.Hits[0].Body != literalBody {
			return fmt.Errorf("search = %+v, %v", searchRes, err)
		}
		checked, err := s.CheckMessages([]actor.Thread{thread}, 110)
		if err != nil || len(checked[0].Messages) != 1 || checked[0].DeliveredThroughSeq != firstSeq {
			return fmt.Errorf("check = %+v, %v", checked, err)
		}
		if checked[0].Messages[0].Body != literalBody {
			return fmt.Errorf("body corrupted: %q", checked[0].Messages[0].Body)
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
