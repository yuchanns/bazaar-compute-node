package conversation

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/actor"
	"github.com/yuchanns/bazaar-compute-node/internal/db"
	"github.com/yuchanns/bazaar-compute-node/internal/dbtest"
	"github.com/yuchanns/bazaar-compute-node/internal/messages"
	"github.com/yuchanns/bazaar-compute-node/internal/reminders"
)

type fixture struct {
	t       *testing.T
	db      *sql.DB
	dialect dbtest.Dialect
	tables  db.Tables
}

func readSchema(t *testing.T, name string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "messages", "testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func newFixture(t *testing.T, prefix string) *fixture {
	t.Helper()
	tables, err := db.NewTables(prefix)
	if err != nil {
		t.Fatal(err)
	}
	d, dialect := dbtest.Open(t, dbtest.Schemas{
		SQLite:   readSchema(t, "v03_schema.sql"),
		Postgres: readSchema(t, "v03_schema_postgres.sql"),
		MySQL:    readSchema(t, "v03_schema_mysql.sql"),
		Prefix:   prefix,
	})
	return &fixture{t: t, db: d, dialect: dialect, tables: tables}
}

func (f *fixture) write(agentID string, fn func(*messages.Store, *reminders.Store) error) {
	f.t.Helper()
	tx, err := f.db.Begin()
	if err != nil {
		f.t.Fatal(err)
	}
	ctx := context.Background()
	ag := actor.Agent(agentID)
	if err := fn(messages.NewStore(ctx, tx, f.dialect, f.tables, ag, "Kana"), reminders.NewStore(ctx, tx, f.dialect, f.tables, ag)); err != nil {
		_ = tx.Rollback()
		f.t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) read(agentID string, fn func(*Store) error) {
	f.t.Helper()
	tx, err := f.db.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		f.t.Fatal(err)
	}
	defer tx.Rollback()
	if err := fn(NewStore(context.Background(), tx, f.dialect, f.tables, agentID)); err != nil {
		f.t.Fatal(err)
	}
}

func ptr[T any](v T) *T { return &v }

func TestConversationsPageDetailHistoryTimelineSearchAttachmentsAndReminders(t *testing.T) {
	for _, prefix := range []string{"", "app_"} {
		t.Run("prefix="+prefix, func(t *testing.T) {
			testConversationsFull(t, prefix)
		})
	}
}

func testConversationsFull(t *testing.T, prefix string) {
	f := newFixture(t, prefix)
	agentID := "agent-kana"
	dmThread := "thread-dm-hanchin"
	dmSession := "sess-dm-hanchin"
	grpThread := "thread-grp-design"
	grpSession := "sess-grp-design"
	pendingThread := "thread-dm-lilei"
	pendingSession := "sess-dm-lilei"
	deniedThread := "thread-grp-guest"
	deniedSession := "sess-grp-guest"

	var dmMsg1, dmMsg3, dmAttMsg, grpMsg1, attID string
	var rem1ID, rem2ID string

	f.write(agentID, func(ms *messages.Store, rs *reminders.Store) error {
		ch := "telegram"
		bot := "bot-1"
		recordIn := func(threadID, sessID, provThread, kind string, targetPres *messages.TargetPresentation,
			sender messages.Sender, body, provMsgID string, atMs int64, review string, atts []messages.Attachment) (string, error) {
			msgID := uuid.NewV7().String()
			res, err := ms.RecordInbound(messages.Message{
				Direction:          messages.Inbound,
				MessageID:          msgID,
				ThreadID:           threadID,
				ChannelSessionID:   sessID,
				Target:             kind + ":" + sessID,
				Body:               body,
				Sender:             &sender,
				MessageType:        "text",
				TargetKind:         kind,
				TargetPresentation: targetPres,
				Channel:            &ch,
				ChannelIdentity:    &bot,
				ProviderThreadID:   &provThread,
				ProviderMessageID:  &provMsgID,
				ProviderTimeMs:     &atMs,
				ReceivedAtMs:       &atMs,
				NotifiesRuntime:    true,
				Attachments:        atts,
				Metadata:           map[string]any{"sender_kind": "human"},
			}, atMs, review)
			if err != nil {
				return "", err
			}
			return res.Message.MessageID, nil
		}

		hanchin := messages.Sender{ID: ptr("u-hanchin"), Name: ptr("hanchin"), DisplayName: ptr("Hanchin")}
		aerith := messages.Sender{ID: ptr("u-aerith"), Name: ptr("aerith"), DisplayName: ptr("Aerith")}
		tifa := messages.Sender{ID: ptr("u-tifa"), Name: ptr("tifa"), DisplayName: ptr("Tifa")}
		lilei := messages.Sender{ID: ptr("u-lilei"), Name: ptr("lilei"), DisplayName: ptr("李雷")}
		guest := messages.Sender{ID: ptr("u-guest"), Name: ptr("guest")}

		var err error
		dmMsg1, err = recordIn(dmThread, dmSession, "prov-hanchin", "dm",
			&messages.TargetPresentation{Handle: ptr("hanchin")},
			hanchin, "周五下午三点开评审会，记得带上排期表。", "pm-1", 1000, "approved", nil)
		if err != nil {
			return err
		}
		if _, err := recordIn(dmThread, dmSession, "prov-hanchin", "dm",
			&messages.TargetPresentation{Handle: ptr("hanchin")},
			hanchin, "评审会就在周五下午，地点不变。", "pm-2", 2000, "approved", nil); err != nil {
			return err
		}
		dmMsg3, err = recordIn(dmThread, dmSession, "prov-hanchin", "dm",
			&messages.TargetPresentation{Handle: ptr("hanchin")},
			hanchin, "周五下午的会开完，再对一遍周五下午的发布清单。", "pm-3", 3000, "approved", nil)
		if err != nil {
			return err
		}

		grpMsg1, err = recordIn(grpThread, grpSession, "prov-design", "group",
			&messages.TargetPresentation{DisplayName: ptr("Design room")},
			aerith, "设计稿放在共享盘里了。", "pm-4", 4000, "approved", nil)
		if err != nil {
			return err
		}
		if _, err := recordIn(grpThread, grpSession, "prov-design", "group",
			&messages.TargetPresentation{DisplayName: ptr("Design room")},
			tifa, "周五下午之前我把反馈整理好。", "pm-5", 5000, "approved", nil); err != nil {
			return err
		}

		// Pending DM
		if _, err := recordIn(pendingThread, pendingSession, "prov-lilei", "dm",
			&messages.TargetPresentation{Handle: ptr("lilei")},
			lilei, "你好，我是李雷，排期表在共享盘里。", "pm-6", 6000, "pending", nil); err != nil {
			return err
		}
		// Denied group
		if _, err := recordIn(deniedThread, deniedSession, "prov-guest", "group",
			&messages.TargetPresentation{DisplayName: ptr("Guest room")},
			guest, "大家好，这个群想请你来答疑。", "pm-7", 7000, "denied", nil); err != nil {
			return err
		}

		// Outbound reply in Hanchin DM (sent + failed; failed must be excluded from history)
		outAttSize := int64(42)
		if _, err := ms.SaveMessage(messages.Message{
			Direction:         messages.Outbound,
			MessageID:         uuid.NewV7().String(),
			ThreadID:          dmThread,
			ChannelSessionID:  dmSession,
			Target:            "dm:" + dmSession,
			Body:              "收到，周五下午见。",
			MessageType:       "text",
			TargetKind:        "dm",
			Channel:           &ch,
			ChannelIdentity:   &bot,
			ProviderThreadID:  ptr("prov-hanchin"),
			ProviderMessageID: ptr("pm-out-1"),
			DeliveryState:     ptr("sent"),
			CreatedAtMs:       ptr(int64(8000)),
			AttemptedAtMs:     ptr(int64(8000)),
			CompletedAtMs:     ptr(int64(8001)),
			Attachments: []messages.Attachment{{
				Name: "summary.txt", Kind: "file", State: "ready",
				MediaType: ptr("text/plain"), SizeBytes: &outAttSize,
			}},
		}); err != nil {
			return err
		}
		if _, err := ms.SaveMessage(messages.Message{
			Direction:        messages.Outbound,
			MessageID:        uuid.NewV7().String(),
			ThreadID:         dmThread,
			ChannelSessionID: dmSession,
			Target:           "dm:" + dmSession,
			Body:             "这条失败的消息不该出现在历史里。",
			MessageType:      "text",
			TargetKind:       "dm",
			Channel:          &ch,
			ChannelIdentity:  &bot,
			ProviderThreadID: ptr("prov-hanchin"),
			DeliveryState:    ptr("failed"),
			CreatedAtMs:      ptr(int64(8500)),
			AttemptedAtMs:    ptr(int64(8500)),
			CompletedAtMs:    ptr(int64(8501)),
		}); err != nil {
			return err
		}

		// Inbound with ready attachment
		attID = uuid.NewV7().String()
		attSize := int64(1_300_000)
		dmAttMsg, err = recordIn(dmThread, dmSession, "prov-hanchin", "dm",
			&messages.TargetPresentation{Handle: ptr("hanchin")},
			hanchin, "检查结果截图在这里，麻烦看一下。", "pm-8", 9000, "approved", []messages.Attachment{{
				AttachmentID: &attID,
				Name:         "checks.png",
				Kind:         "image",
				State:        "ready",
				MediaType:    ptr("image/png"),
				RelativePath: ptr("attachments/" + attID + ".png"),
				SizeBytes:    &attSize,
			}})
		if err != nil {
			return err
		}

		// Reminders
		saved1, err := rs.SaveNewReminder(reminders.Reminder{
			OwnerThreadID: grpThread, AnchorMessageID: grpMsg1,
			Title: "每天看一眼设计稿", State: reminders.StateScheduled,
			NextFireAtMs: ptr(int64(20_000)), RepeatRule: ptr("daily@09:00"), Timezone: "Asia/Shanghai",
			Revision: 1, CreatedAtMs: 9100, UpdatedAtMs: 9100,
		})
		if err != nil {
			return err
		}
		rem1ID = saved1.ReminderID
		saved2, err := rs.SaveNewReminder(reminders.Reminder{
			OwnerThreadID: dmThread, AnchorMessageID: dmMsg1,
			Title: "跟进评审会的结论", State: reminders.StateScheduled,
			NextFireAtMs: ptr(int64(50_000)), Timezone: "UTC",
			Revision: 1, CreatedAtMs: 9200, UpdatedAtMs: 9200,
		})
		if err != nil {
			return err
		}
		rem2ID = saved2.ReminderID
		return nil
	})

	f.read(agentID, func(s *Store) error {
		// 1. Page (approved / pending / pagination)
		approved, err := s.Page("approved", 0, 50)
		if err != nil {
			return err
		}
		if approved.Total != 2 || approved.PendingReview != 1 || approved.HasMore || len(approved.Conversations) != 2 {
			t.Fatalf("unexpected approved page: %+v", approved)
		}
		if approved.Conversations[0].ThreadID != dmThread || approved.Conversations[1].ThreadID != grpThread {
			t.Fatalf("unexpected ordering: %+v", approved.Conversations)
		}
		dm := approved.Conversations[0]
		grp := approved.Conversations[1]
		if dm.Name == nil || *dm.Name != "Hanchin" || dm.Handle == nil || *dm.Handle != "hanchin" || dm.MemberCount != 2 {
			t.Fatalf("unexpected dm summary: %+v", dm)
		}
		if grp.Name == nil || *grp.Name != "Design room" || grp.MemberCount != 2 {
			t.Fatalf("unexpected grp summary: %+v", grp)
		}
		if dm.First == nil || dm.First.MessageID != dmMsg1 || dm.Latest == nil || dm.Latest.MessageID != dmAttMsg {
			t.Fatalf("unexpected first/latest: %+v %+v", dm.First, dm.Latest)
		}

		p1, err := s.Page("approved", 0, 1)
		if err != nil {
			return err
		}
		p2, err := s.Page("approved", 1, 1)
		if err != nil {
			return err
		}
		if !p1.HasMore || p2.HasMore || len(p1.Conversations) != 1 || len(p2.Conversations) != 1 {
			t.Fatalf("unexpected pagination: p1=%+v p2=%+v", p1, p2)
		}

		pending, err := s.Page("pending", 0, 50)
		if err != nil {
			return err
		}
		if pending.Total != 1 || len(pending.Conversations) != 1 || *pending.Conversations[0].Name != "李雷" {
			t.Fatalf("unexpected pending page: %+v", pending)
		}

		// 2. Detail
		detail, err := s.Detail(dmThread)
		if err != nil {
			return err
		}
		if detail.MessageCount != 5 || len(detail.Members) != 2 {
			t.Fatalf("unexpected detail: %+v", detail)
		}
		if detail.Members[0].IsSelf || !detail.Members[1].IsSelf {
			t.Fatalf("unexpected members ordering: %+v", detail.Members)
		}
		if _, err := s.Detail("nonexistent-thread"); err == nil {
			t.Fatal("expected error for unknown thread")
		}

		// 3. History (seq-ordered, failed outbound excluded)
		whole, err := s.History(dmThread, nil, 50)
		if err != nil {
			return err
		}
		if len(whole.Messages) != 5 || whole.HasBefore || whole.HasAfter || whole.Messages[0].Seq != 1 {
			t.Fatalf("unexpected whole history: %+v", whole)
		}
		grpHist, err := s.History(grpThread, nil, 10)
		if err != nil {
			return err
		}
		if len(grpHist.Messages) != 2 || grpHist.Messages[0].MessageID != grpMsg1 || grpHist.Messages[0].Seq != 1 || grpHist.Messages[1].Seq != 2 {
			t.Fatalf("unexpected group per-thread seqs: %+v", grpHist)
		}
		// Full-text search for a term unique to seq=1 rows in grpThread/pendingThread must not leak dmMsg1 (also seq=1).
		sharedHits, err := s.Search(SearchParams{Query: "共享盘", Sort: "time", Offset: 0, Limit: 10})
		if err != nil {
			return err
		}
		if sharedHits.Total != 2 || len(sharedHits.Messages) != 2 {
			t.Fatalf("unexpected 共享盘 search hits: %+v", sharedHits)
		}
		for _, h := range sharedHits.Messages {
			if h.MessageID == dmMsg1 {
				t.Fatalf("cross-thread seq=1 leaked dmMsg1 into search hits: %+v", sharedHits.Messages)
			}
		}
		// Outbound message carries its attachment without attachment_id
		if len(whole.Messages[3].Attachments) != 1 || whole.Messages[3].Attachments[0].AttachmentID != nil || whole.Messages[3].Attachments[0].Name != "summary.txt" {
			t.Fatalf("unexpected outbound attachment: %+v", whole.Messages[3].Attachments)
		}
		// Inbound message carries inbound_attachments row with attachment_id
		if len(whole.Messages[4].Attachments) != 1 || whole.Messages[4].Attachments[0].AttachmentID == nil || *whole.Messages[4].Attachments[0].AttachmentID != attID {
			t.Fatalf("unexpected inbound attachment: %+v", whole.Messages[4].Attachments)
		}
		earliest, err := s.History(dmThread, nil, 2)
		if err != nil {
			return err
		}
		if len(earliest.Messages) != 2 || earliest.HasBefore || !earliest.HasAfter || earliest.Messages[0].MessageID != dmMsg1 {
			t.Fatalf("unexpected earliest history: %+v", earliest)
		}
		aroundLast, err := s.History(dmThread, &dmAttMsg, 2)
		if err != nil {
			return err
		}
		if len(aroundLast.Messages) != 2 || !aroundLast.HasBefore || aroundLast.HasAfter || aroundLast.Messages[1].MessageID != dmAttMsg {
			t.Fatalf("unexpected around history: %+v", aroundLast)
		}

		// 4. Timeline (chronological, latest by default, before/after cursor)
		latest, err := s.Timeline(dmThread, nil, "around", 2, nil)
		if err != nil {
			return err
		}
		if len(latest.Messages) != 2 || !latest.HasBefore || latest.HasAfter || latest.Messages[1].MessageID != dmAttMsg {
			t.Fatalf("unexpected latest timeline: %+v", latest)
		}
		anchor := latest.Messages[0]
		pos := &Position{AtMs: anchor.AtMs, MessageKey: *anchor.ProviderMessageID, EditVersion: ""}
		before, err := s.Timeline(dmThread, pos, "before", 2, nil)
		if err != nil {
			return err
		}
		if len(before.Messages) != 2 || !before.HasBefore || !before.HasAfter || before.Messages[1].MessageID != dmMsg3 {
			t.Fatalf("unexpected before timeline: %+v", before)
		}
		after, err := s.Timeline(dmThread, pos, "after", 2, nil)
		if err != nil {
			return err
		}
		if len(after.Messages) != 1 || !after.HasBefore || after.HasAfter || after.Messages[0].MessageID != dmAttMsg {
			t.Fatalf("unexpected after timeline: %+v", after)
		}

		// 5. Search (relevance, time, sender, thread, short CJK fragments, parts JSON tuple)
		rel, err := s.Search(SearchParams{Query: "周五下午", Sort: "relevance", Offset: 0, Limit: 2})
		if err != nil {
			return err
		}
		if !rel.HasMore || rel.Total != 5 || len(rel.Messages) != 2 || rel.NextOffset == nil || *rel.NextOffset != 2 {
			t.Fatalf("unexpected relevance page 1: %+v", rel)
		}
		relAll, err := s.Search(SearchParams{Query: "周五下午", Sort: "relevance", Offset: 0, Limit: rel.Total})
		if err != nil {
			return err
		}
		if relAll.HasMore || len(relAll.Messages) != 5 {
			t.Fatalf("unexpected relevance all: %+v", relAll)
		}
		for i := 1; i < len(relAll.Messages); i++ {
			if relAll.Messages[i].Score > relAll.Messages[i-1].Score {
				t.Fatalf("scores not descending: %+v", relAll.Messages)
			}
		}
		if relAll.Messages[len(relAll.Messages)-1].Score <= 0 {
			t.Fatalf("expected positive relevance scores: %+v", relAll.Messages)
		}
		// Verify Part encodes as 2-element JSON array [text, bool]
		rawFound, err := json.Marshal(relAll)
		if err != nil {
			return err
		}
		var roundTripped Found
		if err := json.Unmarshal(rawFound, &roundTripped); err != nil {
			return err
		}
		if len(roundTripped.Messages) != 5 || len(roundTripped.Messages[0].Parts) == 0 {
			t.Fatalf("unexpected round-tripped Found: %+v", roundTripped)
		}

		// Short CJK fragments (< 3 runes) use Contains path
		shortFound, err := s.Search(SearchParams{Query: "设计 盘", Sort: "relevance", Offset: 0, Limit: 20})
		if err != nil {
			return err
		}
		if shortFound.Total != 1 || shortFound.Messages[0].ThreadID != grpThread {
			t.Fatalf("unexpected short search: %+v", shortFound)
		}

		// Sender filters: "self" and "@Hanchin"
		mine, err := s.Search(SearchParams{Query: "周五下午", Sort: "time", Sender: ptr("self"), Offset: 0, Limit: 20})
		if err != nil {
			return err
		}
		if mine.Total != 1 || mine.Messages[0].Direction != "outbound" {
			t.Fatalf("unexpected self search: %+v", mine)
		}
		theirs, err := s.Search(SearchParams{Query: "周五下午", Sort: "time", Sender: ptr("@Hanchin"), Offset: 0, Limit: 20})
		if err != nil {
			return err
		}
		if theirs.Total != 3 {
			t.Fatalf("unexpected sender search: %+v", theirs)
		}

		// 6. Reminders
		rems, err := s.Reminders(nil)
		if err != nil {
			return err
		}
		if len(rems) != 2 || rems[0].ReminderID != rem1ID || rems[1].ReminderID != rem2ID {
			t.Fatalf("unexpected reminders: %+v", rems)
		}
		if *rems[0].Conversation != "Design room" || rems[0].Kind != "group" || *rems[1].Conversation != "Hanchin" || rems[1].Kind != "dm" {
			t.Fatalf("unexpected reminder conversation metadata: %+v", rems)
		}
		grpRems, err := s.Reminders(&grpThread)
		if err != nil {
			return err
		}
		if len(grpRems) != 1 || grpRems[0].ReminderID != rem1ID {
			t.Fatalf("unexpected filtered reminders: %+v", grpRems)
		}

		// 7. Attachment DB lookup
		relPath, mediaType, found, err := s.Attachment(attID)
		if err != nil || !found || relPath != "attachments/"+attID+".png" || mediaType == nil || *mediaType != "image/png" {
			t.Fatalf("unexpected attachment lookup: path=%q media=%v found=%v err=%v", relPath, mediaType, found, err)
		}
		return nil
	})

	// 8. Attachment segment reading & path traversal protection
	workspaces := t.TempDir()
	agentWS := filepath.Join(workspaces, agentID, "attachments")
	if err := os.MkdirAll(agentWS, 0o755); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("BCN-IMAGE-DATA-"), 90_000) // ~1.35 MB (> 2 segments)
	attFile := filepath.Join(agentWS, attID+".png")
	if err := os.WriteFile(attFile, payload, 0o644); err != nil {
		t.Fatal(err)
	}
	var assembled []byte
	for {
		chunk, size, err := readSegment(workspaces, agentID, "attachments/"+attID+".png", int64(len(assembled)))
		if err != nil {
			t.Fatal(err)
		}
		if size != int64(len(payload)) {
			t.Fatalf("size mismatch: got %d want %d", size, len(payload))
		}
		encoded := base64.StdEncoding.EncodeToString(chunk)
		decoded, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			t.Fatal(err)
		}
		assembled = append(assembled, decoded...)
		if int64(len(assembled)) >= size {
			break
		}
	}
	if !bytes.Equal(assembled, payload) {
		t.Fatal("reassembled attachment payload does not match original")
	}
	// Traversal & symlink escape refused
	outside := filepath.Join(t.TempDir(), "secret.txt")
	if err := os.WriteFile(outside, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := readSegment(workspaces, agentID, "../secret.txt", 0); err == nil {
		t.Fatal("expected traversal path to be rejected")
	}
	sym := filepath.Join(agentWS, "escape.txt")
	if err := os.Symlink(outside, sym); err == nil {
		if _, _, err := readSegment(workspaces, agentID, "attachments/escape.txt", 0); err == nil {
			t.Fatal("expected symlink escape to be rejected")
		}
	}
}

func TestConversationSyncIncrementalAndScopedDetail(t *testing.T) {
	f := newFixture(t, "")
	agentID := "agent-sync"
	t1, t2, t3 := "thread-sync-1", "thread-sync-2", "thread-sync-3"
	s1, s2, s3 := "sess-sync-1", "sess-sync-2", "sess-sync-3"

	rec := func(ms *messages.Store, threadID, sessID, ch, kind, provThread, provMsg, body string, atMs int64, review string, sender messages.Sender) error {
		_, err := ms.RecordInbound(messages.Message{
			Direction:         messages.Inbound,
			MessageID:         uuid.NewV7().String(),
			ThreadID:          threadID,
			ChannelSessionID:  sessID,
			Target:            kind + ":" + sessID,
			Body:              body,
			Sender:            &sender,
			MessageType:       "text",
			TargetKind:        kind,
			Channel:           &ch,
			ProviderThreadID:  &provThread,
			ProviderMessageID: &provMsg,
			ProviderTimeMs:    &atMs,
			ReceivedAtMs:      &atMs,
			NotifiesRuntime:   true,
			Metadata:          map[string]any{"sender_kind": "human"},
		}, atMs, review)
		return err
	}

	alice := messages.Sender{ID: ptr("u1"), Name: ptr("alice"), DisplayName: ptr("Alice")}
	bob := messages.Sender{ID: ptr("u2"), Name: ptr("bob"), DisplayName: ptr("Bob")}
	carol := messages.Sender{ID: ptr("u3"), Name: ptr("carol"), DisplayName: ptr("Carol")}

	f.write(agentID, func(ms *messages.Store, _ *reminders.Store) error {
		if err := rec(ms, t1, s1, "telegram", "dm", "u1", "pm1", "hello 1", 1000, "approved", alice); err != nil {
			return err
		}
		if err := rec(ms, t2, s2, "telegram", "group", "g1", "pm2", "hello 2", 2000, "pending", bob); err != nil {
			return err
		}
		return rec(ms, t3, s3, "lark", "dm", "u3", "pm3", "hello 3", 3000, "denied", carol)
	})

	// 1. Paginated initial sync (limit=2 -> 2 rows + has_more=true, then 1 row + has_more=false)
	var cursor *SyncCursor
	f.read(agentID, func(s *Store) error {
		if _, err := s.Sync(SyncCursor{}, 0); err == nil {
			t.Fatal("expected Sync with limit=0 to fail")
		}
		p1, err := s.Sync(SyncCursor{}, 2)
		if err != nil {
			return err
		}
		if len(p1.Conversations) != 2 || !p1.HasMore || p1.NextCursor == nil {
			t.Fatalf("unexpected sync page 1: %+v", p1)
		}
		if p1.Conversations[0].ThreadID != t1 || p1.Conversations[1].ThreadID != t2 {
			t.Fatalf("sync page 1 order mismatch: got %s, %s; want %s, %s", p1.Conversations[0].ThreadID, p1.Conversations[1].ThreadID, t1, t2)
		}
		if p1.Totals["approved"] != 1 || p1.Totals["pending"] != 1 || p1.Totals["denied"] != 1 {
			t.Fatalf("unexpected totals: %+v", p1.Totals)
		}

		p2, err := s.Sync(*p1.NextCursor, 2)
		if err != nil {
			return err
		}
		if len(p2.Conversations) != 1 || p2.HasMore || p2.Conversations[0].ThreadID != t3 || p2.NextCursor == nil {
			t.Fatalf("unexpected sync page 2: %+v", p2)
		}
		if p2.NextCursor.AfterMs != 3000 || p2.NextCursor.AfterThreadID != "" || p2.NextCursor.UntilMs != 0 {
			t.Fatalf("expected boundary replay cursor {3000, \"\", 0} when HasMore=false, got: %+v", p2.NextCursor)
		}
		cursor = p2.NextCursor

		// Boundary replay with no changes re-emits only the boundary millisecond thread (t3), not earlier threads (t1, t2)
		p3, err := s.Sync(*cursor, 10)
		if err != nil {
			return err
		}
		if len(p3.Conversations) != 1 || p3.Conversations[0].ThreadID != t3 || p3.HasMore || p3.NextCursor == nil || p3.NextCursor.AfterMs != 3000 || p3.NextCursor.AfterThreadID != "" {
			t.Fatalf("expected boundary replay of t3 only, got: %+v", p3)
		}

		// Scoped Detail still returns exact thread stats without scanning other threads
		d1, err := s.Detail(t1)
		if err != nil {
			return err
		}
		if d1.Conversation.ThreadID != t1 || d1.MessageCount != 1 || d1.Conversation.PendingCount != 1 || d1.Conversation.Review != "approved" {
			t.Fatalf("unexpected detail for t1: %+v", d1)
		}
		d2, err := s.Detail(t2)
		if err != nil {
			return err
		}
		if d2.Conversation.ThreadID != t2 || d2.MessageCount != 1 || d2.Conversation.PendingCount != 0 || d2.Conversation.Review != "pending" {
			t.Fatalf("unexpected detail for t2: %+v", d2)
		}
		// Empty thread_id must return not found instead of falling back to an unscoped row
		if _, err := s.Detail(""); err == nil {
			t.Fatal("expected Detail(\"\") to return not found error")
		}
		return nil
	})

	// 2. New message on t1 advances its last_activity_at_ms -> incremental sync returns t3@3000 boundary + t1@4000!
	f.write(agentID, func(ms *messages.Store, _ *reminders.Store) error {
		return rec(ms, t1, s1, "telegram", "dm", "u1", "pm4", "follow up", 4000, "approved", alice)
	})
	f.read(agentID, func(s *Store) error {
		p4, err := s.Sync(*cursor, 10)
		if err != nil {
			return err
		}
		if len(p4.Conversations) != 2 || p4.Conversations[0].ThreadID != t3 || p4.Conversations[1].ThreadID != t1 || p4.Conversations[1].LastActivityAtMs != 4000 || p4.Conversations[1].PendingCount != 2 || p4.NextCursor == nil {
			t.Fatalf("unexpected incremental delta: %+v", p4)
		}
		if p4.NextCursor.AfterMs != 4000 || p4.NextCursor.AfterThreadID != "" {
			t.Fatalf("expected boundary cursor {4000, \"\"}, got: %+v", p4.NextCursor)
		}
		cursor = p4.NextCursor
		return nil
	})

	// 3. Same-millisecond consumer-cursor advance (at exact same ms=4000!) MUST NOT be discarded!
	f.write(agentID, func(ms *messages.Store, _ *reminders.Store) error {
		return ms.SaveConsumerCursor(messages.ConsumerCursor{
			ThreadID:            t1,
			DeliveredThroughSeq: 2,
			UpdatedAtMs:         4000,
		})
	})
	f.read(agentID, func(s *Store) error {
		p5SameMs, err := s.Sync(*cursor, 10)
		if err != nil {
			return err
		}
		if len(p5SameMs.Conversations) != 1 || p5SameMs.Conversations[0].ThreadID != t1 || p5SameMs.Conversations[0].PendingCount != 0 || p5SameMs.Conversations[0].LastActivityAtMs != 4000 {
			t.Fatalf("expected same-millisecond cursor update delta with pending=0, got: %+v", p5SameMs)
		}
		if p5SameMs.NextCursor == nil || p5SameMs.NextCursor.AfterMs != 4000 || p5SameMs.NextCursor.AfterThreadID != "" {
			t.Fatalf("expected boundary cursor {4000, \"\"} after same-ms cursor update, got: %+v", p5SameMs.NextCursor)
		}
		cursor = p5SameMs.NextCursor
		return nil
	})

	// 3b. Same-millisecond update on a lexicographically earlier thread (t2@4000 while cursor came from t1/t3)
	// AND pagination across >limit threads sharing the exact same sync_at_ms=4000 must terminate cleanly!
	f.write(agentID, func(ms *messages.Store, _ *reminders.Store) error {
		if err := rec(ms, t2, s2, "telegram", "group", "g1", "pm5", "same-ms burst t2", 4000, "pending", bob); err != nil {
			return err
		}
		return rec(ms, t3, s3, "lark", "dm", "u3", "pm6", "same-ms burst t3", 4000, "denied", carol)
	})
	f.read(agentID, func(s *Store) error {
		// All three threads (t1, t2, t3) now share sync_at_ms=4000; paginating with limit=2 must complete in 2 pages!
		b1, err := s.Sync(*cursor, 2)
		if err != nil {
			return err
		}
		if len(b1.Conversations) != 2 || !b1.HasMore || b1.NextCursor == nil || b1.NextCursor.AfterMs != 4000 || b1.NextCursor.AfterThreadID == "" || b1.NextCursor.UntilMs != 4000 {
			t.Fatalf("expected first same-ms page with pinned pagination cursor, got: %+v", b1)
		}
		b2, err := s.Sync(*b1.NextCursor, 2)
		if err != nil {
			return err
		}
		if len(b2.Conversations) != 1 || b2.HasMore || b2.NextCursor == nil || b2.NextCursor.AfterMs != 4000 || b2.NextCursor.AfterThreadID != "" || b2.NextCursor.UntilMs != 0 {
			t.Fatalf("expected second same-ms page to finish with boundary cursor, got: %+v", b2)
		}
		seen := map[string]bool{
			b1.Conversations[0].ThreadID: true,
			b1.Conversations[1].ThreadID: true,
			b2.Conversations[0].ThreadID: true,
		}
		if !seen[t1] || !seen[t2] || !seen[t3] {
			t.Fatalf("expected all 3 same-ms threads across pages, got: %+v", seen)
		}
		cursor = b2.NextCursor
		return nil
	})

	// 3c. Mid-pagination same-ms mutation + newer-ms arrival:
	// Paginate t1@4000, t2@4000 with limit=1 (page 1 emits t1@4000, UntilMs=4000),
	// then advance t1's consumer cursor at 4000 AND write t3@4500.
	// Continuing with limit=1 MUST replay t1@4000 (updated) and deliver t3@4500, and terminate!
	f.write(agentID, func(ms *messages.Store, _ *reminders.Store) error {
		return rec(ms, t1, s1, "telegram", "dm", "u1", "pm7", "unread before split", 4000, "approved", alice)
	})
	var splitCur SyncCursor
	f.read(agentID, func(s *Store) error {
		pSplit, err := s.Sync(SyncCursor{AfterMs: 4000}, 1)
		if err != nil {
			return err
		}
		if len(pSplit.Conversations) != 1 || pSplit.Conversations[0].ThreadID != t1 || pSplit.Conversations[0].PendingCount != 1 || !pSplit.HasMore || pSplit.NextCursor == nil || pSplit.NextCursor.UntilMs != 4000 {
			t.Fatalf("unexpected split page 1: %+v", pSplit)
		}
		splitCur = *pSplit.NextCursor
		return nil
	})
	// Now mark t1 read at the EXACT same ms=4000 AND write t3 at 4500!
	f.write(agentID, func(ms *messages.Store, _ *reminders.Store) error {
		if err := ms.SaveConsumerCursor(messages.ConsumerCursor{
			ThreadID:            t1,
			DeliveredThroughSeq: 3,
			UpdatedAtMs:         4000,
		}); err != nil {
			return err
		}
		return rec(ms, t3, s3, "lark", "dm", "u3", "pm8", "newer ms 4500", 4500, "denied", carol)
	})
	f.read(agentID, func(s *Store) error {
		sawT1Zero := false
		sawT3New := false
		cur := splitCur
		for step := range 10 {
			pg, err := s.Sync(cur, 1)
			if err != nil {
				return err
			}
			for _, c := range pg.Conversations {
				if c.ThreadID == t1 && c.PendingCount == 0 {
					sawT1Zero = true
				}
				if c.ThreadID == t3 && c.LastActivityAtMs == 4500 {
					sawT3New = true
				}
			}
			if pg.NextCursor != nil {
				cur = *pg.NextCursor
			}
			if !pg.HasMore {
				break
			}
			if step == 9 {
				t.Fatal("mid-pagination same-ms replay did not terminate within 10 pages")
			}
		}
		if !sawT1Zero || !sawT3New {
			t.Fatalf("expected mid-pagination replay to observe t1 pending=0 (%v) and t3@4500 (%v)", sawT1Zero, sawT3New)
		}
		cursor = &cur
		return nil
	})

	// 3d. Later consumer-cursor advance (without new message) advances sync watermark to 5000.
	f.write(agentID, func(ms *messages.Store, _ *reminders.Store) error {
		return ms.SaveConsumerCursor(messages.ConsumerCursor{
			ThreadID:            t1,
			DeliveredThroughSeq: 3,
			UpdatedAtMs:         5000,
		})
	})
	f.read(agentID, func(s *Store) error {
		p5, err := s.Sync(*cursor, 10)
		if err != nil {
			return err
		}
		last := p5.Conversations[len(p5.Conversations)-1]
		if last.ThreadID != t1 || last.PendingCount != 0 || last.LastActivityAtMs != 4000 {
			t.Fatalf("expected cursor update delta with pending=0 and preserved last_activity=4000, got: %+v", p5)
		}
		if p5.NextCursor == nil || p5.NextCursor.AfterMs != 5000 || p5.NextCursor.AfterThreadID != "" {
			t.Fatalf("expected NextCursor={5000, \"\"} after cursor update, got: %+v", p5.NextCursor)
		}
		cursor = p5.NextCursor
		return nil
	})

	// 4. Slow outbound send started before cursor (created_at_ms=1500) and persisted/completed after
	// cursor (completed_at_ms=6000) MUST advance sync watermark and be returned by Sync(5000, ...).
	f.write(agentID, func(ms *messages.Store, _ *reminders.Store) error {
		created := int64(1500)
		attempted := int64(1500)
		completed := int64(6000)
		sent := messages.DeliverySent
		_, err := ms.SaveMessage(messages.Message{
			MessageID:        "out-late-1",
			Direction:        messages.Outbound,
			ThreadID:         t1,
			ChannelSessionID: s1,
			Target:           "dm:" + s1,
			Body:             "late outbound reply",
			MessageType:      "text",
			DeliveryState:    &sent,
			CreatedAtMs:      &created,
			AttemptedAtMs:    &attempted,
			CompletedAtMs:    &completed,
			Metadata:         map[string]any{},
		})
		return err
	})
	f.read(agentID, func(s *Store) error {
		p6, err := s.Sync(*cursor, 10)
		if err != nil {
			return err
		}
		if len(p6.Conversations) != 1 || p6.Conversations[0].ThreadID != t1 || p6.Conversations[0].Latest == nil || p6.Conversations[0].Latest.Text != "late outbound reply" {
			t.Fatalf("expected late outbound reply in incremental sync, got: %+v", p6)
		}
		if p6.NextCursor == nil || p6.NextCursor.AfterMs != 6000 || p6.NextCursor.AfterThreadID != "" {
			t.Fatalf("expected NextCursor={6000, \"\"} after late outbound completion, got: %+v", p6.NextCursor)
		}
		return nil
	})

	// 4b. Invalid manual until_ms cursors fail fast.
	f.read(agentID, func(s *Store) error {
		if _, err := s.Sync(SyncCursor{AfterMs: 4000, UntilMs: 5000}, 10); err == nil {
			t.Fatal("expected error for until_ms without after_thread_id")
		}
		if _, err := s.Sync(SyncCursor{AfterMs: 4000, AfterThreadID: t1, UntilMs: 3999}, 10); err == nil {
			t.Fatal("expected error for until_ms < after_ms")
		}
		return nil
	})

	// 5. On SQLite, Store.Detail's scoped directoryCTE and Store.Sync MUST use thread-scoped
	// indexes (never scanning all inbound messages via idx_messages_agent_direction_seq).
	if os.Getenv("BCN_TEST_POSTGRES") == "" && os.Getenv("BCN_TEST_MYSQL") == "" {
		f.read(agentID, func(s *Store) error {
			cte, cteArgs := s.directoryCTE(t1, "", false)
			args := append(cteArgs, t1)
			rows, err := s.query("EXPLAIN QUERY PLAN "+cte+`
				SELECT thread_id, kind, channel, provider_thread_id, channel_identity, review,
					display_name, handle, created_at_ms, pending_count, last_activity_at_ms
				FROM directory
				WHERE thread_id = ?`, args...)
			if err != nil {
				return err
			}
			defer rows.Close()
			var plan []string
			for rows.Next() {
				var id, parent, notused int
				var detail string
				if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
					return err
				}
				plan = append(plan, detail)
			}
			joined := strings.Join(plan, "\n")
			if strings.Contains(joined, "idx_messages_agent_direction_seq") {
				t.Fatalf("Detail query scanned agent-wide direction index instead of thread index:\n%s", joined)
			}
			if !strings.Contains(joined, "idx_messages_agent_thread_target_seq") {
				t.Fatalf("Detail query did not use idx_messages_agent_thread_target_seq:\n%s", joined)
			}

			syncCTE, syncCTEArgs := s.directoryCTE("", "", true)
			syncArgs := append(syncCTEArgs, s.agent, int64(6000), int64(21))
			srows, err := s.query("EXPLAIN QUERY PLAN "+syncCTE+`
				SELECT page.thread_id, page.kind, page.channel, page.provider_thread_id, page.channel_identity,
					page.review, page.display_name, page.handle, page.created_at_ms,
					`+s.pendingCountExpr("page.thread_id")+` AS pending_count,
					page.last_activity_at_ms, page.sync_at_ms, page.max_sync_at_ms
				FROM (
					SELECT thread_id, kind, channel, provider_thread_id, channel_identity, review,
						display_name, handle, created_at_ms, last_activity_at_ms, sync_at_ms,
						MAX(sync_at_ms) OVER () AS max_sync_at_ms
					FROM directory
					WHERE sync_at_ms >= ?
					ORDER BY sync_at_ms ASC, thread_id ASC
					LIMIT ?
				) AS page
				ORDER BY page.sync_at_ms ASC, page.thread_id ASC`, syncArgs...)
			if err != nil {
				return err
			}
			defer srows.Close()
			var splan []string
			for srows.Next() {
				var id, parent, notused int
				var detail string
				if err := srows.Scan(&id, &parent, &notused, &detail); err != nil {
					return err
				}
				splan = append(splan, detail)
			}
			sjoined := strings.Join(splan, "\n")
			if strings.Contains(sjoined, "idx_messages_agent_direction_seq") {
				t.Fatalf("Sync query scanned agent-wide direction index:\n%s", sjoined)
			}
			return nil
		})
	}
}
