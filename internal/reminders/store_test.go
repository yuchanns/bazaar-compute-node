package reminders

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/actor"
	"github.com/yuchanns/bazaar-compute-node/internal/dbtest"
	"github.com/yuchanns/bazaar-compute-node/internal/messages"
)

type storeFixture struct {
	t       *testing.T
	db      *sql.DB
	dialect dbtest.Dialect
}

func readSchema(t *testing.T, name string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "messages", "testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func newStoreFixture(t *testing.T) *storeFixture {
	t.Helper()
	d, dialect := dbtest.Open(t, dbtest.Schemas{
		SQLite:   readSchema(t, "v03_schema.sql"),
		Postgres: readSchema(t, "v03_schema_postgres.sql"),
		MySQL:    readSchema(t, "v03_schema_mysql.sql"),
	})
	return &storeFixture{t: t, db: d, dialect: dialect}
}

func (f *storeFixture) tx(agent actor.Agent, fn func(*Store, *messages.Store) error) {
	f.t.Helper()
	tx, err := f.db.Begin()
	if err != nil {
		f.t.Fatal(err)
	}
	ctx := context.Background()
	if err := fn(NewStore(ctx, tx, f.dialect, agent), messages.NewStore(ctx, tx, f.dialect, agent, "Agent")); err != nil {
		_ = tx.Rollback()
		f.t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		f.t.Fatal(err)
	}
}

func (f *storeFixture) seedInbound(agentID, threadID, sessionID string, atMs int64) string {
	f.t.Helper()
	msgID := uuid.NewV7().String()
	ch := "telegram"
	pt := "chat-" + threadID
	pm := "p-" + msgID
	senderName := "erin"
	f.tx(actor.Agent(agentID), func(_ *Store, ms *messages.Store) error {
		_, err := ms.RecordInbound(messages.Message{
			Direction:        messages.Inbound,
			MessageID:        msgID,
			ThreadID:         threadID,
			ChannelSessionID: sessionID,
			Target:           "dm:" + sessionID,
			Body:             "remind me",
			Sender:           &messages.Sender{Name: &senderName},
			MessageType:      "text",
			TargetKind:       messages.KindDM,
			Channel:          &ch,
			ProviderThreadID: &pt,
			ProviderMessageID: &pm,
			ReceivedAtMs:     &atMs,
			NotifiesRuntime:  true,
			Metadata:         map[string]any{"sender_kind": messages.SenderHuman},
		}, atMs, messages.ReviewApproved)
		return err
	})
	return msgID
}

func TestStoreLifecycleAndMultiAgentFrontier(t *testing.T) {
	f := newStoreFixture(t)
	anchorA := f.seedInbound("agent-a", "thread-a", "sess-a", 1000)
	anchorB := f.seedInbound("agent-b", "thread-b", "sess-b", 1000)

	var remA, remB Reminder
	f.tx("agent-a", func(s *Store, _ *messages.Store) error {
		var err error
		remA, err = s.SaveNewReminder(Reminder{
			ReminderID:      "pending",
			OwnerThreadID:   "thread-a",
			AnchorMessageID: anchorA,
			Title:           "One-time task",
			State:           StateScheduled,
			NextFireAtMs:    intPtr(5000),
			Timezone:        "UTC",
			Revision:        1,
			CreatedAtMs:     1000,
			UpdatedAtMs:     1000,
		})
		return err
	})
	if remA.ReminderID == "" || remA.ReminderID == "pending" {
		t.Fatalf("expected generated UUIDv7 reminder_id, got %q", remA.ReminderID)
	}

	rule := "every:1m"
	f.tx("agent-b", func(s *Store, _ *messages.Store) error {
		var err error
		remB, err = s.SaveNewReminder(Reminder{
			ReminderID:      "pending",
			OwnerThreadID:   "thread-b",
			AnchorMessageID: anchorB,
			Title:           "Recurring task",
			State:           StateScheduled,
			NextFireAtMs:    intPtr(3000),
			RepeatRule:      &rule,
			Timezone:        "Asia/Shanghai",
			Revision:        1,
			CreatedAtMs:     1000,
			UpdatedAtMs:     1000,
		})
		return err
	})

	// Global frontier picks earliest across all agents (agent-b @ 3000), and excluding agent-b yields agent-a @ 5000.
	f.tx("", func(s *Store, _ *messages.Store) error {
		next, ok, err := s.GetNextScheduledOwnedReminder(nil)
		if err != nil || !ok || next.Agent != "agent-b" || next.Reminder.ReminderID != remB.ReminderID {
			t.Fatalf("global frontier = %+v, ok=%v, err=%v", next, ok, err)
		}
		nextExcl, ok, err := s.GetNextScheduledOwnedReminder([]string{"agent-b"})
		if err != nil || !ok || nextExcl.Agent != "agent-a" || nextExcl.Reminder.ReminderID != remA.ReminderID {
			t.Fatalf("excluded frontier = %+v, ok=%v, err=%v", nextExcl, ok, err)
		}
		due, err := s.ListDueOwnedReminders(4000, 10, nil)
		if err != nil || len(due) != 1 || due[0].Reminder.ReminderID != remB.ReminderID {
			t.Fatalf("due @ 4000 = %+v, err=%v", due, err)
		}
		return nil
	})

	// Materialize one-time reminder A atomically with a system message.
	firedA, err := remA.RecordFire(5000, 5050, nil)
	if err != nil {
		t.Fatalf("RecordFire: %v", err)
	}
	bodyA, err := RenderFireBody(firedA.ReminderID, firedA.Title, nil, "dm:sess-a", nil)
	if err != nil {
		t.Fatal(err)
	}
	ch, pt, sysName := "telegram", "chat-thread-a", "system"
	sysMsg := messages.Message{
		Direction:        messages.Inbound,
		MessageID:        uuid.NewV7().String(),
		ThreadID:         "thread-a",
		ChannelSessionID: "sess-a",
		Target:           "dm:sess-a",
		Body:             bodyA,
		Sender:           &messages.Sender{Name: &sysName},
		MessageType:      "text",
		TargetKind:       messages.KindDM,
		Channel:          &ch,
		ProviderThreadID: &pt,
		ReceivedAtMs:     intPtr(5050),
		NotifiesRuntime:  true,
		Metadata: map[string]any{
			"sender_kind":         messages.SenderSystem,
			"system_message_kind": "reminder",
			"reminder_id":         firedA.ReminderID,
		},
	}
	var materialized messages.Message
	f.tx("", func(s *Store, _ *messages.Store) error {
		// Stale revision must be a no-op (ok=false).
		if _, ok, err := s.MaterializeOwnedReminderMessage(99, OwnedReminder{Agent: "agent-a", Reminder: firedA}, sysMsg); err != nil || ok {
			t.Fatalf("stale materialize = ok:%v err:%v", ok, err)
		}
		var ok bool
		var err error
		materialized, ok, err = s.MaterializeOwnedReminderMessage(remA.Revision, OwnedReminder{Agent: "agent-a", Reminder: firedA}, sysMsg)
		if err != nil || !ok || materialized.Seq <= 0 {
			t.Fatalf("materialize = %+v, ok=%v, err=%v", materialized, ok, err)
		}
		// ResolveReminderAnchor maps the fired system message back to anchorA.
		anchor, found, err := s.ResolveReminderAnchor("agent-a", materialized)
		if err != nil || !found || anchor.MessageID != anchorA {
			t.Fatalf("ResolveReminderAnchor = %+v, found=%v, err=%v", anchor, found, err)
		}
		return nil
	})

	// Snooze fired reminder A back to scheduled, then update title, then cancel.
	f.tx("agent-a", func(s *Store, _ *messages.Store) error {
		snoozed, err := firedA.Snooze(60_000, 6000)
		if err != nil {
			return err
		}
		saved, err := s.SaveReminderTransition(firedA.Revision, snoozed)
		if err != nil {
			return err
		}
		if saved.State != StateScheduled || *saved.NextFireAtMs != 66_000 {
			t.Fatalf("snoozed = %+v", saved)
		}
		renamed, err := saved.UpdateTitle("Renamed task", 6100)
		if err != nil {
			return err
		}
		saved, err = s.SaveReminderTransition(saved.Revision, renamed)
		if err != nil {
			return err
		}
		canceled, err := saved.Cancel(6200)
		if err != nil {
			return err
		}
		saved, err = s.SaveReminderTransition(saved.Revision, canceled)
		if err != nil {
			return err
		}
		// Canceled reminder cannot transition further.
		if _, err := saved.Snooze(60_000, 6300); err == nil {
			t.Fatal("expected canceled snooze to fail")
		}
		listed, err := s.ListReminders("thread-a", []string{StateCanceled})
		if err != nil || len(listed) != 1 || listed[0].Title != "Renamed task" {
			t.Fatalf("listed canceled = %+v, err=%v", listed, err)
		}
		return nil
	})
}
