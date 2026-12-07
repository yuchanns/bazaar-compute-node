package reminders

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/actor"
	"github.com/yuchanns/bazaar-compute-node/internal/db"
	"github.com/yuchanns/bazaar-compute-node/internal/dbtest"
	"github.com/yuchanns/bazaar-compute-node/internal/messages"
)

type storeFixture struct {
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

func newStoreFixture(t *testing.T, prefix string) *storeFixture {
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
	return &storeFixture{t: t, db: d, dialect: dialect, tables: tables}
}

func (f *storeFixture) tx(agent actor.Agent, fn func(*Store, *messages.Store) error) {
	f.t.Helper()
	tx, err := f.db.Begin()
	if err != nil {
		f.t.Fatal(err)
	}
	ctx := context.Background()
	if err := fn(NewStore(ctx, tx, f.dialect, f.tables, agent), messages.NewStore(ctx, tx, f.dialect, f.tables, agent, "Agent")); err != nil {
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
			Direction:         messages.Inbound,
			MessageID:         msgID,
			ThreadID:          threadID,
			ChannelSessionID:  sessionID,
			Target:            "dm:" + sessionID,
			Body:              "remind me",
			Sender:            &messages.Sender{Name: &senderName},
			MessageType:       "text",
			TargetKind:        messages.KindDM,
			Channel:           &ch,
			ProviderThreadID:  &pt,
			ProviderMessageID: &pm,
			ReceivedAtMs:      &atMs,
			NotifiesRuntime:   true,
			Metadata:          map[string]any{"sender_kind": messages.SenderHuman},
		}, atMs, messages.ReviewApproved)
		return err
	})
	return msgID
}

func TestStoreLifecycleAndMultiAgentFrontier(t *testing.T) {
	for _, prefix := range []string{"", "app_"} {
		t.Run("prefix="+prefix, func(t *testing.T) {
			testStoreLifecycleAndMultiAgentFrontier(t, prefix)
		})
	}
}

func testStoreLifecycleAndMultiAgentFrontier(t *testing.T, prefix string) {
	f := newStoreFixture(t, prefix)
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
	if slices.Contains([]string{"", "pending"}, remA.ReminderID) {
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
	firedA := remA
	firedA.State = StateFired
	firedA.NextFireAtMs = nil
	firedA.Revision = remA.Revision + 1
	firedA.LastOccurrenceNo = remA.LastOccurrenceNo + 1
	firedA.UpdatedAtMs = 5050
	firedA.LastFiredAtMs = intPtr(5050)
	if err := firedA.Validate(); err != nil {
		t.Fatalf("firedA.Validate: %v", err)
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

	// Persist fired -> scheduled -> renamed -> canceled transitions via SaveReminderTransition.
	f.tx("agent-a", func(s *Store, _ *messages.Store) error {
		snoozed := firedA
		snoozed.State = StateScheduled
		snoozed.NextFireAtMs = intPtr(66_000)
		snoozed.Revision = firedA.Revision + 1
		snoozed.UpdatedAtMs = 6000
		snoozed.CanceledAtMs = nil
		saved, err := s.SaveReminderTransition(firedA.Revision, snoozed)
		if err != nil {
			return err
		}
		if saved.State != StateScheduled || *saved.NextFireAtMs != 66_000 {
			t.Fatalf("snoozed = %+v", saved)
		}
		renamed := saved
		renamed.Title = "Renamed task"
		renamed.Revision = saved.Revision + 1
		renamed.UpdatedAtMs = 6100
		saved, err = s.SaveReminderTransition(saved.Revision, renamed)
		if err != nil {
			return err
		}
		canceled := saved
		canceled.State = StateCanceled
		canceled.NextFireAtMs = nil
		canceled.Revision = saved.Revision + 1
		canceled.UpdatedAtMs = 6200
		canceled.CanceledAtMs = intPtr(6200)
		saved, err = s.SaveReminderTransition(saved.Revision, canceled)
		if err != nil {
			return err
		}
		// Stale revision must be rejected by SaveReminderTransition.
		if _, err := s.SaveReminderTransition(saved.Revision-1, canceled); err == nil {
			t.Fatal("expected stale transition revision to fail")
		}
		listed, err := s.ListReminders("thread-a", []string{StateCanceled})
		if err != nil || len(listed) != 1 || listed[0].Title != "Renamed task" {
			t.Fatalf("listed canceled = %+v, err=%v", listed, err)
		}
		return nil
	})

	// Agent-scoped ListDueOwnedReminders returns only that agent's due reminders.
	f.tx("agent-a", func(s *Store, _ *messages.Store) error {
		remA2, err := s.SaveNewReminder(Reminder{
			ReminderID:      "pending",
			OwnerThreadID:   "thread-a",
			AnchorMessageID: anchorA,
			Title:           "Agent A due",
			State:           StateScheduled,
			NextFireAtMs:    intPtr(3500),
			Timezone:        "UTC",
			Revision:        1,
			CreatedAtMs:     1000,
			UpdatedAtMs:     1000,
		})
		if err != nil {
			return err
		}
		dueA, err := s.ListDueOwnedReminders(4000, 10, nil)
		if err != nil || len(dueA) != 1 || dueA[0].Agent != "agent-a" || dueA[0].Reminder.ReminderID != remA2.ReminderID {
			t.Fatalf("agent-scoped due = %+v, err=%v", dueA, err)
		}
		return nil
	})
}

type interceptExecQuerier struct {
	db.Querier
	beforeUpdate func() error
}

func (q *interceptExecQuerier) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if q.beforeUpdate != nil && len(query) >= 6 && query[:6] == "UPDATE" {
		fn := q.beforeUpdate
		q.beforeUpdate = nil
		if err := fn(); err != nil {
			return nil, err
		}
	}
	return q.Querier.ExecContext(ctx, query, args...)
}

func TestStoreRevisionSQLCAS(t *testing.T) {
	for _, prefix := range []string{"", "app_"} {
		t.Run("prefix="+prefix, func(t *testing.T) {
			f := newStoreFixture(t, prefix)
			anchor := f.seedInbound("agent-cas", "thread-cas", "sess-cas", 1000)

			var rem Reminder
			f.tx("agent-cas", func(s *Store, _ *messages.Store) error {
				var err error
				rem, err = s.SaveNewReminder(Reminder{
					ReminderID:      "pending",
					OwnerThreadID:   "thread-cas",
					AnchorMessageID: anchor,
					Title:           "CAS reminder",
					State:           StateScheduled,
					NextFireAtMs:    intPtr(2000),
					Timezone:        "UTC",
					Revision:        1,
					CreatedAtMs:     1000,
					UpdatedAtMs:     1000,
				})
				return err
			})

			// 1. Concurrent revision advance between SELECT and UPDATE in MaterializeOwnedReminderMessage
			//    must be caught by WHERE ... AND revision = ? (RowsAffected == 0 -> ok=false, err=nil)
			//    without inserting a duplicate system message.
			ch, pt, sysName := "telegram", "chat-thread-cas", "system"
			fired := rem
			fired.State = StateFired
			fired.NextFireAtMs = nil
			fired.Revision = rem.Revision + 1
			fired.LastOccurrenceNo = rem.LastOccurrenceNo + 1
			fired.UpdatedAtMs = 2100
			fired.LastFiredAtMs = intPtr(2100)
			body, err := RenderFireBody(fired.ReminderID, fired.Title, nil, "dm:sess-cas", nil)
			if err != nil {
				t.Fatal(err)
			}
			sysMsg := messages.Message{
				Direction:        messages.Inbound,
				MessageID:        uuid.NewV7().String(),
				ThreadID:         "thread-cas",
				ChannelSessionID: "sess-cas",
				Target:           "dm:sess-cas",
				Body:             body,
				Sender:           &messages.Sender{Name: &sysName},
				MessageType:      "text",
				TargetKind:       messages.KindDM,
				Channel:          &ch,
				ProviderThreadID: &pt,
				ReceivedAtMs:     intPtr(2100),
				NotifiesRuntime:  true,
				Metadata: map[string]any{
					"sender_kind":         messages.SenderSystem,
					"system_message_kind": "reminder",
					"reminder_id":         fired.ReminderID,
				},
			}

			iq := &interceptExecQuerier{
				Querier: f.db,
				beforeUpdate: func() error {
					// Another process bumps revision from 1 -> 2 after this caller's SELECT passed.
					_, execErr := f.db.Exec(
						f.dialect.Rebind(`UPDATE `+f.tables.Reminders+` SET revision = 2, title = ? WHERE agent_id = ? AND reminder_id = ? AND revision = 1`),
						"Updated elsewhere", "agent-cas", rem.ReminderID,
					)
					return execErr
				},
			}
			casStore := NewStore(context.Background(), iq, f.dialect, f.tables, "")
			if _, ok, err := casStore.MaterializeOwnedReminderMessage(1, OwnedReminder{Agent: "agent-cas", Reminder: fired}, sysMsg); err != nil || ok {
				t.Fatalf("CAS conflict MaterializeOwnedReminderMessage = ok:%v err:%v, want ok:false err:nil", ok, err)
			}

			var sysCount int
			if err := f.db.QueryRow(f.dialect.Rebind(`SELECT COUNT(*) FROM `+f.tables.Messages+` WHERE message_id = ?`), sysMsg.MessageID).Scan(&sysCount); err != nil {
				t.Fatal(err)
			}
			if sysCount != 0 {
				t.Fatalf("system message inserted despite revision CAS conflict: count=%d", sysCount)
			}

			// 2. Concurrent revision advance between SELECT and UPDATE in SaveReminderTransition
			//    must return a revision conflict error (and ok=false, err=nil when allowNoop=true).
			iq2 := &interceptExecQuerier{
				Querier: f.db,
				beforeUpdate: func() error {
					_, execErr := f.db.Exec(
						f.dialect.Rebind(`UPDATE `+f.tables.Reminders+` SET revision = 3 WHERE agent_id = ? AND reminder_id = ? AND revision = 2`),
						"agent-cas", rem.ReminderID,
					)
					return execErr
				},
			}
			renamed := rem
			renamed.Title = "Stale rename"
			renamed.Revision = 3
			renamed.UpdatedAtMs = 2200
			transStore := NewStore(context.Background(), iq2, f.dialect, f.tables, "agent-cas")
			if _, err := transStore.SaveReminderTransition(2, renamed); err == nil {
				t.Fatal("expected SaveReminderTransition CAS conflict error, got nil")
			}

			iq3 := &interceptExecQuerier{
				Querier: f.db,
				beforeUpdate: func() error {
					_, execErr := f.db.Exec(
						f.dialect.Rebind(`UPDATE `+f.tables.Reminders+` SET revision = 4 WHERE agent_id = ? AND reminder_id = ? AND revision = 3`),
						"agent-cas", rem.ReminderID,
					)
					return execErr
				},
			}
			canceled := rem
			canceled.State = StateCanceled
			canceled.NextFireAtMs = nil
			canceled.Revision = 4
			canceled.UpdatedAtMs = 2300
			canceled.CanceledAtMs = intPtr(2300)
			noopStore := NewStore(context.Background(), iq3, f.dialect, f.tables, "agent-cas")
			if _, ok, err := noopStore.saveTransition(3, canceled, true); err != nil || ok {
				t.Fatalf("allowNoop CAS conflict = ok:%v err:%v, want ok:false err:nil", ok, err)
			}
		})
	}
}
