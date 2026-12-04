package reminders

import (
	"context"
	"strings"

	"github.com/yuchanns/bazaar-compute-node/internal/actor"
	"github.com/yuchanns/bazaar-compute-node/internal/db"
	"github.com/yuchanns/bazaar-compute-node/internal/messages"
)

type table = map[any]any

// Ops are the storage operations exposed by .db as bcn.db.reminders.<name>
// using the default unprefixed table names.
var Ops = OpsWithTables(db.DefaultTables())

// OpsWithTables returns the reminder storage operations bound to tables.
func OpsWithTables(tables db.Tables) []db.Op {
	tables = tables.Normalize()
	return []db.Op{
		{
			Name:  "reminders.get",
			Write: false,
			Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
				store := NewStoreWithTables(ctx, q, d, tables, agentArg(args, 0))
				r, ok, err := store.GetReminder(threadArg(args, 1), strArg(args, 2))
				if err != nil || !ok {
					return []any{nil}, err
				}
				return []any{ReminderToLua(r)}, nil
			},
		},
		{
			Name:  "reminders.list",
			Write: false,
			Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
				store := NewStoreWithTables(ctx, q, d, tables, agentArg(args, 0))
				items, err := store.ListReminders(threadArg(args, 1), stringListArg(args, 2))
				if err != nil {
					return nil, err
				}
				out := make([]any, len(items))
				for i, r := range items {
					out[i] = ReminderToLua(r)
				}
				return []any{out}, nil
			},
		},
		{
			Name:  "reminders.save_new",
			Write: true,
			Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
				store := NewStoreWithTables(ctx, q, d, tables, agentArg(args, 0))
				saved, err := store.SaveNewReminder(ReminderFromLua(tableArg(args, 1)))
				if err != nil {
					return nil, err
				}
				return []any{ReminderToLua(saved)}, nil
			},
		},
		{
			Name:  "reminders.save_transition",
			Write: true,
			Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
				store := NewStoreWithTables(ctx, q, d, tables, agentArg(args, 0))
				saved, err := store.SaveReminderTransition(intArg(args, 1), ReminderFromLua(tableArg(args, 2)))
				if err != nil {
					return nil, err
				}
				return []any{ReminderToLua(saved)}, nil
			},
		},
		{
			Name:  "reminders.get_owned",
			Write: false,
			Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
				owner := agentArg(args, 0)
				store := NewStoreWithTables(ctx, q, d, tables, "")
				owned, ok, err := store.GetOwnedReminder(owner, threadArg(args, 1), strArg(args, 2))
				if err != nil || !ok {
					return []any{nil}, err
				}
				return []any{ownedToLua(owned)}, nil
			},
		},
		{
			Name:  "reminders.get_next_scheduled",
			Write: false,
			Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
				store := NewStoreWithTables(ctx, q, d, tables, agentArg(args, 0))
				owned, ok, err := store.GetNextScheduledOwnedReminder(stringListArg(args, 1))
				if err != nil || !ok {
					return []any{nil}, err
				}
				return []any{ownedToLua(owned)}, nil
			},
		},
		{
			Name:  "reminders.list_due",
			Write: false,
			Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
				store := NewStoreWithTables(ctx, q, d, tables, "")
				items, err := store.ListDueOwnedReminders(intArg(args, 0), intArg(args, 1), stringListArg(args, 2))
				if err != nil {
					return nil, err
				}
				out := make([]any, len(items))
				for i, o := range items {
					out[i] = ownedToLua(o)
				}
				return []any{out}, nil
			},
		},
		{
			Name:  "reminders.save_owned_transition",
			Write: true,
			Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
				store := NewStoreWithTables(ctx, q, d, tables, "")
				owned := OwnedReminder{
					Agent:    agentArg(args, 1),
					Reminder: ReminderFromLua(tableArg(args, 2)),
				}
				saved, ok, err := store.SaveOwnedReminderTransition(intArg(args, 0), owned)
				if err != nil || !ok {
					return []any{nil}, err
				}
				return []any{ReminderToLua(saved)}, nil
			},
		},
		{
			Name:  "reminders.materialize_message",
			Write: true,
			Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
				store := NewStoreWithTables(ctx, q, d, tables, "")
				owned := OwnedReminder{
					Agent:    agentArg(args, 1),
					Reminder: ReminderFromLua(tableArg(args, 2)),
				}
				sysMsg := messages.MessageFromLua(tableArg(args, 3))
				saved, ok, err := store.MaterializeOwnedReminderMessage(intArg(args, 0), owned, sysMsg)
				if err != nil || !ok {
					return []any{nil}, err
				}
				return []any{messages.MessageToLua(saved)}, nil
			},
		},
		{
			Name:  "reminders.resolve_anchor",
			Write: false,
			Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
				owner := agentArg(args, 0)
				store := NewStoreWithTables(ctx, q, d, tables, "")
				anchor, ok, err := store.ResolveReminderAnchor(owner, messages.MessageFromLua(tableArg(args, 1)))
				if err != nil || !ok {
					return []any{nil}, err
				}
				return []any{messages.MessageToLua(anchor)}, nil
			},
		},
	}
}

// ReminderToLua encodes r using its wire field names.
func ReminderToLua(r Reminder) map[string]any {
	out := map[string]any{
		"reminder_id":        r.ReminderID,
		"owner_thread_id":    r.OwnerThreadID,
		"anchor_message_id":  r.AnchorMessageID,
		"title":              r.Title,
		"state":              r.State,
		"timezone":           r.Timezone,
		"revision":           r.Revision,
		"last_occurrence_no": r.LastOccurrenceNo,
		"created_at_ms":      r.CreatedAtMs,
		"updated_at_ms":      r.UpdatedAtMs,
	}
	if r.NextFireAtMs != nil {
		out["next_fire_at_ms"] = *r.NextFireAtMs
	}
	if r.RepeatRule != nil {
		out["repeat_rule"] = *r.RepeatRule
	}
	if r.LastFiredAtMs != nil {
		out["last_fired_at_ms"] = *r.LastFiredAtMs
	}
	if r.CanceledAtMs != nil {
		out["canceled_at_ms"] = *r.CanceledAtMs
	}
	return out
}

// ReminderFromLua decodes a Lua reminder table back into a Reminder struct.
func ReminderFromLua(t table) Reminder {
	r := Reminder{
		ReminderID:      tableStr(t, "reminder_id"),
		OwnerThreadID:   tableStr(t, "owner_thread_id"),
		AnchorMessageID: tableStr(t, "anchor_message_id"),
		Title:           tableStr(t, "title"),
		State:           tableStr(t, "state"),
		NextFireAtMs:    tableIntPtr(t, "next_fire_at_ms"),
		RepeatRule:      tableStrPtr(t, "repeat_rule"),
		Timezone:        tableStr(t, "timezone"),
		LastFiredAtMs:   tableIntPtr(t, "last_fired_at_ms"),
		CanceledAtMs:    tableIntPtr(t, "canceled_at_ms"),
	}
	if v := tableIntPtr(t, "revision"); v != nil {
		r.Revision = *v
	}
	if v := tableIntPtr(t, "last_occurrence_no"); v != nil {
		r.LastOccurrenceNo = *v
	}
	if v := tableIntPtr(t, "created_at_ms"); v != nil {
		r.CreatedAtMs = *v
	}
	if v := tableIntPtr(t, "updated_at_ms"); v != nil {
		r.UpdatedAtMs = *v
	}
	return r
}

func ownedToLua(o OwnedReminder) map[string]any {
	return map[string]any{
		"agent_id": o.Agent.ID(),
		"agent":    "agent:" + o.Agent.ID(),
		"reminder": ReminderToLua(o.Reminder),
	}
}

func argAt(args []any, i int) any {
	if i >= len(args) {
		return nil
	}
	return args[i]
}

func agentArg(args []any, i int) actor.Agent {
	s, _ := argAt(args, i).(string)
	if id, ok := strings.CutPrefix(s, "agent:"); ok {
		return actor.Agent(id)
	}
	return actor.Agent(s)
}

func threadArg(args []any, i int) actor.Thread {
	s, _ := argAt(args, i).(string)
	if id, ok := strings.CutPrefix(s, "thread:"); ok {
		return actor.Thread(id)
	}
	return actor.Thread(s)
}

func strArg(args []any, i int) string {
	s, _ := argAt(args, i).(string)
	return s
}

func intArg(args []any, i int) int64 {
	switch v := argAt(args, i).(type) {
	case int64:
		return v
	case float64:
		return int64(v)
	}
	return 0
}

func tableArg(args []any, i int) table {
	t, _ := argAt(args, i).(table)
	return t
}

func stringListArg(args []any, i int) []string {
	t, ok := argAt(args, i).(table)
	if !ok {
		return nil
	}
	var out []string
	for idx := int64(1); ; idx++ {
		v, ok := t[idx].(string)
		if !ok {
			return out
		}
		out = append(out, v)
	}
}

func tableStr(t table, key string) string {
	v, _ := t[key].(string)
	return v
}

func tableStrPtr(t table, key string) *string {
	if v, ok := t[key].(string); ok {
		return &v
	}
	return nil
}

func tableIntPtr(t table, key string) *int64 {
	switch v := t[key].(type) {
	case int64:
		return &v
	case float64:
		n := int64(v)
		return &n
	}
	return nil
}
