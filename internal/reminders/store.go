package reminders

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/actor"
	"github.com/yuchanns/bazaar-compute-node/internal/db"
	"github.com/yuchanns/bazaar-compute-node/internal/messages"
)

const reminderColumns = `agent_id, reminder_id, owner_thread_id, anchor_message_id, title, state,
	next_fire_at_ms, repeat_rule, timezone, revision, last_occurrence_no, created_at_ms, updated_at_ms,
	last_fired_at_ms, canceled_at_ms`

// Store accesses reminder rows inside one caller-owned database transaction.
// When agent is empty, queries span all agents (used by the node-wide .reminder frontier).
type Store struct {
	ctx   context.Context
	q     db.Querier
	d     db.Dialect
	t     db.Tables
	agent actor.Agent
}

// NewStore returns a reminder store on q using default Core table names; pass an empty
// agent for node-wide queries.
func NewStore(ctx context.Context, q db.Querier, d db.Dialect, agent actor.Agent) *Store {
	return NewStoreWithTables(ctx, q, d, db.DefaultTables(), agent)
}

// NewStoreWithTables returns a reminder store on q using tables.
func NewStoreWithTables(ctx context.Context, q db.Querier, d db.Dialect, tables db.Tables, agent actor.Agent) *Store {
	return &Store{ctx: ctx, q: q, d: d, t: tables.Normalize(), agent: agent}
}

func (s *Store) query(query string, args ...any) (*sql.Rows, error) {
	return s.q.QueryContext(s.ctx, s.d.Rebind(query), args...)
}

func (s *Store) exec(query string, args ...any) error {
	_, err := s.q.ExecContext(s.ctx, s.d.Rebind(query), args...)
	return err
}

func (s *Store) scopeWhere(conds []string, args []any) (string, []any) {
	if s.agent != "" {
		conds = append([]string{"agent_id = ?"}, conds...)
		args = append([]any{s.agent}, args...)
	}
	return strings.Join(conds, " AND "), args
}

// GetReminder loads one reminder owned by thread (and scoped to s.agent when set).
func (s *Store) GetReminder(thread actor.Thread, reminderID string) (Reminder, bool, error) {
	ref, err := CanonicalIDReference(reminderID)
	if err != nil {
		return Reminder{}, false, err
	}
	where, args := s.scopeWhere([]string{"owner_thread_id = ?", "reminder_id = ?"}, []any{thread, ref})
	rows, err := s.query(`SELECT `+reminderColumns+` FROM `+s.t.Reminders+` WHERE `+where, args...)
	owned, ok, err := oneOwned(rows, err)
	return owned.Reminder, ok, err
}

// ListReminders returns all reminders owned by thread whose state is in statuses,
// ordered by updated_at_ms DESC, reminder_id ASC.
func (s *Store) ListReminders(thread actor.Thread, statuses []string) ([]Reminder, error) {
	if len(statuses) == 0 {
		return nil, errors.New("statuses must be non-empty")
	}
	seen := make(map[string]struct{}, len(statuses))
	ordered := make([]string, 0, len(statuses))
	for _, st := range statuses {
		if !ValidState(st) {
			return nil, fmt.Errorf("invalid reminder status: %q", st)
		}
		if _, dup := seen[st]; !dup {
			seen[st] = struct{}{}
			ordered = append(ordered, st)
		}
	}
	slices.Sort(ordered)
	marks := placeholders(len(ordered))
	conds := []string{"owner_thread_id = ?", "state IN (" + marks + ")"}
	args := make([]any, 0, 1+len(ordered))
	args = append(args, thread)
	for _, st := range ordered {
		args = append(args, st)
	}
	where, args := s.scopeWhere(conds, args)
	rows, err := s.query(`SELECT `+reminderColumns+` FROM `+s.t.Reminders+` WHERE `+where+
		` ORDER BY updated_at_ms DESC, reminder_id ASC`, args...)
	owned, err := allOwned(rows, err)
	if err != nil {
		return nil, err
	}
	out := make([]Reminder, len(owned))
	for i, o := range owned {
		out[i] = o.Reminder
	}
	return out, nil
}

// SaveNewReminder validates ownership & anchor membership, assigns a UUIDv7 reminder_id,
// and inserts the new scheduled reminder.
func (s *Store) SaveNewReminder(r Reminder) (Reminder, error) {
	if s.agent == "" {
		return Reminder{}, errors.New("Agent-owned Reminder write requires an Agent scope")
	}
	if r.State != StateScheduled {
		return Reminder{}, errors.New("a new reminder must be scheduled")
	}
	if r.Revision != 1 || r.LastOccurrenceNo != 0 {
		return Reminder{}, errors.New("a new reminder must start at revision 1 with no history")
	}
	if r.LastFiredAtMs != nil || r.CanceledAtMs != nil {
		return Reminder{}, errors.New("a new reminder cannot contain terminal history")
	}
	anchorRef, err := CanonicalIDReference(r.AnchorMessageID)
	if err != nil {
		return Reminder{}, err
	}
	r.AnchorMessageID = anchorRef
	if r.ReminderID == "" {
		r.ReminderID = "pending"
	}
	if err := r.Validate(); err != nil {
		return Reminder{}, err
	}
	msgStore := messages.NewStoreWithTables(s.ctx, s.q, s.d, s.t, s.agent, "")
	thread := actor.Thread(r.OwnerThreadID)
	if _, ok, err := msgStore.GetThread(thread); err != nil {
		return Reminder{}, err
	} else if !ok {
		return Reminder{}, fmt.Errorf("unknown thread: %s", r.OwnerThreadID)
	}
	if _, ok, err := msgStore.ResolveMessage(&thread, anchorRef, messages.Inbound, nil); err != nil {
		return Reminder{}, err
	} else if !ok {
		return Reminder{}, errors.New("anchor message does not belong to the reminder owner")
	}
	r.ReminderID = uuid.NewV7().String()
	err = s.exec(`INSERT INTO `+s.t.Reminders+` (agent_id, reminder_id, owner_thread_id, anchor_message_id, title, state,
		next_fire_at_ms, repeat_rule, timezone, revision, last_occurrence_no, created_at_ms, updated_at_ms,
		last_fired_at_ms, canceled_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		s.agent, r.ReminderID, r.OwnerThreadID, r.AnchorMessageID, r.Title, r.State,
		r.NextFireAtMs, r.RepeatRule, r.Timezone, r.Revision, r.LastOccurrenceNo,
		r.CreatedAtMs, r.UpdatedAtMs, r.LastFiredAtMs, r.CanceledAtMs)
	if err != nil {
		return Reminder{}, err
	}
	return r, nil
}

// SaveReminderTransition applies an optimistic-concurrency non-fire state transition
// (snooze, update, cancel) for an Agent-scoped reminder.
func (s *Store) SaveReminderTransition(expectedRevision int64, r Reminder) (Reminder, error) {
	if s.agent == "" {
		return Reminder{}, errors.New("Agent-owned Reminder write requires an Agent scope")
	}
	if err := r.Validate(); err != nil {
		return Reminder{}, err
	}
	existing, ok, err := s.GetReminder(actor.Thread(r.OwnerThreadID), r.ReminderID)
	if err != nil {
		return Reminder{}, err
	}
	if !ok {
		return Reminder{}, errors.New("reminder not found")
	}
	if existing.Revision != expectedRevision {
		return Reminder{}, fmt.Errorf("reminder revision conflict: expected %d, found %d", expectedRevision, existing.Revision)
	}
	if err := validateIdentityUnchanged(existing, r); err != nil {
		return Reminder{}, err
	}
	if r.Revision != expectedRevision+1 {
		return Reminder{}, errors.New("reminder revision must advance by exactly one")
	}
	if r.UpdatedAtMs < existing.UpdatedAtMs {
		return Reminder{}, errors.New("reminder updated_at_ms cannot move backwards")
	}
	if r.LastOccurrenceNo != existing.LastOccurrenceNo || !sameIntPtr(r.LastFiredAtMs, existing.LastFiredAtMs) {
		return Reminder{}, errors.New("non-fire transition cannot change occurrence history")
	}
	if existing.State == StateCanceled {
		return Reminder{}, errors.New("a canceled reminder cannot transition")
	}
	if r.State == StateFired {
		return Reminder{}, errors.New("reminder fire must materialize a system message")
	}
	if existing.State == StateFired {
		if r.State != StateScheduled {
			return Reminder{}, errors.New("a fired reminder can only be snoozed to scheduled")
		}
	} else if !slices.Contains([]string{StateScheduled, StateCanceled}, r.State) {
		return Reminder{}, errors.New("scheduled reminder transition is invalid")
	}
	if err := s.updateReminder(s.agent, r); err != nil {
		return Reminder{}, err
	}
	return r, nil
}

// GetOwnedReminder loads one reminder for an explicit agent and thread.
func (s *Store) GetOwnedReminder(owner actor.Agent, thread actor.Thread, reminderID string) (OwnedReminder, bool, error) {
	if !slices.Contains([]actor.Agent{"", owner}, s.agent) {
		return OwnedReminder{}, false, nil
	}
	rows, err := s.query(`SELECT `+reminderColumns+` FROM `+s.t.Reminders+`
		WHERE agent_id = ? AND owner_thread_id = ? AND reminder_id = ?`, owner, thread, reminderID)
	return oneOwned(rows, err)
}

// GetNextScheduledOwnedReminder returns the earliest scheduled reminder across the store's
// agent scope (or the whole database when s.agent is empty), skipping any agents in excludeAgents.
func (s *Store) GetNextScheduledOwnedReminder(excludeAgents []string) (OwnedReminder, bool, error) {
	conds := []string{"state = ?", "next_fire_at_ms IS NOT NULL"}
	args := []any{StateScheduled}
	if len(excludeAgents) > 0 {
		conds = append(conds, "agent_id NOT IN ("+placeholders(len(excludeAgents))+")")
		for _, id := range excludeAgents {
			args = append(args, id)
		}
	}
	where, args := s.scopeWhere(conds, args)
	rows, err := s.query(`SELECT `+reminderColumns+` FROM `+s.t.Reminders+` WHERE `+where+
		` ORDER BY next_fire_at_ms ASC, agent_id ASC, reminder_id ASC LIMIT 1`, args...)
	return oneOwned(rows, err)
}

// ListDueOwnedReminders lists scheduled reminders whose next_fire_at_ms <= nowMs.
func (s *Store) ListDueOwnedReminders(nowMs, limit int64, excludeAgents []string) ([]OwnedReminder, error) {
	if limit < 0 {
		return nil, errors.New("due reminder limit must be non-negative")
	}
	if limit == 0 {
		return nil, nil
	}
	conds := []string{"state = ?", "next_fire_at_ms IS NOT NULL", "next_fire_at_ms <= ?"}
	args := []any{StateScheduled, nowMs}
	if len(excludeAgents) > 0 {
		conds = append(conds, "agent_id NOT IN ("+placeholders(len(excludeAgents))+")")
		for _, id := range excludeAgents {
			args = append(args, id)
		}
	}
	where, args := s.scopeWhere(conds, args)
	args = append(args, limit)
	rows, err := s.query(`SELECT `+reminderColumns+` FROM `+s.t.Reminders+` WHERE `+where+
		` ORDER BY next_fire_at_ms ASC, agent_id ASC, reminder_id ASC LIMIT ?`, args...)
	return allOwned(rows, err)
}

// SaveOwnedReminderTransition applies a scheduler-driven retirement/transition if the
// reminder still exists at expectedRevision and is not already canceled.
func (s *Store) SaveOwnedReminderTransition(expectedRevision int64, owned OwnedReminder) (Reminder, bool, error) {
	incoming := owned.Reminder
	if err := incoming.Validate(); err != nil {
		return Reminder{}, false, err
	}
	existingOwned, ok, err := s.GetOwnedReminder(owned.Agent, owned.OwnerThread(), incoming.ReminderID)
	if err != nil || !ok {
		return Reminder{}, false, err
	}
	existing := existingOwned.Reminder
	if existing.Revision != expectedRevision || existing.State == StateCanceled {
		return Reminder{}, false, nil
	}
	if err := validateIdentityUnchanged(existing, incoming); err != nil {
		return Reminder{}, false, err
	}
	if incoming.Revision != expectedRevision+1 {
		return Reminder{}, false, errors.New("reminder revision must advance by exactly one")
	}
	if incoming.UpdatedAtMs < existing.UpdatedAtMs {
		return Reminder{}, false, errors.New("reminder updated_at_ms cannot move backwards")
	}
	if err := s.updateReminder(owned.Agent, incoming); err != nil {
		return Reminder{}, false, err
	}
	return incoming, true, nil
}

// MaterializeOwnedReminderMessage atomically updates a due reminder and persists its
// fired system message in the same database transaction. Returns ok=false if the
// reminder changed revision, is no longer scheduled, or its anchor is missing.
func (s *Store) MaterializeOwnedReminderMessage(expectedRevision int64, owned OwnedReminder, sysMsg messages.Message) (messages.Message, bool, error) {
	incoming := owned.Reminder
	if err := incoming.Validate(); err != nil {
		return messages.Message{}, false, err
	}
	thread := owned.OwnerThread()
	existingOwned, ok, err := s.GetOwnedReminder(owned.Agent, thread, incoming.ReminderID)
	if err != nil || !ok {
		return messages.Message{}, false, err
	}
	existing := existingOwned.Reminder
	if existing.Revision != expectedRevision || existing.State != StateScheduled {
		return messages.Message{}, false, nil
	}
	if err := validateIdentityUnchanged(existing, incoming); err != nil {
		return messages.Message{}, false, err
	}
	if incoming.Revision != expectedRevision+1 {
		return messages.Message{}, false, errors.New("reminder revision must advance by exactly one")
	}
	if incoming.UpdatedAtMs < existing.UpdatedAtMs {
		return messages.Message{}, false, errors.New("reminder updated_at_ms cannot move backwards")
	}
	if incoming.LastOccurrenceNo != existing.LastOccurrenceNo+1 {
		return messages.Message{}, false, errors.New("reminder fire must advance occurrence count by one")
	}
	msgStore := messages.NewStoreWithTables(s.ctx, s.q, s.d, s.t, owned.Agent, "")
	if _, ok, err := msgStore.ResolveMessage(&thread, incoming.AnchorMessageID, messages.Inbound, nil); err != nil {
		return messages.Message{}, false, err
	} else if !ok {
		return messages.Message{}, false, nil
	}
	if err := s.updateReminder(owned.Agent, incoming); err != nil {
		return messages.Message{}, false, err
	}
	saved, err := msgStore.SaveMessage(sysMsg)
	if err != nil {
		return messages.Message{}, false, err
	}
	return saved, true, nil
}

// ResolveReminderAnchor resolves the inbound human anchor message behind a fired reminder
// system message. Non-reminder messages return themselves.
func (s *Store) ResolveReminderAnchor(owner actor.Agent, msg messages.Message) (messages.Message, bool, error) {
	if msg.Metadata["system_message_kind"] != "reminder" {
		return msg, true, nil
	}
	reminderID, ok := msg.Metadata["reminder_id"].(string)
	if !ok || reminderID == "" {
		return messages.Message{}, false, nil
	}
	if _, err := CanonicalIDReference(reminderID); err != nil {
		return messages.Message{}, false, nil
	}
	owned, found, err := s.GetOwnedReminder(owner, actor.Thread(msg.ThreadID), reminderID)
	if err != nil || !found {
		return messages.Message{}, false, err
	}
	thread := owned.OwnerThread()
	msgStore := messages.NewStoreWithTables(s.ctx, s.q, s.d, s.t, owner, "")
	return msgStore.ResolveMessage(&thread, owned.Reminder.AnchorMessageID, messages.Inbound, nil)
}

func (s *Store) updateReminder(owner actor.Agent, r Reminder) error {
	return s.exec(`UPDATE `+s.t.Reminders+` SET title = ?, state = ?, next_fire_at_ms = ?, repeat_rule = ?,
		timezone = ?, revision = ?, last_occurrence_no = ?, updated_at_ms = ?, last_fired_at_ms = ?,
		canceled_at_ms = ? WHERE agent_id = ? AND reminder_id = ? AND owner_thread_id = ?`,
		r.Title, r.State, r.NextFireAtMs, r.RepeatRule, r.Timezone, r.Revision,
		r.LastOccurrenceNo, r.UpdatedAtMs, r.LastFiredAtMs, r.CanceledAtMs,
		owner, r.ReminderID, r.OwnerThreadID)
}

func scanOwnedReminder(rows *sql.Rows) (OwnedReminder, error) {
	var (
		agentID, reminderID, ownerThreadID, anchorMessageID, title, state, timezone sql.NullString
		repeatRule                                                                  sql.NullString
		nextFire, lastFired, canceled                                               sql.NullInt64
		revision, lastOcc, createdAt, updatedAt                                     int64
	)
	if err := rows.Scan(
		&agentID, &reminderID, &ownerThreadID, &anchorMessageID, &title, &state,
		&nextFire, &repeatRule, &timezone, &revision, &lastOcc, &createdAt, &updatedAt,
		&lastFired, &canceled,
	); err != nil {
		return OwnedReminder{}, err
	}
	if !agentID.Valid || agentID.String == "" {
		return OwnedReminder{}, errors.New("agent_id must be a non-empty string")
	}
	if !reminderID.Valid || reminderID.String == "" {
		return OwnedReminder{}, errors.New("reminder_id must be a non-empty string")
	}
	if !ownerThreadID.Valid || ownerThreadID.String == "" {
		return OwnedReminder{}, errors.New("owner_thread_id must be a non-empty string")
	}
	if !anchorMessageID.Valid || anchorMessageID.String == "" {
		return OwnedReminder{}, errors.New("anchor_message_id must be a non-empty string")
	}
	if !title.Valid || title.String == "" {
		return OwnedReminder{}, errors.New("title must be a non-empty string")
	}
	if !state.Valid || !ValidState(state.String) {
		return OwnedReminder{}, fmt.Errorf("invalid reminder.state: %q", state.String)
	}
	if !timezone.Valid || timezone.String == "" {
		return OwnedReminder{}, errors.New("timezone must be a non-empty string")
	}
	var repeatPtr *string
	if repeatRule.Valid {
		if repeatRule.String == "" {
			return OwnedReminder{}, errors.New("repeat_rule must be a non-empty string")
		}
		v := repeatRule.String
		repeatPtr = &v
	}
	r := Reminder{
		ReminderID:       reminderID.String,
		OwnerThreadID:    ownerThreadID.String,
		AnchorMessageID:  anchorMessageID.String,
		Title:            title.String,
		State:            state.String,
		NextFireAtMs:     nullInt64(nextFire),
		RepeatRule:       repeatPtr,
		Timezone:         timezone.String,
		Revision:         revision,
		LastOccurrenceNo: lastOcc,
		CreatedAtMs:      createdAt,
		UpdatedAtMs:      updatedAt,
		LastFiredAtMs:    nullInt64(lastFired),
		CanceledAtMs:     nullInt64(canceled),
	}
	if err := r.Validate(); err != nil {
		return OwnedReminder{}, err
	}
	return OwnedReminder{Agent: actor.Agent(agentID.String), Reminder: r}, nil
}

func oneOwned(rows *sql.Rows, err error) (OwnedReminder, bool, error) {
	if err != nil {
		return OwnedReminder{}, false, err
	}
	defer rows.Close()
	if !rows.Next() {
		return OwnedReminder{}, false, rows.Err()
	}
	v, err := scanOwnedReminder(rows)
	if err != nil {
		return OwnedReminder{}, false, err
	}
	return v, true, rows.Err()
}

func allOwned(rows *sql.Rows, err error) ([]OwnedReminder, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []OwnedReminder
	for rows.Next() {
		v, err := scanOwnedReminder(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

func placeholders(n int) string {
	return strings.TrimSuffix(strings.Repeat("?, ", n), ", ")
}

func nullInt64(v sql.NullInt64) *int64 {
	if !v.Valid {
		return nil
	}
	n := v.Int64
	return &n
}

func sameIntPtr(a, b *int64) bool {
	return (a == nil && b == nil) || (a != nil && b != nil && *a == *b)
}

func validateIdentityUnchanged(existing, incoming Reminder) error {
	if existing.ReminderID != incoming.ReminderID ||
		existing.OwnerThreadID != incoming.OwnerThreadID ||
		existing.AnchorMessageID != incoming.AnchorMessageID ||
		existing.Timezone != incoming.Timezone ||
		existing.CreatedAtMs != incoming.CreatedAtMs {
		return errors.New("reminder identity cannot change")
	}
	return nil
}
