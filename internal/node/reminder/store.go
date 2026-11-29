package reminder

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

const (
	StatusScheduled = "scheduled"
	StatusFired     = "fired"
	StatusCanceled  = "canceled"
)

// Reminder represents a durable scheduled, fired, or canceled reminder anchored to a conversation message.
type Reminder struct {
	ID               string `json:"id"`
	AgentID          string `json:"agentId"`
	ConversationID   string `json:"conversationId"`
	Target           string `json:"target"`
	AnchorMessageID  string `json:"anchorMessageId"`
	AnchorSenderID   string `json:"anchorSenderId,omitempty"`
	Title            string `json:"title"`
	Status           string `json:"status"` // scheduled | fired | canceled
	FireAt           int64  `json:"fireAt,omitempty"`
	RepeatRule       string `json:"repeatRule,omitempty"`
	Timezone         string `json:"timezone"`
	Revision         int64  `json:"revision"`
	LastOccurrenceNo int64  `json:"lastOccurrenceNo"`
	FiredAt          int64  `json:"firedAt,omitempty"`
	CanceledAt       int64  `json:"canceledAt,omitempty"`
	CreatedAt        int64  `json:"createdAt"`
	UpdatedAt        int64  `json:"updatedAt"`
}

// ScheduleRequest configures Store.Schedule.
type ScheduleRequest struct {
	AgentID             string
	ScopeConversationID string // non-empty in session mode; empty in dangerous_individual mode
	Title               string
	MessageID           string
	DelaySeconds        *int
	FireAt              string
	RepeatRule          string
	Timezone            string
}

// ListRequest configures Store.List.
type ListRequest struct {
	AgentID             string
	ScopeConversationID string
	All                 bool
	Statuses            []string
}

// SnoozeRequest configures Store.Snooze.
type SnoozeRequest struct {
	AgentID             string
	ScopeConversationID string
	ReminderID          string
	By                  string
}

// UpdateRequest configures Store.Update (exactly one of FireAt, InDuration, Cadence, or Title must be set).
type UpdateRequest struct {
	AgentID             string
	ScopeConversationID string
	ReminderID          string
	FireAt              *string
	InDuration          *string
	Cadence             *string
	Title               *string
}

// CancelRequest configures Store.Cancel.
type CancelRequest struct {
	AgentID             string
	ScopeConversationID string
	ReminderID          string
}

type convLockEntry struct {
	mu   sync.Mutex
	refs int
}

// AuditFunc emits 0.3 reminder.{scheduled,snoozed,updated,canceled,fired} audit events.
type AuditFunc func(ctx context.Context, eventName, agentID, convID string, payload map[string]any)

// Store owns durable reminder CRUD and optimistic revision transitions, sharing per-conversation
// locks with Scheduler so a reminder can never be mutated and fired simultaneously.
type Store struct {
	dbSrc     storage.DBSource
	convStore *conversation.Store
	clock     func() int64

	pokeFn  atomic.Pointer[func()]
	auditFn atomic.Pointer[AuditFunc]

	locksMu sync.Mutex
	locks   map[string]*convLockEntry
}

// NewStore creates a reminder Store backed by dbSrc and convStore.
func NewStore(dbSrc storage.DBSource, convStore *conversation.Store) *Store {
	return &Store{
		dbSrc:     dbSrc,
		convStore: convStore,
		clock:     func() int64 { return time.Now().UTC().UnixMilli() },
		locks:     make(map[string]*convLockEntry),
	}
}

// SetClock overrides the wall clock (milliseconds) for deterministic tests.
func (s *Store) SetClock(fn func() int64) {
	if fn != nil {
		s.clock = fn
	}
}

// SetPoke registers a callback invoked after reminder mutations to wake the frontier scheduler.
func (s *Store) SetPoke(fn func()) {
	if fn == nil {
		s.pokeFn.Store(nil)
		return
	}
	s.pokeFn.Store(&fn)
}

func (s *Store) poke() {
	if fn := s.pokeFn.Load(); fn != nil && *fn != nil {
		(*fn)()
	}
}

// SetAuditFunc registers a callback invoked on reminder lifecycle transitions.
func (s *Store) SetAuditFunc(fn AuditFunc) {
	if fn == nil {
		s.auditFn.Store(nil)
		return
	}
	s.auditFn.Store(&fn)
}

func (s *Store) publishAudit(ctx context.Context, eventName string, r Reminder) {
	fn := s.auditFn.Load()
	if fn == nil || *fn == nil {
		return
	}
	(*fn)(ctx, eventName, r.AgentID, r.ConversationID, map[string]any{
		"reminderId":       r.ID,
		"anchorMessageId":  r.AnchorMessageID,
		"title":            r.Title,
		"status":           r.Status,
		"fireAt":           r.FireAt,
		"repeatRule":       r.RepeatRule,
		"timezone":         r.Timezone,
		"revision":         r.Revision,
		"lastOccurrenceNo": r.LastOccurrenceNo,
	})
}

func (s *Store) nowMs() int64 {
	return s.clock()
}

func (s *Store) lockConv(convID string) func() {
	s.locksMu.Lock()
	entry, ok := s.locks[convID]
	if !ok {
		entry = &convLockEntry{}
		s.locks[convID] = entry
	}
	entry.refs++
	s.locksMu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		s.locksMu.Lock()
		entry.refs--
		if entry.refs == 0 && s.locks[convID] == entry {
			delete(s.locks, convID)
		}
		s.locksMu.Unlock()
	}
}

func (s *Store) db(ctx context.Context) (*storage.DB, error) {
	if s == nil || s.dbSrc == nil {
		return nil, errors.New("reminder: nil DBSource")
	}
	// Reminders share SQL joins and transactions with conversations/messages (e.g. List and
	// Scheduler.materializeOne via RecordSystemMessageWithTx), so both resolve via DBScopeConversation.
	return s.dbSrc.DB(storage.WithDBScope(ctx, storage.DBScopeConversation))
}

const reminderSelectCols = `id, agent_id, conversation_id, target, anchor_message_id, anchor_sender_id,
	title, status, fire_at, repeat_rule, tz, revision, last_occurrence_no, fired_at, canceled_at, created_at, updated_at`

func scanReminder(scanner interface{ Scan(...any) error }) (Reminder, error) {
	var r Reminder
	err := scanner.Scan(
		&r.ID, &r.AgentID, &r.ConversationID, &r.Target, &r.AnchorMessageID, &r.AnchorSenderID,
		&r.Title, &r.Status, &r.FireAt, &r.RepeatRule, &r.Timezone, &r.Revision, &r.LastOccurrenceNo,
		&r.FiredAt, &r.CanceledAt, &r.CreatedAt, &r.UpdatedAt,
	)
	return r, err
}

// CanonicalUUID validates and normalizes a full hyphenated UUID reference (0.3 canonical_id_reference).
func CanonicalUUID(raw string) (string, error) {
	return canonicalUUIDWithCode(raw, "REMINDER_NOT_FOUND")
}

func canonicalUUIDWithCode(raw, code string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", &conversation.CommandError{Code: code, Message: "id reference must be a non-empty string"}
	}
	parsed, err := uuid.Parse(trimmed)
	if err != nil {
		return "", &conversation.CommandError{Code: code, Message: "id reference must be a canonical full UUID"}
	}
	canon := parsed.String()
	if canon != strings.ToLower(trimmed) {
		return "", &conversation.CommandError{Code: code, Message: "full UUID references must use canonical hyphenated form"}
	}
	return canon, nil
}

// Schedule creates a new persistent reminder anchored to an inbound message in reach.
func (s *Store) Schedule(ctx context.Context, req ScheduleRequest) (*Reminder, error) {
	if err := ValidateTitle(req.Title); err != nil {
		return nil, err
	}
	anchorID, err := canonicalUUIDWithCode(req.MessageID, "REMINDER_ANCHOR_NOT_FOUND")
	if err != nil {
		return nil, err
	}

	nowMs := s.nowMs()
	sched, err := ResolveSchedule(nowMs, req.DelaySeconds, req.FireAt, req.RepeatRule, req.Timezone)
	if err != nil {
		return nil, err
	}

	anchor, conv, err := s.resolveAnchorInReach(ctx, req.AgentID, req.ScopeConversationID, anchorID)
	if err != nil {
		return nil, err
	}

	unlock := s.lockConv(conv.ID)
	defer unlock()

	// Recheck approval under the conversation lock in case review status changed concurrently.
	freshConv, err := s.convStore.GetConversation(ctx, req.AgentID, conv.ID)
	if err != nil {
		return nil, err
	}
	if freshConv == nil || freshConv.ReviewStatus != conversation.ReviewApproved {
		return nil, &conversation.CommandError{
			Code:    "REMINDER_ANCHOR_NOT_FOUND",
			Message: fmt.Sprintf("Reminder anchor was not found in reach: %s", anchorID),
		}
	}
	conv = freshConv

	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}
	displayTarget := conv.Target
	if proj, derr := s.convStore.DisplayTargetFor(ctx, *conv); derr == nil && proj != "" {
		displayTarget = proj
	}

	createdMs := s.nowMs()
	r := Reminder{
		ID:               uuid.NewV7().String(),
		AgentID:          req.AgentID,
		ConversationID:   conv.ID,
		Target:           displayTarget,
		AnchorMessageID:  anchor.ID,
		AnchorSenderID:   anchor.SenderID,
		Title:            req.Title,
		Status:           StatusScheduled,
		FireAt:           sched.NextFireAtMs,
		RepeatRule:       sched.RepeatRule,
		Timezone:         sched.Timezone,
		Revision:         1,
		LastOccurrenceNo: 0,
		CreatedAt:        createdMs,
		UpdatedAt:        createdMs,
	}
	if _, err := db.ExecContext(ctx,
		`INSERT INTO reminders (
			id, agent_id, conversation_id, target, anchor_message_id, anchor_sender_id,
			title, status, fire_at, repeat_rule, tz, revision, last_occurrence_no,
			fired_at, canceled_at, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		r.ID, r.AgentID, r.ConversationID, r.Target, r.AnchorMessageID, r.AnchorSenderID,
		r.Title, r.Status, r.FireAt, r.RepeatRule, r.Timezone, r.Revision, r.LastOccurrenceNo,
		r.FiredAt, r.CanceledAt, r.CreatedAt, r.UpdatedAt,
	); err != nil {
		return nil, err
	}

	s.poke()
	s.publishAudit(ctx, "reminder.scheduled", r)
	return &r, nil
}

// List returns reminders visible to the current agent/mode scope, dynamically resolved via conversation_id.
func (s *Store) List(ctx context.Context, req ListRequest) ([]Reminder, error) {
	statuses, err := normalizeListStatuses(req.All, req.Statuses)
	if err != nil {
		return nil, err
	}
	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}

	placeholders := make([]string, len(statuses))
	args := make([]any, 0, len(statuses)+2)
	args = append(args, req.AgentID)
	where := `r.agent_id = ? AND c.review_status = 'approved'`
	if req.ScopeConversationID != "" {
		where += ` AND r.conversation_id = ?`
		args = append(args, req.ScopeConversationID)
	}
	for i, st := range statuses {
		placeholders[i] = "?"
		args = append(args, st)
	}
	where += ` AND r.status IN (` + strings.Join(placeholders, ",") + `)`

	rows, err := db.QueryContext(ctx,
		`SELECT r.id, r.agent_id, r.conversation_id, r.target, r.anchor_message_id, r.anchor_sender_id,
		        r.title, r.status, r.fire_at, r.repeat_rule, r.tz, r.revision, r.last_occurrence_no,
		        r.fired_at, r.canceled_at, r.created_at, r.updated_at
		 FROM reminders r
		 JOIN conversations c ON c.id = r.conversation_id
		 WHERE `+where+`
		 ORDER BY r.updated_at DESC, r.id ASC`,
		args...,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Reminder
	for rows.Next() {
		r, scanErr := scanReminder(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// Snooze delays a scheduled reminder by `fire_at + by` or reschedules a one-time fired reminder
// to `now + by` (strict 0.3 parity: models/reminder.py:71-87).
func (s *Store) Snooze(ctx context.Context, req SnoozeRequest) (*Reminder, error) {
	remID, err := CanonicalUUID(req.ReminderID)
	if err != nil {
		return nil, err
	}
	durMs, _, err := ParseDuration(req.By)
	if err != nil {
		return nil, err
	}

	existing, err := s.findInReach(ctx, req.AgentID, req.ScopeConversationID, remID)
	if err != nil {
		return nil, err
	}
	unlock := s.lockConv(existing.ConversationID)
	defer unlock()

	if freshConv, cerr := s.convStore.GetConversation(ctx, req.AgentID, existing.ConversationID); cerr != nil {
		return nil, cerr
	} else if freshConv == nil || freshConv.ReviewStatus != conversation.ReviewApproved {
		return nil, &conversation.CommandError{
			Code:    "REMINDER_NOT_FOUND",
			Message: fmt.Sprintf("Reminder was not found in reach: %s", remID),
		}
	}

	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}
	cur, err := s.getByID(ctx, db, req.AgentID, existing.ConversationID, remID)
	if err != nil {
		return nil, err
	}
	if cur == nil {
		return nil, &conversation.CommandError{
			Code:    "REMINDER_NOT_FOUND",
			Message: fmt.Sprintf("Reminder was not found in reach: %s", remID),
		}
	}
	if cur.Status == StatusCanceled {
		return nil, &conversation.CommandError{
			Code:       "REMINDER_NOT_SCHEDULED",
			Message:    "a canceled reminder cannot be snoozed",
			NextAction: "Create a new Reminder if this Reminder is no longer reusable.",
		}
	}
	atMs := max(s.nowMs(), cur.UpdatedAt)
	var baseMs int64
	if cur.Status == StatusScheduled {
		baseMs = cur.FireAt
	} else {
		baseMs = atMs
	}
	if baseMs > math.MaxInt64-durMs {
		return nil, &conversation.CommandError{
			Code:    "REMINDER_TIME_REQUIRED",
			Message: "snooze duration exceeds representable timestamp range",
		}
	}
	updated := *cur
	updated.Status = StatusScheduled
	updated.FireAt = baseMs + durMs
	updated.CanceledAt = 0
	updated.Revision = cur.Revision + 1
	updated.UpdatedAt = atMs

	if err := s.commitTransition(ctx, db, cur.Revision, updated); err != nil {
		return nil, err
	}
	s.poke()
	s.publishAudit(ctx, "reminder.snoozed", updated)
	return &updated, nil
}

// Update modifies exactly one field (`--fire-at`, `--in`, `--cadence`/`--repeat`, or `--title`)
// on a scheduled reminder (0.3 commands.py:156-214 + reminder.py:129-190).
func (s *Store) Update(ctx context.Context, req UpdateRequest) (*Reminder, error) {
	remID, err := CanonicalUUID(req.ReminderID)
	if err != nil {
		return nil, err
	}
	provided := 0
	if req.FireAt != nil {
		provided++
	}
	if req.InDuration != nil {
		provided++
	}
	if req.Cadence != nil {
		provided++
	}
	if req.Title != nil {
		provided++
	}
	if provided != 1 {
		return nil, &conversation.CommandError{
			Code:    "REMINDER_UPDATE_FAILED",
			Message: "exactly one reminder update option must be provided",
		}
	}

	atMs := s.nowMs()
	var (
		newFireAt *int64
		newRule   *string
		newTitle  *string
	)
	switch {
	case req.Title != nil:
		if err := ValidateTitle(*req.Title); err != nil {
			return nil, err
		}
		t := *req.Title
		newTitle = &t
	case req.FireAt != nil:
		ms, err := ParseFireAt(*req.FireAt)
		if err != nil {
			return nil, err
		}
		if ms <= atMs {
			return nil, &conversation.CommandError{
				Code:    "REMINDER_UPDATE_FAILED",
				Message: "next_fire_at_ms must be in the future",
			}
		}
		newFireAt = &ms
	case req.InDuration != nil:
		durMs, _, err := ParseDuration(*req.InDuration)
		if err != nil {
			return nil, err
		}
		if atMs > math.MaxInt64-durMs {
			return nil, &conversation.CommandError{
				Code:    "REMINDER_UPDATE_FAILED",
				Message: "duration exceeds representable timestamp range",
			}
		}
		ms := atMs + durMs
		newFireAt = &ms
	case req.Cadence != nil:
		rec, err := ParseRepeatRule(*req.Cadence)
		if err != nil {
			return nil, err
		}
		rule := rec.Canonical
		newRule = &rule
	}

	existing, err := s.findInReach(ctx, req.AgentID, req.ScopeConversationID, remID)
	if err != nil {
		return nil, err
	}
	unlock := s.lockConv(existing.ConversationID)
	defer unlock()

	if freshConv, cerr := s.convStore.GetConversation(ctx, req.AgentID, existing.ConversationID); cerr != nil {
		return nil, cerr
	} else if freshConv == nil || freshConv.ReviewStatus != conversation.ReviewApproved {
		return nil, &conversation.CommandError{
			Code:    "REMINDER_NOT_FOUND",
			Message: fmt.Sprintf("Reminder was not found in reach: %s", remID),
		}
	}

	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}
	cur, err := s.getByID(ctx, db, req.AgentID, existing.ConversationID, remID)
	if err != nil {
		return nil, err
	}
	if cur == nil {
		return nil, &conversation.CommandError{
			Code:    "REMINDER_NOT_FOUND",
			Message: fmt.Sprintf("Reminder was not found in reach: %s", remID),
		}
	}
	if cur.Status != StatusScheduled {
		nextAction := "Create a new Reminder if follow-up is still needed."
		if cur.Status == StatusFired {
			nextAction = "Run `bcc reminder snooze` first, or create a new Reminder."
		}
		return nil, &conversation.CommandError{
			Code:       "REMINDER_UPDATE_FAILED",
			Message:    fmt.Sprintf("Only a scheduled Reminder can be updated; current state is %s.", cur.Status),
			NextAction: nextAction,
		}
	}

	commitAt := max(s.nowMs(), cur.UpdatedAt)
	updated := *cur
	switch {
	case newTitle != nil:
		updated.Title = *newTitle
	case newFireAt != nil:
		if *newFireAt <= commitAt {
			return nil, &conversation.CommandError{
				Code:    "REMINDER_UPDATE_FAILED",
				Message: "next_fire_at_ms must be in the future",
			}
		}
		updated.FireAt = *newFireAt
	case newRule != nil:
		updated.RepeatRule = *newRule
	}
	updated.Revision = cur.Revision + 1
	updated.UpdatedAt = commitAt

	if err := s.commitTransition(ctx, db, cur.Revision, updated); err != nil {
		return nil, err
	}
	s.poke()
	s.publishAudit(ctx, "reminder.updated", updated)
	return &updated, nil
}

// Cancel transitions a scheduled reminder into canceled state.
func (s *Store) Cancel(ctx context.Context, req CancelRequest) (*Reminder, error) {
	remID, err := CanonicalUUID(req.ReminderID)
	if err != nil {
		return nil, err
	}
	existing, err := s.findInReach(ctx, req.AgentID, req.ScopeConversationID, remID)
	if err != nil {
		return nil, err
	}
	unlock := s.lockConv(existing.ConversationID)
	defer unlock()

	if freshConv, cerr := s.convStore.GetConversation(ctx, req.AgentID, existing.ConversationID); cerr != nil {
		return nil, cerr
	} else if freshConv == nil || freshConv.ReviewStatus != conversation.ReviewApproved {
		return nil, &conversation.CommandError{
			Code:    "REMINDER_NOT_FOUND",
			Message: fmt.Sprintf("Reminder was not found in reach: %s", remID),
		}
	}

	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}
	cur, err := s.getByID(ctx, db, req.AgentID, existing.ConversationID, remID)
	if err != nil {
		return nil, err
	}
	if cur == nil {
		return nil, &conversation.CommandError{
			Code:    "REMINDER_NOT_FOUND",
			Message: fmt.Sprintf("Reminder was not found in reach: %s", remID),
		}
	}
	if cur.Status != StatusScheduled {
		return nil, &conversation.CommandError{
			Code:    "REMINDER_NOT_SCHEDULED",
			Message: fmt.Sprintf("Only a scheduled Reminder can be canceled; current state is %s.", cur.Status),
		}
	}

	atMs := max(s.nowMs(), cur.UpdatedAt)
	updated := *cur
	updated.Status = StatusCanceled
	updated.FireAt = 0
	updated.CanceledAt = atMs
	updated.Revision = cur.Revision + 1
	updated.UpdatedAt = atMs

	if err := s.commitTransition(ctx, db, cur.Revision, updated); err != nil {
		return nil, err
	}
	s.poke()
	s.publishAudit(ctx, "reminder.canceled", updated)
	return &updated, nil
}

// ResolveAnchor resolves the original inbound anchor message (with ProviderMsgID) for a fired
// reminder system message (0.3 scheduler.py:79-108). For non-reminder messages, returns msg itself.
func (s *Store) ResolveAnchor(ctx context.Context, agentID string, msg conversation.Message) (*conversation.Message, error) {
	if kind, _ := msg.Metadata["system_message_kind"].(string); kind != "reminder" {
		cp := msg
		return &cp, nil
	}
	remID, _ := msg.Metadata["reminder_id"].(string)
	if strings.TrimSpace(remID) == "" {
		return nil, nil
	}
	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}
	r, err := s.getByID(ctx, db, agentID, msg.ConversationID, remID)
	if err != nil || r == nil {
		return nil, err
	}
	anchor, err := s.convStore.GetMessage(ctx, agentID, r.AnchorMessageID)
	if err != nil || anchor == nil || anchor.IsOutbound || anchor.ConversationID != r.ConversationID {
		return nil, err
	}
	return anchor, nil
}

// RenderFireBody formats the fired reminder system message body matching 0.3 render_reminder_fire_body.
func RenderFireBody(r Reminder, target string, nextFireAtMs int64) string {
	quotedTitle, _ := json.Marshal(r.Title)
	shortID := r.ID
	if len(shortID) > 8 {
		shortID = shortID[:8]
	}
	prefix := fmt.Sprintf("🔔 Reminder #%s", shortID)
	if r.RepeatRule == "" {
		return fmt.Sprintf("%s (one-time) — %s — %s", prefix, target, string(quotedTitle))
	}
	return fmt.Sprintf("%s (recurring · %s) — %s — %s\nNext iteration: %s",
		prefix, r.RepeatRule, target, string(quotedTitle), FormatUTCTimestamp(nextFireAtMs))
}

func (s *Store) resolveAnchorInReach(ctx context.Context, agentID, scopeConvID, messageID string) (*conversation.Message, *conversation.Conversation, error) {
	msg, err := s.convStore.GetMessage(ctx, agentID, messageID)
	if err != nil {
		return nil, nil, err
	}
	if msg == nil || msg.IsOutbound {
		return nil, nil, &conversation.CommandError{
			Code:    "REMINDER_ANCHOR_NOT_FOUND",
			Message: fmt.Sprintf("Reminder anchor was not found in reach: %s", messageID),
		}
	}
	if scopeConvID != "" && msg.ConversationID != scopeConvID {
		return nil, nil, &conversation.CommandError{
			Code:    "REMINDER_ANCHOR_NOT_FOUND",
			Message: fmt.Sprintf("Reminder anchor was not found in reach: %s", messageID),
		}
	}
	conv, err := s.convStore.GetConversation(ctx, agentID, msg.ConversationID)
	if err != nil {
		return nil, nil, err
	}
	if conv == nil || conv.ReviewStatus != conversation.ReviewApproved {
		return nil, nil, &conversation.CommandError{
			Code:    "REMINDER_ANCHOR_NOT_FOUND",
			Message: fmt.Sprintf("Reminder anchor was not found in reach: %s", messageID),
		}
	}
	return msg, conv, nil
}

func (s *Store) findInReach(ctx context.Context, agentID, scopeConvID, reminderID string) (*Reminder, error) {
	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}
	var row *sql.Row
	if scopeConvID != "" {
		row = db.QueryRowContext(ctx,
			`SELECT r.id, r.agent_id, r.conversation_id, r.target, r.anchor_message_id, r.anchor_sender_id,
			        r.title, r.status, r.fire_at, r.repeat_rule, r.tz, r.revision, r.last_occurrence_no,
			        r.fired_at, r.canceled_at, r.created_at, r.updated_at
			 FROM reminders r
			 JOIN conversations c ON c.id = r.conversation_id
			 WHERE r.agent_id = ? AND r.conversation_id = ? AND r.id = ? AND c.review_status = 'approved'`,
			agentID, scopeConvID, reminderID,
		)
	} else {
		row = db.QueryRowContext(ctx,
			`SELECT r.id, r.agent_id, r.conversation_id, r.target, r.anchor_message_id, r.anchor_sender_id,
			        r.title, r.status, r.fire_at, r.repeat_rule, r.tz, r.revision, r.last_occurrence_no,
			        r.fired_at, r.canceled_at, r.created_at, r.updated_at
			 FROM reminders r
			 JOIN conversations c ON c.id = r.conversation_id
			 WHERE r.agent_id = ? AND r.id = ? AND c.review_status = 'approved'`,
			agentID, reminderID,
		)
	}
	r, err := scanReminder(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, &conversation.CommandError{
			Code:    "REMINDER_NOT_FOUND",
			Message: fmt.Sprintf("Reminder was not found in reach: %s", reminderID),
		}
	}
	if err != nil {
		return nil, err
	}
	return &r, nil
}

func (s *Store) getByID(ctx context.Context, db *storage.DB, agentID, convID, reminderID string) (*Reminder, error) {
	row := db.QueryRowContext(ctx,
		`SELECT `+reminderSelectCols+` FROM reminders WHERE agent_id = ? AND conversation_id = ? AND id = ?`,
		agentID, convID, reminderID,
	)
	r, err := scanReminder(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &r, nil
}

func (s *Store) commitTransition(ctx context.Context, db *storage.DB, expectedRevision int64, r Reminder) error {
	res, err := db.ExecContext(ctx,
		`UPDATE reminders SET
			title = ?, status = ?, fire_at = ?, repeat_rule = ?, tz = ?,
			revision = ?, last_occurrence_no = ?, fired_at = ?, canceled_at = ?, updated_at = ?
		 WHERE id = ? AND agent_id = ? AND revision = ?`,
		r.Title, r.Status, r.FireAt, r.RepeatRule, r.Timezone,
		r.Revision, r.LastOccurrenceNo, r.FiredAt, r.CanceledAt, r.UpdatedAt,
		r.ID, r.AgentID, expectedRevision,
	)
	if err != nil {
		return err
	}
	if n, raErr := res.RowsAffected(); raErr == nil && n == 0 {
		return &conversation.CommandError{
			Code:    "REMINDER_CONFLICT",
			Message: fmt.Sprintf("reminder %s was modified concurrently", r.ID),
		}
	}
	return nil
}

func (s *Store) commitTransitionTx(ctx context.Context, db *storage.DB, tx *sql.Tx, expectedRevision int64, r Reminder) error {
	query := db.Rebind(
		`UPDATE reminders SET
			title = ?, status = ?, fire_at = ?, repeat_rule = ?, tz = ?,
			revision = ?, last_occurrence_no = ?, fired_at = ?, canceled_at = ?, updated_at = ?
		 WHERE id = ? AND agent_id = ? AND revision = ?`,
	)
	res, err := tx.ExecContext(ctx, query,
		r.Title, r.Status, r.FireAt, r.RepeatRule, r.Timezone,
		r.Revision, r.LastOccurrenceNo, r.FiredAt, r.CanceledAt, r.UpdatedAt,
		r.ID, r.AgentID, expectedRevision,
	)
	if err != nil {
		return err
	}
	if n, raErr := res.RowsAffected(); raErr == nil && n == 0 {
		return &conversation.CommandError{
			Code:    "REMINDER_CONFLICT",
			Message: fmt.Sprintf("reminder %s was modified concurrently", r.ID),
		}
	}
	return nil
}

func (s *Store) nextScheduled(ctx context.Context) (*Reminder, error) {
	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}
	row := db.QueryRowContext(ctx,
		`SELECT `+reminderSelectCols+` FROM reminders
		 WHERE status = ? AND fire_at > 0
		 ORDER BY fire_at ASC, id ASC LIMIT 1`,
		StatusScheduled,
	)
	r, err := scanReminder(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &r, nil
}

func (s *Store) listDue(ctx context.Context, nowMs int64, limit int) ([]Reminder, error) {
	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx,
		`SELECT `+reminderSelectCols+` FROM reminders
		 WHERE status = ? AND fire_at > 0 AND fire_at <= ?
		 ORDER BY fire_at ASC, id ASC LIMIT ?`,
		StatusScheduled, nowMs, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Reminder
	for rows.Next() {
		r, scanErr := scanReminder(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func normalizeListStatuses(includeAll bool, raw []string) ([]string, error) {
	if len(raw) == 0 {
		if includeAll {
			return []string{StatusScheduled, StatusFired, StatusCanceled}, nil
		}
		return []string{StatusScheduled, StatusFired}, nil
	}
	var out []string
	for _, entry := range raw {
		for part := range strings.SplitSeq(entry, ",") {
			st := strings.ToLower(strings.TrimSpace(part))
			if st == "" {
				continue
			}
			switch st {
			case StatusScheduled, StatusFired, StatusCanceled:
				if !slices.Contains(out, st) {
					out = append(out, st)
				}
			default:
				return nil, &conversation.CommandError{
					Code:    "INVALID_STATUS",
					Message: fmt.Sprintf("invalid reminder status: %q (expected scheduled, fired, or canceled)", part),
				}
			}
		}
	}
	if len(out) == 0 {
		return nil, &conversation.CommandError{
			Code:    "INVALID_STATUS",
			Message: "status filter must specify at least one valid status",
		}
	}
	return out, nil
}
