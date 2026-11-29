package reminder

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bcc"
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
	FireAtSet           bool
	RepeatRule          string
	RepeatRuleSet       bool
	Timezone            string
	TimezoneSet         bool
	EvaluatedAtMs       int64
}

// ListRequest configures Store.List.
type ListRequest struct {
	AgentID             string
	ScopeConversationID string
	All                 bool
	Statuses            []string
	StatusSet           bool
}

// SnoozeRequest configures Store.Snooze.
type SnoozeRequest struct {
	AgentID             string
	ScopeConversationID string
	ReminderID          string
	By                  string
	EvaluatedAtMs       int64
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
	EvaluatedAtMs       int64
}

// CancelRequest configures Store.Cancel.
type CancelRequest struct {
	AgentID             string
	ScopeConversationID string
	ReminderID          string
	EvaluatedAtMs       int64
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

type auditExtra struct {
	state          string
	anchor         *conversation.Message
	conv           *conversation.Conversation
	scheduledForMs int64
	messageID      string
	errorKind      string
	errorMessage   string
}

func (s *Store) publishAudit(ctx context.Context, eventName string, r Reminder, extra auditExtra) {
	fn := s.auditFn.Load()
	if fn == nil || *fn == nil {
		return
	}
	state := extra.state
	if state == "" {
		state = "completed"
	}
	var nextFire any
	if r.FireAt > 0 {
		nextFire = r.FireAt
	}
	var repeatRule any
	if r.RepeatRule != "" {
		repeatRule = r.RepeatRule
	}
	var lastFired any
	if r.FiredAt > 0 {
		lastFired = r.FiredAt
	}
	var target, targetKind, targetName, channelID, channelSessionID any
	if extra.conv != nil {
		if extra.conv.Target != "" {
			target = extra.conv.Target
		}
		if extra.conv.Kind != "" {
			targetKind = extra.conv.Kind
		}
		if extra.conv.DisplayName != "" {
			targetName = extra.conv.DisplayName
		}
		if extra.conv.ChannelID != "" {
			channelID = extra.conv.ChannelID
		}
		if extra.conv.ID != "" {
			channelSessionID = extra.conv.ID
		}
	}
	if extra.anchor != nil && extra.anchor.Target != "" && target == nil {
		target = extra.anchor.Target
	}
	if target == nil && r.Target != "" {
		target = r.Target
	}
	meta := map[string]any{
		"reminder_id":       r.ID,
		"title":             r.Title,
		"state":             r.Status,
		"next_fire_at_ms":   nextFire,
		"repeat_rule":       repeatRule,
		"timezone":          r.Timezone,
		"revision":          r.Revision,
		"last_fired_at_ms":  lastFired,
		"anchor_message_id": r.AnchorMessageID,
		"target":            target,
		"target_kind":       targetKind,
		"target_name":       targetName,
	}
	if extra.scheduledForMs > 0 {
		meta["scheduled_for_ms"] = extra.scheduledForMs
	}
	correlation := map[string]any{
		"node_id":   r.AgentID,
		"thread_id": r.ConversationID,
	}
	if channelID != nil {
		correlation["channel"] = channelID
	}
	if channelSessionID != nil {
		correlation["channel_session_id"] = channelSessionID
	}
	payload := map[string]any{
		"event_name":       eventName,
		"state":            state,
		"reminderId":       r.ID,
		"anchorMessageId":  r.AnchorMessageID,
		"title":            r.Title,
		"status":           r.Status,
		"fireAt":           r.FireAt,
		"repeatRule":       r.RepeatRule,
		"timezone":         r.Timezone,
		"revision":         r.Revision,
		"lastOccurrenceNo": r.LastOccurrenceNo,
		"lastFiredAtMs":    lastFired,
		"target":           target,
		"targetKind":       targetKind,
		"targetName":       targetName,
		"channel":          channelID,
		"channelSessionId": channelSessionID,
		"correlation":      correlation,
		"metadata":         meta,
	}
	if extra.scheduledForMs > 0 {
		payload["scheduledForMs"] = extra.scheduledForMs
	}
	if extra.messageID != "" {
		payload["messageId"] = extra.messageID
	}
	if extra.errorKind != "" {
		payload["errorKind"] = extra.errorKind
	}
	if extra.errorMessage != "" {
		payload["errorMessage"] = extra.errorMessage
	}
	(*fn)(ctx, eventName, r.AgentID, r.ConversationID, payload)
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
	// Match 0.3 reminder.py:262-270 (F20): reject leading/trailing whitespace instead of trimming.
	if raw == "" {
		return "", &conversation.CommandError{Code: code, Message: "id reference must be a non-empty string"}
	}
	parsed, err := uuid.Parse(raw)
	if err != nil {
		return "", &conversation.CommandError{Code: code, Message: "id reference must be a canonical full UUID"}
	}
	canon := parsed.String()
	if canon != strings.ToLower(raw) {
		return "", &conversation.CommandError{Code: code, Message: "full UUID references must use canonical hyphenated form"}
	}
	return canon, nil
}

// Schedule creates a new persistent reminder anchored to an inbound message in reach.
func (s *Store) Schedule(ctx context.Context, req ScheduleRequest) (*Reminder, error) {
	if err := ValidateTitle(req.Title); err != nil {
		return nil, err
	}
	if req.MessageID == "" {
		return nil, &conversation.CommandError{
			Code:    "REMINDER_ANCHOR_REQUIRED",
			Message: "Reminder --message-id is required.",
		}
	}
	anchorID, err := canonicalUUIDWithCode(req.MessageID, "REMINDER_ANCHOR_NOT_FOUND")
	if err != nil {
		return nil, err
	}
	// Distinguish explicit empty strings from omitted optional flags (0.3 dispatch.py:119-185, F20).
	if req.FireAtSet && req.FireAt == "" {
		return nil, &conversation.CommandError{
			Code:    "REMINDER_TIME_REQUIRED",
			Message: "--fire-at must be a non-empty ISO-8601 timestamp.",
		}
	}
	if req.RepeatRuleSet && req.RepeatRule == "" {
		return nil, &conversation.CommandError{
			Code:    "REMINDER_REPEAT_INVALID",
			Message: "--repeat must be a non-empty recurrence rule.",
		}
	}
	if req.TimezoneSet && req.Timezone == "" {
		return nil, &conversation.CommandError{
			Code:    "REMINDER_TIMEZONE_INVALID",
			Message: "--tz must be a non-empty IANA timezone.",
		}
	}

	evaluatedAtMs := req.EvaluatedAtMs
	if evaluatedAtMs <= 0 {
		evaluatedAtMs = s.nowMs()
	}
	sched, err := ResolveSchedule(evaluatedAtMs, req.DelaySeconds, req.FireAt, req.RepeatRule, req.Timezone)
	if err != nil {
		return nil, err
	}

	anchor, conv, err := s.resolveAnchorInReach(ctx, req.AgentID, req.ScopeConversationID, anchorID)
	if err != nil {
		return nil, err
	}

	var r Reminder
	var auditConv *conversation.Conversation
	err = func() error {
		unlock := s.lockConv(conv.ID)
		defer unlock()

		// Recheck approval under the conversation lock in case review status changed concurrently.
		freshConv, err := s.convStore.GetConversation(ctx, req.AgentID, conv.ID)
		if err != nil {
			return err
		}
		if freshConv == nil || (req.ScopeConversationID == "" && freshConv.ReviewStatus != conversation.ReviewApproved) {
			return &conversation.CommandError{
				Code:    "REMINDER_ANCHOR_NOT_FOUND",
				Message: fmt.Sprintf("Reminder anchor was not found in reach: %s", anchorID),
			}
		}
		conv = freshConv
		auditConv = freshConv

		db, err := s.db(ctx)
		if err != nil {
			return err
		}
		displayTarget := conv.Target
		if proj, derr := s.convStore.DisplayTargetFor(ctx, *conv); derr == nil && proj != "" {
			displayTarget = proj
		}

		createdMs := s.nowMs()
		r = Reminder{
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
			return err
		}
		return nil
	}()
	if err != nil {
		return nil, err
	}

	s.poke()
	s.publishAudit(ctx, "reminder.scheduled", r, auditExtra{anchor: anchor, conv: auditConv})
	return &r, nil
}

// List returns reminders visible to the current agent/mode scope, ordered per reachable thread
// in thread_id ASC order and updated_at DESC, id ASC within each thread (0.3 commands.py:113-118, F24).
func (s *Store) List(ctx context.Context, req ListRequest) ([]Reminder, error) {
	statuses, err := normalizeListStatuses(req.All, req.Statuses, req.StatusSet)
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
	where := `r.agent_id = ?`
	if req.ScopeConversationID != "" {
		where += ` AND r.conversation_id = ?`
		args = append(args, req.ScopeConversationID)
	} else {
		where += ` AND c.review_status = 'approved'`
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
		 ORDER BY r.conversation_id ASC, r.updated_at DESC, r.id ASC`,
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
// to `evaluated_at_ms + by` (strict 0.3 parity: models/reminder.py:71-87, F20/F21).
func (s *Store) Snooze(ctx context.Context, req SnoozeRequest) (*Reminder, error) {
	evaluatedAtMs := req.EvaluatedAtMs
	if evaluatedAtMs <= 0 {
		evaluatedAtMs = s.nowMs()
	}
	remID, err := CanonicalUUID(req.ReminderID)
	if err != nil {
		return nil, err
	}
	if req.By == "" {
		return nil, &conversation.CommandError{
			Code:    "INVALID_COMMAND",
			Message: "Reminder snooze requires --by <duration>.",
		}
	}
	durMs, _, err := ParseDuration(req.By)
	if err != nil {
		return nil, &conversation.CommandError{
			Code:    "INVALID_COMMAND",
			Message: err.Error(),
		}
	}

	existing, err := s.findInReach(ctx, req.AgentID, req.ScopeConversationID, remID)
	if err != nil {
		return nil, err
	}

	var updated Reminder
	var anchor *conversation.Message
	var conv *conversation.Conversation
	err = func() error {
		unlock := s.lockConv(existing.ConversationID)
		defer unlock()

		freshConv, cerr := s.convStore.GetConversation(ctx, req.AgentID, existing.ConversationID)
		if cerr != nil {
			return cerr
		}
		if freshConv == nil || (req.ScopeConversationID == "" && freshConv.ReviewStatus != conversation.ReviewApproved) {
			return &conversation.CommandError{
				Code:    "REMINDER_NOT_FOUND",
				Message: fmt.Sprintf("Reminder was not found in reach: %s", remID),
			}
		}
		conv = freshConv

		db, err := s.db(ctx)
		if err != nil {
			return err
		}
		cur, err := s.getByID(ctx, db, req.AgentID, existing.ConversationID, remID)
		if err != nil {
			return err
		}
		if cur == nil {
			return &conversation.CommandError{
				Code:    "REMINDER_NOT_FOUND",
				Message: fmt.Sprintf("Reminder was not found in reach: %s", remID),
			}
		}
		if cur.Status == StatusCanceled {
			return &conversation.CommandError{
				Code:       "REMINDER_NOT_SCHEDULED",
				Message:    "a canceled reminder cannot be snoozed",
				NextAction: "Create a new Reminder if this Reminder is no longer reusable.",
			}
		}
		// Match 0.3 models/reminder.py:9-11 (F21): reject backwards transition time instead of clamping.
		if evaluatedAtMs < cur.UpdatedAt {
			return &conversation.CommandError{
				Code:    "REMINDER_NOT_SCHEDULED",
				Message: "reminder transition time cannot move backwards",
			}
		}
		var baseMs int64
		if cur.Status == StatusScheduled {
			baseMs = cur.FireAt
		} else {
			baseMs = evaluatedAtMs
		}
		if baseMs > math.MaxInt64-durMs {
			return &conversation.CommandError{
				Code:    "REMINDER_NOT_SCHEDULED",
				Message: "snooze duration exceeds representable timestamp range",
			}
		}
		anchor, err = s.convStore.GetMessage(ctx, req.AgentID, cur.AnchorMessageID)
		if err != nil {
			return err
		}
		updated = *cur
		updated.Status = StatusScheduled
		updated.FireAt = baseMs + durMs
		updated.CanceledAt = 0
		updated.Revision = cur.Revision + 1
		updated.UpdatedAt = evaluatedAtMs

		return s.commitTransition(ctx, db, cur.Revision, updated)
	}()
	if err != nil {
		return nil, err
	}

	s.poke()
	s.publishAudit(ctx, "reminder.snoozed", updated, auditExtra{anchor: anchor, conv: conv})
	return &updated, nil
}

// Update modifies exactly one field (`--fire-at`, `--in`, `--cadence`, or `--title`)
// on a scheduled reminder (0.3 commands.py:156-214 + reminder.py:129-190, F20/F21).
func (s *Store) Update(ctx context.Context, req UpdateRequest) (*Reminder, error) {
	evaluatedAtMs := req.EvaluatedAtMs
	if evaluatedAtMs <= 0 {
		evaluatedAtMs = s.nowMs()
	}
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

	var (
		newFireAt *int64
		newRule   *string
		newTitle  *string
	)
	switch {
	case req.Title != nil:
		if err := ValidateTitle(*req.Title); err != nil {
			return nil, &conversation.CommandError{
				Code:    "REMINDER_UPDATE_FAILED",
				Message: err.Error(),
			}
		}
		t := *req.Title
		newTitle = &t
	case req.FireAt != nil:
		if *req.FireAt == "" {
			return nil, &conversation.CommandError{
				Code:    "REMINDER_UPDATE_FAILED",
				Message: "Reminder update fire_at must be non-empty text.",
			}
		}
		ms, err := ParseFireAt(*req.FireAt)
		if err != nil {
			return nil, &conversation.CommandError{
				Code:    "REMINDER_UPDATE_FAILED",
				Message: err.Error(),
			}
		}
		if ms <= evaluatedAtMs {
			return nil, &conversation.CommandError{
				Code:    "REMINDER_UPDATE_FAILED",
				Message: "next_fire_at_ms must be in the future",
			}
		}
		newFireAt = &ms
	case req.InDuration != nil:
		if *req.InDuration == "" {
			return nil, &conversation.CommandError{
				Code:    "REMINDER_UPDATE_FAILED",
				Message: "Reminder update in must be non-empty text.",
			}
		}
		durMs, _, err := ParseDuration(*req.InDuration)
		if err != nil {
			return nil, &conversation.CommandError{
				Code:    "REMINDER_UPDATE_FAILED",
				Message: err.Error(),
			}
		}
		if evaluatedAtMs > math.MaxInt64-durMs {
			return nil, &conversation.CommandError{
				Code:    "REMINDER_UPDATE_FAILED",
				Message: "duration exceeds representable timestamp range",
			}
		}
		ms := evaluatedAtMs + durMs
		newFireAt = &ms
	case req.Cadence != nil:
		if *req.Cadence == "" {
			return nil, &conversation.CommandError{
				Code:    "REMINDER_UPDATE_FAILED",
				Message: "Reminder update cadence must be non-empty text.",
			}
		}
		rec, err := ParseRepeatRule(*req.Cadence)
		if err != nil {
			return nil, &conversation.CommandError{
				Code:    "REMINDER_REPEAT_INVALID",
				Message: err.Error(),
			}
		}
		rule := rec.Canonical
		newRule = &rule
	}

	existing, err := s.findInReach(ctx, req.AgentID, req.ScopeConversationID, remID)
	if err != nil {
		return nil, err
	}

	var updated Reminder
	var anchor *conversation.Message
	var conv *conversation.Conversation
	err = func() error {
		unlock := s.lockConv(existing.ConversationID)
		defer unlock()

		freshConv, cerr := s.convStore.GetConversation(ctx, req.AgentID, existing.ConversationID)
		if cerr != nil {
			return cerr
		}
		if freshConv == nil || (req.ScopeConversationID == "" && freshConv.ReviewStatus != conversation.ReviewApproved) {
			return &conversation.CommandError{
				Code:    "REMINDER_NOT_FOUND",
				Message: fmt.Sprintf("Reminder was not found in reach: %s", remID),
			}
		}
		conv = freshConv

		db, err := s.db(ctx)
		if err != nil {
			return err
		}
		cur, err := s.getByID(ctx, db, req.AgentID, existing.ConversationID, remID)
		if err != nil {
			return err
		}
		if cur == nil {
			return &conversation.CommandError{
				Code:    "REMINDER_NOT_FOUND",
				Message: fmt.Sprintf("Reminder was not found in reach: %s", remID),
			}
		}
		if cur.Status != StatusScheduled {
			nextAction := "Create a new Reminder if follow-up is still needed."
			if cur.Status == StatusFired {
				nextAction = "Run `bcc reminder snooze` first, or create a new Reminder."
			}
			return &conversation.CommandError{
				Code:       "REMINDER_UPDATE_FAILED",
				Message:    fmt.Sprintf("Only a scheduled Reminder can be updated; current state is %s.", cur.Status),
				NextAction: nextAction,
			}
		}
		// Match 0.3 models/reminder.py:9-11 & commands.py:180-194 (F21): evaluate against request
		// arrival time and reject backwards transition time instead of re-reading clock/clamping.
		if evaluatedAtMs < cur.UpdatedAt {
			return &conversation.CommandError{
				Code:    "REMINDER_UPDATE_FAILED",
				Message: "reminder transition time cannot move backwards",
			}
		}

		anchor, err = s.convStore.GetMessage(ctx, req.AgentID, cur.AnchorMessageID)
		if err != nil {
			return err
		}

		updated = *cur
		switch {
		case newTitle != nil:
			updated.Title = *newTitle
		case newFireAt != nil:
			updated.FireAt = *newFireAt
		case newRule != nil:
			updated.RepeatRule = *newRule
		}
		updated.Revision = cur.Revision + 1
		updated.UpdatedAt = evaluatedAtMs

		return s.commitTransition(ctx, db, cur.Revision, updated)
	}()
	if err != nil {
		return nil, err
	}

	s.poke()
	s.publishAudit(ctx, "reminder.updated", updated, auditExtra{anchor: anchor, conv: conv})
	return &updated, nil
}

// Cancel transitions a scheduled reminder into canceled state.
func (s *Store) Cancel(ctx context.Context, req CancelRequest) (*Reminder, error) {
	evaluatedAtMs := req.EvaluatedAtMs
	if evaluatedAtMs <= 0 {
		evaluatedAtMs = s.nowMs()
	}
	remID, err := CanonicalUUID(req.ReminderID)
	if err != nil {
		return nil, err
	}
	existing, err := s.findInReach(ctx, req.AgentID, req.ScopeConversationID, remID)
	if err != nil {
		return nil, err
	}

	var updated Reminder
	var anchor *conversation.Message
	var conv *conversation.Conversation
	err = func() error {
		unlock := s.lockConv(existing.ConversationID)
		defer unlock()

		freshConv, cerr := s.convStore.GetConversation(ctx, req.AgentID, existing.ConversationID)
		if cerr != nil {
			return cerr
		}
		if freshConv == nil || (req.ScopeConversationID == "" && freshConv.ReviewStatus != conversation.ReviewApproved) {
			return &conversation.CommandError{
				Code:    "REMINDER_NOT_FOUND",
				Message: fmt.Sprintf("Reminder was not found in reach: %s", remID),
			}
		}
		conv = freshConv

		db, err := s.db(ctx)
		if err != nil {
			return err
		}
		cur, err := s.getByID(ctx, db, req.AgentID, existing.ConversationID, remID)
		if err != nil {
			return err
		}
		if cur == nil {
			return &conversation.CommandError{
				Code:    "REMINDER_NOT_FOUND",
				Message: fmt.Sprintf("Reminder was not found in reach: %s", remID),
			}
		}
		if cur.Status != StatusScheduled {
			return &conversation.CommandError{
				Code:    "REMINDER_NOT_SCHEDULED",
				Message: fmt.Sprintf("Only a scheduled Reminder can be canceled; current state is %s.", cur.Status),
			}
		}
		// Match 0.3 models/reminder.py:9-11 (F21): reject backwards transition time.
		if evaluatedAtMs < cur.UpdatedAt {
			return &conversation.CommandError{
				Code:    "REMINDER_NOT_SCHEDULED",
				Message: "reminder transition time cannot move backwards",
			}
		}

		anchor, err = s.convStore.GetMessage(ctx, req.AgentID, cur.AnchorMessageID)
		if err != nil {
			return err
		}

		updated = *cur
		updated.Status = StatusCanceled
		updated.FireAt = 0
		updated.CanceledAt = evaluatedAtMs
		updated.Revision = cur.Revision + 1
		updated.UpdatedAt = evaluatedAtMs

		return s.commitTransition(ctx, db, cur.Revision, updated)
	}()
	if err != nil {
		return nil, err
	}

	s.poke()
	s.publishAudit(ctx, "reminder.canceled", updated, auditExtra{anchor: anchor, conv: conv})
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

// RenderFireBody formats the fired reminder system message body matching 0.3 render_reminder_fire_body
// using ensure_ascii=False JSON quoting without HTML escaping (F25).
func RenderFireBody(r Reminder, target string, nextFireAtMs int64) string {
	quotedTitle := bcc.QuoteJSONString(r.Title)
	shortID := r.ID
	if len(shortID) > 8 {
		shortID = shortID[:8]
	}
	prefix := fmt.Sprintf("🔔 Reminder #%s", shortID)
	if r.RepeatRule == "" {
		return fmt.Sprintf("%s (one-time) — %s — %s", prefix, target, quotedTitle)
	}
	return fmt.Sprintf("%s (recurring · %s) — %s — %s\nNext iteration: %s",
		prefix, r.RepeatRule, target, quotedTitle, FormatUTCTimestamp(nextFireAtMs))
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
	if conv == nil || (scopeConvID == "" && conv.ReviewStatus != conversation.ReviewApproved) {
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
			 WHERE r.agent_id = ? AND r.conversation_id = ? AND r.id = ?`,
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
	// Match 0.3 repository.py:242-255 (F24): tie-break by agent_id then reminder_id.
	row := db.QueryRowContext(ctx,
		`SELECT `+reminderSelectCols+` FROM reminders
		 WHERE status = ? AND fire_at > 0
		 ORDER BY fire_at ASC, agent_id ASC, id ASC LIMIT 1`,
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
	// Match 0.3 repository.py:257-268 (F24): order due reminders by fire_at, agent_id, id.
	rows, err := db.QueryContext(ctx,
		`SELECT `+reminderSelectCols+` FROM reminders
		 WHERE status = ? AND fire_at > 0 AND fire_at <= ?
		 ORDER BY fire_at ASC, agent_id ASC, id ASC LIMIT ?`,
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

func normalizeListStatuses(includeAll bool, raw []string, statusSet bool) ([]string, error) {
	hasStatus := statusSet || len(raw) > 0
	// Match 0.3 dispatch.py:82-112 (F20): forbid combining --all with --status, case-sensitive states,
	// and INVALID_COMMAND error code.
	if includeAll && hasStatus {
		return nil, &conversation.CommandError{
			Code:    "INVALID_COMMAND",
			Message: "--all and --status cannot be used together",
		}
	}
	if !hasStatus {
		if includeAll {
			return []string{StatusScheduled, StatusFired, StatusCanceled}, nil
		}
		return []string{StatusScheduled, StatusFired}, nil
	}
	var out []string
	for _, entry := range raw {
		if entry == "" {
			return nil, &conversation.CommandError{
				Code:    "INVALID_COMMAND",
				Message: "--status must be a non-empty comma-separated status list",
			}
		}
		for part := range strings.SplitSeq(entry, ",") {
			st := strings.TrimSpace(part)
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
					Code:    "INVALID_COMMAND",
					Message: fmt.Sprintf("invalid Reminder status list: %s", entry),
				}
			}
		}
	}
	if len(out) == 0 {
		return nil, &conversation.CommandError{
			Code:    "INVALID_COMMAND",
			Message: "--status must contain at least one Reminder status",
		}
	}
	return out, nil
}
