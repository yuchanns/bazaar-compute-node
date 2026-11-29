package conversation

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/channel"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

type keyLockEntry struct {
	mu   sync.Mutex
	refs int
}

type draftMapKey struct {
	routeKey string
	agentID  string
	scopeKey string
}

// Store provides 0.3-faithful persistence and collaboration semantics for conversations,
// messages, in-memory drafts, review states, unread tracking, freshness holds, and search.
type Store struct {
	dbSrc       storage.DBSource
	clock       func() int64
	wheel       *timerwheel.Wheel
	retryPolicy *channel.RetryPolicy

	locksMu sync.Mutex
	locks   map[string]*keyLockEntry

	freshMu   sync.Mutex
	freshness map[string]int64

	draftsMu sync.Mutex
	drafts   map[draftMapKey]Draft
}

// NewStore creates a conversation Store backed by dbSrc.
func NewStore(dbSrc storage.DBSource) *Store {
	return &Store{
		dbSrc:     dbSrc,
		clock:     func() int64 { return time.Now().UTC().UnixMilli() },
		locks:     make(map[string]*keyLockEntry),
		freshness: make(map[string]int64),
		drafts:    make(map[draftMapKey]Draft),
	}
}

// SetClock overrides the wall clock (milliseconds) for deterministic tests.
func (s *Store) SetClock(fn func() int64) {
	if fn != nil {
		s.clock = fn
	}
}

// SetTimerWheel configures the shared hierarchical TimerWheel for channel send retries.
func (s *Store) SetTimerWheel(w *timerwheel.Wheel) {
	s.wheel = w
}

// SetRetryPolicy overrides the default 0.3 ChannelRetryPolicy (3 attempts, 250ms..4s, 600s).
func (s *Store) SetRetryPolicy(p channel.RetryPolicy) {
	cp := p
	s.retryPolicy = &cp
}

func (s *Store) sendRetryPolicy() channel.RetryPolicy {
	if s.retryPolicy != nil {
		return *s.retryPolicy
	}
	return channel.LongRetryPolicy()
}

func (s *Store) nowMs() int64 {
	return s.clock()
}

func (s *Store) lockKey(key string) func() {
	s.locksMu.Lock()
	entry, ok := s.locks[key]
	if !ok {
		entry = &keyLockEntry{}
		s.locks[key] = entry
	}
	entry.refs++
	s.locksMu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		s.locksMu.Lock()
		entry.refs--
		if entry.refs == 0 {
			delete(s.locks, key)
		}
		s.locksMu.Unlock()
	}
}

// lockKeys locks keys in sorted order to avoid deadlocks when spanning multiple conversations.
func (s *Store) lockKeys(keys []string) func() {
	sorted := slices.Clone(keys)
	slices.Sort(sorted)
	sorted = slices.Compact(sorted)
	unlocks := make([]func(), 0, len(sorted))
	for _, k := range sorted {
		unlocks = append(unlocks, s.lockKey(k))
	}
	return func() {
		for i := len(unlocks) - 1; i >= 0; i-- {
			unlocks[i]()
		}
	}
}

// ObserveFreshness records the highest message seq observed by the current process for convID.
func (s *Store) ObserveFreshness(convID string, seq int64) {
	if convID == "" || seq <= 0 {
		return
	}
	s.freshMu.Lock()
	if cur, ok := s.freshness[convID]; !ok || seq > cur {
		s.freshness[convID] = seq
	}
	s.freshMu.Unlock()
}

// FreshnessSnapshot returns the process-local freshness seq for convID (ok=false if never observed).
func (s *Store) FreshnessSnapshot(convID string) (int64, bool) {
	s.freshMu.Lock()
	v, ok := s.freshness[convID]
	s.freshMu.Unlock()
	return v, ok
}

func (s *Store) db(ctx context.Context) (*storage.DB, error) {
	if s == nil || s.dbSrc == nil {
		return nil, errors.New("conversation: nil DBSource")
	}
	return s.dbSrc.DB(storage.WithDBScope(ctx, storage.DBScopeConversation))
}

func inboundLockKey(ctx context.Context, agentID, channelID, key string) string {
	routeKey := storage.RouteKeyFromMeta(storage.RouteMetaFromContext(ctx))
	if routeKey == "" {
		return "inbound:" + agentID + ":" + channelID + ":" + key
	}
	return "inbound:" + routeKey + ":" + agentID + ":" + channelID + ":" + key
}

type queryRunner interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func execSQL(ctx context.Context, db *storage.DB, q queryRunner, query string, args ...any) (sql.Result, error) {
	return q.ExecContext(ctx, db.Rebind(query), args...)
}

func querySQL(ctx context.Context, db *storage.DB, q queryRunner, query string, args ...any) (*sql.Rows, error) {
	return q.QueryContext(ctx, db.Rebind(query), args...)
}

func queryRowSQL(ctx context.Context, db *storage.DB, q queryRunner, query string, args ...any) *sql.Row {
	return q.QueryRowContext(ctx, db.Rebind(query), args...)
}

const conversationSelectCols = `id, agent_id, channel_id, target, conversation_key, provider_target, parent_conversation_id,
	kind, display_name, target_handle, target_handle_key, channel_identity,
	review_status, following, delivered_seq, latest_seq, last_inbound_at, last_outbound_at, created_at, updated_at`

func scanConversation(scanner interface{ Scan(...any) error }) (Conversation, error) {
	var c Conversation
	var following int
	err := scanner.Scan(
		&c.ID, &c.AgentID, &c.ChannelID, &c.Target, &c.ConversationKey, &c.ProviderTarget, &c.ParentConversationID,
		&c.Kind, &c.DisplayName, &c.TargetHandle, &c.TargetHandleKey, &c.ChannelIdentity,
		&c.ReviewStatus, &following, &c.DeliveredSeq, &c.LatestSeq, &c.LastInboundAt, &c.LastOutboundAt,
		&c.CreatedAt, &c.UpdatedAt,
	)
	if err != nil {
		return Conversation{}, err
	}
	c.Following = following != 0
	return c, nil
}

const messageSelectCols = `id, conversation_id, agent_id, seq, target, provider_msg_id, provider_msg_ids_json,
	sender_id, sender_handle, sender_name, sender_type, body, reply_to_id, edit_of_id, edit_version,
	mentions_agent, notifies_runtime, is_outbound, delivery_state, error_message, metadata_json, created_at`

func scanMessage(scanner interface{ Scan(...any) error }) (Message, error) {
	var m Message
	var providerIDsJSON, metadataJSON string
	var mentions, notifies, outbound int
	err := scanner.Scan(
		&m.ID, &m.ConversationID, &m.AgentID, &m.Seq, &m.Target, &m.ProviderMsgID, &providerIDsJSON,
		&m.SenderID, &m.SenderHandle, &m.SenderName, &m.SenderType, &m.Body, &m.ReplyToID, &m.EditOfID, &m.EditVersion,
		&mentions, &notifies, &outbound, &m.DeliveryState, &m.ErrorMessage, &metadataJSON, &m.CreatedAt,
	)
	if err != nil {
		return Message{}, err
	}
	m.MentionsAgent = mentions != 0
	m.NotifiesRuntime = notifies != 0
	m.IsOutbound = outbound != 0
	if providerIDsJSON != "" && providerIDsJSON != "[]" {
		_ = json.Unmarshal([]byte(providerIDsJSON), &m.ProviderMsgIDs)
	}
	if len(m.ProviderMsgIDs) == 0 && m.ProviderMsgID != "" {
		m.ProviderMsgIDs = []string{m.ProviderMsgID}
	}
	if metadataJSON != "" && metadataJSON != "{}" {
		_ = json.Unmarshal([]byte(metadataJSON), &m.Metadata)
	}
	return m, nil
}

func encodeProviderIDs(ids []string) string {
	cleaned := make([]string, 0, len(ids))
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id != "" && !slices.Contains(cleaned, id) {
			cleaned = append(cleaned, id)
		}
	}
	if len(cleaned) == 0 {
		return "[]"
	}
	b, err := json.Marshal(cleaned)
	if err != nil {
		return "[]"
	}
	return string(b)
}

func encodeJSONMap(m map[string]any) string {
	if len(m) == 0 {
		return "{}"
	}
	b, err := json.Marshal(m)
	if err != nil {
		return "{}"
	}
	return string(b)
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// GetConversation returns a conversation by ID (scoped to agentID when non-empty).
func (s *Store) GetConversation(ctx context.Context, agentID, convID string) (*Conversation, error) {
	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}
	return s.getConversationQ(ctx, db, db.SQL, agentID, convID)
}

func (s *Store) getConversationQ(ctx context.Context, db *storage.DB, q queryRunner, agentID, convID string) (*Conversation, error) {
	var row *sql.Row
	if agentID != "" {
		row = queryRowSQL(ctx, db, q,
			`SELECT `+conversationSelectCols+` FROM conversations WHERE agent_id = ? AND id = ?`,
			agentID, convID,
		)
	} else {
		row = queryRowSQL(ctx, db, q,
			`SELECT `+conversationSelectCols+` FROM conversations WHERE id = ?`,
			convID,
		)
	}
	c, err := scanConversation(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &c, nil
}

// GetConversationByKey returns a conversation matching (agent_id, channel_id, conversation_key).
func (s *Store) GetConversationByKey(ctx context.Context, agentID, channelID, convKey string) (*Conversation, error) {
	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}
	return s.getConversationByKeyQ(ctx, db, db.SQL, agentID, channelID, convKey)
}

func (s *Store) getConversationByKeyQ(ctx context.Context, db *storage.DB, q queryRunner, agentID, channelID, convKey string) (*Conversation, error) {
	row := queryRowSQL(ctx, db, q,
		`SELECT `+conversationSelectCols+` FROM conversations WHERE agent_id = ? AND channel_id = ? AND conversation_key = ? LIMIT 1`,
		agentID, channelID, convKey,
	)
	c, err := scanConversation(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &c, nil
}

// ListConversations lists conversations for an agent, optionally filtered by reviewStatus.
func (s *Store) ListConversations(ctx context.Context, agentID, reviewStatus string) ([]Conversation, error) {
	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}
	var (
		rows *sql.Rows
	)
	if strings.TrimSpace(reviewStatus) != "" && reviewStatus != "*" {
		norm, err := NormalizeReviewStatus(reviewStatus)
		if err != nil {
			return nil, err
		}
		rows, err = querySQL(ctx, db, db.SQL,
			`SELECT `+conversationSelectCols+` FROM conversations WHERE agent_id = ? AND review_status = ? ORDER BY updated_at DESC, id ASC`,
			agentID, norm,
		)
		if err != nil {
			return nil, err
		}
	} else {
		rows, err = querySQL(ctx, db, db.SQL,
			`SELECT `+conversationSelectCols+` FROM conversations WHERE agent_id = ? ORDER BY updated_at DESC, id ASC`,
			agentID,
		)
		if err != nil {
			return nil, err
		}
	}
	defer rows.Close()

	var out []Conversation
	for rows.Next() {
		c, err := scanConversation(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// DisplayTargetFor computes the live 0.3 display target for c, checking DM handle uniqueness on c.AgentID.
func (s *Store) DisplayTargetFor(ctx context.Context, c Conversation) (string, error) {
	db, err := s.db(ctx)
	if err != nil {
		return "", err
	}
	return s.displayTargetQ(ctx, db, db.SQL, c)
}

func (s *Store) displayTargetQ(ctx context.Context, db *storage.DB, q queryRunner, c Conversation) (string, error) {
	if c.Kind != KindDM {
		if strings.TrimSpace(c.DisplayName) != "" {
			return "#" + strings.TrimSpace(c.DisplayName) + ":" + c.ID, nil
		}
		if strings.TrimSpace(c.Target) != "" {
			return c.Target, nil
		}
		return "group:" + c.ID, nil
	}
	handle := strings.TrimSpace(strings.TrimPrefix(c.TargetHandle, "@"))
	handleKey := strings.ToLower(handle)
	if handleKey == "" {
		handleKey = strings.ToLower(strings.TrimSpace(c.TargetHandleKey))
	}
	if handleKey == "" {
		return "dm:" + c.ID, nil
	}
	var count int
	err := queryRowSQL(ctx, db, q,
		`SELECT COUNT(*) FROM conversations WHERE agent_id = ? AND kind = ? AND target_handle_key = ?`,
		c.AgentID, KindDM, handleKey,
	).Scan(&count)
	if err != nil {
		return "", err
	}
	return DisplayTarget(KindDM, c.ID, c.DisplayName, handle, count == 1), nil
}

// ResolveTargets resolves a user/agent target string into matching conversations for agentID.
// Mirrors 0.3 resolve_inbox_targets:
//   - `#<label>:<id>` -> group/thread conversation by id
//   - `dm:@<handle>` -> DM conversations by case-insensitive target_handle_key (or exact stored target)
//   - `dm:<id>` / `group:<id>` / `thread:<id>` -> conversation by kind category and id
//   - exact stored `target` fallback
func (s *Store) ResolveTargets(ctx context.Context, agentID, rawTarget string) ([]Conversation, error) {
	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}
	return s.resolveTargetsQ(ctx, db, db.SQL, agentID, rawTarget)
}

func (s *Store) resolveTargetsQ(ctx context.Context, db *storage.DB, q queryRunner, agentID, rawTarget string) ([]Conversation, error) {
	raw := strings.TrimSpace(rawTarget)
	if raw == "" {
		return nil, &CommandError{Code: "TARGET_REQUIRED", Message: "target must be a non-empty string"}
	}

	var rows *sql.Rows
	var err error
	switch {
	case strings.HasPrefix(raw, "#"):
		idx := strings.LastIndex(raw, ":")
		if idx > 1 && idx < len(raw)-1 {
			convID := raw[idx+1:]
			rows, err = querySQL(ctx, db, q,
				`SELECT `+conversationSelectCols+` FROM conversations WHERE agent_id = ? AND kind IN ('group', 'thread') AND id = ? ORDER BY id ASC`,
				agentID, convID,
			)
		}
	case strings.HasPrefix(raw, "dm:@") && len(raw) > 4:
		handleKey := strings.ToLower(strings.TrimSpace(raw[4:]))
		rows, err = querySQL(ctx, db, q,
			`SELECT `+conversationSelectCols+` FROM conversations WHERE agent_id = ? AND kind = 'dm' AND (target_handle_key = ? OR LOWER(target) = LOWER(?)) ORDER BY id ASC`,
			agentID, handleKey, raw,
		)
	default:
		if prefix, rest, ok := strings.Cut(raw, ":"); ok && rest != "" {
			switch prefix {
			case KindDM:
				rows, err = querySQL(ctx, db, q,
					`SELECT `+conversationSelectCols+` FROM conversations WHERE agent_id = ? AND kind = 'dm' AND id = ? ORDER BY id ASC`,
					agentID, rest,
				)
			case KindGroup, KindThread:
				rows, err = querySQL(ctx, db, q,
					`SELECT `+conversationSelectCols+` FROM conversations WHERE agent_id = ? AND kind IN ('group', 'thread') AND id = ? ORDER BY id ASC`,
					agentID, rest,
				)
			}
		}
	}
	if err != nil {
		return nil, err
	}

	var out []Conversation
	if rows != nil {
		defer rows.Close()
		for rows.Next() {
			c, scanErr := scanConversation(rows)
			if scanErr != nil {
				return nil, scanErr
			}
			out = append(out, c)
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}

	if len(out) == 0 {
		exactRows, exErr := querySQL(ctx, db, q,
			`SELECT `+conversationSelectCols+` FROM conversations WHERE agent_id = ? AND target = ? ORDER BY id ASC`,
			agentID, raw,
		)
		if exErr != nil {
			return nil, exErr
		}
		defer exactRows.Close()
		for exactRows.Next() {
			c, scanErr := scanConversation(exactRows)
			if scanErr != nil {
				return nil, scanErr
			}
			out = append(out, c)
		}
		if err := exactRows.Err(); err != nil {
			return nil, err
		}
	}

	if len(out) == 0 {
		return nil, &CommandError{
			Code:    "TARGET_NOT_FOUND",
			Message: fmt.Sprintf("inbox target does not resolve to an owned session: %s", rawTarget),
		}
	}
	return out, nil
}

// ResolveTarget resolves rawTarget to a single conversation, failing on ambiguity.
func (s *Store) ResolveTarget(ctx context.Context, agentID, rawTarget string) (*Conversation, error) {
	targets, err := s.ResolveTargets(ctx, agentID, rawTarget)
	if err != nil {
		return nil, err
	}
	if len(targets) > 1 {
		return nil, &CommandError{
			Code:    "AMBIGUOUS_TARGET",
			Message: "inbox target resolves to more than one owned session",
		}
	}
	return &targets[0], nil
}

// GetMessage loads one message by ID (scoped to agentID when non-empty) with its attachments.
func (s *Store) GetMessage(ctx context.Context, agentID, msgID string) (*Message, error) {
	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}
	return s.getMessageQ(ctx, db, db.SQL, agentID, msgID)
}

func (s *Store) getMessageQ(ctx context.Context, db *storage.DB, q queryRunner, agentID, msgID string) (*Message, error) {
	var row *sql.Row
	if agentID != "" {
		row = queryRowSQL(ctx, db, q,
			`SELECT `+messageSelectCols+` FROM messages WHERE agent_id = ? AND id = ?`,
			agentID, msgID,
		)
	} else {
		row = queryRowSQL(ctx, db, q,
			`SELECT `+messageSelectCols+` FROM messages WHERE id = ?`,
			msgID,
		)
	}
	m, err := scanMessage(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := s.attachMessagesQ(ctx, db, q, []Message{m}, func(i int, atts []Attachment) {
		m.Attachments = atts
	}); err != nil {
		return nil, err
	}
	return &m, nil
}

func (s *Store) loadAttachments(ctx context.Context, db *storage.DB, q queryRunner, msgs []Message) error {
	return s.attachMessagesQ(ctx, db, q, msgs, func(i int, atts []Attachment) {
		msgs[i].Attachments = atts
	})
}

func (s *Store) attachMessagesQ(ctx context.Context, db *storage.DB, q queryRunner, msgs []Message, assign func(int, []Attachment)) error {
	if len(msgs) == 0 {
		return nil
	}
	idxByID := make(map[string][]int, len(msgs))
	placeholders := make([]string, 0, len(msgs))
	args := make([]any, 0, len(msgs))
	for i, m := range msgs {
		if _, exists := idxByID[m.ID]; !exists {
			placeholders = append(placeholders, "?")
			args = append(args, m.ID)
		}
		idxByID[m.ID] = append(idxByID[m.ID], i)
	}
	rows, err := querySQL(ctx, db, q,
		`SELECT id, message_id, conversation_id, attachment_id, filename, content_type,
		        size_bytes, sha256, local_path, status, error_reason, created_at
		 FROM message_attachments
		 WHERE message_id IN (`+strings.Join(placeholders, ",")+`)
		 ORDER BY created_at ASC, id ASC`,
		args...,
	)
	if err != nil {
		return err
	}
	defer rows.Close()

	grouped := make(map[string][]Attachment)
	for rows.Next() {
		var a Attachment
		if err := rows.Scan(
			&a.ID, &a.MessageID, &a.ConversationID, &a.AttachmentID, &a.Filename, &a.ContentType,
			&a.SizeBytes, &a.SHA256, &a.LocalPath, &a.Status, &a.ErrorReason, &a.CreatedAt,
		); err != nil {
			return err
		}
		grouped[a.MessageID] = append(grouped[a.MessageID], a)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for msgID, atts := range grouped {
		for _, idx := range idxByID[msgID] {
			assign(idx, atts)
		}
	}
	return nil
}

// GetAttachment fetches a single persisted attachment record by row ID or opaque attachment ID.
func (s *Store) GetAttachment(ctx context.Context, attID string) (Attachment, bool, error) {
	db, err := s.db(ctx)
	if err != nil {
		return Attachment{}, false, err
	}
	var a Attachment
	err = queryRowSQL(ctx, db, db.SQL,
		`SELECT id, message_id, conversation_id, attachment_id, filename, content_type,
		        size_bytes, sha256, local_path, status, error_reason, created_at
		 FROM message_attachments
		 WHERE id = ? OR attachment_id = ?
		 LIMIT 1`,
		attID, attID,
	).Scan(
		&a.ID, &a.MessageID, &a.ConversationID, &a.AttachmentID, &a.Filename, &a.ContentType,
		&a.SizeBytes, &a.SHA256, &a.LocalPath, &a.Status, &a.ErrorReason, &a.CreatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return Attachment{}, false, nil
	}
	if err != nil {
		return Attachment{}, false, err
	}
	return a, true, nil
}

// UpdateAttachment updates status, local path, size, sha256, and error reason for an attachment.
func (s *Store) UpdateAttachment(ctx context.Context, attID, status, localPath string, sizeBytes int64, sha256Hex, errReason string) error {
	db, err := s.db(ctx)
	if err != nil {
		return err
	}
	_, err = execSQL(ctx, db, db.SQL,
		`UPDATE message_attachments
		 SET status = ?, local_path = ?, size_bytes = ?, sha256 = ?, error_reason = ?
		 WHERE id = ? OR attachment_id = ?`,
		status, localPath, sizeBytes, sha256Hex, errReason, attID, attID,
	)
	return err
}

// GetSetting reads a per-agent persisted setting (e.g. "review.reply").
func (s *Store) GetSetting(ctx context.Context, agentID, key string) (string, bool, error) {
	db, err := s.db(ctx)
	if err != nil {
		return "", false, err
	}
	var val string
	err = queryRowSQL(ctx, db, db.SQL,
		`SELECT v FROM settings WHERE agent_id = ? AND k = ?`,
		agentID, key,
	).Scan(&val)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return val, true, nil
}

// SetSetting upserts a per-agent persisted setting (e.g. "review.reply").
func (s *Store) SetSetting(ctx context.Context, agentID, key, value string) error {
	db, err := s.db(ctx)
	if err != nil {
		return err
	}
	now := s.nowMs()
	query := db.UpsertSQL(
		"settings",
		[]string{"agent_id", "k", "v", "updated_at"},
		[]string{"agent_id", "k"},
		[]string{"v", "updated_at"},
	)
	_, err = execSQL(ctx, db, db.SQL, query, agentID, key, value, now)
	return err
}

func requireInReach(scopeConvID, convID, rawTarget string) error {
	if scopeConvID != "" && scopeConvID != convID {
		return &CommandError{
			Code:    "TARGET_OUT_OF_SCOPE",
			Message: fmt.Sprintf("inbox target is not this conversation: %s", rawTarget),
		}
	}
	return nil
}

func requireApproved(c Conversation, rawTarget string) error {
	if c.ReviewStatus != ReviewApproved {
		return &CommandError{
			Code:    "TARGET_NOT_FOUND",
			Message: fmt.Sprintf("inbox target does not resolve to an owned session: %s", rawTarget),
		}
	}
	return nil
}

func (s *Store) nextSeqTx(ctx context.Context, db *storage.DB, tx *sql.Tx, convID string) (int64, error) {
	if db.SupportsForUpdate() {
		// Serialize sequence allocation across pooled PostgreSQL/MySQL connections by row-locking the parent conversation.
		var ignored int64
		if err := queryRowSQL(ctx, db, tx,
			`SELECT latest_seq FROM conversations WHERE id = ? FOR UPDATE`,
			convID,
		).Scan(&ignored); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return 0, err
		}
	}
	var next int64
	err := queryRowSQL(ctx, db, tx,
		`SELECT COALESCE(MAX(seq), 0) + 1 FROM messages WHERE conversation_id = ?`,
		convID,
	).Scan(&next)
	return next, err
}

func (s *Store) resolveReferencedMessagesQ(ctx context.Context, db *storage.DB, q queryRunner, convID string, msgs []Message, displayTarget string) ([]Message, error) {
	if len(msgs) == 0 {
		return nil, nil
	}
	present := make(map[string]struct{}, len(msgs))
	for _, m := range msgs {
		present[m.ID] = struct{}{}
	}
	var wantIDs []string
	seenWant := make(map[string]struct{})
	for _, m := range msgs {
		for _, refID := range []string{m.ReplyToID, m.EditOfID} {
			if refID == "" {
				continue
			}
			if _, ok := present[refID]; ok {
				continue
			}
			if _, dup := seenWant[refID]; dup {
				continue
			}
			seenWant[refID] = struct{}{}
			wantIDs = append(wantIDs, refID)
		}
	}
	if len(wantIDs) == 0 {
		return nil, nil
	}
	refs := make([]Message, 0, len(wantIDs))
	for _, refID := range wantIDs {
		row := queryRowSQL(ctx, db, q,
			`SELECT `+messageSelectCols+` FROM messages
			 WHERE conversation_id = ? AND id = ?
			   AND (is_outbound = 0 OR delivery_state IN ('', 'sent', 'queued'))`,
			convID, refID,
		)
		m, err := scanMessage(row)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if displayTarget != "" {
			m.Target = displayTarget
		}
		refs = append(refs, m)
	}
	if err := s.loadAttachments(ctx, db, q, refs); err != nil {
		return nil, err
	}
	return refs, nil
}
