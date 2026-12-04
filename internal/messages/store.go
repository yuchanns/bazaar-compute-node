package messages

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/actor"
	"github.com/yuchanns/bazaar-compute-node/internal/db"
	"github.com/yuchanns/bazaar-compute-node/internal/ids"
)

// Store provides one agent's view of the message tables inside a transaction.
type Store struct {
	ctx    context.Context
	q      db.Querier
	d      db.Dialect
	t      db.Tables
	agent  actor.Agent
	name   string
	newSeq func() uuid.UUID
}

// NewStore scopes q to agent, whose outbound messages are sent as name.
func NewStore(ctx context.Context, q db.Querier, d db.Dialect, agent actor.Agent, name string) *Store {
	return NewStoreWithTables(ctx, q, d, db.DefaultTables(), agent, name)
}

// NewStoreWithTables scopes q to agent using the configured physical Core table names.
func NewStoreWithTables(ctx context.Context, q db.Querier, d db.Dialect, tables db.Tables, agent actor.Agent, name string) *Store {
	return &Store{ctx: ctx, q: q, d: d, t: tables.Normalize(), agent: agent, name: name}
}

func (s *Store) query(query string, args ...any) (*sql.Rows, error) {
	return s.q.QueryContext(s.ctx, s.d.Rebind(query), args...)
}

func (s *Store) row(query string, args ...any) *sql.Row {
	return s.q.QueryRowContext(s.ctx, s.d.Rebind(query), args...)
}

func (s *Store) exec(query string, args ...any) error {
	_, err := s.q.ExecContext(s.ctx, s.d.Rebind(query), args...)
	return err
}

// one returns the only row of rows, or ok false; more than one row violates conflict.
func one[T any](rows *sql.Rows, err error, scan func(scanner) (T, error), conflict string) (T, bool, error) {
	var zero T
	if err != nil {
		return zero, false, err
	}
	defer rows.Close()
	if !rows.Next() {
		return zero, false, rows.Err()
	}
	v, err := scan(rows)
	if err != nil {
		return zero, false, err
	}
	if conflict != "" && rows.Next() {
		return zero, false, errorf("multiple rows violate %s", conflict)
	}
	return v, true, rows.Err()
}

func all[T any](rows *sql.Rows, err error, scan func(scanner) (T, error)) ([]T, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []T
	for rows.Next() {
		v, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

func scanSession(r scanner) (ChannelSession, error) { return scanChannelSession(r) }
func scanThreadRow(r scanner) (Thread, error)       { return scanThread(r) }

// eqNullable builds an SQL equality predicate where nil matches NULL.
func eqNullable(column string, value *string) (string, []any) {
	if value == nil {
		return column + " IS NULL", nil
	}
	return column + " = ?", []any{*value}
}

func (s *Store) FindChannelSession(channel string, identity *string, providerThreadID string) (ChannelSession, bool, error) {
	cond, args := eqNullable("channel_identity", identity)
	rows, err := s.query(`SELECT `+channelSessionColumns+` FROM `+s.t.ChannelSessions+`
		WHERE agent_id = ? AND channel = ? AND `+cond+` AND provider_thread_id = ?`,
		append(append([]any{s.agent, channel}, args...), providerThreadID)...)
	return one(rows, err, scanSession, "channel provider identity")
}

func (s *Store) ListChannelSessionsWithoutIdentity(channel string) ([]ChannelSession, error) {
	rows, err := s.query(`SELECT `+channelSessionColumns+` FROM `+s.t.ChannelSessions+`
		WHERE agent_id = ? AND channel = ? AND channel_identity IS NULL ORDER BY created_at_ms, id`, s.agent, channel)
	return all(rows, err, scanSession)
}

// BackfillChannelIdentity names a conversation stored before bots could be told apart,
// and moves its messages to the provider thread id it now has.
func (s *Store) BackfillChannelIdentity(channelSessionID, identity, providerThreadID string) error {
	session, ok, err := s.GetChannelSession(channelSessionID)
	if err != nil || !ok || session.ChannelIdentity != nil {
		return err
	}
	if err := s.exec(`UPDATE `+s.t.ChannelSessions+` SET channel_identity = ?, provider_thread_id = ?
		WHERE agent_id = ? AND id = ?`, identity, providerThreadID, s.agent, channelSessionID); err != nil {
		return err
	}
	return s.exec(`UPDATE `+s.t.Messages+` SET provider_thread_id = ?
		WHERE agent_id = ? AND channel_session_id = ? AND provider_thread_id = ?`,
		providerThreadID, s.agent, channelSessionID, session.ProviderThreadID)
}

func (s *Store) GetChannelSession(id string) (ChannelSession, bool, error) {
	rows, err := s.query(`SELECT `+channelSessionColumns+` FROM `+s.t.ChannelSessions+` WHERE agent_id = ? AND id = ?`, s.agent, id)
	return one(rows, err, scanSession, "")
}

func (s *Store) GetThread(id actor.Thread) (Thread, bool, error) {
	rows, err := s.query(`SELECT `+threadColumns+` FROM `+s.t.Threads+` WHERE agent_id = ? AND id = ?`, s.agent, id)
	return one(rows, err, scanThreadRow, "")
}

func (s *Store) FindThread(channelSessionID string) (Thread, bool, error) {
	rows, err := s.query(`SELECT `+threadColumns+` FROM `+s.t.Threads+` WHERE agent_id = ? AND channel_session_id = ?`, s.agent, channelSessionID)
	return one(rows, err, scanThreadRow, "channel-to-thread binding")
}

func (s *Store) GetConsumerCursor(thread actor.Thread) (ConsumerCursor, bool, error) {
	if _, ok, err := s.GetThread(thread); err != nil || !ok {
		return ConsumerCursor{}, false, err
	}
	rows, err := s.query(`SELECT `+cursorColumns+` FROM `+s.t.ConsumerCursors+` WHERE thread_id = ?`, thread)
	return one(rows, err, scanCursor, "")
}

func (s *Store) SaveConsumerCursor(c ConsumerCursor) error {
	if _, ok, err := s.GetThread(actor.Thread(c.ThreadID)); err != nil {
		return err
	} else if !ok {
		return codedf("SESSION_NOT_FOUND", "unknown thread: %s", c.ThreadID)
	}
	latest, err := s.LatestSeq(actor.Thread(c.ThreadID), Inbound, nil)
	if err != nil {
		return err
	}
	if c.DeliveredThroughSeq > latest {
		return errorf("delivered cursor cannot exceed the latest inbound sequence")
	}
	existing, ok, err := s.GetConsumerCursor(actor.Thread(c.ThreadID))
	if err != nil {
		return err
	}
	if ok {
		switch {
		case c.UpdatedAtMs < existing.UpdatedAtMs:
			return errorf("consumer cursor updated_at_ms cannot move backwards")
		case c.DeliveredThroughSeq < existing.DeliveredThroughSeq:
			return errorf("delivered cursor cannot move backwards")
		case behind(c.LastCheckAtMs, existing.LastCheckAtMs):
			return errorf("last_check_at_ms cannot move backwards")
		case behind(c.LastReadAtMs, existing.LastReadAtMs):
			return errorf("last_read_at_ms cannot move backwards")
		}
		return s.exec(`UPDATE `+s.t.ConsumerCursors+` SET delivered_through_seq = ?, last_check_at_ms = ?, last_read_at_ms = ?,
			updated_at_ms = ? WHERE thread_id = ?`, c.DeliveredThroughSeq, c.LastCheckAtMs, c.LastReadAtMs, c.UpdatedAtMs, c.ThreadID)
	}
	return s.exec(`INSERT INTO `+s.t.ConsumerCursors+` (thread_id, delivered_through_seq, last_check_at_ms, last_read_at_ms, updated_at_ms)
		VALUES (?, ?, ?, ?, ?)`, c.ThreadID, c.DeliveredThroughSeq, c.LastCheckAtMs, c.LastReadAtMs, c.UpdatedAtMs)
}

func behind(incoming, existing *int64) bool {
	return incoming != nil && existing != nil && *incoming < *existing
}

func (s *Store) SaveChannelSession(c ChannelSession) error {
	existing, ok, err := s.GetChannelSession(c.ID)
	if err != nil {
		return err
	}
	encodedMeta, err := encodeMetadata(c.Metadata)
	if err != nil {
		return err
	}
	if !ok {
		if dup, found, err := s.FindChannelSession(c.Channel, c.ChannelIdentity, c.ProviderThreadID); err != nil {
			return err
		} else if found {
			return errorf("channel provider identity is already bound to %s", dup.ID)
		}
		return s.exec(`INSERT INTO `+s.t.ChannelSessions+` (agent_id, id, channel, channel_identity, provider_thread_id, target_kind,
			following, review, provider_identity_ref_json, target_display_name, target_handle, target_handle_key,
			created_at_ms, updated_at_ms, last_inbound_at_ms, last_outbound_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			s.agent, c.ID, c.Channel, c.ChannelIdentity, c.ProviderThreadID, c.TargetKind, boolInt(c.Following), c.Review,
			encodedMeta, c.TargetDisplayName, c.TargetHandle, c.TargetHandleKey,
			c.CreatedAtMs, c.UpdatedAtMs, c.LastInboundAtMs, c.LastOutboundAtMs)
	}
	if existing.Channel != c.Channel || !samePtr(existing.ChannelIdentity, c.ChannelIdentity) ||
		existing.ProviderThreadID != c.ProviderThreadID || existing.TargetKind != c.TargetKind {
		return errorf("channel session identity cannot change")
	}
	if c.UpdatedAtMs < existing.UpdatedAtMs {
		return errorf("session updated_at_ms cannot move backwards")
	}
	return s.exec(`UPDATE `+s.t.ChannelSessions+` SET target_kind = ?, following = ?, review = ?, updated_at_ms = ?,
		last_inbound_at_ms = ?, last_outbound_at_ms = ?, provider_identity_ref_json = ?, target_display_name = ?,
		target_handle = ?, target_handle_key = ? WHERE id = ?`,
		c.TargetKind, boolInt(c.Following), c.Review, c.UpdatedAtMs, c.LastInboundAtMs, c.LastOutboundAtMs,
		encodedMeta, c.TargetDisplayName, c.TargetHandle, c.TargetHandleKey, c.ID)
}

func samePtr[T comparable](a, b *T) bool {
	return (a == nil && b == nil) || (a != nil && b != nil && *a == *b)
}

func (s *Store) SaveThread(t Thread) error {
	if t.WorkspaceID != s.agent.ID() {
		return errorf("session workspace does not match the Agent workspace")
	}
	if _, ok, err := s.GetChannelSession(t.ChannelSessionID); err != nil {
		return err
	} else if !ok {
		return errorf("unknown channel session: %s", t.ChannelSessionID)
	}
	existing, ok, err := s.GetThread(actor.Thread(t.ID))
	if err != nil {
		return err
	}
	encodedMeta, err := encodeMetadata(t.Metadata)
	if err != nil {
		return err
	}
	if !ok {
		if dup, found, err := s.FindThread(t.ChannelSessionID); err != nil {
			return err
		} else if found {
			return errorf("channel session is already bound to %s", dup.ID)
		}
		return s.exec(`INSERT INTO `+s.t.Threads+` (agent_id, id, channel_session_id, workspace_id, created_at_ms, updated_at_ms,
			last_activity_at_ms, metadata_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			s.agent, t.ID, t.ChannelSessionID, t.WorkspaceID, t.CreatedAtMs, t.UpdatedAtMs, t.LastActivityAtMs, encodedMeta)
	}
	if existing.ChannelSessionID != t.ChannelSessionID || existing.WorkspaceID != t.WorkspaceID || existing.CreatedAtMs != t.CreatedAtMs {
		return errorf("bcn session binding cannot change")
	}
	if t.UpdatedAtMs < existing.UpdatedAtMs {
		return errorf("session updated_at_ms cannot move backwards")
	}
	return s.exec(`UPDATE `+s.t.Threads+` SET updated_at_ms = ?, last_activity_at_ms = ?, metadata_json = ? WHERE id = ?`,
		t.UpdatedAtMs, t.LastActivityAtMs, encodedMeta, t.ID)
}

// filter specifies query filters for message lookups.
type filter struct {
	thread         *actor.Thread
	afterSeq       *string
	target         string
	direction      string
	deliveryStates []string
	notifyingOnly  bool
}

func (f filter) where(agent actor.Agent, alias string) (string, []any) {
	col := func(c string) string {
		if alias == "" {
			return c
		}
		return alias + "." + c
	}
	conds, args := []string{col("agent_id") + " = ?"}, []any{agent}
	if f.thread != nil {
		conds, args = append(conds, col("thread_id")+" = ?"), append(args, *f.thread)
	}
	if f.afterSeq != nil {
		conds, args = append(conds, col("seq")+" > ?"), append(args, *f.afterSeq)
	}
	if f.target != "" {
		conds, args = append(conds, col("target")+" = ?"), append(args, f.target)
	}
	if f.notifyingOnly {
		conds = append(conds, col("notifies_runtime")+" = 1")
	}
	if f.direction != "" {
		conds, args = append(conds, col("direction")+" = ?"), append(args, f.direction)
	}
	if f.deliveryStates != nil && f.direction != Inbound {
		marks := strings.TrimSuffix(strings.Repeat("?, ", len(f.deliveryStates)), ", ")
		in := col("delivery_state") + " IN (" + marks + ")"
		if f.direction != Outbound {
			in = "(" + col("direction") + " = 'inbound' OR (" + col("direction") + " = 'outbound' AND " + in + "))"
		}
		conds = append(conds, in)
		for _, st := range f.deliveryStates {
			args = append(args, st)
		}
	}
	return strings.Join(conds, " AND "), args
}

func (s *Store) LatestSeq(thread actor.Thread, direction string, states []string) (string, error) {
	where, args := filter{thread: &thread, direction: direction, deliveryStates: states}.where(s.agent, "")
	var seq string
	err := s.row(`SELECT COALESCE(MAX(seq), '') FROM `+s.t.Messages+` WHERE `+where, args...).Scan(&seq)
	return seq, err
}

func (s *Store) countMessages(f filter) (int64, error) {
	where, args := f.where(s.agent, "")
	var n int64
	err := s.row(`SELECT COUNT(*) FROM `+s.t.Messages+` WHERE `+where, args...).Scan(&n)
	return n, err
}

// ListThreadIDs lists the approved threads, or just thread when it is approved.
func (s *Store) ListThreadIDs(thread *actor.Thread) ([]actor.Thread, error) {
	query := `SELECT thread.id FROM ` + s.t.Threads + ` AS thread JOIN ` + s.t.ChannelSessions + ` AS channel
		ON channel.agent_id = ? AND channel.id = thread.channel_session_id
		WHERE thread.agent_id = ? AND channel.review = 'approved'`
	args := []any{s.agent, s.agent}
	if thread != nil {
		query, args = query+` AND thread.id = ?`, append(args, *thread)
	}
	rows, err := s.query(query+` ORDER BY thread.id`, args...)
	return all(rows, err, func(r scanner) (actor.Thread, error) {
		var id string
		err := r.Scan(&id)
		return actor.Thread(id), err
	})
}

// messagesFromRows scans message rows and loads their inbound attachments.
func (s *Store) messagesFromRows(rows *sql.Rows, err error) ([]Message, error) {
	msgs, err := all(rows, err, func(r scanner) (Message, error) { return scanMessage(r) })
	if err != nil {
		return nil, err
	}
	return msgs, s.attachInbound(msgs)
}

func (s *Store) attachInbound(msgs []Message) error {
	var ids []any
	index := map[string][]int{}
	for i, m := range msgs {
		if m.Direction != Inbound {
			continue
		}
		if _, seen := index[m.MessageID]; !seen {
			ids = append(ids, m.MessageID)
		}
		index[m.MessageID] = append(index[m.MessageID], i)
	}
	if len(ids) == 0 {
		return nil
	}
	marks := strings.TrimSuffix(strings.Repeat("?, ", len(ids)), ", ")
	rows, err := s.query(`SELECT attachment_id, message_id, name, kind, state, media_type, relative_path, size_bytes, error
		FROM `+s.t.InboundAttachments+` WHERE message_id IN (`+marks+`) ORDER BY message_id, ordinal`, ids...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var a Attachment
		var id, messageID string
		var media, path, errText sql.NullString
		var size sql.NullInt64
		if err := rows.Scan(&id, &messageID, &a.Name, &a.Kind, &a.State, &media, &path, &size, &errText); err != nil {
			return err
		}
		a.AttachmentID, a.MediaType, a.RelativePath, a.SizeBytes, a.Error = &id, nullString(media), nullString(path), nullInt(size), nullString(errText)
		for _, i := range index[messageID] {
			msgs[i].Attachments = append(msgs[i].Attachments, a)
		}
	}
	return rows.Err()
}

func (s *Store) oneMessage(query string, args ...any) (Message, bool, error) {
	msgs, err := s.messagesFromRows(s.query(query, args...))
	if err != nil || len(msgs) == 0 {
		return Message{}, false, err
	}
	return msgs[0], true, nil
}

// listOptions specifies windowing and ordering options for ListMessages.
type listOptions struct {
	around string
	latest bool
	limit  int64
}

func (s *Store) ListMessages(f filter, o listOptions) ([]Message, error) {
	if o.limit < 0 {
		return nil, codedf("INVALID_COMMAND", "message limit must be non-negative")
	}
	where, args := f.where(s.agent, "")
	var offset int64
	if o.around != "" {
		var anchor string
		err := s.row(`SELECT seq FROM `+s.t.Messages+` WHERE `+where+` AND message_id = ?`, append(args, o.around)...).Scan(&anchor)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, codedf("INVALID_COMMAND", "message not found in requested history: %s", o.around)
		}
		if err != nil {
			return nil, err
		}
		total, err := s.countMessages(f)
		if err != nil {
			return nil, err
		}
		var position int64
		if err := s.row(`SELECT COUNT(*) FROM `+s.t.Messages+` WHERE `+where+` AND seq <= ?`, append(args, anchor)...).Scan(&position); err != nil {
			return nil, err
		}
		start := min(max(position-o.limit/2, 1), max(total-o.limit+1, 1))
		offset = start - 1
	}
	order := "ASC"
	if o.latest && o.around == "" {
		order = "DESC"
	}
	msgs, err := s.messagesFromRows(s.query(`SELECT `+messageColumns+` FROM `+s.t.Messages+` WHERE `+where+
		` ORDER BY seq `+order+` LIMIT ? OFFSET ?`, append(args, o.limit, offset)...))
	if err != nil {
		return nil, err
	}
	if order == "DESC" {
		for i, j := 0, len(msgs)-1; i < j; i, j = i+1, j-1 {
			msgs[i], msgs[j] = msgs[j], msgs[i]
		}
	}
	return msgs, nil
}

func (s *Store) GetMessage(id, direction string) (Message, bool, error) {
	where, args := filter{direction: direction}.where(s.agent, "")
	return s.oneMessage(`SELECT `+messageColumns+` FROM `+s.t.Messages+` WHERE `+where+` AND message_id = ?`, append(args, id)...)
}

func (s *Store) ResolveMessage(thread *actor.Thread, id, direction string, states []string) (Message, bool, error) {
	where, args := filter{thread: thread, direction: direction, deliveryStates: states}.where(s.agent, "")
	return s.oneMessage(`SELECT `+messageColumns+` FROM `+s.t.Messages+` WHERE `+where+` AND message_id = ?`, append(args, id)...)
}

func (s *Store) FindMessage(channel, providerThreadID, providerMessageID string, editVersion *string, direction string) (Message, bool, error) {
	where, args := filter{direction: direction}.where(s.agent, "")
	version := ""
	if editVersion != nil {
		version = *editVersion
	}
	msgs, err := s.messagesFromRows(s.query(`SELECT `+messageColumns+` FROM `+s.t.Messages+` WHERE `+where+
		` AND channel = ? AND provider_thread_id = ? AND provider_message_id = ? AND edit_version = ? ORDER BY seq`,
		append(args, channel, providerThreadID, providerMessageID, version)...))
	if err != nil || len(msgs) == 0 {
		return Message{}, false, err
	}
	if len(msgs) > 1 {
		return Message{}, false, errorf("multiple rows violate provider message identity")
	}
	return msgs[0], true, nil
}

// HasInbound reports whether thread has at least one inbound message for target.
func (s *Store) HasInbound(thread actor.Thread, target string) (bool, error) {
	msgs, err := s.ListMessages(filter{thread: &thread, target: target, direction: Inbound}, listOptions{limit: 1})
	return len(msgs) > 0, err
}

// HasRuntimeAttempt reports whether turnID was already recorded in runtime_attempts.
func (s *Store) HasRuntimeAttempt(turnID string) (bool, error) {
	var found int
	err := s.row(`SELECT 1 FROM `+s.t.RuntimeAttempts+` WHERE turn_id = ? LIMIT 1`, turnID).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// RecordRuntimeAttempt persists one turn attempt in runtime_attempts for this agent.
func (s *Store) RecordRuntimeAttempt(turnID, sessionID, clientUserMessageID string, startedAtMs int64) error {
	return s.exec(`INSERT INTO `+s.t.RuntimeAttempts+` (turn_id, session_id, client_user_message_id, started_at_ms, agent_id)
		VALUES (?, ?, ?, ?, ?)`, turnID, sessionID, clientUserMessageID, startedAtMs, s.agent)
}

// localID derives an agent-scoped identifier when another agent already owns id.
func (s *Store) localID(kind, id string) string {
	return ids.V5(ids.URL, "bcn:"+s.agent.ID()+":"+kind+":"+id)
}
