package conversation

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/yuchanns/bazaar-compute-node/internal/db"
)

const excerptRunes = 240

const (
	historyFilter = "message.agent_id = ? AND (message.direction = 'inbound' OR (message.direction = 'outbound' AND message.delivery_state IN ('queued', 'sent')))"
	saidAtExpr    = "COALESCE(message.provider_time_ms, message.received_at_ms, message.created_at_ms)"
	saidColumns   = `message.message_id, message.provider_message_id, message.edit_version, message.seq,
		message.thread_id, message.channel, message.target_kind, message.direction,
		message.sender, message.sender_id, message.sender_display_name, message.body,
		message.metadata_json, message.attachments_json, ` + saidAtExpr + ` AS at_ms`
)

// Store reads one agent's conversations from a database transaction.
type Store struct {
	ctx   context.Context
	q     db.Querier
	d     db.Dialect
	t     db.Tables
	agent string
}

// NewStore opens a read store scoped to agent inside q using tables.
func NewStore(ctx context.Context, q db.Querier, d db.Dialect, tables db.Tables, agent string) *Store {
	return &Store{ctx: ctx, q: q, d: d, t: tables, agent: agent}
}

func (s *Store) query(sqlText string, args ...any) (*sql.Rows, error) {
	return s.q.QueryContext(s.ctx, s.d.Rebind(sqlText), args...)
}

func (s *Store) row(sqlText string, args ...any) *sql.Row {
	return s.q.QueryRowContext(s.ctx, s.d.Rebind(sqlText), args...)
}

type said struct {
	messageID         string
	providerMessageID *string
	editVersion       *string
	seq               int64
	threadID          string
	channel           string
	kind              string
	direction         string
	sender            *Sender
	senderKind        string
	systemMessageKind *string
	atMs              int64
	body              string
	attachmentsJSON   *string
}

type dirRow struct {
	threadID         string
	kind             string
	channel          string
	providerThreadID string
	channelIdentity  *string
	review           string
	displayName      *string
	handle           *string
	createdAtMs      int64
	pendingCount     int64
	lastActivityAtMs int64
	syncAtMs         int64
}

type threadName struct {
	kind string
	name *string
}

type outboundAttachment struct {
	Name      string  `json:"name"`
	MediaType *string `json:"media_type"`
	SizeBytes *int64  `json:"size_bytes"`
}

func nullString(n sql.NullString) *string {
	if !n.Valid {
		return nil
	}
	v := n.String
	return &v
}

func nullInt(n sql.NullInt64) *int64 {
	if !n.Valid {
		return nil
	}
	v := n.Int64
	return &v
}

func scanSaid(rows *sql.Rows, extra ...any) (said, error) {
	var m said
	var providerMsgID, editVer, senderName, senderID, senderDisplay, metadataRaw, attachmentsRaw sql.NullString
	var atMs sql.NullInt64
	dest := append([]any{
		&m.messageID, &providerMsgID, &editVer, &m.seq,
		&m.threadID, &m.channel, &m.kind, &m.direction,
		&senderName, &senderID, &senderDisplay, &m.body,
		&metadataRaw, &attachmentsRaw, &atMs,
	}, extra...)
	if err := rows.Scan(dest...); err != nil {
		return m, err
	}
	m.providerMessageID = nullString(providerMsgID)
	m.editVersion = nullString(editVer)
	m.atMs = atMs.Int64
	m.attachmentsJSON = nullString(attachmentsRaw)
	if senderName.Valid || senderID.Valid {
		m.sender = &Sender{
			ID:          nullString(senderID),
			Name:        nullString(senderName),
			DisplayName: nullString(senderDisplay),
		}
	}
	meta := map[string]any{}
	if metadataRaw.Valid && metadataRaw.String != "" {
		_ = json.Unmarshal([]byte(metadataRaw.String), &meta)
	}
	if m.direction == "outbound" {
		m.senderKind = "agent"
	} else if sk, ok := meta["sender_kind"].(string); ok && sk != "" {
		m.senderKind = sk
	} else {
		m.senderKind = "unknown"
	}
	if m.senderKind == "system" {
		if smk, ok := meta["system_message_kind"].(string); ok {
			m.systemMessageKind = &smk
		}
	}
	return m, nil
}

func scanDirRow(rows *sql.Rows) (dirRow, error) {
	var r dirRow
	var identity, display, handle sql.NullString
	var created, pending, lastAct sql.NullInt64
	if err := rows.Scan(
		&r.threadID, &r.kind, &r.channel, &r.providerThreadID, &identity,
		&r.review, &display, &handle, &created, &pending, &lastAct,
	); err != nil {
		return r, err
	}
	r.channelIdentity = nullString(identity)
	r.displayName = nullString(display)
	r.handle = nullString(handle)
	r.createdAtMs = created.Int64
	r.pendingCount = pending.Int64
	r.lastActivityAtMs = lastAct.Int64
	return r, nil
}

func scanSyncDirRow(rows *sql.Rows) (dirRow, int64, error) {
	var r dirRow
	var identity, display, handle sql.NullString
	var created, pending, lastAct, syncAct, maxSyncAct sql.NullInt64
	if err := rows.Scan(
		&r.threadID, &r.kind, &r.channel, &r.providerThreadID, &identity,
		&r.review, &display, &handle, &created, &pending, &lastAct, &syncAct, &maxSyncAct,
	); err != nil {
		return r, 0, err
	}
	r.channelIdentity = nullString(identity)
	r.displayName = nullString(display)
	r.handle = nullString(handle)
	r.createdAtMs = created.Int64
	r.pendingCount = pending.Int64
	r.lastActivityAtMs = lastAct.Int64
	r.syncAtMs = syncAct.Int64
	return r, maxSyncAct.Int64, nil
}

func (s *Store) directoryCTE(threadID, review string, includeSync bool) (string, []any) {
	if threadID != "" {
		lastActivity := s.d.Greatest(
			"COALESCE(thread.last_activity_at_ms, 0)",
			"COALESCE(latest.received_at_ms, latest.created_at_ms, 0)",
			"COALESCE(channel.last_inbound_at_ms, 0)",
			"COALESCE(channel.last_outbound_at_ms, 0)",
			"COALESCE(thread.updated_at_ms, 0)",
			"COALESCE(channel.updated_at_ms, 0)",
			"COALESCE(thread.created_at_ms, 0)",
			"COALESCE(channel.created_at_ms, 0)",
		)
		// Scoped single-thread path (Store.Detail): keep the WHERE clause on
		// (agent_id, thread_id) without a top-level direction='inbound' filter so
		// SQLite/MySQL/Postgres pick idx_messages_agent_thread_target_seq instead of
		// scanning every inbound message for the agent via idx_messages_agent_direction_seq.
		cte := `WITH stats AS (
		SELECT
			message.thread_id AS thread_id,
			MAX(CASE WHEN message.direction = 'inbound'
				OR (message.direction = 'outbound' AND message.delivery_state IN ('queued', 'sent'))
				THEN message.seq END) AS seq,
			SUM(CASE WHEN message.direction = 'inbound'
				AND message.notifies_runtime = 1
				AND message.seq > COALESCE(cc.delivered_through_seq, 0)
				THEN 1 ELSE 0 END) AS pending_count
		FROM ` + s.t.Messages + ` AS message
		LEFT JOIN ` + s.t.ConsumerCursors + ` AS cc ON cc.thread_id = message.thread_id
		WHERE message.agent_id = ? AND message.thread_id = ?
		GROUP BY message.thread_id
	),
	directory AS (
		SELECT
			thread.id AS thread_id,
			channel.target_kind AS kind,
			channel.channel AS channel,
			channel.provider_thread_id AS provider_thread_id,
			channel.channel_identity AS channel_identity,
			channel.review AS review,
			channel.target_display_name AS display_name,
			channel.target_handle AS handle,
			COALESCE(channel.created_at_ms, 0) AS created_at_ms,
			COALESCE(stats.pending_count, 0) AS pending_count,
			` + lastActivity + ` AS last_activity_at_ms
		FROM ` + s.t.Threads + ` AS thread
		JOIN ` + s.t.ChannelSessions + ` AS channel
			ON channel.agent_id = ? AND channel.id = thread.channel_session_id
		LEFT JOIN stats ON stats.thread_id = thread.id
		LEFT JOIN ` + s.t.Messages + ` AS latest ON latest.thread_id = stats.thread_id AND latest.seq = stats.seq
		WHERE thread.agent_id = ? AND thread.id = ?
	)`
		return cte, []any{s.agent, threadID, s.agent, s.agent, threadID}
	}
	baseLastActivity := s.d.Greatest(
		"COALESCE(base.thread_last_activity_at_ms, 0)",
		"COALESCE(latest.received_at_ms, latest.created_at_ms, 0)",
		"COALESCE(base.channel_last_inbound_at_ms, 0)",
		"COALESCE(base.channel_last_outbound_at_ms, 0)",
		"COALESCE(base.thread_updated_at_ms, 0)",
		"COALESCE(base.channel_updated_at_ms, 0)",
		"COALESCE(base.thread_created_at_ms, 0)",
		"COALESCE(base.channel_created_at_ms, 0)",
	)
	syncSelect := ""
	syncJoin := ""
	if includeSync {
		syncActivity := s.d.Greatest(
			baseLastActivity,
			"COALESCE(latest.completed_at_ms, 0)",
			"COALESCE(latest.provider_attempted_at_ms, 0)",
			"COALESCE(cc.updated_at_ms, 0)",
		)
		syncSelect = `,
			` + syncActivity + ` AS sync_at_ms`
		syncJoin = `
		LEFT JOIN ` + s.t.ConsumerCursors + ` AS cc ON cc.thread_id = base.thread_id`
	}
	reviewFilter := ""
	args := []any{s.agent, s.agent}
	if review != "" {
		reviewFilter = ` AND channel.review = ?`
		args = append(args, review)
	}
	// Resolve each thread's latest visible message via the (thread_id, seq) unique
	// index instead of aggregating every message for the agent. pending_count is
	// computed only for the rows returned after WHERE/LIMIT in the outer query.
	cte := `WITH base AS (
		SELECT
			thread.id AS thread_id,
			thread.last_activity_at_ms AS thread_last_activity_at_ms,
			thread.updated_at_ms AS thread_updated_at_ms,
			thread.created_at_ms AS thread_created_at_ms,
			channel.target_kind AS kind,
			channel.channel AS channel,
			channel.provider_thread_id AS provider_thread_id,
			channel.channel_identity AS channel_identity,
			channel.review AS review,
			channel.target_display_name AS display_name,
			channel.target_handle AS handle,
			channel.created_at_ms AS channel_created_at_ms,
			channel.updated_at_ms AS channel_updated_at_ms,
			channel.last_inbound_at_ms AS channel_last_inbound_at_ms,
			channel.last_outbound_at_ms AS channel_last_outbound_at_ms,
			(SELECT msg.seq
				FROM ` + s.t.Messages + ` AS msg
				WHERE msg.thread_id = thread.id
					AND msg.agent_id = thread.agent_id
					AND (msg.direction = 'inbound'
						OR (msg.direction = 'outbound' AND msg.delivery_state IN ('queued', 'sent')))
				ORDER BY msg.seq DESC
				LIMIT 1) AS latest_seq
		FROM ` + s.t.Threads + ` AS thread
		JOIN ` + s.t.ChannelSessions + ` AS channel
			ON channel.agent_id = ? AND channel.id = thread.channel_session_id
		WHERE thread.agent_id = ?` + reviewFilter + `
	),
	directory AS (
		SELECT
			base.thread_id AS thread_id,
			base.kind AS kind,
			base.channel AS channel,
			base.provider_thread_id AS provider_thread_id,
			base.channel_identity AS channel_identity,
			base.review AS review,
			base.display_name AS display_name,
			base.handle AS handle,
			COALESCE(base.channel_created_at_ms, 0) AS created_at_ms,
			` + baseLastActivity + ` AS last_activity_at_ms` + syncSelect + `
		FROM base
		LEFT JOIN ` + s.t.Messages + ` AS latest
			ON latest.thread_id = base.thread_id AND latest.seq = base.latest_seq` + syncJoin + `
	)`
	return cte, args
}

func (s *Store) pendingCountExpr(threadCol string) string {
	// Exclude 'outbound' instead of filtering direction='inbound' so SQLite uses
	// the (thread_id, seq) unique index rather than idx_messages_agent_direction_seq.
	return `COALESCE((SELECT COUNT(*)
		FROM ` + s.t.Messages + ` AS msg
		WHERE msg.thread_id = ` + threadCol + `
			AND msg.agent_id = ?
			AND msg.direction <> 'outbound'
			AND msg.notifies_runtime = 1
			AND msg.seq > COALESCE(
				(SELECT cc.delivered_through_seq
					FROM ` + s.t.ConsumerCursors + ` AS cc
					WHERE cc.thread_id = ` + threadCol + `), 0)), 0)`
}

func placeholders(n int) string {
	if n <= 0 {
		return ""
	}
	return strings.Repeat("?,", n-1) + "?"
}

// ends loads either each sender's latest message per thread (newest first, with all
// outbound messages grouped as one sender) or the earliest message per thread.
func (s *Store) ends(threads []string, latest bool) (map[string][]said, error) {
	out := make(map[string][]said, len(threads))
	if len(threads) == 0 {
		return out, nil
	}
	agg := "MIN"
	groupBy := "message.thread_id"
	if latest {
		agg = "MAX"
		groupBy = `message.thread_id, CASE WHEN message.direction = 'outbound' THEN '' ELSE COALESCE(message.sender_id, message.sender) END`
	}
	args := make([]any, 0, 1+len(threads))
	args = append(args, s.agent)
	for _, id := range threads {
		args = append(args, id)
	}
	q := `WITH ends AS (
		SELECT message.thread_id AS thread_id, ` + agg + `(message.seq) AS seq
		FROM ` + s.t.Messages + ` AS message
		WHERE ` + historyFilter + ` AND message.thread_id IN (` + placeholders(len(threads)) + `)
		GROUP BY ` + groupBy + `
	)
	SELECT ` + saidColumns + `
	FROM ` + s.t.Messages + ` AS message
	JOIN ends ON ends.thread_id = message.thread_id AND ends.seq = message.seq
	ORDER BY message.thread_id ASC, message.seq DESC`
	rows, err := s.query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		m, err := scanSaid(rows)
		if err != nil {
			return nil, err
		}
		out[m.threadID] = append(out[m.threadID], m)
	}
	return out, rows.Err()
}

func conversationName(kind string, displayName, handle *string, spoken []said) *string {
	if kind == "group" {
		return displayName
	}
	for _, m := range spoken {
		if m.direction == "inbound" && m.senderKind != "system" {
			if m.sender != nil && m.sender.DisplayName != nil && *m.sender.DisplayName != "" {
				return m.sender.DisplayName
			}
			break
		}
	}
	return handle
}

func (s *Store) names(threads []string) (map[string]threadName, error) {
	out := make(map[string]threadName, len(threads))
	if len(threads) == 0 {
		return out, nil
	}
	args := make([]any, 0, 2+len(threads))
	args = append(args, s.agent, s.agent)
	for _, id := range threads {
		args = append(args, id)
	}
	rows, err := s.query(`SELECT thread.id, channel.target_kind, channel.target_display_name, channel.target_handle
		FROM `+s.t.Threads+` AS thread
		JOIN `+s.t.ChannelSessions+` AS channel ON channel.agent_id = ? AND channel.id = thread.channel_session_id
		WHERE thread.agent_id = ? AND thread.id IN (`+placeholders(len(threads))+`)`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	type raw struct {
		threadID string
		kind     string
		display  *string
		handle   *string
	}
	var list []raw
	var dms []string
	for rows.Next() {
		var id, kind string
		var display, handle sql.NullString
		if err := rows.Scan(&id, &kind, &display, &handle); err != nil {
			return nil, err
		}
		list = append(list, raw{id, kind, nullString(display), nullString(handle)})
		if kind == "dm" {
			dms = append(dms, id)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	spoken, err := s.ends(dms, true)
	if err != nil {
		return nil, err
	}
	for _, item := range list {
		out[item.threadID] = threadName{
			kind: item.kind,
			name: conversationName(item.kind, item.display, item.handle, spoken[item.threadID]),
		}
	}
	return out, nil
}

func truncateRunes(s string, limit int) string {
	if utf8.RuneCountInString(s) <= limit {
		return s
	}
	n := 0
	for i := range s {
		if n == limit {
			return s[:i]
		}
		n++
	}
	return s
}

func preview(m said) *Preview {
	return &Preview{
		MessageID:  m.messageID,
		Direction:  m.direction,
		Sender:     m.sender,
		SenderKind: m.senderKind,
		AtMs:       m.atMs,
		Text:       truncateRunes(m.body, excerptRunes),
	}
}

func buildConversation(row dirRow, spoken, first []said) Conversation {
	c := Conversation{
		ThreadID:         row.threadID,
		ProviderThreadID: row.providerThreadID,
		ChannelIdentity:  row.channelIdentity,
		Name:             conversationName(row.kind, row.displayName, row.handle, spoken),
		Handle:           row.handle,
		Kind:             row.kind,
		Channel:          row.channel,
		Review:           row.review,
		LastActivityAtMs: row.lastActivityAtMs,
		PendingCount:     row.pendingCount,
		MemberCount:      int64(len(spoken)),
	}
	if len(first) > 0 {
		c.First = preview(first[0])
	}
	if len(spoken) > 0 {
		c.Latest = preview(spoken[0])
	}
	return c
}

func (s *Store) reviewTotals() (map[string]int64, error) {
	totals := map[string]int64{
		"approved": 0,
		"pending":  0,
		"denied":   0,
	}
	countRows, err := s.query(`SELECT channel.review, COUNT(*)
		FROM `+s.t.Threads+` AS thread
		JOIN `+s.t.ChannelSessions+` AS channel ON channel.agent_id = ? AND channel.id = thread.channel_session_id
		WHERE thread.agent_id = ?
		GROUP BY channel.review`, s.agent, s.agent)
	if err != nil {
		return nil, err
	}
	defer countRows.Close()
	for countRows.Next() {
		var rev string
		var cnt int64
		if err := countRows.Scan(&rev, &cnt); err != nil {
			return nil, err
		}
		totals[rev] = cnt
	}
	if err := countRows.Err(); err != nil {
		return nil, err
	}
	return totals, nil
}

func (s *Store) hydrateConversations(dir []dirRow, threads []string) ([]Conversation, error) {
	spoken, err := s.ends(threads, true)
	if err != nil {
		return nil, err
	}
	first, err := s.ends(threads, false)
	if err != nil {
		return nil, err
	}
	convs := make([]Conversation, 0, len(dir))
	for _, r := range dir {
		convs = append(convs, buildConversation(r, spoken[r.threadID], first[r.threadID]))
	}
	return convs, nil
}

// Page lists conversations in review state ordered by last activity descending.
func (s *Store) Page(review string, offset, limit int64) (Page, error) {
	switch review {
	case "approved", "pending", "denied":
	default:
		return Page{}, fmt.Errorf("conversation: invalid review state %q", review)
	}
	if offset < 0 || limit < 0 {
		return Page{}, errors.New("conversation: offset and limit must be non-negative")
	}
	totals, err := s.reviewTotals()
	if err != nil {
		return Page{}, err
	}

	cte, cteArgs := s.directoryCTE("", review, false)
	args := append(cteArgs, s.agent, limit, offset)
	rows, err := s.query(cte+`
		SELECT page.thread_id, page.kind, page.channel, page.provider_thread_id, page.channel_identity,
			page.review, page.display_name, page.handle, page.created_at_ms,
			`+s.pendingCountExpr("page.thread_id")+` AS pending_count,
			page.last_activity_at_ms
		FROM (
			SELECT thread_id, kind, channel, provider_thread_id, channel_identity, review,
				display_name, handle, created_at_ms, last_activity_at_ms
			FROM directory
			ORDER BY last_activity_at_ms DESC, thread_id ASC
			LIMIT ? OFFSET ?
		) AS page
		ORDER BY page.last_activity_at_ms DESC, page.thread_id ASC`, args...)
	if err != nil {
		return Page{}, err
	}
	defer rows.Close()
	var dir []dirRow
	var threads []string
	for rows.Next() {
		r, err := scanDirRow(rows)
		if err != nil {
			return Page{}, err
		}
		dir = append(dir, r)
		threads = append(threads, r.threadID)
	}
	if err := rows.Err(); err != nil {
		return Page{}, err
	}

	convs, err := s.hydrateConversations(dir, threads)
	if err != nil {
		return Page{}, err
	}
	total := totals[review]
	return Page{
		Conversations: convs,
		Total:         total,
		PendingReview: totals["pending"],
		HasMore:       offset+int64(len(convs)) < total,
	}, nil
}

func (s *Store) syncQuery(cursor SyncCursor, limit int64) (string, []any) {
	cte, cteArgs := s.directoryCTE("", "", true)
	var whereClause string
	args := append(cteArgs, s.agent)
	if cursor.AfterThreadID != "" {
		whereClause = `WHERE sync_at_ms > ? OR (sync_at_ms = ? AND thread_id > ?)`
		args = append(args, cursor.AfterMs, cursor.AfterMs, cursor.AfterThreadID, limit+1)
	} else {
		whereClause = `WHERE sync_at_ms >= ?`
		args = append(args, cursor.AfterMs, limit+1)
	}
	maxSelect := `MAX(sync_at_ms) OVER () AS max_sync_at_ms`
	if cursor.UntilMs > 0 {
		maxSelect = `0 AS max_sync_at_ms`
	}
	q := cte + `
		SELECT page.thread_id, page.kind, page.channel, page.provider_thread_id, page.channel_identity,
			page.review, page.display_name, page.handle, page.created_at_ms,
			` + s.pendingCountExpr("page.thread_id") + ` AS pending_count,
			page.last_activity_at_ms, page.sync_at_ms, page.max_sync_at_ms
		FROM (
			SELECT thread_id, kind, channel, provider_thread_id, channel_identity, review,
				display_name, handle, created_at_ms, last_activity_at_ms, sync_at_ms,
				` + maxSelect + `
			FROM directory
			` + whereClause + `
			ORDER BY sync_at_ms ASC, thread_id ASC
			LIMIT ?
		) AS page
		ORDER BY page.sync_at_ms ASC, page.thread_id ASC`
	return q, args
}

func (s *Store) detailQuery(threadID string) (string, []any) {
	cte, cteArgs := s.directoryCTE(threadID, "", false)
	args := append(cteArgs, threadID)
	q := cte + `
		SELECT thread_id, kind, channel, provider_thread_id, channel_identity, review,
			display_name, handle, created_at_ms, pending_count, last_activity_at_ms
		FROM directory
		WHERE thread_id = ?`
	return q, args
}

// Sync returns conversations across all review states ordered ascending by
// (sync_at_ms, thread_id). When cursor.AfterThreadID is non-empty (continuing a
// paginated pass), selection advances strictly past (cursor.AfterMs, cursor.AfterThreadID)
// and stops at cursor.UntilMs (the snapshot upper watermark captured on page 1) so
// same-millisecond updates on earlier rows are replayed on the boundary before
// advancing past cursor.UntilMs. When cursor.AfterThreadID is empty, selection is
// inclusive (sync_at_ms >= cursor.AfterMs).
func (s *Store) Sync(cursor SyncCursor, limit int64) (SyncPage, error) {
	if cursor.AfterMs < 0 || cursor.UntilMs < 0 || limit <= 0 || limit == math.MaxInt64 {
		return SyncPage{}, errors.New("conversation: after_ms and until_ms must be non-negative and limit must be positive")
	}
	if cursor.UntilMs > 0 && (cursor.AfterThreadID == "" || cursor.UntilMs < cursor.AfterMs) {
		return SyncPage{}, errors.New("conversation: until_ms requires a non-empty after_thread_id and must be >= after_ms")
	}
	totals, err := s.reviewTotals()
	if err != nil {
		return SyncPage{}, err
	}

	q, args := s.syncQuery(cursor, limit)
	rows, err := s.query(q, args...)
	if err != nil {
		return SyncPage{}, err
	}
	defer rows.Close()
	var dir []dirRow
	var threads []string
	var passMaxMs int64
	for rows.Next() {
		r, maxMs, err := scanSyncDirRow(rows)
		if err != nil {
			return SyncPage{}, err
		}
		if len(dir) == 0 {
			passMaxMs = maxMs
		}
		dir = append(dir, r)
		threads = append(threads, r.threadID)
	}
	if err := rows.Err(); err != nil {
		return SyncPage{}, err
	}

	beyondUntil := false
	if cursor.UntilMs > 0 {
		for i, r := range dir {
			if r.syncAtMs > cursor.UntilMs {
				beyondUntil = true
				dir = dir[:i]
				threads = threads[:i]
				break
			}
		}
	}

	hasMore := false
	if beyondUntil {
		hasMore = true
	} else if int64(len(dir)) > limit {
		hasMore = true
		dir = dir[:limit]
		threads = threads[:limit]
	}

	convs, err := s.hydrateConversations(dir, threads)
	if err != nil {
		return SyncPage{}, err
	}
	var nextCursor *SyncCursor
	if beyondUntil {
		nextCursor = &SyncCursor{
			AfterMs:       cursor.UntilMs,
			AfterThreadID: "",
		}
	} else if len(dir) > 0 {
		last := dir[len(dir)-1]
		if hasMore {
			nextUntil := cursor.UntilMs
			if nextUntil == 0 {
				nextUntil = passMaxMs
			}
			nextCursor = &SyncCursor{
				AfterMs:       last.syncAtMs,
				AfterThreadID: last.threadID,
				UntilMs:       nextUntil,
			}
		} else {
			nextCursor = &SyncCursor{
				AfterMs:       last.syncAtMs,
				AfterThreadID: "",
			}
		}
	} else if !hasMore && cursor.AfterThreadID != "" {
		nextCursor = &SyncCursor{
			AfterMs:       cursor.AfterMs,
			AfterThreadID: "",
		}
	}
	return SyncPage{
		Conversations: convs,
		Totals:        totals,
		NextCursor:    nextCursor,
		HasMore:       hasMore,
	}, nil
}

// Detail expands one conversation with its message count and members (newest speaker first).
func (s *Store) Detail(threadID string) (Detail, error) {
	if threadID == "" {
		return Detail{}, fmt.Errorf("conversation not found: %s", threadID)
	}
	q, args := s.detailQuery(threadID)
	rows, err := s.query(q, args...)
	if err != nil {
		return Detail{}, err
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return Detail{}, err
		}
		return Detail{}, fmt.Errorf("conversation not found: %s", threadID)
	}
	dir, err := scanDirRow(rows)
	if err != nil {
		return Detail{}, err
	}
	rows.Close()

	var msgCount int64
	if err := s.row(`SELECT COUNT(*) FROM `+s.t.Messages+` AS message WHERE `+historyFilter+` AND message.thread_id = ?`,
		s.agent, threadID).Scan(&msgCount); err != nil {
		return Detail{}, err
	}
	spokenMap, err := s.ends([]string{threadID}, true)
	if err != nil {
		return Detail{}, err
	}
	firstMap, err := s.ends([]string{threadID}, false)
	if err != nil {
		return Detail{}, err
	}
	spoken := spokenMap[threadID]
	members := make([]Member, 0, len(spoken))
	for _, m := range spoken {
		members = append(members, Member{
			Sender:     m.sender,
			SenderKind: m.senderKind,
			IsSelf:     m.direction == "outbound",
		})
	}
	return Detail{
		Conversation: buildConversation(dir, spoken, firstMap[threadID]),
		CreatedAtMs:  dir.createdAtMs,
		MessageCount: msgCount,
		Members:      members,
	}, nil
}

// History returns a seq-ordered window of messages in threadID.
func (s *Store) History(threadID string, around *string, limit int64) (History, error) {
	return s.window(threadID, around, limit, false, nil, "around")
}

// Timeline returns a chronologically ordered window of messages in threadID.
func (s *Store) Timeline(threadID string, pos *Position, side string, limit int64, around *string) (History, error) {
	return s.window(threadID, around, limit, true, pos, side)
}

func (s *Store) window(threadID string, around *string, limit int64, chronological bool, pos *Position, side string) (History, error) {
	if limit < 0 {
		return History{}, errors.New("conversation: limit must be non-negative")
	}
	switch side {
	case "before", "after", "around":
	default:
		return History{}, fmt.Errorf("conversation: invalid side %q", side)
	}
	scopeWhere := historyFilter + " AND message.thread_id = ?"
	scopeArgs := []any{s.agent, threadID}

	var total int64
	if err := s.row(`SELECT COUNT(*) FROM `+s.t.Messages+` AS message WHERE `+scopeWhere, scopeArgs...).Scan(&total); err != nil {
		return History{}, err
	}

	var orderExprs []string
	if chronological {
		orderExprs = []string{
			saidAtExpr,
			"COALESCE(message.provider_message_id, message.message_id)",
			"COALESCE(message.edit_version, '')",
		}
	} else {
		orderExprs = []string{"message.seq"}
	}

	var anchorVals []any
	if pos != nil {
		if !chronological {
			return History{}, errors.New("conversation: position is only valid for timeline")
		}
		anchorVals = []any{pos.AtMs, pos.MessageKey, pos.EditVersion}
	}
	if around != nil {
		if chronological {
			var o0 sql.NullInt64
			var o1, o2 sql.NullString
			err := s.row(`SELECT `+strings.Join(orderExprs, ", ")+` FROM `+s.t.Messages+` AS message WHERE `+scopeWhere+` AND message.message_id = ?`,
				append(slices.Clone(scopeArgs), *around)...).Scan(&o0, &o1, &o2)
			if errors.Is(err, sql.ErrNoRows) {
				return History{}, fmt.Errorf("message not found in this conversation: %s", *around)
			}
			if err != nil {
				return History{}, err
			}
			anchorVals = []any{o0.Int64, o1.String, o2.String}
		} else {
			var seq int64
			err := s.row(`SELECT message.seq FROM `+s.t.Messages+` AS message WHERE `+scopeWhere+` AND message.message_id = ?`,
				append(slices.Clone(scopeArgs), *around)...).Scan(&seq)
			if errors.Is(err, sql.ErrNoRows) {
				return History{}, fmt.Errorf("message not found in this conversation: %s", *around)
			}
			if err != nil {
				return History{}, err
			}
			anchorVals = []any{seq}
		}
	}

	var offset int64
	if chronological {
		offset = max(0, total-limit)
	}
	taken := limit

	if anchorVals != nil {
		var beforePreds []string
		beforeArgs := slices.Clone(scopeArgs)
		for i, expr := range orderExprs {
			var conj []string
			for j := range i {
				conj = append(conj, orderExprs[j]+" = ?")
				beforeArgs = append(beforeArgs, anchorVals[j])
			}
			conj = append(conj, expr+" < ?")
			beforeArgs = append(beforeArgs, anchorVals[i])
			beforePreds = append(beforePreds, "("+strings.Join(conj, " AND ")+")")
		}
		var count int64
		if err := s.row(`SELECT COUNT(*) FROM `+s.t.Messages+` AS message WHERE `+scopeWhere+` AND (`+strings.Join(beforePreds, " OR ")+`)`,
			beforeArgs...).Scan(&count); err != nil {
			return History{}, err
		}
		switch side {
		case "before":
			offset = max(0, count-limit)
			taken = count - offset
		case "after":
			var eqPreds []string
			eqArgs := slices.Clone(scopeArgs)
			for i, expr := range orderExprs {
				eqPreds = append(eqPreds, expr+" = ?")
				eqArgs = append(eqArgs, anchorVals[i])
			}
			var equal int64
			if err := s.row(`SELECT COUNT(*) FROM `+s.t.Messages+` AS message WHERE `+scopeWhere+` AND `+strings.Join(eqPreds, " AND "),
				eqArgs...).Scan(&equal); err != nil {
				return History{}, err
			}
			offset = count + equal
		default:
			offset = max(0, min(count-limit/2, total-limit))
		}
	}

	var msgs []said
	if taken > 0 {
		orderBy := make([]string, len(orderExprs))
		for i, expr := range orderExprs {
			orderBy[i] = expr + " ASC"
		}
		rows, err := s.query(`SELECT `+saidColumns+` FROM `+s.t.Messages+` AS message WHERE `+scopeWhere+
			` ORDER BY `+strings.Join(orderBy, ", ")+` LIMIT ? OFFSET ?`,
			append(slices.Clone(scopeArgs), taken, offset)...)
		if err != nil {
			return History{}, err
		}
		defer rows.Close()
		for rows.Next() {
			m, err := scanSaid(rows)
			if err != nil {
				return History{}, err
			}
			msgs = append(msgs, m)
		}
		if err := rows.Err(); err != nil {
			return History{}, err
		}
	}

	inboundIDs := make([]string, 0, len(msgs))
	for _, m := range msgs {
		if m.direction == "inbound" {
			inboundIDs = append(inboundIDs, m.messageID)
		}
	}
	inboundAtts, err := s.inboundAttachments(inboundIDs)
	if err != nil {
		return History{}, err
	}

	entries := make([]Entry, 0, len(msgs))
	for _, m := range msgs {
		atts := make([]Attachment, 0)
		if m.direction == "inbound" {
			if list := inboundAtts[m.messageID]; len(list) > 0 {
				atts = list
			}
		} else if m.attachmentsJSON != nil && *m.attachmentsJSON != "" {
			var raw []outboundAttachment
			if err := json.Unmarshal([]byte(*m.attachmentsJSON), &raw); err == nil {
				for _, item := range raw {
					atts = append(atts, Attachment{
						AttachmentID: nil,
						Name:         item.Name,
						Kind:         "file",
						State:        "ready",
						MediaType:    item.MediaType,
						SizeBytes:    item.SizeBytes,
					})
				}
			}
		}
		entries = append(entries, Entry{
			MessageID:         m.messageID,
			ProviderMessageID: m.providerMessageID,
			EditVersion:       m.editVersion,
			Seq:               m.seq,
			Direction:         m.direction,
			Sender:            m.sender,
			SenderKind:        m.senderKind,
			AtMs:              m.atMs,
			Body:              m.body,
			SystemMessageKind: m.systemMessageKind,
			Attachments:       atts,
		})
	}
	return History{
		Messages:  entries,
		HasBefore: offset > 0,
		HasAfter:  offset+int64(len(entries)) < total,
	}, nil
}

func (s *Store) inboundAttachments(messageIDs []string) (map[string][]Attachment, error) {
	out := make(map[string][]Attachment, len(messageIDs))
	if len(messageIDs) == 0 {
		return out, nil
	}
	args := make([]any, len(messageIDs))
	for i, id := range messageIDs {
		args[i] = id
	}
	rows, err := s.query(`SELECT message_id, attachment_id, name, kind, state, media_type, size_bytes
		FROM `+s.t.InboundAttachments+`
		WHERE message_id IN (`+placeholders(len(messageIDs))+`)
		ORDER BY message_id ASC, ordinal ASC`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var msgID, attID, name, kind, state string
		var mediaType sql.NullString
		var sizeBytes sql.NullInt64
		if err := rows.Scan(&msgID, &attID, &name, &kind, &state, &mediaType, &sizeBytes); err != nil {
			return nil, err
		}
		id := attID
		out[msgID] = append(out[msgID], Attachment{
			AttachmentID: &id,
			Name:         name,
			Kind:         kind,
			State:        state,
			MediaType:    nullString(mediaType),
			SizeBytes:    nullInt(sizeBytes),
		})
	}
	return out, rows.Err()
}

// Search searches messages across an agent's conversations using the dialect's FTS index
// for 3+-rune fragments and case-insensitive substring matching for shorter fragments.
func (s *Store) Search(p SearchParams) (Found, error) {
	if !slices.Contains([]string{"relevance", "time"}, p.Sort) {
		return Found{}, fmt.Errorf("conversation: invalid sort %q", p.Sort)
	}
	if p.Offset < 0 || p.Limit < 0 || p.Limit == math.MaxInt64 {
		return Found{}, errors.New("conversation: offset and limit out of range")
	}
	query := strings.TrimSpace(p.Query)
	var fragments []string
	seen := map[string]struct{}{}
	for _, f := range strings.Fields(query) {
		if _, ok := seen[f]; !ok {
			seen[f] = struct{}{}
			fragments = append(fragments, f)
		}
	}

	conds := []string{historyFilter}
	whereArgs := []any{s.agent}
	if p.ThreadID != nil {
		conds = append(conds, "message.thread_id = ?")
		whereArgs = append(whereArgs, *p.ThreadID)
	}
	if p.Sender != nil {
		if *p.Sender == "self" {
			conds = append(conds, "message.direction = 'outbound'")
		} else {
			token := strings.TrimPrefix(*p.Sender, "@")
			conds = append(conds, "message.direction = 'inbound'",
				"(LOWER(message.sender) = LOWER(?) OR (message.sender IS NULL AND message.sender_id = ?))")
			whereArgs = append(whereArgs, token, token)
		}
	}
	if p.AfterMs != nil {
		conds = append(conds, saidAtExpr+" >= ?")
		whereArgs = append(whereArgs, *p.AfterMs)
	}
	if p.BeforeMs != nil {
		conds = append(conds, saidAtExpr+" <= ?")
		whereArgs = append(whereArgs, *p.BeforeMs)
	}
	searchPred, searchArg := s.d.Search("message.message_id")
	for _, f := range fragments {
		if utf8.RuneCountInString(f) >= 3 {
			conds = append(conds, searchPred)
			whereArgs = append(whereArgs, searchArg(f))
		} else {
			conds = append(conds, s.d.Contains("message.body"))
			whereArgs = append(whereArgs, f)
		}
	}
	whereClause := strings.Join(conds, " AND ")

	var total int64
	if err := s.row(`SELECT COUNT(*) FROM `+s.t.Messages+` AS message WHERE `+whereClause, whereArgs...).Scan(&total); err != nil {
		return Found{}, err
	}

	useScore := p.Sort == "relevance" && len(fragments) > 0
	var selectSQL string
	var selectArgs []any
	if useScore {
		lowered := "LOWER(message.body)"
		bodyLen := s.d.CharLength("message.body")
		loweredLen := s.d.CharLength(lowered)
		coverage := make([]string, 0, len(fragments))
		scoreArgs := make([]any, 0, len(fragments))
		for _, f := range fragments {
			coverage = append(coverage, "("+loweredLen+" - "+s.d.CharLength("REPLACE("+lowered+", ?, '')")+")")
			scoreArgs = append(scoreArgs, strings.ToLower(f))
		}
		scoreExpr := "((" + strings.Join(coverage, " + ") + ") / (CASE WHEN " + bodyLen + " > 0 THEN 1.0 * " + bodyLen + " ELSE 1.0 END))"
		selectSQL = `SELECT ` + saidColumns + `, ` + scoreExpr + ` AS score
			FROM ` + s.t.Messages + ` AS message
			WHERE ` + whereClause + `
			ORDER BY score DESC, ` + saidAtExpr + ` DESC, message.seq DESC, message.message_id DESC
			LIMIT ? OFFSET ?`
		selectArgs = append(scoreArgs, whereArgs...)
		selectArgs = append(selectArgs, p.Limit+1, p.Offset)
	} else {
		selectSQL = `SELECT ` + saidColumns + `
			FROM ` + s.t.Messages + ` AS message
			WHERE ` + whereClause + `
			ORDER BY ` + saidAtExpr + ` DESC, message.seq DESC, message.message_id DESC
			LIMIT ? OFFSET ?`
		selectArgs = append(slices.Clone(whereArgs), p.Limit+1, p.Offset)
	}

	rows, err := s.query(selectSQL, selectArgs...)
	if err != nil {
		return Found{}, err
	}
	defer rows.Close()

	type scored struct {
		msg   said
		score float64
	}
	var all []scored
	for rows.Next() {
		var m said
		var sc float64
		if useScore {
			var scoreNull sql.NullFloat64
			m, err = scanSaid(rows, &scoreNull)
			sc = scoreNull.Float64
		} else {
			m, err = scanSaid(rows)
		}
		if err != nil {
			return Found{}, err
		}
		all = append(all, scored{m, sc})
	}
	if err := rows.Err(); err != nil {
		return Found{}, err
	}

	hasMore := int64(len(all)) > p.Limit
	if hasMore {
		all = all[:p.Limit]
	}

	threadIDs := make([]string, 0, len(all))
	seenThreads := make(map[string]struct{}, len(all))
	for _, item := range all {
		if _, ok := seenThreads[item.msg.threadID]; !ok {
			seenThreads[item.msg.threadID] = struct{}{}
			threadIDs = append(threadIDs, item.msg.threadID)
		}
	}
	threadNames, err := s.names(threadIDs)
	if err != nil {
		return Found{}, err
	}

	var pattern *regexp.Regexp
	if len(fragments) > 0 {
		ordered := slices.Clone(fragments)
		slices.SortFunc(ordered, func(a, b string) int {
			if diff := utf8.RuneCountInString(b) - utf8.RuneCountInString(a); diff != 0 {
				return diff
			}
			return strings.Compare(a, b)
		})
		escaped := make([]string, len(ordered))
		for i, f := range ordered {
			escaped[i] = regexp.QuoteMeta(f)
		}
		pattern = regexp.MustCompile("(?i)(" + strings.Join(escaped, "|") + ")")
	}

	hits := make([]Hit, 0, len(all))
	for _, item := range all {
		m := item.msg
		snip := buildSnippet(m.body, pattern)
		parts := splitParts(snip, pattern)
		var convName *string
		if info, ok := threadNames[m.threadID]; ok {
			convName = info.name
		}
		hits = append(hits, Hit{
			MessageID:         m.messageID,
			ProviderMessageID: m.providerMessageID,
			EditVersion:       m.editVersion,
			ThreadID:          m.threadID,
			Conversation:      convName,
			Kind:              m.kind,
			Channel:           m.channel,
			Direction:         m.direction,
			Sender:            m.sender,
			SenderKind:        m.senderKind,
			AtMs:              m.atMs,
			Snippet:           snip,
			Parts:             parts,
			Score:             item.score,
		})
	}

	var nextOffset *int64
	if hasMore {
		next := p.Offset + int64(len(hits))
		nextOffset = &next
	}
	return Found{
		Query:      query,
		Sort:       p.Sort,
		Messages:   hits,
		Total:      total,
		Offset:     p.Offset,
		HasMore:    hasMore,
		NextOffset: nextOffset,
	}, nil
}

func buildSnippet(body string, pattern *regexp.Regexp) string {
	text := strings.Join(strings.Fields(body), " ")
	runes := []rune(text)
	start := 0
	if pattern != nil {
		if loc := pattern.FindStringIndex(text); loc != nil {
			matchStart := utf8.RuneCountInString(text[:loc[0]])
			if matchStart > 80 {
				start = matchStart - 80
			}
		}
	}
	trim := 0
	if start > 0 {
		trim = 1
	}
	end := min(len(runes), start+excerptRunes-trim)
	if end < len(runes) {
		end--
	}
	var sb strings.Builder
	if start > 0 {
		sb.WriteRune('…')
	}
	sb.WriteString(string(runes[start:end]))
	if end < len(runes) {
		sb.WriteRune('…')
	}
	return sb.String()
}

func splitParts(snippet string, pattern *regexp.Regexp) []Part {
	if pattern == nil {
		return []Part{{Text: snippet, Matched: false}}
	}
	matches := pattern.FindAllStringIndex(snippet, -1)
	if len(matches) == 0 {
		return []Part{{Text: snippet, Matched: false}}
	}
	parts := make([]Part, 0, len(matches)*2+1)
	pos := 0
	for _, m := range matches {
		parts = append(parts, Part{Text: snippet[pos:m[0]], Matched: false})
		parts = append(parts, Part{Text: snippet[m[0]:m[1]], Matched: true})
		pos = m[1]
	}
	parts = append(parts, Part{Text: snippet[pos:], Matched: false})
	return parts
}

// Attachment looks up a ready inbound attachment's relative path and media type.
func (s *Store) Attachment(attachmentID string) (relativePath string, mediaType *string, found bool, err error) {
	var path sql.NullString
	var media sql.NullString
	err = s.row(`SELECT attachment.relative_path, attachment.media_type
		FROM `+s.t.InboundAttachments+` AS attachment
		JOIN `+s.t.Messages+` AS message ON message.message_id = attachment.message_id
		WHERE message.agent_id = ?
			AND message.direction = 'inbound'
			AND attachment.attachment_id = ?
			AND attachment.state = 'ready'`, s.agent, attachmentID).Scan(&path, &media)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil, false, nil
	}
	if err != nil {
		return "", nil, false, err
	}
	if !path.Valid || path.String == "" {
		return "", nil, false, nil
	}
	return path.String, nullString(media), true, nil
}

// Reminders lists scheduled reminders for the agent, optionally narrowed to threadID.
func (s *Store) Reminders(threadID *string) ([]Reminder, error) {
	conds := []string{"agent_id = ?", "state = 'scheduled'"}
	args := []any{s.agent}
	if threadID != nil {
		conds = append(conds, "owner_thread_id = ?")
		args = append(args, *threadID)
	}
	rows, err := s.query(`SELECT reminder_id, owner_thread_id, title, next_fire_at_ms, repeat_rule, timezone
		FROM `+s.t.Reminders+`
		WHERE `+strings.Join(conds, " AND ")+`
		ORDER BY next_fire_at_ms ASC, reminder_id ASC`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	type rawRem struct {
		id           string
		threadID     string
		title        string
		nextFireAtMs int64
		repeatRule   *string
		timezone     string
	}
	var list []rawRem
	var threadIDs []string
	seen := map[string]struct{}{}
	for rows.Next() {
		var r rawRem
		var repeat sql.NullString
		if err := rows.Scan(&r.id, &r.threadID, &r.title, &r.nextFireAtMs, &repeat, &r.timezone); err != nil {
			return nil, err
		}
		r.repeatRule = nullString(repeat)
		list = append(list, r)
		if _, ok := seen[r.threadID]; !ok {
			seen[r.threadID] = struct{}{}
			threadIDs = append(threadIDs, r.threadID)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	threadNames, err := s.names(threadIDs)
	if err != nil {
		return nil, err
	}
	out := make([]Reminder, 0, len(list))
	for _, r := range list {
		info := threadNames[r.threadID]
		out = append(out, Reminder{
			ReminderID:   r.id,
			ThreadID:     r.threadID,
			Conversation: info.name,
			Kind:         info.kind,
			Title:        r.title,
			NextFireAtMs: r.nextFireAtMs,
			RepeatRule:   r.repeatRule,
			Timezone:     r.timezone,
		})
	}
	return out, nil
}
