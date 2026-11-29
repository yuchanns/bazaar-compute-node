package conversation

import (
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"

	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

const defaultCheckPageLimit = 100

// CheckMessages drains unread notifying inbound messages across all approved conversations
// in reach (scopeConvID != "" restricts to that single conversation).
// Strictly filters is_outbound = 0 AND notifies_runtime = 1 AND seq > delivered_seq,
// caps each conversation page at 100 (advancing delivered_seq only to the page boundary
// when truncated so the rest arrive on the next check), updates process-local freshness
// snapshots, and returns referenced (reply_to/edit_of) messages outside the drained set.
func (s *Store) CheckMessages(ctx context.Context, agentID, scopeConvID string) (*CheckResult, error) {
	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}
	convs, err := s.approvedConvsInReach(ctx, db, agentID, scopeConvID)
	if err != nil {
		return nil, err
	}

	if len(convs) == 0 {
		return &CheckResult{}, nil
	}

	// Acquire shared conversation locks in deterministic sorted order and advance every
	// conversation's delivered_seq inside ONE atomic transaction so a late DB error or
	// context cancellation never discards messages whose cursor was already committed.
	convKeys := make([]string, 0, len(convs))
	for _, conv := range convs {
		convKeys = append(convKeys, "conv:"+conv.ID)
	}
	unlock := s.lockKeys(convKeys)
	defer unlock()

	tx, err := db.SQL.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	type freshnessUpdate struct {
		convID  string
		snapSeq int64
	}
	var (
		allMessages []Message
		allRefs     []Message
		seenRefIDs  = make(map[string]struct{})
		freshness   []freshnessUpdate
	)
	for _, conv := range convs {
		msgs, refs, snapSeq, err := s.checkOneConversationTx(ctx, db, tx, conv)
		if err != nil {
			return nil, err
		}
		if snapSeq > 0 {
			freshness = append(freshness, freshnessUpdate{convID: conv.ID, snapSeq: snapSeq})
		}
		allMessages = append(allMessages, msgs...)
		for _, r := range refs {
			if _, dup := seenRefIDs[r.ID]; !dup {
				seenRefIDs[r.ID] = struct{}{}
				allRefs = append(allRefs, r)
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}
	for _, u := range freshness {
		s.ObserveFreshness(u.convID, u.snapSeq)
	}

	slices.SortFunc(allMessages, func(a, b Message) int {
		if c := cmp.Compare(a.EffectiveReceivedAtMs(), b.EffectiveReceivedAtMs()); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Seq, b.Seq); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})

	return &CheckResult{
		Messages:           allMessages,
		ReferencedMessages: allRefs,
	}, nil
}

func (s *Store) checkOneConversationTx(ctx context.Context, db *storage.DB, tx *sql.Tx, conv Conversation) ([]Message, []Message, int64, error) {
	freshConv, err := s.getConversationQ(ctx, db, tx, conv.AgentID, conv.ID)
	if err != nil || freshConv == nil || freshConv.ReviewStatus != ReviewApproved {
		return nil, nil, 0, err
	}
	displayTarget, err := s.displayTargetQ(ctx, db, tx, *freshConv)
	if err != nil {
		return nil, nil, 0, err
	}

	rows, err := querySQL(ctx, db, tx,
		`SELECT `+messageSelectCols+` FROM messages
		 WHERE conversation_id = ? AND is_outbound = 0 AND notifies_runtime = 1 AND seq > ?
		 ORDER BY seq ASC LIMIT ?`,
		freshConv.ID, freshConv.DeliveredSeq, defaultCheckPageLimit,
	)
	if err != nil {
		return nil, nil, 0, err
	}
	var msgs []Message
	for rows.Next() {
		m, scanErr := scanMessage(rows)
		if scanErr != nil {
			rows.Close()
			return nil, nil, 0, scanErr
		}
		m.Target = displayTarget
		msgs = append(msgs, m)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, nil, 0, err
	}
	rows.Close()

	if err := s.loadAttachments(ctx, db, tx, msgs); err != nil {
		return nil, nil, 0, err
	}

	var latestSeq int64
	if len(msgs) == defaultCheckPageLimit {
		// Full page: stop cursor at last returned seq so remaining unread messages come next check.
		latestSeq = msgs[len(msgs)-1].Seq
	} else {
		if err := queryRowSQL(ctx, db, tx,
			`SELECT COALESCE(MAX(seq), 0) FROM messages WHERE conversation_id = ? AND is_outbound = 0`,
			freshConv.ID,
		).Scan(&latestSeq); err != nil {
			return nil, nil, 0, err
		}
	}

	refs, err := s.resolveReferencedMessagesQ(ctx, db, tx, freshConv.ID, msgs, displayTarget)
	if err != nil {
		return nil, nil, 0, err
	}

	if latestSeq > freshConv.DeliveredSeq {
		// 0.3 parity: advancing the consumer cursor does NOT mutate conversations.updated_at.
		if _, err := execSQL(ctx, db, tx,
			`UPDATE conversations SET delivered_seq = ? WHERE id = ?`,
			latestSeq, freshConv.ID,
		); err != nil {
			return nil, nil, 0, err
		}
	}

	snapSeq := latestSeq
	if freshConv.DeliveredSeq > snapSeq {
		snapSeq = freshConv.DeliveredSeq
	}
	return msgs, refs, snapSeq, nil
}

// CheckInbox returns non-destructive pending target summaries for conversations in reach
// with unread notifying inbound messages (is_outbound = 0 AND notifies_runtime = 1 AND seq > delivered_seq).
// 0.3 parity (F43, F44): executes inside ONE read-only snapshot transaction; latest-msg is computed
// from ALL history-visible messages (inbound + sent/queued outbound), sorted by full activity timestamp.
func (s *Store) CheckInbox(ctx context.Context, agentID, scopeConvID string) ([]PendingTarget, error) {
	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}
	var out []PendingTarget
	err = db.Read(ctx, storage.ReadOptions{Snapshot: true}, func(rCtx context.Context, q storage.Querier) error {
		convs, err := s.approvedConvsInReachQ(rCtx, db, q, agentID, scopeConvID)
		if err != nil {
			return err
		}
		for _, conv := range convs {
			rows, err := querySQL(rCtx, db, q,
				`SELECT id, mentions_agent
				 FROM messages
				 WHERE conversation_id = ? AND is_outbound = 0 AND notifies_runtime = 1 AND seq > ?
				 ORDER BY seq ASC`,
				conv.ID, conv.DeliveredSeq,
			)
			if err != nil {
				return err
			}
			var (
				count      int
				firstID    string
				anyMention bool
				id         string
				mentions   int
			)
			for rows.Next() {
				if scanErr := rows.Scan(&id, &mentions); scanErr != nil {
					rows.Close()
					return scanErr
				}
				count++
				if count == 1 {
					firstID = id
				}
				if mentions != 0 {
					anyMention = true
				}
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return err
			}
			rows.Close()
			if count == 0 {
				continue
			}

			// 0.3 parity (F44): latest visible message across ALL readable history (inbound + sent/queued outbound).
			var (
				latestID     string
				latestHandle string
				latestSID    string
				latestSName  string
				latestRecv   sql.NullInt64
				latestCreate int64
			)
			err = queryRowSQL(rCtx, db, q,
				`SELECT id, sender_handle, sender_id, sender_name, received_at_ms, created_at
				 FROM messages
				 WHERE conversation_id = ? AND (is_outbound = 0 OR delivery_state IN ('sent', 'queued'))
				 ORDER BY seq DESC, id DESC LIMIT 1`,
				conv.ID,
			).Scan(&latestID, &latestHandle, &latestSID, &latestSName, &latestRecv, &latestCreate)
			if err != nil && err != sql.ErrNoRows {
				return err
			}
			latestSender := latestSName
			if latestHandle != "" {
				latestSender = latestHandle
			} else if latestSID != "" {
				latestSender = latestSID
			}
			latestMsgAt := latestCreate
			if latestRecv.Valid && latestRecv.Int64 > 0 {
				latestMsgAt = latestRecv.Int64
			}
			activityAt := max(latestMsgAt, conv.LastInboundAt, conv.LastOutboundAt, conv.UpdatedAt, conv.CreatedAt)

			displayTarget, err := s.displayTargetQ(rCtx, db, q, conv)
			if err != nil {
				return err
			}
			out = append(out, PendingTarget{
				ConversationID: conv.ID,
				Target:         displayTarget,
				Kind:           conv.Kind,
				PendingCount:   count,
				FirstMsgID:     firstID,
				LatestMsgID:    latestID,
				LatestSender:   latestSender,
				LatestAt:       activityAt,
				MentionsAgent:  anyMention,
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	slices.SortFunc(out, func(a, b PendingTarget) int {
		if c := cmp.Compare(b.LatestAt, a.LatestAt); c != 0 {
			return c
		}
		return cmp.Compare(a.ConversationID, b.ConversationID)
	})
	return out, nil
}

const qualifiedMessageSelectCols = `m.id, m.conversation_id, m.agent_id, m.seq, m.target, m.provider_msg_id, m.provider_msg_ids_json,
	m.sender_id, m.sender_handle, m.sender_name, m.sender_type, m.body, m.reply_to_id, m.edit_of_id, m.edit_version,
	m.mentions_agent, m.notifies_runtime, m.is_outbound, m.delivery_state, m.error_message, m.metadata_json,
	m.provider_time_ms, m.received_at_ms, m.provider_attempted_at_ms, m.completed_at_ms, m.provider_receipt_ref, m.error_kind, m.created_at`

// UnreadSummary returns the count and up to limit latest unread notifying inbound messages
// from a single read-only snapshot transaction (0.3 F37, F43 parity).
func (s *Store) UnreadSummary(ctx context.Context, agentID, scopeConvID string, limit int) (*UnreadSummary, error) {
	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}
	var res *UnreadSummary
	err = db.Read(ctx, storage.ReadOptions{Snapshot: true}, func(rCtx context.Context, q storage.Querier) error {
		var (
			total int
			args  []any
		)
		where := `c.agent_id = ? AND c.review_status = 'approved' AND m.is_outbound = 0 AND m.notifies_runtime = 1 AND m.seq > c.delivered_seq`
		args = append(args, agentID)
		if scopeConvID != "" {
			where += ` AND c.id = ?`
			args = append(args, scopeConvID)
		}
		if err := queryRowSQL(rCtx, db, q,
			`SELECT COUNT(*) FROM messages m JOIN conversations c ON c.id = m.conversation_id WHERE `+where,
			args...,
		).Scan(&total); err != nil {
			return err
		}
		out := &UnreadSummary{Total: total}
		if limit <= 0 || total == 0 {
			res = out
			return nil
		}
		qArgs := append(slices.Clone(args), limit)
		rows, err := querySQL(rCtx, db, q,
			`SELECT `+qualifiedMessageSelectCols+`
			 FROM messages m JOIN conversations c ON c.id = m.conversation_id
			 WHERE `+where+`
			 ORDER BY m.seq DESC, m.id DESC LIMIT ?`,
			qArgs...,
		)
		if err != nil {
			return err
		}
		for rows.Next() {
			m, scanErr := scanMessage(rows)
			if scanErr != nil {
				rows.Close()
				return scanErr
			}
			out.Messages = append(out.Messages, m)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()
		slices.Reverse(out.Messages)
		if err := s.loadAttachments(rCtx, db, q, out.Messages); err != nil {
			return err
		}
		res = out
		return nil
	})
	if err != nil {
		return nil, err
	}
	return res, nil
}

// ListUnreadOwners returns every (agent_id, conversation_id) with unread notifying messages
// for startup wakeup recovery (0.3 R1 parity: does NOT filter review_status='approved' because
// notifies_runtime=1 already enforces review policy for user messages while permitting fired
// system reminders on any owned conversation; loads attachments on trigger messages).
func (s *Store) ListUnreadOwners(ctx context.Context, agentID string) ([]UnreadOwner, error) {
	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}
	var owners []UnreadOwner
	err = db.Read(ctx, storage.ReadOptions{Snapshot: true}, func(rCtx context.Context, q storage.Querier) error {
		var (
			query string
			args  []any
		)
		if agentID != "" {
			query = `SELECT ` + conversationSelectCols + ` FROM conversations
			         WHERE agent_id = ?
			           AND EXISTS (
			             SELECT 1 FROM messages m
			             WHERE m.conversation_id = conversations.id
			               AND m.is_outbound = 0 AND m.notifies_runtime = 1
			               AND m.seq > conversations.delivered_seq
			           )
			         ORDER BY agent_id ASC, id ASC`
			args = append(args, agentID)
		} else {
			query = `SELECT ` + conversationSelectCols + ` FROM conversations
			         WHERE EXISTS (
			             SELECT 1 FROM messages m
			             WHERE m.conversation_id = conversations.id
			               AND m.is_outbound = 0 AND m.notifies_runtime = 1
			               AND m.seq > conversations.delivered_seq
			           )
			         ORDER BY agent_id ASC, id ASC`
		}
		rows, err := querySQL(rCtx, db, q, query, args...)
		if err != nil {
			return err
		}
		var convs []Conversation
		for rows.Next() {
			c, scanErr := scanConversation(rows)
			if scanErr != nil {
				rows.Close()
				return scanErr
			}
			convs = append(convs, c)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()

		for _, c := range convs {
			row := queryRowSQL(rCtx, db, q,
				`SELECT `+messageSelectCols+` FROM messages
				 WHERE conversation_id = ? AND is_outbound = 0 AND notifies_runtime = 1 AND seq > ?
				 ORDER BY seq DESC, id DESC LIMIT 1`,
				c.ID, c.DeliveredSeq,
			)
			m, scanErr := scanMessage(row)
			if scanErr != nil {
				if scanErr == sql.ErrNoRows {
					continue
				}
				return scanErr
			}
			proj, derr := s.displayTargetQ(rCtx, db, q, c)
			if derr != nil {
				return derr
			}
			m.Target = proj
			if err := s.attachMessagesQ(rCtx, db, q, []Message{m}, func(_ int, atts []Attachment) {
				m.Attachments = atts
			}); err != nil {
				return err
			}
			owners = append(owners, UnreadOwner{
				AgentID:        c.AgentID,
				ConversationID: c.ID,
				TriggerMessage: m,
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return owners, nil
}

// ListUnreadMessagesWithPendingAttachments returns all unread inbound messages in an approved
// conversation that still have at least one attachment in 'downloading' status,
// so startup/recovery paths can materialize interrupted attachment downloads before waking actors.
func (s *Store) ListUnreadMessagesWithPendingAttachments(ctx context.Context, agentID, convID string) ([]Message, error) {
	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}
	var msgs []Message
	err = db.Read(ctx, storage.ReadOptions{Snapshot: true}, func(rCtx context.Context, q storage.Querier) error {
		rows, err := querySQL(rCtx, db, q,
			`SELECT `+qualifiedMessageSelectCols+`
			 FROM messages m
			 JOIN conversations c ON c.id = m.conversation_id
			 WHERE c.agent_id = ? AND c.id = ? AND c.review_status = 'approved'
			   AND m.is_outbound = 0 AND m.seq > c.delivered_seq
			   AND EXISTS (
			     SELECT 1 FROM message_attachments a
			     WHERE a.message_id = m.id AND a.status = 'downloading'
			   )
			 ORDER BY m.seq ASC`,
			agentID, convID,
		)
		if err != nil {
			return err
		}
		for rows.Next() {
			m, scanErr := scanMessage(rows)
			if scanErr != nil {
				rows.Close()
				return scanErr
			}
			msgs = append(msgs, m)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()
		return s.loadAttachments(rCtx, db, q, msgs)
	})
	if err != nil {
		return nil, err
	}
	return msgs, nil
}

// ReadHistory reads message history for a conversation WITHOUT advancing delivered_seq (0.3 P0 parity!).
// Only updates the process-local freshness snapshot for SendMessage freshness checks.
func (s *Store) ReadHistory(
	ctx context.Context,
	agentID, scopeConvID, rawTarget, aroundMsgID string,
	limit int,
	reviewFilter string,
) (*ReadResult, error) {
	if limit <= 0 {
		limit = 100
	}
	if reviewFilter == "" {
		reviewFilter = ReviewApproved
	}
	conv, err := s.ResolveTarget(ctx, agentID, rawTarget)
	if err != nil {
		return nil, err
	}
	if err := requireInReach(scopeConvID, conv.ID, rawTarget); err != nil {
		return nil, err
	}
	if reviewFilter != "*" {
		norm, normErr := NormalizeReviewStatus(reviewFilter)
		if normErr != nil {
			return nil, normErr
		}
		if conv.ReviewStatus != norm {
			return nil, &CommandError{
				Code:    "TARGET_NOT_FOUND",
				Message: fmt.Sprintf("inbox target is not %s: %s", norm, rawTarget),
			}
		}
	}

	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}

	// Hold the shared conversation lock and use a single transaction snapshot so RecordInbound
	// cannot commit between loading the history window and computing the freshness watermark.
	unlock := s.lockKey("conv:" + conv.ID)
	defer unlock()

	tx, err := db.SQL.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	freshConv, err := s.getConversationQ(ctx, db, tx, agentID, conv.ID)
	if err != nil {
		return nil, err
	}
	if freshConv == nil {
		return nil, &CommandError{
			Code:    "TARGET_NOT_FOUND",
			Message: fmt.Sprintf("inbox target does not resolve to an owned session: %s", rawTarget),
		}
	}
	if reviewFilter != "*" {
		norm, _ := NormalizeReviewStatus(reviewFilter)
		if freshConv.ReviewStatus != norm {
			return nil, &CommandError{
				Code:    "TARGET_NOT_FOUND",
				Message: fmt.Sprintf("inbox target is not %s: %s", norm, rawTarget),
			}
		}
	}
	conv = freshConv

	displayTarget, err := s.displayTargetQ(ctx, db, tx, *conv)
	if err != nil {
		return nil, err
	}

	const histFilter = `conversation_id = ? AND (is_outbound = 0 OR delivery_state IN ('sent', 'queued'))`
	var (
		msgs   []Message
		offset int
	)

	around := strings.TrimSpace(aroundMsgID)
	if around != "" {
		var anchorSeq int64
		err := queryRowSQL(ctx, db, tx,
			`SELECT seq FROM messages WHERE `+histFilter+` AND id = ?`,
			conv.ID, around,
		).Scan(&anchorSeq)
		if err == sql.ErrNoRows {
			return nil, &CommandError{
				Code:    "MESSAGE_NOT_FOUND",
				Message: fmt.Sprintf("message not found in requested history: %s", around),
			}
		}
		if err != nil {
			return nil, err
		}
		var totalCount, anchorPos int
		if err := queryRowSQL(ctx, db, tx,
			`SELECT COUNT(*) FROM messages WHERE `+histFilter, conv.ID,
		).Scan(&totalCount); err != nil {
			return nil, err
		}
		if err := queryRowSQL(ctx, db, tx,
			`SELECT COUNT(*) FROM messages WHERE `+histFilter+` AND seq <= ?`, conv.ID, anchorSeq,
		).Scan(&anchorPos); err != nil {
			return nil, err
		}
		startPos := max(anchorPos-limit/2, 1)
		startPos = min(startPos, max(totalCount-limit+1, 1))
		offset = startPos - 1

		rows, err := querySQL(ctx, db, tx,
			`SELECT `+messageSelectCols+` FROM messages WHERE `+histFilter+` ORDER BY seq ASC LIMIT ? OFFSET ?`,
			conv.ID, limit, offset,
		)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			m, scanErr := scanMessage(rows)
			if scanErr != nil {
				rows.Close()
				return nil, scanErr
			}
			m.Target = displayTarget
			msgs = append(msgs, m)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
	} else {
		// 0.3 parity (F36 / operations.py:129-137): without --around, list_messages uses
		// latest=False (ORDER BY seq ASC LIMIT ?), returning the oldest page.
		rows, err := querySQL(ctx, db, tx,
			`SELECT `+messageSelectCols+` FROM messages WHERE `+histFilter+` ORDER BY seq ASC LIMIT ?`,
			conv.ID, limit,
		)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			m, scanErr := scanMessage(rows)
			if scanErr != nil {
				rows.Close()
				return nil, scanErr
			}
			m.Target = displayTarget
			msgs = append(msgs, m)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
	}

	if err := s.loadAttachments(ctx, db, tx, msgs); err != nil {
		return nil, err
	}
	refs, err := s.resolveReferencedMessagesQ(ctx, db, tx, conv.ID, msgs, displayTarget)
	if err != nil {
		return nil, err
	}

	var oldestSeq, latestSeq int64
	if err := queryRowSQL(ctx, db, tx,
		`SELECT COALESCE(MIN(seq), 0), COALESCE(MAX(seq), 0) FROM messages WHERE `+histFilter,
		conv.ID,
	).Scan(&oldestSeq, &latestSeq); err != nil {
		return nil, err
	}

	// Update process-local freshness snapshot ONLY — NEVER mutate delivered_seq!
	s.ObserveFreshness(conv.ID, latestSeq)

	res := &ReadResult{
		Conversation:       *conv,
		Messages:           msgs,
		ReferencedMessages: refs,
		SnapshotSeq:        latestSeq,
	}
	if len(msgs) > 0 {
		res.FirstSeq = msgs[0].Seq
		res.LastSeq = msgs[len(msgs)-1].Seq
		res.HasBefore = oldestSeq > 0 && msgs[0].Seq > oldestSeq
	}
	return res, nil
}

// UnfollowThread stops ordinary group/thread delivery for a conversation (no-op on DMs).
// Mirrors 0.3 NodeMessageService.unfollow_thread (service.py:1176-1223).
func (s *Store) UnfollowThread(ctx context.Context, agentID, scopeConvID, rawTarget string) (*UnfollowResult, error) {
	conv, err := s.ResolveTarget(ctx, agentID, rawTarget)
	if err != nil {
		return nil, err
	}
	if err := requireInReach(scopeConvID, conv.ID, rawTarget); err != nil {
		return nil, err
	}
	if err := requireApproved(*conv, rawTarget); err != nil {
		return nil, err
	}

	unlock := s.lockKey("conv:" + conv.ID)
	defer unlock()

	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}
	freshConv, err := s.getConversationQ(ctx, db, db.SQL, agentID, conv.ID)
	if err != nil {
		return nil, err
	}
	if freshConv == nil {
		return nil, &CommandError{Code: "TARGET_NOT_FOUND", Message: fmt.Sprintf("Thread target is not found: %s", rawTarget)}
	}
	if err := requireApproved(*freshConv, rawTarget); err != nil {
		return nil, err
	}
	var inboundCount int
	if err := queryRowSQL(ctx, db, db.SQL,
		`SELECT COUNT(*) FROM messages WHERE conversation_id = ? AND is_outbound = 0`,
		freshConv.ID,
	).Scan(&inboundCount); err != nil {
		return nil, err
	}
	if inboundCount == 0 {
		return nil, &CommandError{Code: "TARGET_NOT_FOUND", Message: fmt.Sprintf("Thread target is not found: %s", rawTarget)}
	}

	changed := freshConv.Kind != KindDM && freshConv.Following
	if changed {
		if _, err := execSQL(ctx, db, db.SQL,
			`UPDATE conversations SET following = 0, updated_at = ? WHERE id = ?`,
			s.nowMs(), freshConv.ID,
		); err != nil {
			return nil, err
		}
	}
	displayTarget, err := s.displayTargetQ(ctx, db, db.SQL, *freshConv)
	if err != nil {
		return nil, err
	}
	return &UnfollowResult{
		Target:  displayTarget,
		Changed: changed,
	}, nil
}

// FindKnownSender finds the most recent inbound sender matching token (handle case-insensitive first,
// then exact sender_id). Matches BOTH human and agent senders so bot-to-bot DMs (`dm:@other_bot`)
// work identically to 0.3 repository/__init__.py:804-851 (fixes P0 #10!).
func (s *Store) FindKnownSender(ctx context.Context, agentID, token string) (*KnownSender, error) {
	tok := strings.TrimSpace(strings.TrimPrefix(token, "@"))
	if tok == "" {
		return nil, nil
	}
	db, err := s.db(ctx)
	if err != nil {
		return nil, err
	}
	lowerHandle := db.LowerExpr("m.sender_handle")
	queries := []struct {
		sql  string
		args []any
	}{
		{
			sql: `SELECT c.channel_id, c.channel_identity, m.sender_id, m.sender_handle, m.sender_name, m.sender_type
			      FROM messages m JOIN conversations c ON c.id = m.conversation_id
			      WHERE m.agent_id = ? AND m.is_outbound = 0 AND m.sender_type != 'system'
			        AND ` + lowerHandle + ` = ?
			      ORDER BY m.seq DESC, m.id DESC LIMIT 1`,
			args: []any{agentID, strings.ToLower(tok)},
		},
		{
			sql: `SELECT c.channel_id, c.channel_identity, m.sender_id, m.sender_handle, m.sender_name, m.sender_type
			      FROM messages m JOIN conversations c ON c.id = m.conversation_id
			      WHERE m.agent_id = ? AND m.is_outbound = 0 AND m.sender_type != 'system'
			        AND m.sender_id = ?
			      ORDER BY m.seq DESC, m.id DESC LIMIT 1`,
			args: []any{agentID, tok},
		},
	}
	for _, q := range queries {
		var ks KnownSender
		err := queryRowSQL(ctx, db, db.Reader(), q.sql, q.args...).Scan(
			&ks.ChannelID, &ks.ChannelIdentity, &ks.SenderID, &ks.SenderHandle, &ks.SenderName, &ks.SenderType,
		)
		if err == sql.ErrNoRows {
			continue
		}
		if err != nil {
			return nil, err
		}
		if ks.SenderHandle == "" && ks.SenderID == "" {
			continue
		}
		return &ks, nil
	}
	return nil, nil
}

func (s *Store) approvedConvsInReach(ctx context.Context, db *storage.DB, agentID, scopeConvID string) ([]Conversation, error) {
	return s.approvedConvsInReachQ(ctx, db, db.Reader(), agentID, scopeConvID)
}

func (s *Store) approvedConvsInReachQ(ctx context.Context, db *storage.DB, q readQuerier, agentID, scopeConvID string) ([]Conversation, error) {
	var (
		rows *sql.Rows
		err  error
	)
	if scopeConvID != "" {
		rows, err = querySQL(ctx, db, q,
			`SELECT `+conversationSelectCols+` FROM conversations
			 WHERE agent_id = ? AND id = ? AND review_status = 'approved'
			 ORDER BY id ASC`,
			agentID, scopeConvID,
		)
	} else {
		rows, err = querySQL(ctx, db, q,
			`SELECT `+conversationSelectCols+` FROM conversations
			 WHERE agent_id = ? AND review_status = 'approved'
			 ORDER BY id ASC`,
			agentID,
		)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Conversation
	for rows.Next() {
		c, scanErr := scanConversation(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, c)
	}
	return out, rows.Err()
}
