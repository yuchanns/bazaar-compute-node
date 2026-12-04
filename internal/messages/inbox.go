package messages

import (
	"database/sql"
	"slices"
	"strings"

	"github.com/yuchanns/bazaar-compute-node/internal/actor"
)

// InboxTarget is one conversation summary in an inbox listing.
type InboxTarget struct {
	Target               string
	ThreadID             string
	TargetKind           string
	PendingCount         int64
	LastActivityAtMs     int64
	Channel              string
	Review               string
	CanonicalTarget      string
	LatestMessageID      *string
	LatestSender         *Sender
	LatestProviderTimeMs *int64
	LatestReceivedAtMs   *int64
}

// InboxPage is one page of the inbox catalog.
type InboxPage struct {
	Targets       []InboxTarget
	Total         int64
	Offset        int64
	PendingReview int64
}

// unreadWhere matches notifying inbound messages past their thread's delivered cursor,
// scoped to agent when set.
func unreadWhere(agent *actor.Agent) (string, []any) {
	where := `message.direction = 'inbound' AND message.notifies_runtime = 1
		AND message.seq > COALESCE(consumer.delivered_through_seq, '')`
	if agent == nil {
		return where, nil
	}
	return where + ` AND message.agent_id = ?`, []any{*agent}
}

func (s *Store) unreadFrom() string {
	return `FROM ` + s.t.Messages + ` AS message LEFT JOIN ` + s.t.ConsumerCursors + ` AS consumer ON consumer.thread_id = message.thread_id`
}

// ListInboxTargets lists inbox targets ordered by latest activity. A nil limit lists every target.
func (s *Store) ListInboxTargets(limit *int64, offset int64, review string, thread *actor.Thread, pendingOnly bool) (InboxPage, error) {
	if limit != nil && *limit < 0 {
		return InboxPage{}, codedf("INVALID_COMMAND", "inbox limit must be non-negative")
	}
	if offset < 0 {
		return InboxPage{}, codedf("INVALID_COMMAND", "inbox offset must be non-negative")
	}
	historyWhere, historyArgs := filter{deliveryStates: historyStates}.where(s.agent, "")
	unread, unreadArgs := unreadWhere(&s.agent)
	activity := s.d.Greatest(
		"COALESCE(thread.last_activity_at_ms, 0)", "COALESCE(latest.activity_at_ms, 0)",
		"COALESCE(channel.last_inbound_at_ms, 0)", "COALESCE(channel.last_outbound_at_ms, 0)",
		"COALESCE(thread.updated_at_ms, 0)", "COALESCE(channel.updated_at_ms, 0)",
		"COALESCE(thread.created_at_ms, 0)", "COALESCE(channel.created_at_ms, 0)")
	catalogWhere, catalogArgs := "thread.agent_id = ?", []any{s.agent}
	if thread != nil {
		catalogWhere, catalogArgs = catalogWhere+" AND thread.id = ?", append(catalogArgs, *thread)
	}
	if pendingOnly {
		catalogWhere += " AND pending.pending_count > 0"
	}
	ctes := `WITH latest_message_ranked AS (
			SELECT thread_id, message_id, target, sender, sender_id, sender_display_name, provider_time_ms,
				COALESCE(received_at_ms, created_at_ms) AS activity_at_ms,
				ROW_NUMBER() OVER (PARTITION BY thread_id ORDER BY seq DESC, message_id DESC) AS message_rank
			FROM ` + s.t.Messages + ` WHERE ` + historyWhere + `
		), latest_message AS (
			SELECT * FROM latest_message_ranked WHERE message_rank = 1
		), pending_message AS (
			SELECT message.thread_id AS thread_id, COUNT(*) AS pending_count ` + s.unreadFrom() + ` WHERE ` + unread + `
			GROUP BY message.thread_id
		), target_catalog AS (
			SELECT thread.id AS thread_id,
				latest.target AS latest_target, channel.id AS channel_id,
				channel.target_kind AS target_kind, channel.channel AS channel, channel.review AS review,
				COALESCE(pending.pending_count, 0) AS pending_count,
				` + activity + ` AS last_activity_at_ms,
				latest.message_id AS latest_message_id, latest.sender AS latest_sender,
				latest.sender_id AS latest_sender_id, latest.sender_display_name AS latest_sender_display_name,
				latest.provider_time_ms AS latest_provider_time_ms, latest.activity_at_ms AS latest_received_at_ms
			FROM ` + s.t.Threads + ` AS thread
			JOIN ` + s.t.ChannelSessions + ` AS channel ON channel.agent_id = ? AND channel.id = thread.channel_session_id
			LEFT JOIN latest_message AS latest ON latest.thread_id = thread.id
			LEFT JOIN pending_message AS pending ON pending.thread_id = thread.id
			WHERE ` + catalogWhere + `
		) `
	args := append(append(append(append([]any{}, historyArgs...), unreadArgs...), s.agent), catalogArgs...)

	counts := map[string]int64{}
	rows, err := s.query(ctes+`SELECT review, COUNT(*) FROM target_catalog GROUP BY review`, args...)
	if err != nil {
		return InboxPage{}, err
	}
	for rows.Next() {
		var review string
		var n int64
		if err := rows.Scan(&review, &n); err != nil {
			rows.Close()
			return InboxPage{}, err
		}
		counts[review] = n
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return InboxPage{}, err
	}

	query, listArgs := ctes+`SELECT thread_id, latest_target, channel_id, target_kind, channel, review, pending_count, last_activity_at_ms,
		latest_message_id, latest_sender, latest_sender_id, latest_sender_display_name, latest_provider_time_ms,
		latest_received_at_ms FROM target_catalog`, args
	if review != "" {
		query, listArgs = query+` WHERE review = ?`, append(listArgs, review)
	}
	query += ` ORDER BY last_activity_at_ms DESC, thread_id`
	if limit != nil {
		query, listArgs = query+` LIMIT ? OFFSET ?`, append(listArgs, *limit, offset)
	}
	rows, err = s.query(query, listArgs...)
	list, err := all(rows, err, func(r scanner) (InboxTarget, error) {
		var t InboxTarget
		var latestTarget, latestID, sender, senderID, senderDisplay sql.NullString
		var channelID string
		var providerTime, received sql.NullInt64
		err := r.Scan(&t.ThreadID, &latestTarget, &channelID, &t.TargetKind, &t.Channel, &t.Review, &t.PendingCount, &t.LastActivityAtMs,
			&latestID, &sender, &senderID, &senderDisplay, &providerTime, &received)
		t.Target = t.TargetKind + ":" + channelID
		if latestTarget.Valid {
			t.Target = latestTarget.String
		}
		t.LatestMessageID, t.LatestProviderTimeMs, t.LatestReceivedAtMs = nullString(latestID), nullInt(providerTime), nullInt(received)
		if sender.Valid || senderID.Valid {
			t.LatestSender = &Sender{ID: nullString(senderID), Name: nullString(sender), DisplayName: nullString(senderDisplay)}
		}
		return t, err
	})
	if err != nil {
		return InboxPage{}, err
	}
	var total int64
	if review == "" {
		for _, n := range counts {
			total += n
		}
	} else {
		total = counts[review]
	}
	return InboxPage{Targets: list, Total: total, Offset: offset, PendingReview: counts[ReviewPending]}, nil
}

// ResolvedTarget is a target resolved to its thread and channel session.
type ResolvedTarget struct {
	Thread         Thread
	Session        ChannelSession
	HandleIsUnique bool
}

func (r ResolvedTarget) CanonicalTarget() string { return r.Session.CanonicalTarget() }
func (r ResolvedTarget) DisplayTarget() string   { return r.Session.DisplayTarget(r.HandleIsUnique) }

// ErrTargetNotFound and ErrAmbiguousTarget report target resolution failures.
var (
	ErrTargetNotFound  = codedf("INVALID_COMMAND", "inbox target does not resolve to an owned session")
	ErrAmbiguousTarget = codedf("INVALID_COMMAND", "inbox target resolves to more than one owned session")
)

// ResolveTargets resolves a target string to owned sessions: #label:id and group:id
// name a group, dm:@handle a DM by case-folded handle, and dm:id a DM by session id.
func (s *Store) ResolveTargets(raw string) ([]ResolvedTarget, error) {
	cond, args := "1 = 0", []any(nil)
	switch {
	case strings.HasPrefix(raw, "#"):
		if i := strings.LastIndex(raw, ":"); i > 1 && i < len(raw)-1 {
			cond, args = "channel.target_kind = 'group' AND channel.id = ?", []any{raw[i+1:]}
		}
	case strings.HasPrefix(raw, "dm:@") && len(raw) > 4:
		cond, args = "channel.target_kind = 'dm' AND channel.target_handle_key = ?", []any{casefold(raw[4:])}
	default:
		if kind, id, ok := strings.Cut(raw, ":"); ok && slices.Contains([]string{KindDM, KindGroup}, kind) && id != "" {
			cond, args = "channel.target_kind = ? AND channel.id = ?", []any{kind, id}
		}
	}
	rows, err := s.query(`SELECT `+prefixed(threadColumns, "thread")+`, `+prefixed(channelSessionColumns, "channel")+`,
		CASE WHEN channel.target_handle_key IS NULL THEN 1 ELSE (
			SELECT COUNT(*) FROM `+s.t.Threads+` AS matched_thread
			JOIN `+s.t.ChannelSessions+` AS matched_channel
				ON matched_channel.agent_id = ? AND matched_channel.id = matched_thread.channel_session_id
			WHERE matched_thread.agent_id = ? AND matched_channel.target_kind = 'dm'
				AND matched_channel.target_handle_key = channel.target_handle_key
		) END
		FROM `+s.t.Threads+` AS thread
		JOIN `+s.t.ChannelSessions+` AS channel ON channel.agent_id = ? AND channel.id = thread.channel_session_id
		WHERE thread.agent_id = ? AND `+cond+` ORDER BY thread.id`,
		append([]any{s.agent, s.agent, s.agent, s.agent}, args...)...)
	targets, err := all(rows, err, func(r scanner) (ResolvedTarget, error) {
		var raw sessionRaw
		var count int64
		thread, err := scanThread(r, append(raw.fields(), &count)...)
		if err != nil {
			return ResolvedTarget{}, err
		}
		sess, err := raw.session()
		if err != nil {
			return ResolvedTarget{}, err
		}
		return ResolvedTarget{Thread: thread, Session: sess, HandleIsUnique: count == 1}, nil
	})
	if err != nil {
		return nil, err
	}
	if len(targets) == 0 {
		return nil, ErrTargetNotFound
	}
	return targets, nil
}
