package messages

import (
	"database/sql"
	"encoding/json/v2"
	"errors"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/actor"
	"github.com/yuchanns/bazaar-compute-node/internal/ids"
)

// KnownSender is a sender this agent has already received a message from.
type KnownSender struct {
	Sender          Sender
	Channel         string
	ChannelIdentity *string
	SenderKind      string
}

// FindKnownSender resolves a sender by handle first, then by provider id; a display
// name is never treated as an address.
func (s *Store) FindKnownSender(token string) (KnownSender, bool, error) {
	for _, cond := range []string{"LOWER(sender) = LOWER(?)", "sender_id = ?"} {
		var channelSession string
		var sender, senderID, display, metadata sql.NullString
		err := s.row(`SELECT channel_session_id, sender, sender_id, sender_display_name, metadata_json FROM `+s.t.Messages+`
			WHERE agent_id = ? AND direction = 'inbound' AND `+cond+` ORDER BY COALESCE(received_at_ms, provider_time_ms, 0) DESC, seq DESC, message_id DESC LIMIT 1`, s.agent, token).
			Scan(&channelSession, &sender, &senderID, &display, &metadata)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return KnownSender{}, false, err
		}
		channel, ok, err := s.GetChannelSession(channelSession)
		if err != nil {
			return KnownSender{}, false, err
		}
		if !ok || (!sender.Valid && !senderID.Valid) {
			continue
		}
		decodedMeta, err := decodeMetadata(metadata)
		if err != nil {
			return KnownSender{}, false, err
		}
		kind, _ := decodedMeta["sender_kind"].(string)
		if kind == "" {
			kind = SenderUnknown
		}
		return KnownSender{
			Sender:          Sender{ID: nullString(senderID), Name: nullString(sender), DisplayName: nullString(display)},
			Channel:         channel.Channel,
			ChannelIdentity: channel.ChannelIdentity,
			SenderKind:      kind,
		}, true, nil
	}
	return KnownSender{}, false, nil
}

// UpdateInboundAttachments records what became of an inbound message's attachments.
func (s *Store) UpdateInboundAttachments(messageID string, attachments []Attachment) error {
	for _, a := range attachments {
		if err := s.exec(`UPDATE `+s.t.InboundAttachments+` SET state = ?, relative_path = ?, size_bytes = ?, error = ?,
			name = COALESCE(NULLIF(?, ''), name), media_type = COALESCE(?, media_type)
			WHERE attachment_id = ? AND message_id = (
				SELECT message_id FROM `+s.t.Messages+` WHERE agent_id = ? AND message_id = ? AND direction = 'inbound')`,
			a.State, a.RelativePath, a.SizeBytes, a.Error, a.Name, a.MediaType, a.AttachmentID, s.agent, messageID); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) ListReadyAttachmentPaths() ([]string, error) {
	rows, err := s.query(`SELECT attachment.relative_path FROM `+s.t.InboundAttachments+` AS attachment
		JOIN `+s.t.Messages+` AS message ON message.message_id = attachment.message_id
		WHERE message.agent_id = ? AND message.direction = 'inbound' AND attachment.state = 'ready'
			AND attachment.relative_path IS NOT NULL
		ORDER BY attachment.attachment_id`, s.agent)
	return all(rows, err, func(r scanner) (string, error) {
		var p string
		err := r.Scan(&p)
		return p, err
	})
}

// UnreadOwner is a thread with unread notifying messages and the latest of them.
type UnreadOwner struct {
	Agent   actor.Agent
	Trigger Message
}

// ListUnreadOwners lists threads with unread notifying messages for agent when set,
// or across all agents otherwise.
func ListUnreadOwners(s *Store, agent *actor.Agent) ([]UnreadOwner, error) {
	where, args := unreadWhere(agent)
	rows, err := s.query(`WITH unread_ranked AS (
			SELECT `+prefixed(messageColumns, "message")+`,
				ROW_NUMBER() OVER (PARTITION BY message.agent_id, message.thread_id
					ORDER BY message.seq DESC, message.message_id DESC) AS unread_rank
			`+s.unreadFrom()+` WHERE `+where+`
		) SELECT `+messageColumns+`, agent_id FROM unread_ranked WHERE unread_rank = 1 ORDER BY agent_id, thread_id`, args...)
	owners, err := all(rows, err, func(r scanner) (UnreadOwner, error) {
		var o UnreadOwner
		m, err := scanMessage(r, &o.Agent)
		o.Trigger = m
		return o, err
	})
	if err != nil {
		return nil, err
	}
	msgs := make([]Message, len(owners))
	for i, o := range owners {
		msgs[i] = o.Trigger
	}
	if err := s.attachInbound(msgs); err != nil {
		return nil, err
	}
	for i := range owners {
		owners[i].Trigger = msgs[i]
	}
	return owners, nil
}

func (s *Store) ListUnreadMessages(limit int64) ([]Message, error) {
	if limit < 0 {
		return nil, codedf("INVALID_COMMAND", "unread limit must be non-negative")
	}
	where, args := unreadWhere(&s.agent)
	msgs, err := s.messagesFromRows(s.query(`SELECT `+prefixed(messageColumns, "message")+` `+s.unreadFrom()+
		` WHERE `+where+` ORDER BY COALESCE(message.received_at_ms, message.provider_time_ms, 0) DESC, message.seq DESC, message.message_id DESC LIMIT ?`, append(args, limit)...))
	for i, j := 0, len(msgs)-1; i < j; i, j = i+1, j-1 {
		msgs[i], msgs[j] = msgs[j], msgs[i]
	}
	return msgs, err
}

func (s *Store) CountUnreadMessages() (int64, error) {
	where, args := unreadWhere(&s.agent)
	var n int64
	err := s.row(`SELECT COUNT(*) `+s.unreadFrom()+` WHERE `+where, args...).Scan(&n)
	return n, err
}

func (s *Store) nextSeq(threadID string) (int64, error) {
	var seq int64
	err := s.row(`SELECT COALESCE(MAX(seq), 0) + 1 FROM `+s.t.Messages+` WHERE thread_id = ?`, threadID).Scan(&seq)
	return seq, err
}

// SaveMessage persists an inbound, system, or outbound message.
func (s *Store) SaveMessage(m Message) (Message, error) {
	switch m.Direction {
	case Inbound:
		if m.SenderKind() == SenderSystem {
			return s.saveSystem(m)
		}
		return s.saveInbound(m)
	case Outbound:
		return s.saveOutbound(m)
	default:
		return m, errorf("invalid message direction: %q", m.Direction)
	}
}

// availableMessageID keeps id, or scopes it to this agent when another agent owns it.
func (s *Store) availableMessageID(id string) (string, error) {
	var owner string
	err := s.row(`SELECT agent_id FROM `+s.t.Messages+` WHERE message_id = ?`, id).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		return id, nil
	}
	if err != nil {
		return "", err
	}
	if owner == s.agent.ID() {
		return "", errorf("message id is already bound to another message")
	}
	id = s.localID("message", id)
	if err := s.row(`SELECT agent_id FROM `+s.t.Messages+` WHERE message_id = ?`, id).Scan(&owner); err == nil {
		return "", errorf("Agent-scoped message id is already in use")
	} else if !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	return id, nil
}

// resolveReply points reply_to_message_id at the earlier message in the same thread it
// refers to, trying this agent's scoped id when the provider id is not found.
func (s *Store) resolveReply(m Message) (Message, error) {
	if m.ReplyToMessageID == nil {
		return m, nil
	}
	find := func(id string) (string, string, int64, error) {
		var mid, thread string
		var seq int64
		err := s.row(`SELECT message_id, thread_id, seq FROM `+s.t.Messages+` WHERE agent_id = ? AND message_id = ?`, s.agent, id).Scan(&mid, &thread, &seq)
		return mid, thread, seq, err
	}
	mid, thread, seq, err := find(*m.ReplyToMessageID)
	if errors.Is(err, sql.ErrNoRows) {
		mid, thread, seq, err = find(s.localID("message", *m.ReplyToMessageID))
	}
	if errors.Is(err, sql.ErrNoRows) {
		return m, errorf("reply_to_message_id does not reference a message")
	}
	if err != nil {
		return m, err
	}
	if thread != m.ThreadID {
		return m, errorf("reply_to_message_id must belong to the same session")
	}
	if seq >= m.Seq {
		return m, errorf("reply_to_message_id must reference an earlier message")
	}
	m.ReplyToMessageID = &mid
	return m, nil
}

// scopedAttachments keeps each attachment id, or scopes it to this agent when another
// agent owns it.
func (s *Store) scopedAttachments(m Message) ([]Attachment, error) {
	out := make([]Attachment, len(m.Attachments))
	for i, a := range m.Attachments {
		if a.AttachmentID == nil || *a.AttachmentID == "" {
			return nil, errorf("inbound attachment requires attachment_id")
		}
		id := *a.AttachmentID
		var owner string
		err := s.row(`SELECT message.agent_id FROM `+s.t.InboundAttachments+` AS attachment
			JOIN `+s.t.Messages+` AS message ON message.message_id = attachment.message_id
			WHERE attachment.attachment_id = ?`, id).Scan(&owner)
		switch {
		case errors.Is(err, sql.ErrNoRows):
		case err != nil:
			return nil, err
		case owner == s.agent.ID():
			return nil, errorf("attachment id is already in use by this Agent")
		default:
			id = s.localID("attachment", id)
			var taken string
			if err := s.row(`SELECT attachment_id FROM `+s.t.InboundAttachments+` WHERE attachment_id = ?`, id).Scan(&taken); err == nil {
				return nil, errorf("Agent-scoped attachment id is already in use")
			} else if !errors.Is(err, sql.ErrNoRows) {
				return nil, err
			}
		}
		a.AttachmentID = &id
		out[i] = a
	}
	return out, nil
}

func (s *Store) saveInbound(m Message) (Message, error) {
	thread, ok, err := s.GetThread(actor.Thread(m.ThreadID))
	if err != nil {
		return m, err
	}
	if !ok {
		return m, codedf("SESSION_NOT_FOUND", "unknown thread: %s", m.ThreadID)
	}
	session, ok, err := s.GetChannelSession(thread.ChannelSessionID)
	if err != nil {
		return m, err
	}
	if !ok {
		return m, errorf("unknown channel session: %s", thread.ChannelSessionID)
	}
	if m.Channel == nil || m.ProviderThreadID == nil || m.ProviderMessageID == nil {
		return m, errorf("inbound message identity is incomplete")
	}
	if m.ChannelSessionID != session.ID || *m.Channel != session.Channel || *m.ProviderThreadID != session.ProviderThreadID {
		return m, errorf("inbound message binding does not match channel session")
	}
	existing, ok, err := s.FindMessage(*m.Channel, *m.ProviderThreadID, *m.ProviderMessageID, m.EditVersion, Inbound)
	if err != nil || ok {
		return existing, err
	}
	id := m.MessageID
	if m.EditVersion != nil {
		id = ids.V5(ids.URL, id+":edit:"+*m.EditVersion)
		original, found, err := s.FindMessage(*m.Channel, *m.ProviderThreadID, *m.ProviderMessageID, nil, Inbound)
		if err != nil {
			return m, err
		}
		if found {
			m.EditOfMessageID = &original.MessageID
		}
	}
	if m.MessageID, err = s.availableMessageID(id); err != nil {
		return m, err
	}
	if m.Seq, err = s.nextSeq(m.ThreadID); err != nil {
		return m, err
	}
	if m, err = s.resolveReply(m); err != nil {
		return m, err
	}
	if m.Attachments, err = s.scopedAttachments(m); err != nil {
		return m, err
	}
	return m, s.insertInbound(m)
}

func (s *Store) saveSystem(m Message) (Message, error) {
	session, ok, err := s.threadSession(actor.Thread(m.ThreadID))
	if err != nil {
		return m, err
	}
	if !ok {
		return m, codedf("SESSION_NOT_FOUND", "unknown thread: %s", m.ThreadID)
	}
	if m.ChannelSessionID != session.ID || m.Channel == nil || *m.Channel != session.Channel ||
		m.ProviderThreadID == nil || *m.ProviderThreadID != session.ProviderThreadID || m.TargetKind != session.TargetKind {
		return m, errorf("system message binding does not match channel session")
	}
	var taken string
	if err := s.row(`SELECT message_id FROM `+s.t.Messages+` WHERE message_id = ?`, m.MessageID).Scan(&taken); err == nil {
		return m, errorf("system message id is already in use")
	} else if !errors.Is(err, sql.ErrNoRows) {
		return m, err
	}
	if m.Seq, err = s.nextSeq(m.ThreadID); err != nil {
		return m, err
	}
	return m, s.insertInbound(m)
}

// threadSession returns the channel session of one of this agent's threads.
func (s *Store) threadSession(thread actor.Thread) (ChannelSession, bool, error) {
	rows, err := s.query(`SELECT `+prefixed(channelSessionColumns, "channel")+` FROM `+s.t.Threads+` AS thread
		JOIN `+s.t.ChannelSessions+` AS channel ON channel.agent_id = ? AND channel.id = thread.channel_session_id
		WHERE thread.agent_id = ? AND thread.id = ?`, s.agent, s.agent, thread)
	return one(rows, err, scanSession, "")
}

func (s *Store) insertInbound(m Message) error {
	var sender, senderID, display *string
	if m.Sender != nil {
		sender, senderID, display = m.Sender.Name, m.Sender.ID, m.Sender.DisplayName
	}
	version := ""
	if m.EditVersion != nil {
		version = *m.EditVersion
	}
	encodedMeta, err := encodeMetadata(m.Metadata)
	if err != nil {
		return err
	}
	if err := s.exec(`INSERT INTO `+s.t.Messages+` (message_id, seq, direction, agent_id, thread_id, channel_session_id, channel,
		provider_thread_id, provider_message_id, edit_version, edit_of_message_id, provider_time_ms, received_at_ms,
		sender, sender_id, sender_display_name, message_type, target, target_kind, reply_to_message_id, body,
		mentions_agent, notifies_runtime, provider_payload_ref, metadata_json)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		m.MessageID, m.Seq, m.Direction, s.agent, m.ThreadID, m.ChannelSessionID, m.Channel,
		m.ProviderThreadID, m.ProviderMessageID, version, m.EditOfMessageID, m.ProviderTimeMs, m.ReceivedAtMs,
		sender, senderID, display, m.MessageType, m.Target, m.TargetKind, m.ReplyToMessageID, m.Body,
		boolInt(m.MentionsAgent), boolInt(m.NotifiesRuntime), m.ProviderPayloadRef, encodedMeta); err != nil {
		return err
	}
	for ordinal, a := range m.Attachments {
		if err := s.exec(`INSERT INTO `+s.t.InboundAttachments+` (attachment_id, message_id, ordinal, name, kind, state,
			media_type, relative_path, size_bytes, error) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			a.AttachmentID, m.MessageID, ordinal, a.Name, a.Kind, a.State, a.MediaType, a.RelativePath, a.SizeBytes, a.Error); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) saveOutbound(m Message) (Message, error) {
	thread, ok, err := s.GetThread(actor.Thread(m.ThreadID))
	if err != nil {
		return m, err
	}
	if !ok {
		return m, codedf("SESSION_NOT_FOUND", "unknown thread: %s", m.ThreadID)
	}
	session, ok, err := s.GetChannelSession(m.ChannelSessionID)
	if err != nil {
		return m, err
	}
	if !ok {
		return m, errorf("unknown channel session: %s", m.ChannelSessionID)
	}
	if thread.ChannelSessionID != m.ChannelSessionID {
		return m, errorf("outbound message binding does not match bcn session")
	}
	existing, ok, err := s.GetMessage(m.MessageID, Outbound)
	if err != nil {
		return m, err
	}
	if !ok {
		return s.insertOutbound(m, session)
	}
	return s.updateOutbound(existing, m)
}

type outboundAttachment struct {
	Name         string  `json:"name"`
	RelativePath *string `json:"relative_path"`
	MediaType    *string `json:"media_type"`
	SizeBytes    *int64  `json:"size_bytes"`
	SHA256       *string `json:"sha256"`
}

func validDeliveryState(state string) bool {
	switch state {
	case DeliveryPending, DeliveryQueued, DeliverySent, DeliveryPartial, DeliveryFailed, DeliveryUnknown:
		return true
	default:
		return false
	}
}

func isTerminalDeliveryState(state string) bool {
	switch state {
	case DeliverySent, DeliveryPartial, DeliveryFailed, DeliveryUnknown:
		return true
	default:
		return false
	}
}

func (s *Store) insertOutbound(m Message, session ChannelSession) (Message, error) {
	if m.DeliveryState == nil || !validDeliveryState(*m.DeliveryState) {
		return m, errorf("outbound message requires a valid delivery_state")
	}
	if m.CreatedAtMs == nil {
		return m, errorf("outbound message requires created_at_ms")
	}
	if m.AttemptedAtMs == nil {
		return m, errorf("outbound message requires provider_attempted_at_ms")
	}
	if *m.DeliveryState == DeliveryPending && (m.ProviderMessageID != nil || m.ProviderReceiptRef != nil ||
		m.CompletedAtMs != nil || m.ErrorKind != nil || m.ErrorMessage != nil) {
		return m, errorf("a new pending outbound message cannot contain result evidence")
	}
	if m.MessageID == "" {
		m.MessageID = uuid.NewV7().String()
	}
	var err error
	if m.Seq, err = s.nextSeq(m.ThreadID); err != nil {
		return m, err
	}
	m.Channel, m.ProviderThreadID, m.TargetKind = &session.Channel, &session.ProviderThreadID, session.TargetKind
	m.Sender = &Sender{Name: &s.name}
	attachments := make([]outboundAttachment, len(m.Attachments))
	for i, a := range m.Attachments {
		attachments[i] = outboundAttachment{a.Name, a.RelativePath, a.MediaType, a.SizeBytes, a.SHA256}
	}
	encoded, err := json.Marshal(attachments)
	if err != nil {
		return m, err
	}
	encodedMeta, err := encodeMetadata(m.Metadata)
	if err != nil {
		return m, err
	}
	if err := s.exec(`INSERT INTO `+s.t.Messages+` (message_id, seq, direction, agent_id, thread_id, channel_session_id, channel,
		provider_thread_id, provider_message_id, sender, sender_id, sender_display_name, message_type, target,
		target_kind, reply_to_message_id, body, delivery_state, provider_receipt_ref, created_at_ms,
		provider_attempted_at_ms, completed_at_ms, error_kind, error_message, metadata_json, attachments_json)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		m.MessageID, m.Seq, m.Direction, s.agent, m.ThreadID, m.ChannelSessionID, m.Channel,
		m.ProviderThreadID, m.ProviderMessageID, m.Sender.Name, m.Sender.ID, m.Sender.DisplayName, m.MessageType, m.Target,
		m.TargetKind, m.ReplyToMessageID, m.Body, m.DeliveryState, m.ProviderReceiptRef, m.CreatedAtMs,
		m.AttemptedAtMs, m.CompletedAtMs, m.ErrorKind, m.ErrorMessage, encodedMeta, string(encoded)); err != nil {
		return m, err
	}
	return m, s.bumpLastOutbound(m.ChannelSessionID, outboundWatermark(m))
}

func outboundWatermark(m Message) int64 {
	var wm int64
	for _, p := range []*int64{m.CreatedAtMs, m.AttemptedAtMs, m.CompletedAtMs} {
		if p != nil && *p > wm {
			wm = *p
		}
	}
	return wm
}

func (s *Store) bumpLastOutbound(channelSessionID string, atMs int64) error {
	if atMs <= 0 {
		return nil
	}
	return s.exec(`UPDATE `+s.t.ChannelSessions+` SET last_outbound_at_ms = `+s.d.Greatest("COALESCE(last_outbound_at_ms, 0)", "?")+`
		WHERE agent_id = ? AND id = ?`, atMs, s.agent, channelSessionID)
}

func sameOutboundAttachments(a, b []Attachment) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name ||
			!samePtr(a[i].RelativePath, b[i].RelativePath) ||
			!samePtr(a[i].MediaType, b[i].MediaType) ||
			!samePtr(a[i].SizeBytes, b[i].SizeBytes) ||
			!samePtr(a[i].SHA256, b[i].SHA256) {
			return false
		}
	}
	return true
}

// updateOutbound validates immutable identity fields and applies state updates to an outbound message.
func (s *Store) updateOutbound(existing, m Message) (Message, error) {
	if existing.ThreadID != m.ThreadID || existing.ChannelSessionID != m.ChannelSessionID || existing.Target != m.Target ||
		!samePtr(existing.ReplyToMessageID, m.ReplyToMessageID) || existing.Body != m.Body ||
		!sameOutboundAttachments(existing.Attachments, m.Attachments) || !samePtr(existing.CreatedAtMs, m.CreatedAtMs) {
		return m, errorf("outbound message identity cannot change")
	}
	next := existing
	if m.DeliveryState != nil && (existing.DeliveryState == nil || *existing.DeliveryState != *m.DeliveryState) {
		if !validDeliveryState(*m.DeliveryState) {
			return m, errorf("invalid outbound delivery_state: %q", *m.DeliveryState)
		}
		at := m.CompletedAtMs
		if at == nil {
			at = m.AttemptedAtMs
		}
		var atMs int64
		if at != nil {
			atMs = *at
		} else if isTerminalDeliveryState(*m.DeliveryState) {
			return m, errorf("outbound delivery transition requires completed_at_ms or provider_attempted_at_ms")
		}
		next = existing.transition(*m.DeliveryState, atMs, m.ProviderMessageID, m.ProviderReceiptRef, m.ErrorKind, m.ErrorMessage)
	}
	if next.CompletedAtMs != nil && m.CompletedAtMs != nil && *next.CompletedAtMs != *m.CompletedAtMs {
		return m, errorf("outbound completion time cannot change")
	}
	for _, f := range []struct {
		name     string
		cur, inc *string
	}{{"provider_message_id", next.ProviderMessageID, m.ProviderMessageID}, {"provider_receipt_ref", next.ProviderReceiptRef, m.ProviderReceiptRef}} {
		if f.cur != nil && f.inc != nil && *f.cur != *f.inc {
			return m, errorf("outbound %s cannot change", f.name)
		}
	}
	if next.AttemptedAtMs != nil && m.AttemptedAtMs != nil && *next.AttemptedAtMs != *m.AttemptedAtMs {
		return m, errorf("outbound provider_attempted_at_ms cannot change")
	}
	next.ProviderMessageID = or(m.ProviderMessageID, next.ProviderMessageID)
	next.ProviderReceiptRef = or(m.ProviderReceiptRef, next.ProviderReceiptRef)
	if m.AttemptedAtMs != nil {
		next.AttemptedAtMs = m.AttemptedAtMs
	}
	if next.CompletedAtMs == nil {
		next.CompletedAtMs = m.CompletedAtMs
	}
	next.ErrorKind = or(m.ErrorKind, next.ErrorKind)
	next.ErrorMessage = or(m.ErrorMessage, next.ErrorMessage)
	next.Metadata = m.Metadata
	encodedMeta, err := encodeMetadata(next.Metadata)
	if err != nil {
		return m, err
	}
	if err := s.exec(`UPDATE `+s.t.Messages+` SET delivery_state = ?, provider_message_id = ?, provider_receipt_ref = ?,
		provider_attempted_at_ms = ?, completed_at_ms = ?, error_kind = ?, error_message = ?, metadata_json = ?
		WHERE agent_id = ? AND direction = 'outbound' AND message_id = ?`,
		next.DeliveryState, next.ProviderMessageID, next.ProviderReceiptRef, next.AttemptedAtMs, next.CompletedAtMs,
		next.ErrorKind, next.ErrorMessage, encodedMeta, s.agent, next.MessageID); err != nil {
		return next, err
	}
	if nextWM := outboundWatermark(next); nextWM > outboundWatermark(existing) {
		return next, s.bumpLastOutbound(next.ChannelSessionID, nextWM)
	}
	return next, nil
}
