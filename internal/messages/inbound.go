package messages

import "github.com/yuchanns/bazaar-compute-node/internal/actor"

// RecordResult is 0.3's RecordInboundResult.
type RecordResult struct {
	Session        ChannelSession
	Thread         Thread
	Message        Message
	SessionCreated bool
	ThreadCreated  bool
	MessageCreated bool
}

// inboundSession finds or opens the channel session an inbound message belongs to.
func (s *Store) inboundSession(m Message, nowMs int64, newMessage bool, opening string) (ChannelSession, bool, error) {
	session, ok, err := s.FindChannelSession(*m.Channel, m.ChannelIdentity, *m.ProviderThreadID)
	if err != nil {
		return session, false, err
	}
	if !ok {
		session = ChannelSession{
			ID: m.ChannelSessionID, Channel: *m.Channel, ChannelIdentity: m.ChannelIdentity,
			ProviderThreadID: *m.ProviderThreadID, CreatedAtMs: nowMs, UpdatedAtMs: nowMs,
			TargetKind: m.TargetKind, Following: m.TargetKind == KindDM || m.MentionsAgent, Review: opening,
			Metadata: map[string]any{},
		}
		if m.TargetPresentation != nil {
			session = session.withPresentation(*m.TargetPresentation, nowMs)
		}
		return session, true, s.SaveChannelSession(session)
	}
	if newMessage {
		if m.TargetPresentation != nil {
			session = session.withPresentation(*m.TargetPresentation, nowMs)
		}
		if m.MentionsAgent && !session.Following {
			session.Following, session.UpdatedAtMs = true, nowMs
		}
		// one turned away who writes again is asked about again
		if session.Review == ReviewDenied {
			session.Review, session.UpdatedAtMs = ReviewPending, nowMs
		}
	}
	return session, false, nil
}

// RecordInbound is 0.3's record_inbound: find or open the conversation, keep a message
// not approved quiet, and write down a message never seen before.
func (s *Store) RecordInbound(m Message, nowMs int64, opening string) (RecordResult, error) {
	if m.Channel == nil || m.ProviderThreadID == nil || m.ProviderMessageID == nil {
		return RecordResult{}, errorf("inbound message identity is incomplete")
	}
	existing, found, err := s.FindMessage(*m.Channel, *m.ProviderThreadID, *m.ProviderMessageID, m.EditVersion, Inbound)
	if err != nil {
		return RecordResult{}, err
	}
	session, sessionCreated, err := s.inboundSession(m, nowMs, !found, opening)
	if err != nil {
		return RecordResult{}, err
	}
	if found {
		existing.ChannelIdentity = m.ChannelIdentity
		m = existing
	}
	thread, ok, err := s.FindThread(session.ID)
	if err != nil {
		return RecordResult{}, err
	}
	threadCreated := !ok
	if !ok {
		thread = Thread{ID: m.ThreadID, ChannelSessionID: session.ID, WorkspaceID: s.agent.ID(), CreatedAtMs: nowMs, UpdatedAtMs: nowMs, Metadata: map[string]any{}}
		if err := s.SaveThread(thread); err != nil {
			return RecordResult{}, err
		}
	}
	if !found {
		// a conversation not approved is kept quiet, mentioned or not
		notifies := m.NotifiesRuntime && session.Review == ReviewApproved &&
			(m.TargetKind == KindDM || session.Following || m.MentionsAgent)
		metadata := map[string]any{}
		for k, v := range m.Metadata {
			metadata[k] = v
		}
		metadata["notification_requested"] = m.NotifiesRuntime
		m.ThreadID, m.ChannelSessionID, m.Target = thread.ID, session.ID, session.CanonicalTarget()
		m.TargetPresentation, m.NotifiesRuntime, m.Metadata = nil, notifies, metadata
	}
	if m.NotifiesRuntime {
		if _, ok, err := s.GetConsumerCursor(actor.Thread(thread.ID)); err != nil {
			return RecordResult{}, err
		} else if !ok {
			if err := s.SaveConsumerCursor(ConsumerCursor{ThreadID: thread.ID}); err != nil {
				return RecordResult{}, err
			}
		}
	}
	if !found {
		if m, err = s.SaveMessage(m); err != nil {
			return RecordResult{}, err
		}
		session.LastInboundAtMs, session.UpdatedAtMs = m.ReceivedAtMs, nowMs
		thread.LastActivityAtMs, thread.UpdatedAtMs = m.ReceivedAtMs, nowMs
		if err := s.SaveChannelSession(session); err != nil {
			return RecordResult{}, err
		}
		if err := s.SaveThread(thread); err != nil {
			return RecordResult{}, err
		}
	}
	return RecordResult{session, thread, m, sessionCreated, threadCreated, !found}, nil
}

// ActivatePendingInbound is 0.3's activate_pending_inbound: once a conversation is
// approved, the quiet messages that asked to notify and would have now notify.
func (s *Store) ActivatePendingInbound(actor actor.Thread) error {
	thread, ok, err := s.GetThread(actor)
	if err != nil {
		return err
	}
	if !ok {
		return errorf("thread is not found: %s", actor)
	}
	session, ok, err := s.GetChannelSession(thread.ChannelSessionID)
	if err != nil || !ok || session.Review != ReviewApproved {
		return err
	}
	cursor, _, err := s.GetConsumerCursor(actor)
	if err != nil {
		return err
	}
	msgs, err := s.messagesFromRows(s.query(`SELECT `+messageColumns+` FROM messages
		WHERE agent_id = ? AND thread_id = ? AND direction = 'inbound' AND notifies_runtime = 0 AND seq > ?`,
		s.agent, actor, cursor.DeliveredThroughSeq))
	if err != nil {
		return err
	}
	for _, m := range msgs {
		if m.Metadata["notification_requested"] == true && (session.TargetKind == KindDM || session.Following || m.MentionsAgent) {
			if err := s.exec(`UPDATE messages SET notifies_runtime = 1 WHERE agent_id = ? AND message_id = ?`, s.agent, m.MessageID); err != nil {
				return err
			}
		}
	}
	return nil
}
