package messages

import (
	"database/sql"
	"errors"
	"slices"

	"github.com/yuchanns/bazaar-compute-node/internal/actor"
)

// ReviewContact records a review decision on the thread's conversation and, when a
// pending conversation is approved, wakes its quiet messages. It returns the
// conversation and its previous review state.
func (s *Store) ReviewContact(thread actor.Thread, decision string, nowMs int64) (ChannelSession, string, error) {
	if !slices.Contains([]string{ReviewPending, ReviewApproved, ReviewDenied}, decision) {
		return ChannelSession{}, "", codedf("INVALID_COMMAND", "invalid review decision: %q", decision)
	}
	t, ok, err := s.GetThread(thread)
	if err != nil {
		return ChannelSession{}, "", err
	}
	if !ok {
		return ChannelSession{}, "", codedf("INVALID_COMMAND", "thread is not found: %s", thread)
	}
	session, ok, err := s.GetChannelSession(t.ChannelSessionID)
	if err != nil {
		return session, "", err
	}
	if !ok {
		return ChannelSession{}, "", errorf("unknown channel session: %s", t.ChannelSessionID)
	}
	previous := session.Review
	session.Review, session.UpdatedAtMs = decision, max(session.UpdatedAtMs, nowMs)
	if err := s.SaveChannelSession(session); err != nil {
		return session, previous, err
	}
	if previous == ReviewPending && decision == ReviewApproved {
		if err := s.ActivatePendingInbound(thread); err != nil {
			return session, previous, err
		}
	}
	return session, previous, nil
}

// GetSetting reads one of the agent's settings, such as review.reply.
func (s *Store) GetSetting(key string) (*string, error) {
	var value string
	err := s.row(`SELECT value FROM `+s.t.Settings+` WHERE agent_id = ? AND `+s.t.Settings+`.key = ?`, s.agent, key).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return &value, err
}

// SetSetting stores one of the agent's settings.
func (s *Store) SetSetting(key, value string, nowMs int64) error {
	existing, err := s.GetSetting(key)
	if err != nil {
		return err
	}
	if existing != nil {
		return s.exec(`UPDATE `+s.t.Settings+` SET value = ?, updated_at_ms = ?
			WHERE agent_id = ? AND `+s.t.Settings+`.key = ?`, value, nowMs, s.agent, key)
	}
	// the column list is omitted because "key" is reserved in MySQL; the settings
	// columns are agent_id, key, value, updated_at_ms in that order
	return s.exec(`INSERT INTO `+s.t.Settings+` VALUES (?, ?, ?, ?)`, s.agent, key, value, nowMs)
}
