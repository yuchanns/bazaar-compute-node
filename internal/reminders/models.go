// Package reminders implements 0.3's durable reminders: DTO validation,
// recurrence/timezone schedule rules, dialect-agnostic SQL storage, and .db ops.
package reminders

import (
	"errors"
	"fmt"

	"github.com/yuchanns/bazaar-compute-node/internal/actor"
)

// Reminder states matching 0.3's ReminderState enum.
const (
	StateScheduled = "scheduled"
	StateFired     = "fired"
	StateCanceled  = "canceled"
)

// ValidState reports whether state is one of the 0.3 ReminderState values.
func ValidState(state string) bool {
	switch state {
	case StateScheduled, StateFired, StateCanceled:
		return true
	default:
		return false
	}
}

// Reminder is one durable reminder definition and its lifecycle state.
type Reminder struct {
	ReminderID       string
	OwnerThreadID    string
	AnchorMessageID  string
	Title            string
	State            string
	NextFireAtMs     *int64
	RepeatRule       *string
	Timezone         string
	Revision         int64
	LastOccurrenceNo int64
	CreatedAtMs      int64
	UpdatedAtMs      int64
	LastFiredAtMs    *int64
	CanceledAtMs     *int64
}

// OwnedReminder pairs a Reminder with its durable Agent ownership.
type OwnedReminder struct {
	Agent    actor.Agent
	Reminder Reminder
}

// OwnerThread returns the owning conversation actor for r.
func (o OwnedReminder) OwnerThread() actor.Thread {
	return actor.Thread(o.Reminder.OwnerThreadID)
}

// Validate enforces 0.3's Reminder.__post_init__ invariants.
func (r Reminder) Validate() error {
	if r.ReminderID == "" {
		return errors.New("reminder_id must be a non-empty string")
	}
	if r.OwnerThreadID == "" {
		return errors.New("owner_thread_id must be a non-empty string")
	}
	if r.AnchorMessageID == "" {
		return errors.New("anchor_message_id must be a non-empty string")
	}
	if err := ValidateTitle(r.Title); err != nil {
		return err
	}
	if !ValidState(r.State) {
		return fmt.Errorf("invalid reminder state: %q", r.State)
	}
	if r.Timezone == "" {
		return errors.New("timezone must be a non-empty IANA name")
	}
	if r.UpdatedAtMs < r.CreatedAtMs {
		return errors.New("updated_at_ms cannot precede created_at_ms")
	}
	if r.LastFiredAtMs != nil && *r.LastFiredAtMs > r.UpdatedAtMs {
		return errors.New("last_fired_at_ms cannot exceed updated_at_ms")
	}
	if r.CanceledAtMs != nil && *r.CanceledAtMs > r.UpdatedAtMs {
		return errors.New("canceled_at_ms cannot exceed updated_at_ms")
	}
	switch r.State {
	case StateScheduled:
		if r.NextFireAtMs == nil {
			return errors.New("a scheduled reminder requires next_fire_at_ms")
		}
		if r.CanceledAtMs != nil {
			return errors.New("a scheduled reminder cannot have canceled_at_ms")
		}
	case StateFired:
		if r.NextFireAtMs != nil {
			return errors.New("a fired reminder cannot have next_fire_at_ms")
		}
		if r.RepeatRule != nil {
			return errors.New("a recurring reminder cannot remain fired")
		}
		if r.LastFiredAtMs == nil {
			return errors.New("a fired reminder requires last_fired_at_ms")
		}
		if r.CanceledAtMs != nil {
			return errors.New("a fired reminder cannot have canceled_at_ms")
		}
	case StateCanceled:
		if r.NextFireAtMs != nil {
			return errors.New("a canceled reminder cannot have next_fire_at_ms")
		}
		if r.CanceledAtMs == nil {
			return errors.New("a canceled reminder requires canceled_at_ms")
		}
	}
	if (r.LastOccurrenceNo == 0) != (r.LastFiredAtMs == nil) {
		return errors.New("last_occurrence_no and last_fired_at_ms must describe the same history")
	}
	if r.Revision < r.LastOccurrenceNo+1 {
		return errors.New("revision cannot precede the occurrence history")
	}
	return nil
}
