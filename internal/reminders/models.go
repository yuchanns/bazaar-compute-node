// Package reminders implements 0.3's durable reminders: state transitions,
// recurrence/timezone schedule rules, dialect-agnostic SQL storage, and .db ops.
package reminders

import (
	"errors"
	"fmt"
	"math"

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

func validateTransitionTime(currentMs, incomingMs int64) error {
	if incomingMs < currentMs {
		return errors.New("reminder transition time cannot move backwards")
	}
	return nil
}

func (r Reminder) requireScheduled(operation string) error {
	if r.State != StateScheduled {
		return fmt.Errorf("only a scheduled reminder can be %s; current state is %s", operation, r.State)
	}
	return nil
}

// Snooze pushes a scheduled or fired reminder forward by durationMs.
func (r Reminder) Snooze(durationMs, atMs int64) (Reminder, error) {
	if err := validateTransitionTime(r.UpdatedAtMs, atMs); err != nil {
		return Reminder{}, err
	}
	if r.State == StateCanceled {
		return Reminder{}, errors.New("a canceled reminder cannot be snoozed")
	}
	if durationMs <= 0 {
		return Reminder{}, errors.New("duration count must be positive")
	}
	var baseMs int64
	if r.State == StateScheduled {
		if r.NextFireAtMs == nil {
			return Reminder{}, errors.New("a scheduled reminder has no next fire time")
		}
		baseMs = *r.NextFireAtMs
	} else {
		baseMs = atMs
	}
	if baseMs > math.MaxInt64-durationMs {
		return Reminder{}, errors.New("reminder fire time overflows timestamp range")
	}
	nextFire := baseMs + durationMs
	out := r
	out.State = StateScheduled
	out.NextFireAtMs = &nextFire
	out.Revision = r.Revision + 1
	out.UpdatedAtMs = atMs
	out.CanceledAtMs = nil
	return out, out.Validate()
}

// UpdateTitle changes the title of a scheduled reminder.
func (r Reminder) UpdateTitle(title string, atMs int64) (Reminder, error) {
	if err := r.requireScheduled("updated"); err != nil {
		return Reminder{}, err
	}
	if err := validateTransitionTime(r.UpdatedAtMs, atMs); err != nil {
		return Reminder{}, err
	}
	if err := ValidateTitle(title); err != nil {
		return Reminder{}, err
	}
	out := r
	out.Title = title
	out.Revision = r.Revision + 1
	out.UpdatedAtMs = atMs
	return out, out.Validate()
}

// UpdateNextFire moves the next fire instant of a scheduled reminder.
func (r Reminder) UpdateNextFire(nextFireAtMs, atMs int64) (Reminder, error) {
	if err := r.requireScheduled("updated"); err != nil {
		return Reminder{}, err
	}
	if err := validateTransitionTime(r.UpdatedAtMs, atMs); err != nil {
		return Reminder{}, err
	}
	if nextFireAtMs <= atMs {
		return Reminder{}, errors.New("next_fire_at_ms must be in the future")
	}
	out := r
	next := nextFireAtMs
	out.NextFireAtMs = &next
	out.Revision = r.Revision + 1
	out.UpdatedAtMs = atMs
	return out, out.Validate()
}

// UpdateCadence changes the repeat rule of a scheduled reminder.
func (r Reminder) UpdateCadence(repeatRule string, atMs int64) (Reminder, error) {
	if err := r.requireScheduled("updated"); err != nil {
		return Reminder{}, err
	}
	if err := validateTransitionTime(r.UpdatedAtMs, atMs); err != nil {
		return Reminder{}, err
	}
	rec, err := ParseRepeatRule(repeatRule)
	if err != nil {
		return Reminder{}, err
	}
	out := r
	rule := rec.Canonical
	out.RepeatRule = &rule
	out.Revision = r.Revision + 1
	out.UpdatedAtMs = atMs
	return out, out.Validate()
}

// Cancel retires a scheduled reminder.
func (r Reminder) Cancel(atMs int64) (Reminder, error) {
	if err := r.requireScheduled("canceled"); err != nil {
		return Reminder{}, err
	}
	if err := validateTransitionTime(r.UpdatedAtMs, atMs); err != nil {
		return Reminder{}, err
	}
	out := r
	canceled := atMs
	out.State = StateCanceled
	out.NextFireAtMs = nil
	out.Revision = r.Revision + 1
	out.UpdatedAtMs = atMs
	out.CanceledAtMs = &canceled
	return out, out.Validate()
}

// RecordFire advances a scheduled reminder after firing at firedAtMs for scheduledForMs.
func (r Reminder) RecordFire(scheduledForMs, firedAtMs int64, nextFireAtMs *int64) (Reminder, error) {
	if err := r.requireScheduled("fired"); err != nil {
		return Reminder{}, err
	}
	if err := validateTransitionTime(r.UpdatedAtMs, firedAtMs); err != nil {
		return Reminder{}, err
	}
	if r.NextFireAtMs == nil || scheduledForMs != *r.NextFireAtMs {
		return Reminder{}, errors.New("scheduled_for_ms does not match the current reminder slot")
	}
	if firedAtMs < scheduledForMs {
		return Reminder{}, errors.New("fired_at_ms cannot precede scheduled_for_ms")
	}
	var targetState string
	if r.RepeatRule == nil {
		if nextFireAtMs != nil {
			return Reminder{}, errors.New("a one-time reminder cannot retain a next fire time")
		}
		targetState = StateFired
	} else {
		if nextFireAtMs == nil {
			return Reminder{}, errors.New("a recurring reminder requires its next fire time")
		}
		if *nextFireAtMs <= scheduledForMs {
			return Reminder{}, errors.New("a recurring next fire time must follow the current slot")
		}
		targetState = StateScheduled
	}
	out := r
	fired := firedAtMs
	out.State = targetState
	if nextFireAtMs != nil {
		next := *nextFireAtMs
		out.NextFireAtMs = &next
	} else {
		out.NextFireAtMs = nil
	}
	out.Revision = r.Revision + 1
	out.LastOccurrenceNo = r.LastOccurrenceNo + 1
	out.UpdatedAtMs = firedAtMs
	out.LastFiredAtMs = &fired
	return out, out.Validate()
}
