package reminder

import (
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"
	"unicode"

	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
)

const (
	msPerSecond = int64(1_000)
	msPerMinute = 60 * msPerSecond
	msPerHour   = 60 * msPerMinute
	msPerDay    = 24 * msPerHour
)

var (
	reDuration = regexp.MustCompile(`^([0-9]+)([mhd])$`)
	reEvery    = regexp.MustCompile(`^every:([0-9]+)([mhd])$`)
	reDaily    = regexp.MustCompile(`^daily@([0-9]{2}):([0-9]{2})$`)
	reWeekly   = regexp.MustCompile(`^weekly:([a-z]+(?:,[a-z]+)*)@([0-9]{2}):([0-9]{2})$`)
)

// Weekday order matching 0.3 Python datetime.weekday(): mon=0 .. sun=6.
var weekdayOrder = []string{"mon", "tue", "wed", "thu", "fri", "sat", "sun"}

var weekdayNumbers = map[string]int{
	"mon": 0,
	"tue": 1,
	"wed": 2,
	"thu": 3,
	"fri": 4,
	"sat": 5,
	"sun": 6,
}

func goWeekdayToISO(wd time.Weekday) int {
	if wd == time.Sunday {
		return 6
	}
	return int(wd) - 1
}

type RecurrenceKind string

const (
	RecurrenceEvery  RecurrenceKind = "every"
	RecurrenceDaily  RecurrenceKind = "daily"
	RecurrenceWeekly RecurrenceKind = "weekly"
)

// Recurrence describes a parsed and canonicalized reminder repeat rule.
type Recurrence struct {
	Kind       RecurrenceKind
	Canonical  string
	IntervalMs int64
	Hour       int
	Minute     int
	Weekdays   []int // sorted unique ISO weekdays (0=mon..6=sun)
}

// Schedule is a validated initial reminder schedule.
type Schedule struct {
	NextFireAtMs int64
	RepeatRule   string
	Timezone     string
}

// ParseDuration parses `<positive-int><m|h|d>` into milliseconds and canonical form.
func ParseDuration(raw string) (int64, string, error) {
	m := reDuration.FindStringSubmatch(raw)
	if m == nil {
		return 0, "", &conversation.CommandError{
			Code:    "REMINDER_TIME_REQUIRED",
			Message: "duration must match <positive-int><m|h|d>",
		}
	}
	n, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil || n <= 0 {
		return 0, "", &conversation.CommandError{
			Code:    "REMINDER_TIME_REQUIRED",
			Message: "duration count must be positive",
		}
	}
	var unitMs int64
	switch m[2] {
	case "m":
		unitMs = msPerMinute
	case "h":
		unitMs = msPerHour
	case "d":
		unitMs = msPerDay
	}
	if n > math.MaxInt64/unitMs {
		return 0, "", &conversation.CommandError{
			Code:    "REMINDER_TIME_REQUIRED",
			Message: "duration exceeds representable millisecond range",
		}
	}
	return n * unitMs, fmt.Sprintf("%d%s", n, m[2]), nil
}

// ParseRepeatRule parses `every:<n><m|h|d>`, `daily@HH:MM`, or `weekly:mon,fri@HH:MM`.
func ParseRepeatRule(raw string) (Recurrence, error) {
	if m := reEvery.FindStringSubmatch(raw); m != nil {
		n, err := strconv.ParseInt(m[1], 10, 64)
		if err != nil || n <= 0 {
			return Recurrence{}, &conversation.CommandError{
				Code:    "REMINDER_REPEAT_INVALID",
				Message: "repeat interval must be positive",
			}
		}
		var unitMs int64
		switch m[2] {
		case "m":
			unitMs = msPerMinute
		case "h":
			unitMs = msPerHour
		case "d":
			unitMs = msPerDay
		}
		if n > math.MaxInt64/unitMs {
			return Recurrence{}, &conversation.CommandError{
				Code:    "REMINDER_REPEAT_INVALID",
				Message: "repeat interval exceeds representable millisecond range",
			}
		}
		return Recurrence{
			Kind:       RecurrenceEvery,
			Canonical:  fmt.Sprintf("every:%d%s", n, m[2]),
			IntervalMs: n * unitMs,
		}, nil
	}
	if m := reDaily.FindStringSubmatch(raw); m != nil {
		h, minVal, err := parseClockHM(m[1], m[2])
		if err != nil {
			return Recurrence{}, err
		}
		return Recurrence{
			Kind:      RecurrenceDaily,
			Canonical: fmt.Sprintf("daily@%02d:%02d", h, minVal),
			Hour:      h,
			Minute:    minVal,
		}, nil
	}
	if m := reWeekly.FindStringSubmatch(raw); m != nil {
		h, minVal, err := parseClockHM(m[2], m[3])
		if err != nil {
			return Recurrence{}, err
		}
		parts := strings.Split(m[1], ",")
		seen := make(map[int]struct{}, len(parts))
		var days []int
		for _, name := range parts {
			num, ok := weekdayNumbers[name]
			if !ok {
				return Recurrence{}, &conversation.CommandError{
					Code:    "REMINDER_REPEAT_INVALID",
					Message: "weekly repeat rule contains an invalid weekday",
				}
			}
			if _, dup := seen[num]; !dup {
				seen[num] = struct{}{}
				days = append(days, num)
			}
		}
		slices.Sort(days)
		names := make([]string, len(days))
		for i, d := range days {
			names[i] = weekdayOrder[d]
		}
		return Recurrence{
			Kind:      RecurrenceWeekly,
			Canonical: fmt.Sprintf("weekly:%s@%02d:%02d", strings.Join(names, ","), h, minVal),
			Hour:      h,
			Minute:    minVal,
			Weekdays:  days,
		}, nil
	}
	return Recurrence{}, &conversation.CommandError{
		Code:    "REMINDER_REPEAT_INVALID",
		Message: "repeat rule is invalid",
	}
}

func parseClockHM(hourStr, minStr string) (int, int, error) {
	h, err1 := strconv.Atoi(hourStr)
	m, err2 := strconv.Atoi(minStr)
	if err1 != nil || err2 != nil || h < 0 || h > 23 || m < 0 || m > 59 {
		return 0, 0, &conversation.CommandError{
			Code:    "REMINDER_REPEAT_INVALID",
			Message: "calendar repeat time is invalid",
		}
	}
	return h, m, nil
}

// CanonicalTimezone loads and validates an IANA timezone name (defaulting to UTC when empty).
func CanonicalTimezone(raw string) (string, *time.Location, error) {
	name := raw
	if name == "" {
		name = "UTC"
	}
	if strings.EqualFold(name, "local") {
		return "", nil, &conversation.CommandError{
			Code:    "REMINDER_TIMEZONE_INVALID",
			Message: fmt.Sprintf("timezone is invalid: %s", raw),
		}
	}
	loc, err := time.LoadLocation(name)
	if err != nil {
		return "", nil, &conversation.CommandError{
			Code:    "REMINDER_TIMEZONE_INVALID",
			Message: fmt.Sprintf("timezone is invalid: %s", name),
		}
	}
	return loc.String(), loc, nil
}

// ParseFireAt parses an ISO-8601 timestamp requiring uppercase "T" (no trimming) and an explicit UTC offset,
// matching 0.3 reminder_schedule.py:174-188 (F20).
func ParseFireAt(raw string) (int64, error) {
	if !strings.Contains(raw, "T") {
		return 0, &conversation.CommandError{
			Code:    "REMINDER_TIME_REQUIRED",
			Message: "fire_at must be an ISO-8601 timestamp with an offset",
		}
	}
	norm := strings.ReplaceAll(raw, ",", ".")
	if strings.HasSuffix(norm, "Z") {
		norm = norm[:len(norm)-1] + "+00:00"
	}
	for _, layout := range []string{
		"2006-01-02T15:04:05.999999999-07:00",
		"2006-01-02T15:04:05-07:00",
		"2006-01-02T15:04:05.999999999-0700",
		"2006-01-02T15:04:05-0700",
		"2006-01-02T15:04-07:00",
		"2006-01-02T15:04-0700",
		"2006-01-02T15-07:00",
		"2006-01-02T15-0700",
		"20060102T150405.999999999-07:00",
		"20060102T150405-07:00",
		"20060102T150405.999999999-0700",
		"20060102T150405-0700",
		"20060102T1504-07:00",
		"20060102T1504-0700",
		"20060102T15-07:00",
		"20060102T15-0700",
	} {
		if t, err := time.Parse(layout, norm); err == nil {
			return t.UTC().UnixMilli(), nil
		}
	}
	return 0, &conversation.CommandError{
		Code:    "REMINDER_TIME_REQUIRED",
		Message: "fire_at must be an ISO-8601 timestamp with an offset",
	}
}

// FormatUTCTimestamp formats ms as ISO-8601 UTC with millisecond precision (`YYYY-MM-DDTHH:MM:SS.mmmZ`).
func FormatUTCTimestamp(ms int64) string {
	return time.UnixMilli(ms).UTC().Format("2006-01-02T15:04:05.000Z")
}

// ResolveSchedule validates and resolves an initial reminder schedule (0.3 reminder_schedule.py:197-225).
func ResolveSchedule(evaluatedAtMs int64, delaySeconds *int, fireAt, repeatRule, timezone string) (Schedule, error) {
	if delaySeconds != nil && fireAt != "" {
		return Schedule{}, &conversation.CommandError{
			Code:    "REMINDER_TIME_CONFLICT",
			Message: "delay_seconds and fire_at are mutually exclusive",
		}
	}
	if delaySeconds == nil && fireAt == "" && repeatRule == "" {
		return Schedule{}, &conversation.CommandError{
			Code:    "REMINDER_TIME_REQUIRED",
			Message: "a reminder requires a fire time or repeat rule",
		}
	}
	if delaySeconds != nil && *delaySeconds <= 0 {
		return Schedule{}, &conversation.CommandError{
			Code:    "REMINDER_TIME_REQUIRED",
			Message: "delay_seconds must be positive",
		}
	}

	tzName, loc, err := CanonicalTimezone(timezone)
	if err != nil {
		return Schedule{}, err
	}

	var (
		hasRec     bool
		recurrence Recurrence
	)
	if repeatRule != "" {
		recurrence, err = ParseRepeatRule(repeatRule)
		if err != nil {
			return Schedule{}, err
		}
		hasRec = true
	}

	var nextFireMs int64
	switch {
	case delaySeconds != nil:
		sec := int64(*delaySeconds)
		if sec > math.MaxInt64/msPerSecond || evaluatedAtMs > math.MaxInt64-sec*msPerSecond {
			return Schedule{}, &conversation.CommandError{
				Code:    "REMINDER_TIME_REQUIRED",
				Message: "delay_seconds exceeds representable timestamp range",
			}
		}
		nextFireMs = evaluatedAtMs + sec*msPerSecond
	case fireAt != "":
		nextFireMs, err = ParseFireAt(fireAt)
		if err != nil {
			return Schedule{}, err
		}
	default:
		nextFireMs, err = recurrence.FirstAfter(evaluatedAtMs, loc)
		if err != nil {
			return Schedule{}, err
		}
	}
	if nextFireMs <= evaluatedAtMs {
		return Schedule{}, &conversation.CommandError{
			Code:    "REMINDER_TIME_REQUIRED",
			Message: "reminder fire time must be in the future",
		}
	}
	canonRule := ""
	if hasRec {
		canonRule = recurrence.Canonical
	}
	return Schedule{
		NextFireAtMs: nextFireMs,
		RepeatRule:   canonRule,
		Timezone:     tzName,
	}, nil
}

// NextRecurrenceMs advances a recurring reminder from scheduledForMs (drift-free!) in tz.
func NextRecurrenceMs(scheduledForMs int64, repeatRule, tz string) (int64, error) {
	rec, err := ParseRepeatRule(repeatRule)
	if err != nil {
		return 0, err
	}
	_, loc, err := CanonicalTimezone(tz)
	if err != nil {
		return 0, err
	}
	return rec.FirstAfter(scheduledForMs, loc)
}

// FirstAfter returns the first occurrence strictly after timestampMs in loc.
func (r Recurrence) FirstAfter(timestampMs int64, loc *time.Location) (int64, error) {
	if r.Kind == RecurrenceEvery {
		if r.IntervalMs <= 0 || timestampMs > math.MaxInt64-r.IntervalMs {
			return 0, &conversation.CommandError{
				Code:    "REMINDER_REPEAT_INVALID",
				Message: "repeat interval exceeds representable timestamp range",
			}
		}
		nextMs := timestampMs + r.IntervalMs
		if nextMs <= timestampMs {
			return 0, &conversation.CommandError{
				Code:    "REMINDER_REPEAT_INVALID",
				Message: "repeat interval must advance reminder fire time",
			}
		}
		return nextMs, nil
	}
	cur := time.UnixMilli(timestampMs).In(loc)
	y, m, d := cur.Date()
	for offset := range 8 {
		day := time.Date(y, m, d+offset, 0, 0, 0, 0, time.UTC)
		if r.Kind == RecurrenceWeekly && !slices.Contains(r.Weekdays, goWeekdayToISO(day.Weekday())) {
			continue
		}
		resolved, err := resolveLocalWallClock(day.Year(), day.Month(), day.Day(), r.Hour, r.Minute, loc)
		if err != nil {
			return 0, err
		}
		candMs := resolved.UTC().UnixMilli()
		if candMs > timestampMs {
			return candMs, nil
		}
	}
	return 0, fmt.Errorf("reminder: calendar recurrence %q could not find a next slot", r.Canonical)
}

// resolveLocalWallClock matches 0.3 _resolve_local_datetime (reminder_schedule.py:263-279):
//   - Existing wall-clock times resolve with fold=0 (the earlier offset on fall-back DST).
//   - Nonexistent spring-forward wall-clock times (e.g. 02:30 on US spring-forward Sunday)
//     advance minute-by-minute to the first valid local instant on the same day (03:00 EDT).
func resolveLocalWallClock(year int, month time.Month, day, hour, minute int, loc *time.Location) (time.Time, error) {
	if t, ok := exactLocalFold0(year, month, day, hour, minute, loc); ok {
		return t, nil
	}
	baseUTC := time.Date(year, month, day, hour, minute, 0, 0, time.UTC)
	for step := 1; step <= 24*60; step++ {
		probe := baseUTC.Add(time.Duration(step) * time.Minute)
		if t, ok := exactLocalFold0(probe.Year(), probe.Month(), probe.Day(), probe.Hour(), probe.Minute(), loc); ok {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("reminder: timezone transition gap exceeds one day in %s", loc.String())
}

func exactLocalFold0(year int, month time.Month, day, hour, minute int, loc *time.Location) (time.Time, bool) {
	cand := time.Date(year, month, day, hour, minute, 0, 0, loc)
	rt := cand.UTC().In(loc)
	if rt.Year() != year || rt.Month() != month || rt.Day() != day || rt.Hour() != hour || rt.Minute() != minute {
		return time.Time{}, false
	}
	// On any fall-back DST overlap (1h, 30m such as Australia/Lord_Howe, etc.), determine the
	// actual offset change across the zone boundary and step back to the earliest (fold=0) instant
	// matching the requested local wall-clock time.
	for {
		start, _ := cand.ZoneBounds()
		if start.IsZero() {
			break
		}
		_, curOff := cand.Zone()
		_, prevOff := start.Add(-time.Second).In(loc).Zone()
		if prevOff <= curOff {
			break
		}
		delta := time.Duration(prevOff-curOff) * time.Second
		earlier := cand.Add(-delta).In(loc)
		if earlier.Year() != year || earlier.Month() != month || earlier.Day() != day || earlier.Hour() != hour || earlier.Minute() != minute {
			break
		}
		cand = earlier
	}
	return cand, true
}

// ValidateTitle enforces 0.3 reminder title rules (non-empty string, no Unicode Cc control characters;
// whitespace-only titles without Cc are permitted per 0.3 reminder.py:278-283, F20).
func ValidateTitle(title string) error {
	if title == "" {
		return &conversation.CommandError{
			Code:    "REMINDER_TITLE_REQUIRED",
			Message: "title must be a non-empty string",
		}
	}
	for _, r := range title {
		if unicode.IsControl(r) {
			return &conversation.CommandError{
				Code:    "REMINDER_TITLE_REQUIRED",
				Message: "title cannot contain control characters",
			}
		}
	}
	return nil
}
