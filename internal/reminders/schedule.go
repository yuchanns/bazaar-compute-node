package reminders

import (
	"encoding/json/v2"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"
	"unicode"
	"uuid"
)

type codedError struct {
	code    string
	message string
}

func (e *codedError) Error() string        { return e.message }
func (e *codedError) ErrorCode() string    { return e.code }
func (e *codedError) ErrorMessage() string { return e.message }

func errCoded(code, message string) error {
	return &codedError{code: code, message: message}
}

const (
	msPerSecond = int64(1_000)
	msPerMinute = 60 * msPerSecond
	msPerHour   = 60 * msPerMinute
	msPerDay    = 24 * msPerHour
)

// RecurrenceKind identifies the grammar family of a repeat rule.
type RecurrenceKind string

const (
	RecurrenceEvery   RecurrenceKind = "every"
	RecurrenceDaily   RecurrenceKind = "daily"
	RecurrenceWeekly  RecurrenceKind = "weekly"
	RecurrenceMonthly RecurrenceKind = "monthly"
)

var (
	durationRE = regexp.MustCompile(`^([0-9]+)([mhd])$`)
	everyRE    = regexp.MustCompile(`^every:([0-9]+)([mhd])$`)
	dailyRE    = regexp.MustCompile(`^daily@([0-9]{2}):([0-9]{2})$`)
	weeklyRE   = regexp.MustCompile(`^weekly:([a-z]+(?:,[a-z]+)*)@([0-9]{2}):([0-9]{2})$`)
	monthlyRE  = regexp.MustCompile(`^monthly:([0-9]+(?:,[0-9]+)*)@([0-9]{2}):([0-9]{2})$`)
)

// ISO-style weekday numbering (Mon=0..Sun=6) for canonical weekday ordering.
var weekdayNumbers = map[string]int{
	"mon": 0,
	"tue": 1,
	"wed": 2,
	"thu": 3,
	"fri": 4,
	"sat": 5,
	"sun": 6,
}

var weekdayNames = [7]string{"mon", "tue", "wed", "thu", "fri", "sat", "sun"}

func pyWeekday(wd time.Weekday) int {
	if wd == time.Sunday {
		return 6
	}
	return int(wd) - 1
}

// Duration is a parsed positive snooze/relative duration.
type Duration struct {
	Milliseconds int64
	Canonical    string
}

// Recurrence is a parsed repeat rule (every / daily / weekly / monthly).
type Recurrence struct {
	Kind       RecurrenceKind
	Canonical  string
	IntervalMs *int64
	Hour       int
	Minute     int
	Weekdays   []int // sorted unique Mon=0..Sun=6
	MonthDays  []int // sorted unique 1..31
}

// Schedule is a resolved first fire instant, optional canonical repeat rule, and canonical IANA timezone.
type Schedule struct {
	NextFireAtMs int64
	RepeatRule   *string
	Timezone     string
}

// FirstAfter computes the next occurrence strictly after timestampMs in timezoneName.
func (r Recurrence) FirstAfter(timestampMs int64, timezoneName string) (int64, error) {
	loc, err := loadTimezone(timezoneName)
	if err != nil {
		return 0, err
	}
	if r.Kind == RecurrenceEvery {
		if r.IntervalMs == nil {
			return 0, errCoded("REMINDER_REPEAT_INVALID", "an every recurrence has no interval")
		}
		if timestampMs > math.MaxInt64-*r.IntervalMs {
			return 0, errCoded("REMINDER_TIME_REQUIRED", "reminder fire time overflows timestamp range")
		}
		return timestampMs + *r.IntervalMs, nil
	}
	if r.Kind == RecurrenceMonthly {
		return nextMonthlySlot(r, timestampMs, loc)
	}
	return nextCalendarSlot(r, timestampMs, loc)
}

// NextAfter computes the occurrence following scheduledForMs in timezoneName.
func (r Recurrence) NextAfter(scheduledForMs int64, timezoneName string) (int64, error) {
	return r.FirstAfter(scheduledForMs, timezoneName)
}

// ParseDuration parses a positive duration string of the form <positive-int><m|h|d>.
func ParseDuration(value string) (Duration, error) {
	m := durationRE.FindStringSubmatch(value)
	if m == nil {
		return Duration{}, errCoded("INVALID_COMMAND", "duration must match <positive-int><m|h|d>")
	}
	count, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil {
		return Duration{}, errCoded("INVALID_COMMAND", "duration count overflows supported range")
	}
	if count <= 0 {
		return Duration{}, errCoded("INVALID_COMMAND", "duration count must be positive")
	}
	unitMs := unitMilliseconds(m[2])
	if count > math.MaxInt64/unitMs {
		return Duration{}, errCoded("INVALID_COMMAND", "duration overflows supported range")
	}
	return Duration{
		Milliseconds: count * unitMs,
		Canonical:    fmt.Sprintf("%d%s", count, m[2]),
	}, nil
}

// ParseRepeatRule parses every:<n><m|h|d>, daily@HH:MM, weekly:<days>@HH:MM, or monthly:<days>@HH:MM.
func ParseRepeatRule(value string) (Recurrence, error) {
	if m := everyRE.FindStringSubmatch(value); m != nil {
		count, err := strconv.ParseInt(m[1], 10, 64)
		if err != nil {
			return Recurrence{}, errCoded("REMINDER_REPEAT_INVALID", "repeat interval overflows supported range")
		}
		if count <= 0 {
			return Recurrence{}, errCoded("REMINDER_REPEAT_INVALID", "repeat interval must be positive")
		}
		unitMs := unitMilliseconds(m[2])
		if count > math.MaxInt64/unitMs {
			return Recurrence{}, errCoded("REMINDER_REPEAT_INVALID", "repeat interval overflows supported range")
		}
		interval := count * unitMs
		return Recurrence{
			Kind:       RecurrenceEvery,
			Canonical:  fmt.Sprintf("every:%d%s", count, m[2]),
			IntervalMs: &interval,
		}, nil
	}
	if m := dailyRE.FindStringSubmatch(value); m != nil {
		hour, minute, err := parseLocalTime(m[1], m[2])
		if err != nil {
			return Recurrence{}, err
		}
		return Recurrence{
			Kind:      RecurrenceDaily,
			Canonical: fmt.Sprintf("daily@%02d:%02d", hour, minute),
			Hour:      hour,
			Minute:    minute,
		}, nil
	}
	if m := weeklyRE.FindStringSubmatch(value); m != nil {
		hour, minute, err := parseLocalTime(m[2], m[3])
		if err != nil {
			return Recurrence{}, err
		}
		parts := strings.Split(m[1], ",")
		seen := make(map[int]struct{}, len(parts))
		weekdays := make([]int, 0, len(parts))
		for _, name := range parts {
			wd, ok := weekdayNumbers[name]
			if !ok {
				return Recurrence{}, errCoded("REMINDER_REPEAT_INVALID", "weekly repeat rule contains an invalid weekday")
			}
			if _, dup := seen[wd]; !dup {
				seen[wd] = struct{}{}
				weekdays = append(weekdays, wd)
			}
		}
		if len(weekdays) == 0 {
			return Recurrence{}, errCoded("REMINDER_REPEAT_INVALID", "weekly repeat rule requires at least one weekday")
		}
		slices.Sort(weekdays)
		names := make([]string, len(weekdays))
		for i, wd := range weekdays {
			names[i] = weekdayNames[wd]
		}
		return Recurrence{
			Kind:      RecurrenceWeekly,
			Canonical: fmt.Sprintf("weekly:%s@%02d:%02d", strings.Join(names, ","), hour, minute),
			Hour:      hour,
			Minute:    minute,
			Weekdays:  weekdays,
		}, nil
	}
	if m := monthlyRE.FindStringSubmatch(value); m != nil {
		hour, minute, err := parseLocalTime(m[2], m[3])
		if err != nil {
			return Recurrence{}, err
		}
		parts := strings.Split(m[1], ",")
		seen := make(map[int]struct{}, len(parts))
		monthDays := make([]int, 0, len(parts))
		for _, part := range parts {
			day, err := strconv.Atoi(part)
			if err != nil || day < 1 || day > 31 {
				return Recurrence{}, errCoded("REMINDER_REPEAT_INVALID", "monthly repeat rule contains an invalid day of month")
			}
			if _, dup := seen[day]; !dup {
				seen[day] = struct{}{}
				monthDays = append(monthDays, day)
			}
		}
		slices.Sort(monthDays)
		dayTexts := make([]string, len(monthDays))
		for i, day := range monthDays {
			dayTexts[i] = strconv.Itoa(day)
		}
		return Recurrence{
			Kind:      RecurrenceMonthly,
			Canonical: fmt.Sprintf("monthly:%s@%02d:%02d", strings.Join(dayTexts, ","), hour, minute),
			Hour:      hour,
			Minute:    minute,
			MonthDays: monthDays,
		}, nil
	}
	return Recurrence{}, errCoded("REMINDER_REPEAT_INVALID", "repeat rule is invalid")
}

// CanonicalTimezone validates an IANA timezone name (defaulting nil to "UTC").
func CanonicalTimezone(value *string) (string, error) {
	if value == nil {
		return "UTC", nil
	}
	loc, err := loadTimezone(*value)
	if err != nil {
		return "", err
	}
	return loc.String(), nil
}

// ParseFireAt parses an ISO-8601 timestamp with an explicit UTC offset into epoch milliseconds.
func ParseFireAt(value string) (int64, error) {
	if !strings.Contains(value, "T") {
		return 0, errCoded("REMINDER_TIME_REQUIRED", "fire_at must be an ISO-8601 timestamp with an offset")
	}
	normalized := value
	if strings.HasSuffix(normalized, "z") {
		normalized = normalized[:len(normalized)-1] + "Z"
	}
	zonedLayouts := []string{
		time.RFC3339Nano,
		"2006-01-02T15:04:05.999999999Z0700",
		"2006-01-02T15:04:05Z0700",
		"2006-01-02T15:04Z07:00",
		"2006-01-02T15:04Z0700",
	}
	for _, layout := range zonedLayouts {
		if t, err := time.Parse(layout, normalized); err == nil {
			return t.UTC().UnixMilli(), nil
		}
	}
	naiveLayouts := []string{
		"2006-01-02T15:04:05.999999999",
		"2006-01-02T15:04:05",
		"2006-01-02T15:04",
	}
	for _, layout := range naiveLayouts {
		if _, err := time.Parse(layout, normalized); err == nil {
			return 0, errCoded("REMINDER_TIME_REQUIRED", "fire_at must include an explicit UTC offset")
		}
	}
	return 0, errCoded("REMINDER_TIME_REQUIRED", "fire_at must be an ISO-8601 timestamp with an offset")
}

// FormatUTCTimestamp formats epoch milliseconds as YYYY-MM-DDTHH:MM:SS.mmmZ.
func FormatUTCTimestamp(timestampMs int64) string {
	return time.UnixMilli(timestampMs).UTC().Format("2006-01-02T15:04:05.000Z")
}

// ResolveSchedule resolves schedule options into a canonical ReminderSchedule.
func ResolveSchedule(evaluatedAtMs int64, delaySeconds *int64, fireAt, repeatRule, timezone *string) (Schedule, error) {
	if delaySeconds != nil && fireAt != nil {
		return Schedule{}, errCoded("REMINDER_TIME_CONFLICT", "delay_seconds and fire_at are mutually exclusive")
	}
	if delaySeconds == nil && fireAt == nil && repeatRule == nil {
		return Schedule{}, errCoded("REMINDER_TIME_REQUIRED", "a reminder requires a fire time or repeat rule")
	}
	tzName, err := CanonicalTimezone(timezone)
	if err != nil {
		return Schedule{}, err
	}
	var rec *Recurrence
	if repeatRule != nil {
		parsed, err := ParseRepeatRule(*repeatRule)
		if err != nil {
			return Schedule{}, err
		}
		rec = &parsed
	}
	var nextFireAtMs int64
	switch {
	case delaySeconds != nil:
		if *delaySeconds <= 0 {
			return Schedule{}, errCoded("REMINDER_TIME_REQUIRED", "delay_seconds must be positive")
		}
		if *delaySeconds > (math.MaxInt64-evaluatedAtMs)/msPerSecond {
			return Schedule{}, errCoded("REMINDER_TIME_REQUIRED", "reminder fire time overflows timestamp range")
		}
		nextFireAtMs = evaluatedAtMs + *delaySeconds*msPerSecond
	case fireAt != nil:
		ms, err := ParseFireAt(*fireAt)
		if err != nil {
			return Schedule{}, err
		}
		nextFireAtMs = ms
	default:
		ms, err := rec.FirstAfter(evaluatedAtMs, tzName)
		if err != nil {
			return Schedule{}, err
		}
		nextFireAtMs = ms
	}
	if nextFireAtMs <= evaluatedAtMs {
		return Schedule{}, errCoded("REMINDER_TIME_REQUIRED", "reminder fire time must be in the future")
	}
	var canonicalRepeat *string
	if rec != nil {
		rule := rec.Canonical
		canonicalRepeat = &rule
	}
	return Schedule{
		NextFireAtMs: nextFireAtMs,
		RepeatRule:   canonicalRepeat,
		Timezone:     tzName,
	}, nil
}

// NextRecurrenceMs computes the next occurrence after scheduledForMs for repeatRule in timezone.
func NextRecurrenceMs(scheduledForMs int64, repeatRule, timezone string) (int64, error) {
	rec, err := ParseRepeatRule(repeatRule)
	if err != nil {
		return 0, err
	}
	tzName, err := CanonicalTimezone(&timezone)
	if err != nil {
		return 0, err
	}
	return rec.NextAfter(scheduledForMs, tzName)
}

// CanonicalIDReference validates a canonical full hyphenated UUID and returns its lowercase form.
func CanonicalIDReference(value string) (string, error) {
	if value == "" {
		return "", errCoded("REMINDER_ID_INVALID", "id reference must be a non-empty string")
	}
	parsed, err := uuid.Parse(value)
	if err != nil {
		return "", errCoded("REMINDER_ID_INVALID", "id reference must be a canonical full UUID")
	}
	canonical := parsed.String()
	if canonical != strings.ToLower(value) {
		return "", errCoded("REMINDER_ID_INVALID", "full UUID references must use canonical hyphenated form")
	}
	return canonical, nil
}

// ValidateTitle rejects empty titles and titles containing Unicode Cc control characters.
func ValidateTitle(value string) error {
	if value == "" {
		return errCoded("REMINDER_TITLE_REQUIRED", "title must be a non-empty string")
	}
	for _, r := range value {
		if unicode.Is(unicode.Cc, r) {
			return errCoded("REMINDER_TITLE_REQUIRED", "title cannot contain control characters")
		}
	}
	return nil
}

// RenderFireBody formats the system message body written when a reminder fires.
func RenderFireBody(reminderID, title string, repeatRule *string, target string, nextFireAtMs *int64) (string, error) {
	if reminderID == "" {
		return "", errCoded("INVALID_COMMAND", "reminder_id must be a non-empty string")
	}
	if err := ValidateTitle(title); err != nil {
		return "", err
	}
	if target == "" {
		return "", errCoded("INVALID_COMMAND", "target must be a non-empty string")
	}
	quotedTitle, err := json.Marshal(title)
	if err != nil {
		return "", err
	}
	shortID := reminderID
	if len(shortID) > 8 {
		shortID = shortID[:8]
	}
	prefix := fmt.Sprintf("🔔 Reminder #%s", shortID)
	if repeatRule == nil {
		if nextFireAtMs != nil {
			return "", errCoded("INVALID_COMMAND", "one-time reminder fire cannot have a next iteration")
		}
		return fmt.Sprintf("%s (one-time) — %s — %s", prefix, target, string(quotedTitle)), nil
	}
	if nextFireAtMs == nil {
		return "", errCoded("INVALID_COMMAND", "recurring reminder fire requires a next iteration")
	}
	return fmt.Sprintf("%s (recurring · %s) — %s — %s\nNext iteration: %s",
		prefix, *repeatRule, target, string(quotedTitle), FormatUTCTimestamp(*nextFireAtMs)), nil
}

func unitMilliseconds(unit string) int64 {
	switch unit {
	case "m":
		return msPerMinute
	case "h":
		return msPerHour
	case "d":
		return msPerDay
	default:
		return 0
	}
}

func parseLocalTime(hourText, minuteText string) (int, int, error) {
	hour, err := strconv.Atoi(hourText)
	if err != nil {
		return 0, 0, errCoded("REMINDER_REPEAT_INVALID", "calendar repeat time is invalid")
	}
	minute, err := strconv.Atoi(minuteText)
	if err != nil {
		return 0, 0, errCoded("REMINDER_REPEAT_INVALID", "calendar repeat time is invalid")
	}
	if hour > 23 || minute > 59 {
		return 0, 0, errCoded("REMINDER_REPEAT_INVALID", "calendar repeat time is invalid")
	}
	return hour, minute, nil
}

func loadTimezone(value string) (*time.Location, error) {
	if value == "" {
		return nil, errCoded("REMINDER_TIMEZONE_INVALID", "timezone must be a non-empty IANA name")
	}
	// Go's time.LoadLocation special-cases "Local" (and accepts relative paths on
	// some platforms); only canonical IANA zone keys are valid here.
	if value == "Local" || strings.HasPrefix(value, "/") || strings.Contains(value, "..") || strings.Contains(value, "\\") {
		return nil, errCoded("REMINDER_TIMEZONE_INVALID", fmt.Sprintf("timezone is invalid: %s", value))
	}
	loc, err := time.LoadLocation(value)
	if err != nil {
		return nil, errCoded("REMINDER_TIMEZONE_INVALID", fmt.Sprintf("timezone is invalid: %s", value))
	}
	return loc, nil
}

func nextCalendarSlot(rec Recurrence, timestampMs int64, loc *time.Location) (int64, error) {
	current := time.UnixMilli(timestampMs).In(loc)
	y, m, d := current.Year(), current.Month(), current.Day()
	for offset := 0; offset < 8; offset++ {
		candDate := time.Date(y, m, d+offset, 0, 0, 0, 0, time.UTC)
		if rec.Kind == RecurrenceWeekly && !slices.Contains(rec.Weekdays, pyWeekday(candDate.Weekday())) {
			continue
		}
		candidate, err := resolveLocalDatetime(candDate.Year(), candDate.Month(), candDate.Day(), rec.Hour, rec.Minute, loc)
		if err != nil {
			return 0, err
		}
		candMs := candidate.UTC().UnixMilli()
		if candMs > timestampMs {
			return candMs, nil
		}
	}
	return 0, errCoded("REMINDER_TIME_REQUIRED", "calendar recurrence could not find a next slot")
}

func nextMonthlySlot(rec Recurrence, timestampMs int64, loc *time.Location) (int64, error) {
	current := time.UnixMilli(timestampMs).In(loc)
	y, m := current.Year(), current.Month()
	for monthOffset := 0; monthOffset < 3; monthOffset++ {
		first := time.Date(y, m+time.Month(monthOffset), 1, 0, 0, 0, 0, time.UTC)
		candYear, candMonth := first.Year(), first.Month()
		lastDay := time.Date(candYear, candMonth+1, 0, 0, 0, 0, 0, time.UTC).Day()
		prevDay := 0
		for _, rawDay := range rec.MonthDays {
			day := min(rawDay, lastDay)
			if day == prevDay {
				continue
			}
			prevDay = day
			candidate, err := resolveLocalDatetime(candYear, candMonth, day, rec.Hour, rec.Minute, loc)
			if err != nil {
				return 0, err
			}
			if candMs := candidate.UTC().UnixMilli(); candMs > timestampMs {
				return candMs, nil
			}
		}
	}
	return 0, errCoded("REMINDER_TIME_REQUIRED", "calendar recurrence could not find a next slot")
}

// resolveLocalDatetime resolves a wall-clock local time in loc:
//   - Ambiguous fall-back times resolve to fold=0 (the earliest UTC instant matching wall clock).
//   - Non-existent spring-forward gap times advance minute-by-minute until the first valid local minute.
func resolveLocalDatetime(year int, month time.Month, day, hour, minute int, loc *time.Location) (time.Time, error) {
	if resolved, ok := tryLocalFold0(year, month, day, hour, minute, loc); ok {
		return resolved, nil
	}
	probe := time.Date(year, month, day, hour, minute, 0, 0, time.UTC)
	for i := 0; i < 24*60; i++ {
		probe = probe.Add(time.Minute)
		if resolved, ok := tryLocalFold0(probe.Year(), probe.Month(), probe.Day(), probe.Hour(), probe.Minute(), loc); ok {
			return resolved, nil
		}
	}
	return time.Time{}, errCoded("REMINDER_TIMEZONE_INVALID", "timezone transition gap exceeds one day")
}

func tryLocalFold0(year int, month time.Month, day, hour, minute int, loc *time.Location) (time.Time, bool) {
	candidate := time.Date(year, month, day, hour, minute, 0, 0, loc)
	if !roundtrips(candidate, year, month, day, hour, minute, loc) {
		return time.Time{}, false
	}
	// If candidate falls in the zone after a fall-back transition, check whether the
	// preceding zone's offset produces an earlier instant with the exact same wall clock (fold=0).
	if start, _ := candidate.ZoneBounds(); !start.IsZero() {
		_, prevOff := start.Add(-time.Second).In(loc).Zone()
		earlier := time.Date(year, month, day, hour, minute, 0, 0, time.FixedZone("", prevOff)).In(loc)
		if earlier.Before(candidate) && roundtrips(earlier, year, month, day, hour, minute, loc) {
			candidate = earlier
		}
	}
	return candidate, true
}

func roundtrips(candidate time.Time, year int, month time.Month, day, hour, minute int, loc *time.Location) bool {
	rt := candidate.UTC().In(loc)
	return rt.Year() == year && rt.Month() == month && rt.Day() == day && rt.Hour() == hour && rt.Minute() == minute
}
