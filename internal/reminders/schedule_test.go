package reminders

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/db"
)

func strPtr(s string) *string { return &s }
func intPtr(v int64) *int64   { return &v }

func TestParseDuration(t *testing.T) {
	cases := []struct {
		in   string
		ms   int64
		want string
	}{
		{"1m", 60_000, "1m"},
		{"05m", 300_000, "5m"},
		{"2h", 7_200_000, "2h"},
		{"1d", 86_400_000, "1d"},
	}
	for _, tc := range cases {
		got, err := ParseDuration(tc.in)
		if err != nil {
			t.Fatalf("ParseDuration(%q): %v", tc.in, err)
		}
		if got.Milliseconds != tc.ms || got.Canonical != tc.want {
			t.Fatalf("ParseDuration(%q) = %+v, want {%d %q}", tc.in, got, tc.ms, tc.want)
		}
	}
	for _, bad := range []string{"", "0m", "0h", "0d", "10s", "-5m", "abc", "9999999999999999999d"} {
		if _, err := ParseDuration(bad); err == nil {
			t.Fatalf("ParseDuration(%q) succeeded, want error", bad)
		}
	}
}

func TestParseRepeatRule(t *testing.T) {
	cases := []struct {
		in   string
		kind RecurrenceKind
		want string
	}{
		{"every:15m", RecurrenceEvery, "every:15m"},
		{"every:02h", RecurrenceEvery, "every:2h"},
		{"every:1d", RecurrenceEvery, "every:1d"},
		{"daily@09:00", RecurrenceDaily, "daily@09:00"},
		{"daily@23:59", RecurrenceDaily, "daily@23:59"},
		{"weekly:fri,mon,fri@09:30", RecurrenceWeekly, "weekly:mon,fri@09:30"},
		{"weekly:sun,wed@00:00", RecurrenceWeekly, "weekly:wed,sun@00:00"},
		{"monthly:31,1,15,1@09:00", RecurrenceMonthly, "monthly:1,15,31@09:00"},
		{"monthly:01,05@08:30", RecurrenceMonthly, "monthly:1,5@08:30"},
	}
	for _, tc := range cases {
		got, err := ParseRepeatRule(tc.in)
		if err != nil {
			t.Fatalf("ParseRepeatRule(%q): %v", tc.in, err)
		}
		if got.Kind != tc.kind || got.Canonical != tc.want {
			t.Fatalf("ParseRepeatRule(%q) = %+v, want {%s %q}", tc.in, got, tc.kind, tc.want)
		}
	}
	for _, bad := range []string{
		"", "every:0m", "every:10s", "daily@24:00", "daily@09:60", "daily@9:00",
		"weekly:funday@09:00", "weekly:@09:00", "weekly:MON@09:00",
		"monthly:@09:00", "monthly:0@09:00", "monthly:32@09:00",
		"monthly:1,@09:00", "monthly:1@24:00", "monthly:1@9:00",
		"monthly:abc@09:00", "monthly:999999999999999999999@09:00", "hourly",
	} {
		if _, err := ParseRepeatRule(bad); err == nil {
			t.Fatalf("ParseRepeatRule(%q) succeeded, want error", bad)
		}
	}
}

func TestCanonicalTimezone(t *testing.T) {
	if tz, err := CanonicalTimezone(nil); err != nil || tz != "UTC" {
		t.Fatalf("CanonicalTimezone(nil) = %q, %v", tz, err)
	}
	for _, valid := range []string{"UTC", "Asia/Shanghai", "America/New_York", "Europe/London"} {
		if tz, err := CanonicalTimezone(strPtr(valid)); err != nil || tz != valid {
			t.Fatalf("CanonicalTimezone(%q) = %q, %v", valid, tz, err)
		}
	}
	for _, bad := range []string{"", "Local", "Mars/Olympus", "/etc/localtime", "../UTC", `America\New_York`} {
		if _, err := CanonicalTimezone(strPtr(bad)); err == nil {
			t.Fatalf("CanonicalTimezone(%q) succeeded, want error", bad)
		}
	}
}

func TestParseFireAtAndFormat(t *testing.T) {
	ms, err := ParseFireAt("2026-12-01T10:30:00.123Z")
	if err != nil {
		t.Fatalf("ParseFireAt: %v", err)
	}
	if got := FormatUTCTimestamp(ms); got != "2026-12-01T10:30:00.123Z" {
		t.Fatalf("FormatUTCTimestamp = %q", got)
	}
	msOffset, err := ParseFireAt("2026-12-01T18:30:00+08:00")
	if err != nil {
		t.Fatalf("ParseFireAt(+08:00): %v", err)
	}
	if got := FormatUTCTimestamp(msOffset); got != "2026-12-01T10:30:00.000Z" {
		t.Fatalf("FormatUTCTimestamp(offset) = %q", got)
	}
	msCompact, err := ParseFireAt("2026-12-01T18:30+0800")
	if err != nil || msCompact != msOffset {
		t.Fatalf("ParseFireAt(compact) = %d, %v (want %d)", msCompact, err, msOffset)
	}
	if _, err := ParseFireAt("2026-12-01T10:30:00"); err == nil || !strings.Contains(err.Error(), "explicit UTC offset") {
		t.Fatalf("naive ParseFireAt err = %v, want explicit UTC offset error", err)
	}
	if _, err := ParseFireAt("2026-12-01 10:30:00Z"); err == nil {
		t.Fatalf("space-separated ParseFireAt succeeded, want error")
	}
}

func TestCalendarRecurrenceDST(t *testing.T) {
	// 1. America/New_York spring-forward gap on 2026-03-08 (02:00 EST -> 03:00 EDT).
	// Scheduling daily@02:30 just before the gap must advance minute-by-minute to 03:00 EDT (07:00Z).
	beforeGap := time.Date(2026, 3, 8, 6, 30, 0, 0, time.UTC).UnixMilli() // 01:30 EST
	nextMs, err := NextRecurrenceMs(beforeGap, "daily@02:30", "America/New_York")
	if err != nil {
		t.Fatalf("spring-forward NextRecurrenceMs: %v", err)
	}
	if got := FormatUTCTimestamp(nextMs); got != "2026-03-08T07:00:00.000Z" {
		t.Fatalf("spring-forward slot = %q, want 2026-03-08T07:00:00.000Z", got)
	}

	// 2. America/New_York fall-back fold on 2026-11-01 (02:00 EDT -> 01:00 EST).
	// 01:30 occurs twice: 05:30Z (EDT, fold=0) and 06:30Z (EST, fold=1); resolve fold=0.
	beforeFold := time.Date(2026, 11, 1, 5, 0, 0, 0, time.UTC).UnixMilli() // 01:00 EDT
	nextMs, err = NextRecurrenceMs(beforeFold, "daily@01:30", "America/New_York")
	if err != nil {
		t.Fatalf("fall-back NextRecurrenceMs: %v", err)
	}
	if got := FormatUTCTimestamp(nextMs); got != "2026-11-01T05:30:00.000Z" {
		t.Fatalf("fall-back slot = %q, want 2026-11-01T05:30:00.000Z (fold=0)", got)
	}

	// Next recurrence after 05:30Z moves to next day's 01:30 EST (06:30Z on Nov 2).
	afterFold, err := NextRecurrenceMs(nextMs, "daily@01:30", "America/New_York")
	if err != nil {
		t.Fatalf("post-fold NextRecurrenceMs: %v", err)
	}
	if got := FormatUTCTimestamp(afterFold); got != "2026-11-02T06:30:00.000Z" {
		t.Fatalf("post-fold next slot = %q, want 2026-11-02T06:30:00.000Z", got)
	}

	// 3. Weekly recurrence wrapping across Sunday -> Monday in Asia/Shanghai (+08:00).
	// 2026-12-04 is Friday; at 10:00+08:00, weekly:mon,fri@09:00 must land on Mon 2026-12-07 09:00+08:00 (01:00Z).
	friLate := time.Date(2026, 12, 4, 2, 0, 0, 0, time.UTC).UnixMilli() // 10:00+08:00
	nextWeekly, err := NextRecurrenceMs(friLate, "weekly:fri,mon@09:00", "Asia/Shanghai")
	if err != nil {
		t.Fatalf("weekly NextRecurrenceMs: %v", err)
	}
	if got := FormatUTCTimestamp(nextWeekly); got != "2026-12-07T01:00:00.000Z" {
		t.Fatalf("weekly slot = %q, want 2026-12-07T01:00:00.000Z", got)
	}
}

func TestMonthlyRecurrence(t *testing.T) {
	// 1. Strictly after base instant, multiple days, short-month clamping (31 -> 28/29/30),
	// deduplication (30,31 firing once on Feb 28 / Apr 30), and cross-year roll.
	cases := []struct {
		name string
		base string
		rule string
		tz   string
		want string
	}{
		{
			name: "same day before slot",
			base: "2026-05-15T00:59:59.999Z", // 08:59:59.999+08:00
			rule: "monthly:31,1,15@09:00",
			tz:   "Asia/Shanghai",
			want: "2026-05-15T01:00:00.000Z",
		},
		{
			name: "strictly after exact slot",
			base: "2026-05-15T01:00:00.000Z", // 09:00+08:00
			rule: "monthly:1,15,31@09:00",
			tz:   "Asia/Shanghai",
			want: "2026-05-31T01:00:00.000Z",
		},
		{
			name: "31-day to 30-day clamp",
			base: "2026-03-31T09:00:00.000Z",
			rule: "monthly:31@09:00",
			tz:   "UTC",
			want: "2026-04-30T09:00:00.000Z",
		},
		{
			name: "30-day back to 31-day",
			base: "2026-04-30T09:00:00.000Z",
			rule: "monthly:31@09:00",
			tz:   "UTC",
			want: "2026-05-31T09:00:00.000Z",
		},
		{
			name: "non-leap feb clamp",
			base: "2026-01-31T09:00:00.000Z",
			rule: "monthly:31@09:00",
			tz:   "UTC",
			want: "2026-02-28T09:00:00.000Z",
		},
		{
			name: "leap feb clamp",
			base: "2028-01-31T09:00:00.000Z",
			rule: "monthly:31@09:00",
			tz:   "UTC",
			want: "2028-02-29T09:00:00.000Z",
		},
		{
			name: "short month dedup 30 and 31 in feb",
			base: "2026-02-28T09:00:00.000Z",
			rule: "monthly:30,31@09:00",
			tz:   "UTC",
			want: "2026-03-30T09:00:00.000Z",
		},
		{
			name: "30 and 31 both fire in 31-day month",
			base: "2026-03-30T09:00:00.000Z",
			rule: "monthly:30,31@09:00",
			tz:   "UTC",
			want: "2026-03-31T09:00:00.000Z",
		},
		{
			name: "short month dedup 30 and 31 in apr",
			base: "2026-04-30T09:00:00.000Z",
			rule: "monthly:30,31@09:00",
			tz:   "UTC",
			want: "2026-05-30T09:00:00.000Z",
		},
		{
			name: "cross year",
			base: "2026-12-31T09:00:00.000Z",
			rule: "monthly:31@09:00",
			tz:   "UTC",
			want: "2027-01-31T09:00:00.000Z",
		},
		{
			name: "dst spring forward gap",
			base: "2026-03-08T06:30:00.000Z", // 01:30 EST
			rule: "monthly:8@02:30",
			tz:   "America/New_York",
			want: "2026-03-08T07:00:00.000Z", // 03:00 EDT
		},
		{
			name: "dst fall back fold 0",
			base: "2026-11-01T05:00:00.000Z", // 01:00 EDT
			rule: "monthly:1@01:30",
			tz:   "America/New_York",
			want: "2026-11-01T05:30:00.000Z", // 01:30 EDT (fold=0)
		},
		{
			name: "dst post fold advances to next month",
			base: "2026-11-01T05:30:00.000Z",
			rule: "monthly:1@01:30",
			tz:   "America/New_York",
			want: "2026-12-01T06:30:00.000Z", // 01:30 EST
		},
	}
	for _, tc := range cases {
		baseMs, err := ParseFireAt(tc.base)
		if err != nil {
			t.Fatalf("%s: ParseFireAt(%q): %v", tc.name, tc.base, err)
		}
		gotMs, err := NextRecurrenceMs(baseMs, tc.rule, tc.tz)
		if err != nil {
			t.Fatalf("%s: NextRecurrenceMs: %v", tc.name, err)
		}
		if got := FormatUTCTimestamp(gotMs); got != tc.want {
			t.Fatalf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}

	// ResolveSchedule normalizes monthly rule and computes first fire in timezone.
	now := time.Date(2026, 2, 1, 10, 0, 0, 0, time.UTC).UnixMilli()
	sched, err := ResolveSchedule(now, nil, nil, strPtr("monthly:31,15,31@09:00"), strPtr("Asia/Shanghai"))
	if err != nil {
		t.Fatalf("ResolveSchedule(monthly): %v", err)
	}
	if sched.RepeatRule == nil || *sched.RepeatRule != "monthly:15,31@09:00" || sched.Timezone != "Asia/Shanghai" {
		t.Fatalf("ResolveSchedule(monthly) = %+v", sched)
	}
	if got := FormatUTCTimestamp(sched.NextFireAtMs); got != "2026-02-15T01:00:00.000Z" {
		t.Fatalf("ResolveSchedule(monthly) next = %q, want 2026-02-15T01:00:00.000Z", got)
	}
}

func TestResolveScheduleAndHelpers(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC).UnixMilli()
	sched, err := ResolveSchedule(now, intPtr(60), nil, nil, nil)
	if err != nil || sched.NextFireAtMs != now+60_000 || sched.RepeatRule != nil || sched.Timezone != "UTC" {
		t.Fatalf("delay schedule = %+v, %v", sched, err)
	}
	if _, err := ResolveSchedule(now, intPtr(60), strPtr("2026-12-01T11:00:00Z"), nil, nil); err == nil {
		t.Fatal("delay+fire_at should conflict")
	}
	if _, err := ResolveSchedule(now, nil, nil, nil, nil); err == nil {
		t.Fatal("empty schedule should fail")
	}
	if _, err := ResolveSchedule(now, nil, strPtr("2026-12-01T09:00:00Z"), nil, nil); err == nil {
		t.Fatal("past fire_at should fail")
	}

	// Canonical UUID check
	u, err := CanonicalIDReference("019A1B2C-3D4E-7F00-8000-0123456789AB")
	if err != nil || u != "019a1b2c-3d4e-7f00-8000-0123456789ab" {
		t.Fatalf("CanonicalIDReference = %q, %v", u, err)
	}
	for _, bad := range []string{"", "not-a-uuid", "019a1b2c3d4e7f0080000123456789ab", "{019a1b2c-3d4e-7f00-8000-0123456789ab}"} {
		if _, err := CanonicalIDReference(bad); err == nil {
			t.Fatalf("CanonicalIDReference(%q) succeeded, want error", bad)
		}
	}

	// Title validation & fire body rendering (no HTML escaping, non-ASCII preserved)
	if err := ValidateTitle("确认 <讲师> & \"资料\""); err != nil {
		t.Fatalf("ValidateTitle valid: %v", err)
	}
	for _, bad := range []string{"", "line1\nline2", "tab\there", "null\x00byte"} {
		if err := ValidateTitle(bad); err == nil {
			t.Fatalf("ValidateTitle(%q) succeeded, want error", bad)
		}
	}

	oneTime, err := RenderFireBody(u, `确认 <讲师> & "资料"`, nil, "dm:sess-1", nil)
	if err != nil {
		t.Fatalf("RenderFireBody one-time: %v", err)
	}
	wantOne := `🔔 Reminder #019a1b2c (one-time) — dm:sess-1 — "确认 <讲师> & \"资料\""`
	if oneTime != wantOne {
		t.Fatalf("one-time body =\n%q\nwant:\n%q", oneTime, wantOne)
	}

	nextAt := now + 60_000
	recurring, err := RenderFireBody(u, "继续跟进", strPtr("every:1m"), "group:sess-2", &nextAt)
	if err != nil {
		t.Fatalf("RenderFireBody recurring: %v", err)
	}
	wantRec := "🔔 Reminder #019a1b2c (recurring · every:1m) — group:sess-2 — \"继续跟进\"\nNext iteration: 2026-12-01T10:01:00.000Z"
	if recurring != wantRec {
		t.Fatalf("recurring body =\n%q\nwant:\n%q", recurring, wantRec)
	}
}

func TestScheduleStructuredErrorCodes(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC).UnixMilli()
	check := func(name string, err error, want string) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s: got nil error, want code %s", name, want)
		}
		var ce db.CodedError
		if !errors.As(err, &ce) || ce.ErrorCode() != want {
			t.Fatalf("%s: err = %T (%v), want CodedError %s", name, err, err, want)
		}
	}

	_, err := ResolveSchedule(now, intPtr(10), strPtr("2026-12-01T11:00:00Z"), nil, nil)
	check("time conflict", err, "REMINDER_TIME_CONFLICT")
	_, err = ResolveSchedule(now, nil, nil, nil, nil)
	check("time required", err, "REMINDER_TIME_REQUIRED")
	_, err = ResolveSchedule(now, intPtr(10), nil, nil, strPtr("Mars/Olympus"))
	check("bad timezone", err, "REMINDER_TIMEZONE_INVALID")
	_, err = ResolveSchedule(now, nil, nil, strPtr("hourly"), nil)
	check("bad repeat", err, "REMINDER_REPEAT_INVALID")
	_, err = ResolveSchedule(now, nil, nil, strPtr("weekly:funday@09:00"), nil)
	check("bad weekday", err, "REMINDER_REPEAT_INVALID")
	_, err = ResolveSchedule(now, nil, nil, strPtr("monthly:32@09:00"), nil)
	check("bad monthday", err, "REMINDER_REPEAT_INVALID")
	_, err = ParseFireAt("2026-12-01T11:00:00")
	check("naive fire_at", err, "REMINDER_TIME_REQUIRED")
	_, err = ParseDuration("0m")
	check("bad duration", err, "INVALID_COMMAND")
	_, err = CanonicalIDReference("not-a-uuid")
	check("bad uuid", err, "REMINDER_ID_INVALID")
	check("empty title", ValidateTitle(""), "REMINDER_TITLE_REQUIRED")
}
