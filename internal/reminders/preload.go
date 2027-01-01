package reminders

import (
	"errors"
	"fmt"

	"github.com/yuchanns/moelua"

	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
)

// CoreModule is the preload name core Lua services require for pure reminder math.
const CoreModule = "bcn.reminder.core"

// Preload loads bcn.reminder.core into a Lua state without IPC overhead.
func Preload(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	mark := s.PinTempMark()
	defer s.UnpinTemp(mark)
	tbl, err := s.NewTable(0, 9)
	if err != nil {
		return nil, err
	}
	if err := s.PinTemp(tbl.Value()); err != nil {
		return nil, err
	}
	if err := s.SetFuncs(tbl, []moelua.FuncReg{
		{Name: "resolve_schedule", Fn: luaResolveSchedule},
		{Name: "parse_duration", Fn: luaParseDuration},
		{Name: "parse_fire_at", Fn: luaParseFireAt},
		{Name: "parse_repeat_rule", Fn: luaParseRepeatRule},
		{Name: "next_recurrence_ms", Fn: luaNextRecurrenceMs},
		{Name: "canonical_id", Fn: luaCanonicalID},
		{Name: "validate_title", Fn: luaValidateTitle},
		{Name: "render_fire_body", Fn: luaRenderFireBody},
		{Name: "format_utc_timestamp", Fn: luaFormatUTCTimestamp},
	}); err != nil {
		return nil, err
	}
	return []moelua.Value{tbl.Value()}, nil
}

func luaErrPair(s *moelua.State, err error) ([]moelua.Value, error) {
	msg, strErr := s.NewString(err.Error())
	if strErr != nil {
		return nil, strErr
	}
	var ce *codedError
	if errors.As(err, &ce) && ce.code != "" {
		mark := s.PinTempMark()
		defer s.UnpinTemp(mark)
		if pinErr := s.PinTemp(msg); pinErr != nil {
			return nil, pinErr
		}
		code, codeErr := s.NewString(ce.code)
		if codeErr != nil {
			return nil, codeErr
		}
		return []moelua.Value{moelua.Nil(), msg, code}, nil
	}
	return []moelua.Value{moelua.Nil(), msg}, nil
}

func optInt64Arg(args []moelua.Value, i int) (*int64, error) {
	if i >= len(args) || args[i].IsNil() {
		return nil, nil
	}
	if n, ok := args[i].ToInt(); ok {
		return &n, nil
	}
	return nil, fmt.Errorf("argument %d must be an integer", i+1)
}

func optStringArg(s *moelua.State, args []moelua.Value, i int) (*string, error) {
	if i >= len(args) || args[i].IsNil() {
		return nil, nil
	}
	str, err := lualib.ArgString(s, args, i)
	if err != nil {
		return nil, err
	}
	return &str, nil
}

func reqInt64Arg(args []moelua.Value, i int) (int64, error) {
	v, err := optInt64Arg(args, i)
	if err != nil {
		return 0, err
	}
	if v == nil {
		return 0, fmt.Errorf("argument %d is required", i+1)
	}
	return *v, nil
}

func reqStringArg(s *moelua.State, args []moelua.Value, i int) (string, error) {
	return lualib.ArgString(s, args, i)
}

// resolve_schedule(evaluated_at_ms, delay_seconds, fire_at, repeat_rule, timezone)
func luaResolveSchedule(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	evalMs, err := reqInt64Arg(args, 0)
	if err != nil {
		return luaErrPair(s, err)
	}
	delaySec, err := optInt64Arg(args, 1)
	if err != nil {
		return luaErrPair(s, err)
	}
	fireAt, err := optStringArg(s, args, 2)
	if err != nil {
		return luaErrPair(s, err)
	}
	repeatRule, err := optStringArg(s, args, 3)
	if err != nil {
		return luaErrPair(s, err)
	}
	tz, err := optStringArg(s, args, 4)
	if err != nil {
		return luaErrPair(s, err)
	}
	sched, err := ResolveSchedule(evalMs, delaySec, fireAt, repeatRule, tz)
	if err != nil {
		return luaErrPair(s, err)
	}
	mark := s.PinTempMark()
	defer s.UnpinTemp(mark)
	tbl, err := s.NewTable(0, 3)
	if err != nil {
		return nil, err
	}
	if err := s.PinTemp(tbl.Value()); err != nil {
		return nil, err
	}
	if err := tbl.SetString("next_fire_at_ms", moelua.Int(sched.NextFireAtMs)); err != nil {
		return nil, err
	}
	if sched.RepeatRule != nil {
		v, err := s.NewString(*sched.RepeatRule)
		if err != nil {
			return nil, err
		}
		if err := tbl.SetString("repeat_rule", v); err != nil {
			return nil, err
		}
	}
	tzVal, err := s.NewString(sched.Timezone)
	if err != nil {
		return nil, err
	}
	if err := tbl.SetString("timezone", tzVal); err != nil {
		return nil, err
	}
	return []moelua.Value{tbl.Value()}, nil
}

// parse_duration(value) -> { milliseconds, canonical } | nil, err
func luaParseDuration(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	raw, err := reqStringArg(s, args, 0)
	if err != nil {
		return luaErrPair(s, err)
	}
	d, err := ParseDuration(raw)
	if err != nil {
		return luaErrPair(s, err)
	}
	mark := s.PinTempMark()
	defer s.UnpinTemp(mark)
	tbl, err := s.NewTable(0, 2)
	if err != nil {
		return nil, err
	}
	if err := s.PinTemp(tbl.Value()); err != nil {
		return nil, err
	}
	if err := tbl.SetString("milliseconds", moelua.Int(d.Milliseconds)); err != nil {
		return nil, err
	}
	canon, err := s.NewString(d.Canonical)
	if err != nil {
		return nil, err
	}
	if err := tbl.SetString("canonical", canon); err != nil {
		return nil, err
	}
	return []moelua.Value{tbl.Value()}, nil
}

// parse_fire_at(value) -> timestamp_ms | nil, err
func luaParseFireAt(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	raw, err := reqStringArg(s, args, 0)
	if err != nil {
		return luaErrPair(s, err)
	}
	ms, err := ParseFireAt(raw)
	if err != nil {
		return luaErrPair(s, err)
	}
	return []moelua.Value{moelua.Int(ms)}, nil
}

// parse_repeat_rule(value) -> { kind, canonical, interval_ms? } | nil, err
func luaParseRepeatRule(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	raw, err := reqStringArg(s, args, 0)
	if err != nil {
		return luaErrPair(s, err)
	}
	rec, err := ParseRepeatRule(raw)
	if err != nil {
		return luaErrPair(s, err)
	}
	mark := s.PinTempMark()
	defer s.UnpinTemp(mark)
	tbl, err := s.NewTable(0, 3)
	if err != nil {
		return nil, err
	}
	if err := s.PinTemp(tbl.Value()); err != nil {
		return nil, err
	}
	kindVal, err := s.NewString(string(rec.Kind))
	if err != nil {
		return nil, err
	}
	if err := tbl.SetString("kind", kindVal); err != nil {
		return nil, err
	}
	canonVal, err := s.NewString(rec.Canonical)
	if err != nil {
		return nil, err
	}
	if err := tbl.SetString("canonical", canonVal); err != nil {
		return nil, err
	}
	if rec.IntervalMs != nil {
		if err := tbl.SetString("interval_ms", moelua.Int(*rec.IntervalMs)); err != nil {
			return nil, err
		}
	}
	return []moelua.Value{tbl.Value()}, nil
}

// next_recurrence_ms(scheduled_for_ms, repeat_rule, timezone) -> next_ms | nil, err
func luaNextRecurrenceMs(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	scheduledMs, err := reqInt64Arg(args, 0)
	if err != nil {
		return luaErrPair(s, err)
	}
	rule, err := reqStringArg(s, args, 1)
	if err != nil {
		return luaErrPair(s, err)
	}
	tz, err := reqStringArg(s, args, 2)
	if err != nil {
		return luaErrPair(s, err)
	}
	nextMs, err := NextRecurrenceMs(scheduledMs, rule, tz)
	if err != nil {
		return luaErrPair(s, err)
	}
	return []moelua.Value{moelua.Int(nextMs)}, nil
}

// canonical_id(value) -> uuid | nil, err
func luaCanonicalID(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	raw, err := reqStringArg(s, args, 0)
	if err != nil {
		return luaErrPair(s, err)
	}
	canon, err := CanonicalIDReference(raw)
	if err != nil {
		return luaErrPair(s, err)
	}
	val, err := s.NewString(canon)
	if err != nil {
		return nil, err
	}
	return []moelua.Value{val}, nil
}

// validate_title(value) -> true | nil, err
func luaValidateTitle(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	raw, err := reqStringArg(s, args, 0)
	if err != nil {
		return luaErrPair(s, err)
	}
	if err := ValidateTitle(raw); err != nil {
		return luaErrPair(s, err)
	}
	return []moelua.Value{moelua.Bool(true)}, nil
}

// render_fire_body(reminder_id, title, repeat_rule, target, next_fire_at_ms) -> body | nil, err
func luaRenderFireBody(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	id, err := reqStringArg(s, args, 0)
	if err != nil {
		return luaErrPair(s, err)
	}
	title, err := reqStringArg(s, args, 1)
	if err != nil {
		return luaErrPair(s, err)
	}
	repeatRule, err := optStringArg(s, args, 2)
	if err != nil {
		return luaErrPair(s, err)
	}
	target, err := reqStringArg(s, args, 3)
	if err != nil {
		return luaErrPair(s, err)
	}
	nextFire, err := optInt64Arg(args, 4)
	if err != nil {
		return luaErrPair(s, err)
	}
	body, err := RenderFireBody(id, title, repeatRule, target, nextFire)
	if err != nil {
		return luaErrPair(s, err)
	}
	val, err := s.NewString(body)
	if err != nil {
		return nil, err
	}
	return []moelua.Value{val}, nil
}

// format_utc_timestamp(timestamp_ms) -> string
func luaFormatUTCTimestamp(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	ms, err := reqInt64Arg(args, 0)
	if err != nil {
		return luaErrPair(s, err)
	}
	val, err := s.NewString(FormatUTCTimestamp(ms))
	if err != nil {
		return nil, err
	}
	return []moelua.Value{val}, nil
}
