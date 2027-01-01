package lualib

import (
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/yuchanns/moelua"
)

func isTextSpace(r rune) bool {
	return unicode.IsSpace(r) || (r >= 0x1c && r <= 0x1f)
}

func isNotTextSpace(r rune) bool {
	return !isTextSpace(r)
}

func textFields() map[string]any {
	return map[string]any{
		"trim":            moelua.GoFunc1(textTrim),
		"is_blank":        moelua.GoFunc1(textIsBlank),
		"first_non_space": moelua.GoFunc1(textFirstNonSpace),
		"first_space":     moelua.GoFunc1(textFirstSpace),
		"is_space_at":     moelua.GoFunc1(textIsSpaceAt),
		"last_space_end":  moelua.GoFunc1(textLastSpaceEnd),
		"replace":         moelua.GoFunc1(textReplace),
		"splitlines":      moelua.GoFunc1(textSplitLines),
	}
}

func textTrim(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	text, err := ArgStringView(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	if trimmed := strings.TrimFunc(text, isTextSpace); len(trimmed) != len(text) {
		return s.NewString(trimmed)
	}
	return args[0], nil
}

func textIsBlank(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	text, err := ArgStringView(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	return moelua.Bool(strings.IndexFunc(text, isNotTextSpace) < 0), nil
}

func textIndexFunc(s *moelua.State, args []moelua.Value, pred func(rune) bool) (moelua.Value, error) {
	text, err := ArgStringView(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	start := 0
	if posArg := Arg(args, 1); !posArg.IsNil() {
		pos, err := ArgInt(args, 1)
		if err != nil {
			return moelua.Nil(), err
		}
		if pos > int64(len(text)) {
			return moelua.Nil(), nil
		}
		if pos > 1 {
			start = int(pos - 1)
		}
	}
	idx := strings.IndexFunc(text[start:], pred)
	if idx < 0 {
		return moelua.Nil(), nil
	}
	return moelua.Int(int64(start + idx + 1)), nil
}

func textFirstNonSpace(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	return textIndexFunc(s, args, isNotTextSpace)
}

func textFirstSpace(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	return textIndexFunc(s, args, isTextSpace)
}

func textIsSpaceAt(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	text, err := ArgStringView(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	pos, err := ArgInt(args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	if pos < 1 || pos > int64(len(text)) {
		return moelua.Bool(false), nil
	}
	r, _ := utf8.DecodeRuneInString(text[pos-1:])
	return moelua.Bool(isTextSpace(r)), nil
}

func textLastSpaceEnd(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	text, err := ArgStringView(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	start := 0
	if iArg := Arg(args, 1); !iArg.IsNil() {
		pos, err := ArgInt(args, 1)
		if err != nil {
			return moelua.Nil(), err
		}
		if pos > int64(len(text)) {
			return moelua.Nil(), nil
		}
		if pos > 1 {
			start = int(pos - 1)
		}
	}
	end := len(text)
	if jArg := Arg(args, 2); !jArg.IsNil() {
		pos, err := ArgInt(args, 2)
		if err != nil {
			return moelua.Nil(), err
		}
		if pos < 1 {
			return moelua.Nil(), nil
		}
		if pos < int64(end) {
			end = int(pos)
		}
	}
	if start >= end {
		return moelua.Nil(), nil
	}
	sub := text[start:end]
	idx := strings.LastIndexFunc(sub, isTextSpace)
	if idx < 0 {
		return moelua.Nil(), nil
	}
	_, size := utf8.DecodeRuneInString(sub[idx:])
	return moelua.Int(int64(start + idx + size + 1)), nil
}

func textReplace(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	text, err := ArgStringView(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	old, err := ArgStringView(s, args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	repl, err := ArgStringView(s, args, 2)
	if err != nil {
		return moelua.Nil(), err
	}
	if old == "" || !strings.Contains(text, old) {
		return args[0], nil
	}
	return s.NewString(strings.ReplaceAll(text, old, repl))
}

func lineBreakWidth(s string, i int) int {
	switch s[i] {
	case '\n', '\v', '\f', 0x1c, 0x1d, 0x1e:
		return 1
	case '\r':
		if i+1 < len(s) && s[i+1] == '\n' {
			return 2
		}
		return 1
	case 0xc2:
		if i+1 < len(s) && s[i+1] == 0x85 {
			return 2
		}
	case 0xe2:
		if i+2 < len(s) && s[i+1] == 0x80 && (s[i+2] == 0xa8 || s[i+2] == 0xa9) {
			return 3
		}
	}
	return 0
}

func textSplitLines(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	text, err := ArgStringView(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	mark := s.PinTempMark()
	defer s.UnpinTemp(mark)
	tbl, err := s.NewTable(0, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	if err := s.PinTemp(tbl.Value()); err != nil {
		return moelua.Nil(), err
	}
	if err := MarkArray(s, tbl); err != nil {
		return moelua.Nil(), err
	}
	var idx int64 = 1
	start := 0
	for i := 0; i < len(text); {
		if w := lineBreakWidth(text, i); w > 0 {
			line, err := s.NewString(text[start:i])
			if err != nil {
				return moelua.Nil(), err
			}
			if err := tbl.SetInt(idx, line); err != nil {
				return moelua.Nil(), err
			}
			idx++
			i += w
			start = i
			continue
		}
		i++
	}
	if start < len(text) {
		line, err := s.NewString(text[start:])
		if err != nil {
			return moelua.Nil(), err
		}
		if err := tbl.SetInt(idx, line); err != nil {
			return moelua.Nil(), err
		}
	}
	return tbl.Value(), nil
}
