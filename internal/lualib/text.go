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

func textFields() map[string]any {
	return map[string]any{
		"trim":            moelua.GoFunc1(textTrim),
		"is_blank":        moelua.GoFunc1(textIsBlank),
		"first_non_space": moelua.GoFunc1(textFirstNonSpace),
		"is_space_at":     moelua.GoFunc1(textIsSpaceAt),
		"replace":         moelua.GoFunc1(textReplace),
		"splitlines":      moelua.GoFunc1(textSplitLines),
	}
}

func firstNonSpace(text string, start int) int {
	for i := start; i < len(text); {
		if b := text[i]; b < utf8.RuneSelf {
			if !isTextSpace(rune(b)) {
				return i
			}
			i++
			continue
		}
		r, size := utf8.DecodeRuneInString(text[i:])
		if !isTextSpace(r) {
			return i
		}
		i += size
	}
	return -1
}

func textTrim(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	text, err := ArgString(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	if trimmed := strings.TrimFunc(text, isTextSpace); len(trimmed) != len(text) {
		return s.TryString(trimmed)
	}
	return args[0], nil
}

func textIsBlank(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	text, err := ArgString(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	return moelua.Bool(firstNonSpace(text, 0) < 0), nil
}

func textFirstNonSpace(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	text, err := ArgString(s, args, 0)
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
	idx := firstNonSpace(text, start)
	if idx < 0 {
		return moelua.Nil(), nil
	}
	return moelua.Int(int64(idx + 1)), nil
}

func textIsSpaceAt(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	text, err := ArgString(s, args, 0)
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
	i := int(pos - 1)
	if b := text[i]; b < utf8.RuneSelf {
		return moelua.Bool(isTextSpace(rune(b))), nil
	}
	r, _ := utf8.DecodeRuneInString(text[i:])
	return moelua.Bool(isTextSpace(r)), nil
}

func textReplace(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	text, err := ArgString(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	old, err := ArgString(s, args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	repl, err := ArgString(s, args, 2)
	if err != nil {
		return moelua.Nil(), err
	}
	if old == "" || !strings.Contains(text, old) {
		return args[0], nil
	}
	return s.TryString(strings.ReplaceAll(text, old, repl))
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
	text, err := ArgString(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	tbl, err := s.TryNewTable(0, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	pin := s.Pin(tbl.Value())
	defer pin.Release()
	if err := MarkArray(s, tbl); err != nil {
		return moelua.Nil(), err
	}
	var idx int64 = 1
	start := 0
	for i := 0; i < len(text); {
		if w := lineBreakWidth(text, i); w > 0 {
			line, err := s.TryString(text[start:i])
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
		line, err := s.TryString(text[start:])
		if err != nil {
			return moelua.Nil(), err
		}
		if err := tbl.SetInt(idx, line); err != nil {
			return moelua.Nil(), err
		}
	}
	return tbl.Value(), nil
}
