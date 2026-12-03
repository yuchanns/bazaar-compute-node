package lualib

import (
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/yuchanns/moelua"
)

// isTextSpace matches Go unicode.IsSpace plus ASCII separators 0x1C-0x1F,
// covering all 29 Unicode / Python str.isspace() whitespace codepoints.
func isTextSpace(r rune) bool {
	return unicode.IsSpace(r) || (r >= 0x1c && r <= 0x1f)
}

func textFields() map[string]any {
	return map[string]any{
		"trim":       moelua.GoFunc1(textTrim),
		"is_blank":   moelua.GoFunc1(textIsBlank),
		"replace":    moelua.GoFunc1(textReplace),
		"splitlines": moelua.GoFunc1(textSplitLines),
	}
}

func textTrim(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	text, err := ArgString(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	trimmed := strings.TrimFunc(text, isTextSpace)
	if len(trimmed) == len(text) {
		return args[0], nil
	}
	return s.TryString(trimmed)
}

func textIsBlank(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	text, err := ArgString(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	for i := 0; i < len(text); {
		b := text[i]
		if b < utf8.RuneSelf {
			if !isTextSpace(rune(b)) {
				return moelua.Bool(false), nil
			}
			i++
			continue
		}
		r, size := utf8.DecodeRuneInString(text[i:])
		if !isTextSpace(r) {
			return moelua.Bool(false), nil
		}
		i += size
	}
	return moelua.Bool(true), nil
}

// textReplace replaces every literal occurrence of old with replacement.
// An empty old returns text unchanged (matching literal plugin replace semantics
// rather than inserting replacement between every rune).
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
	b := s[i]
	switch b {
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

// textSplitLines splits text on Unicode / Python line boundaries (\r\n, \n, \r,
// \v, \f, 0x1C-0x1E, U+0085, U+2028, U+2029), returning an array-marked Lua list.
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
