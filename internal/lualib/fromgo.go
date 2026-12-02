package lualib

import (
	"fmt"
	"github.com/yuchanns/moelua"
)

// FromGo builds a Lua value directly, without serializing through JSON.
func FromGo(s *moelua.State, v any) (moelua.Value, error) {
	switch v := v.(type) {
	case nil:
		return moelua.Nil(), nil
	case string:
		return s.TryString(v)
	case bool:
		return moelua.Bool(v), nil
	case int64:
		return moelua.Int(v), nil
	case float64:
		return moelua.Float(v), nil
	case []any:
		t, err := s.TryNewTable(len(v), 0)
		if err != nil {
			return moelua.Nil(), err
		}
		pin := s.Pin(t.Value())
		defer pin.Release()
		if err := MarkArray(s, t); err != nil {
			return moelua.Nil(), err
		}
		for i, item := range v {
			val, err := FromGo(s, item)
			if err != nil {
				return moelua.Nil(), err
			}
			if err := t.SetInt(int64(i+1), val); err != nil {
				return moelua.Nil(), err
			}
		}
		return t.Value(), nil
	case map[string]any:
		t, err := s.TryNewTable(0, len(v))
		if err != nil {
			return moelua.Nil(), err
		}
		pin := s.Pin(t.Value())
		defer pin.Release()
		for key, item := range v {
			val, err := FromGo(s, item)
			if err != nil {
				return moelua.Nil(), err
			}
			if err := t.SetString(key, val); err != nil {
				return moelua.Nil(), err
			}
		}
		return t.Value(), nil
	default:
		return moelua.Nil(), fmt.Errorf("unsupported Go value %T", v)
	}
}
