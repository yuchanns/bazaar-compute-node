package lualib

import (
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/yuchanns/moelua"
	"go.yaml.in/yaml/v3"
)

func yamlEncode(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	val, err := toGo(s, Arg(args, 0), 0, "bcn.yaml.encode", true)
	if err != nil {
		return moelua.Nil(), err
	}
	data, err := yaml.Marshal(val)
	if err != nil {
		return moelua.Nil(), fmt.Errorf("bcn.yaml.encode: %w", err)
	}
	return s.NewString(string(data))
}

func yamlDecode(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	str, err := ArgString(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	dec := yaml.NewDecoder(strings.NewReader(str))
	var value any
	if err := dec.Decode(&value); err != nil {
		if errors.Is(err, io.EOF) {
			return moelua.Nil(), nil
		}
		return moelua.Nil(), fmt.Errorf("bcn.yaml.decode: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return moelua.Nil(), errors.New("bcn.yaml.decode: multiple YAML documents are not supported")
		}
		return moelua.Nil(), fmt.Errorf("bcn.yaml.decode: %w", err)
	}
	return yamlToLua(s, value, 0)
}

func yamlToLua(s *moelua.State, v any, depth int) (moelua.Value, error) {
	if depth > maxJSONDepth {
		return moelua.Nil(), errors.New("bcn.yaml.decode: nesting too deep")
	}
	switch x := v.(type) {
	case nil:
		return NullValue(s)
	case bool:
		return moelua.Bool(x), nil
	case int:
		return moelua.Int(int64(x)), nil
	case int64:
		return moelua.Int(x), nil
	case uint64:
		if x <= math.MaxInt64 {
			return moelua.Int(int64(x)), nil
		}
		return moelua.Float(float64(x)), nil
	case float64:
		return moelua.Float(x), nil
	case string:
		return s.NewString(x)
	case time.Time:
		return s.NewString(x.Format(time.RFC3339Nano))
	case []any:
		tbl, err := s.NewTable(len(x), 0)
		if err != nil {
			return moelua.Nil(), err
		}
		pin, err := s.Pin(tbl.Value())
		if err != nil {
			return moelua.Nil(), err
		}
		defer pin.Release()
		if err := MarkArray(s, tbl); err != nil {
			return moelua.Nil(), err
		}
		for i, item := range x {
			lv, err := yamlToLua(s, item, depth+1)
			if err != nil {
				return moelua.Nil(), err
			}
			if err := tbl.SetInt(int64(i+1), lv); err != nil {
				return moelua.Nil(), err
			}
		}
		return tbl.Value(), nil
	case map[string]any:
		tbl, err := s.NewTable(0, len(x))
		if err != nil {
			return moelua.Nil(), err
		}
		pin, err := s.Pin(tbl.Value())
		if err != nil {
			return moelua.Nil(), err
		}
		defer pin.Release()
		for k, item := range x {
			key, err := s.NewString(k)
			if err != nil {
				return moelua.Nil(), err
			}
			keyPin, err := s.Pin(key)
			if err != nil {
				return moelua.Nil(), err
			}
			lv, err := yamlToLua(s, item, depth+1)
			if err == nil {
				err = tbl.Set(key, lv)
			}
			keyPin.Release()
			if err != nil {
				return moelua.Nil(), err
			}
		}
		return tbl.Value(), nil
	case map[any]any:
		tbl, err := s.NewTable(0, len(x))
		if err != nil {
			return moelua.Nil(), err
		}
		pin, err := s.Pin(tbl.Value())
		if err != nil {
			return moelua.Nil(), err
		}
		defer pin.Release()
		for k, item := range x {
			ks, err := yamlKeyString(k)
			if err != nil {
				return moelua.Nil(), err
			}
			key, err := s.NewString(ks)
			if err != nil {
				return moelua.Nil(), err
			}
			keyPin, err := s.Pin(key)
			if err != nil {
				return moelua.Nil(), err
			}
			if !tbl.Get(key).IsNil() {
				keyPin.Release()
				return moelua.Nil(), fmt.Errorf("bcn.yaml.decode: duplicate mapping key %q", ks)
			}
			lv, err := yamlToLua(s, item, depth+1)
			if err == nil {
				err = tbl.Set(key, lv)
			}
			keyPin.Release()
			if err != nil {
				return moelua.Nil(), err
			}
		}
		return tbl.Value(), nil
	default:
		return moelua.Nil(), fmt.Errorf("bcn.yaml.decode: unsupported value type %T", v)
	}
}

func yamlKeyString(k any) (string, error) {
	switch x := k.(type) {
	case string:
		return x, nil
	case bool:
		return strconv.FormatBool(x), nil
	case int:
		return strconv.Itoa(x), nil
	case int64:
		return strconv.FormatInt(x, 10), nil
	case uint64:
		return strconv.FormatUint(x, 10), nil
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64), nil
	case time.Time:
		return x.Format(time.RFC3339Nano), nil
	default:
		return "", fmt.Errorf("bcn.yaml.decode: unsupported mapping key type %T", k)
	}
}
