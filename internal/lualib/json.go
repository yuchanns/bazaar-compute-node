package lualib

import (
	"bytes"
	"cmp"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/yuchanns/moelua"
)

const maxJSONDepth = 64

// luaJSON lets encoding/json/v2 stream a Lua value to and from JSON tokens directly.
type luaJSON struct {
	s     *moelua.State
	v     moelua.Value
	depth int
}

func (j luaJSON) MarshalJSONTo(enc *jsontext.Encoder) error {
	if j.depth > maxJSONDepth {
		return errors.New("bcn.json.encode: nesting too deep")
	}
	v := j.v
	switch {
	case v.IsNil(), IsNull(j.s, v):
		return enc.WriteToken(jsontext.Null)
	case v.IsBool():
		return enc.WriteToken(jsontext.Bool(v.IsTrue()))
	case v.IsInt():
		return enc.WriteToken(jsontext.Int(v.Int()))
	case v.IsFloat():
		f := v.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Errorf("bcn.json.encode: %v is not a JSON number", f)
		}
		return enc.WriteToken(jsontext.Float(f))
	case v.IsString():
		str, _ := j.s.ToString(v)
		return enc.WriteToken(jsontext.String(str))
	case v.IsTable():
		return j.table(enc, j.s.TableOf(v))
	}
	return fmt.Errorf("bcn.json.encode: cannot encode a %s", v.TypeName())
}

type field struct {
	key string
	val moelua.Value
}

// table encodes an array-marked table, or one whose keys are exactly 1..n, as an
// array; any other table as an object with sorted keys.
func (j luaJSON) table(enc *jsontext.Encoder, tbl *moelua.Table) error {
	var fields []field
	sequence := true
	n := tbl.Len()
	err := tbl.ForEach(func(k, val moelua.Value) error {
		var key string
		switch {
		case k.IsString():
			key, _ = j.s.ToString(k)
			sequence = false
		case k.IsInt():
			idx := k.Int()
			if idx < 1 || idx > n {
				sequence = false
			}
			key = strconv.FormatInt(idx, 10)
		default:
			return fmt.Errorf("bcn.json.encode: cannot use a %s as an object key", k.TypeName())
		}
		fields = append(fields, field{key, val})
		return nil
	})
	if err != nil {
		return err
	}
	if (sequence && len(fields) > 0 && int64(len(fields)) == n) || isArray(j.s, tbl) {
		if err := enc.WriteToken(jsontext.BeginArray); err != nil {
			return err
		}
		for i := int64(1); i <= n; i++ {
			if err := json.MarshalEncode(enc, luaJSON{j.s, tbl.GetInt(i), j.depth + 1}); err != nil {
				return err
			}
		}
		return enc.WriteToken(jsontext.EndArray)
	}
	slices.SortFunc(fields, func(a, b field) int { return cmp.Compare(a.key, b.key) })
	if err := enc.WriteToken(jsontext.BeginObject); err != nil {
		return err
	}
	for _, f := range fields {
		if err := enc.WriteToken(jsontext.String(f.key)); err != nil {
			return err
		}
		if err := json.MarshalEncode(enc, luaJSON{j.s, f.val, j.depth + 1}); err != nil {
			return err
		}
	}
	return enc.WriteToken(jsontext.EndObject)
}

func isArray(s *moelua.State, tbl *moelua.Table) bool {
	mt, want := tbl.Metatable(), s.GetMetatableByName(ArrayMetatableName)
	return mt != nil && want != nil && mt.Raw() == want.Raw()
}

// UnmarshalJSONFrom builds the Lua value: arrays come back array-marked, null as
// bcn.json.null, integral numbers as integers.
func (j *luaJSON) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	if j.depth > maxJSONDepth {
		return errors.New("bcn.json.decode: nesting too deep")
	}
	var err error
	switch dec.PeekKind() {
	case '[':
		return j.array(dec)
	case '{':
		return j.object(dec)
	}
	tok, err := dec.ReadToken()
	if err != nil {
		return err
	}
	switch tok.Kind() {
	case 'n':
		j.v, err = NullValue(j.s)
	case 't', 'f':
		j.v = moelua.Bool(tok.Bool())
	case '"':
		j.v, err = j.s.TryString(tok.String())
	case '0':
		if i, perr := strconv.ParseInt(tok.String(), 10, 64); perr == nil {
			j.v = moelua.Int(i)
		} else {
			var f float64
			f, err = strconv.ParseFloat(tok.String(), 64)
			j.v = moelua.Float(f)
		}
	}
	return err
}

func (j *luaJSON) array(dec *jsontext.Decoder) error {
	if _, err := dec.ReadToken(); err != nil {
		return err
	}
	tbl, err := j.s.TryNewTable(0, 0)
	if err != nil {
		return err
	}
	pin := j.s.Pin(tbl.Value())
	defer pin.Release()
	if err := MarkArray(j.s, tbl); err != nil {
		return err
	}
	for i := int64(1); dec.PeekKind() != ']'; i++ {
		item := luaJSON{s: j.s, depth: j.depth + 1}
		if err := json.UnmarshalDecode(dec, &item); err != nil {
			return err
		}
		if err := tbl.SetInt(i, item.v); err != nil {
			return err
		}
	}
	if _, err := dec.ReadToken(); err != nil {
		return err
	}
	j.v = tbl.Value()
	return nil
}

func (j *luaJSON) object(dec *jsontext.Decoder) error {
	if _, err := dec.ReadToken(); err != nil {
		return err
	}
	tbl, err := j.s.TryNewTable(0, 0)
	if err != nil {
		return err
	}
	pin := j.s.Pin(tbl.Value())
	defer pin.Release()
	for dec.PeekKind() != '}' {
		tok, err := dec.ReadToken()
		if err != nil {
			return err
		}
		key, err := j.s.TryString(tok.String())
		if err != nil {
			return err
		}
		keyPin := j.s.Pin(key)
		item := luaJSON{s: j.s, depth: j.depth + 1}
		err = json.UnmarshalDecode(dec, &item)
		if err == nil {
			err = tbl.Set(key, item.v)
		}
		keyPin.Release()
		if err != nil {
			return err
		}
	}
	if _, err := dec.ReadToken(); err != nil {
		return err
	}
	j.v = tbl.Value()
	return nil
}

func jsonEncode(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	var buf bytes.Buffer
	if err := json.MarshalWrite(&buf, luaJSON{s: s, v: Arg(args, 0)}, jsontext.AllowInvalidUTF8(true)); err != nil {
		return moelua.Nil(), err
	}
	return s.TryString(buf.String())
}

func jsonDecode(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	str, err := ArgString(s, args, 0)
	if err != nil {
		return moelua.Nil(), fmt.Errorf("bcn.json.decode: %w", err)
	}
	out := luaJSON{s: s}
	if err := json.UnmarshalRead(strings.NewReader(str), &out); err != nil {
		return moelua.Nil(), fmt.Errorf("bcn.json.decode: %w", err)
	}
	return out.v, nil
}

// jsonArray marks its table argument, or a new empty table, to encode as a JSON array.
func jsonArray(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	v := Arg(args, 0)
	var tbl *moelua.Table
	switch {
	case v.IsNil():
		var err error
		if tbl, err = s.TryNewTable(0, 0); err != nil {
			return moelua.Nil(), err
		}
	case v.IsTable():
		tbl = s.TableOf(v)
	default:
		return moelua.Nil(), errors.New("bcn.json.array: optional argument must be a table")
	}
	pin := s.Pin(tbl.Value())
	defer pin.Release()
	if err := MarkArray(s, tbl); err != nil {
		return moelua.Nil(), err
	}
	return tbl.Value(), nil
}
