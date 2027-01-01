package lualib

import (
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
		str, _ := j.s.StringView(v)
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

// classifyTable applies the single bcn.json table rule shared by MarshalJSON and ToGo:
// an array-marked table, or a non-empty table whose keys are exactly 1..n, is an array;
// any other table is an object with stringified keys.
func classifyInto(s *moelua.State, tbl *moelua.Table, op string, buf []field, copyKeys bool) (fields []field, asArray bool, arrLen int64, err error) {
	n := tbl.Len()
	if isArray(s, tbl) {
		return nil, true, n, nil
	}
	if n > 0 {
		seq, err := isSequenceTable(tbl, n)
		if err != nil {
			return nil, false, 0, err
		}
		if seq {
			return nil, true, n, nil
		}
	}
	fields = buf
	key := moelua.Nil()
	for {
		k, val, ok, err := tbl.Next(key)
		if err != nil {
			return nil, false, 0, err
		}
		if !ok {
			break
		}
		var ks string
		switch {
		case k.IsString():
			if copyKeys {
				ks, _ = s.ToString(k)
			} else {
				ks, _ = s.StringView(k)
			}
		case k.IsInt():
			ks = strconv.FormatInt(k.Int(), 10)
		default:
			return nil, false, 0, fmt.Errorf("%s: cannot use a %s as an object key", op, k.TypeName())
		}
		fields = append(fields, field{ks, val})
		key = k
	}
	if len(fields) > 1 {
		slices.SortFunc(fields, func(a, b field) int { return cmp.Compare(a.key, b.key) })
		for i := 1; i < len(fields); i++ {
			if fields[i].key == fields[i-1].key {
				return nil, false, 0, fmt.Errorf("%s: duplicate object key %q", op, fields[i].key)
			}
		}
	}
	return fields, false, 0, nil
}

// table encodes an array-marked table, or one whose keys are exactly 1..n, as an
// array; any other table as an object with sorted keys.
func (j luaJSON) table(enc *jsontext.Encoder, tbl *moelua.Table) error {
	var scratch [8]field
	fields, asArray, n, err := classifyInto(j.s, tbl, "bcn.json.encode", scratch[:0], false)
	if err != nil {
		return err
	}
	if asArray {
		if err := enc.WriteToken(jsontext.BeginArray); err != nil {
			return err
		}
		for i := int64(1); i <= n; i++ {
			if err := (luaJSON{j.s, tbl.GetInt(i), j.depth + 1}).MarshalJSONTo(enc); err != nil {
				return err
			}
		}
		return enc.WriteToken(jsontext.EndArray)
	}
	if err := enc.WriteToken(jsontext.BeginObject); err != nil {
		return err
	}
	for _, f := range fields {
		if err := enc.WriteToken(jsontext.String(f.key)); err != nil {
			return err
		}
		if err := (luaJSON{j.s, f.val, j.depth + 1}).MarshalJSONTo(enc); err != nil {
			return err
		}
	}
	return enc.WriteToken(jsontext.EndObject)
}

func isArray(s *moelua.State, tbl *moelua.Table) bool {
	mt := tbl.Metatable()
	if mt == nil {
		return false
	}
	reg := s.Registry()
	if reg == nil {
		return false
	}
	want := reg.GetString(ArrayMetatableName)
	return want.IsTable() && s.RawEqual(mt.Value(), want)
}

// UnmarshalJSONFrom builds the Lua value: arrays come back array-marked, null as
// bcn.json.null, integral numbers as integers.
func (j *luaJSON) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	v, err := decodeJSONValue(j.s, dec, j.depth)
	if err != nil {
		return err
	}
	j.v = v
	return nil
}

func decodeJSONValue(s *moelua.State, dec *jsontext.Decoder, depth int) (moelua.Value, error) {
	if depth > maxJSONDepth {
		return moelua.Nil(), errors.New("bcn.json.decode: nesting too deep")
	}
	switch dec.PeekKind() {
	case '[':
		return decodeJSONArray(s, dec, depth)
	case '{':
		return decodeJSONObject(s, dec, depth)
	}
	tok, err := dec.ReadToken()
	if err != nil {
		return moelua.Nil(), err
	}
	switch tok.Kind() {
	case 'n':
		return NullValue(s)
	case 't', 'f':
		return moelua.Bool(tok.Bool()), nil
	case '"':
		return s.NewString(tok.String())
	case '0':
		raw := tok.String()
		if i, perr := strconv.ParseInt(raw, 10, 64); perr == nil {
			return moelua.Int(i), nil
		}
		f, perr := strconv.ParseFloat(raw, 64)
		return moelua.Float(f), perr
	}
	return moelua.Nil(), nil
}

func decodeJSONArray(s *moelua.State, dec *jsontext.Decoder, depth int) (moelua.Value, error) {
	if _, err := dec.ReadToken(); err != nil {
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
	for i := int64(1); dec.PeekKind() != ']'; i++ {
		v, err := decodeJSONValue(s, dec, depth+1)
		if err != nil {
			return moelua.Nil(), err
		}
		if err := tbl.SetInt(i, v); err != nil {
			return moelua.Nil(), err
		}
	}
	if _, err := dec.ReadToken(); err != nil {
		return moelua.Nil(), err
	}
	return tbl.Value(), nil
}

func decodeJSONObject(s *moelua.State, dec *jsontext.Decoder, depth int) (moelua.Value, error) {
	if _, err := dec.ReadToken(); err != nil {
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
	for dec.PeekKind() != '}' {
		tok, err := dec.ReadToken()
		if err != nil {
			return moelua.Nil(), err
		}
		key := tok.String()
		v, err := decodeJSONValue(s, dec, depth+1)
		if err != nil {
			return moelua.Nil(), err
		}
		if err := tbl.SetString(key, v); err != nil {
			return moelua.Nil(), err
		}
	}
	if _, err := dec.ReadToken(); err != nil {
		return moelua.Nil(), err
	}
	return tbl.Value(), nil
}

// ToGo converts a Lua value directly into JSON-shaped Go values (nil, bool, int64,
// float64, string, []any, map[string]any) using the exact bcn.json rules shared with
// MarshalJSON (array-marked tables, bcn.json.null, 1..n sequences, max depth 64).
func ToGo(s *moelua.State, v moelua.Value) (any, error) {
	return toGo(s, v, 0, "bcn.json.encode", false)
}

func toGo(s *moelua.State, v moelua.Value, depth int, op string, allowNonFinite bool) (any, error) {
	if depth > maxJSONDepth {
		return nil, fmt.Errorf("%s: nesting too deep", op)
	}
	switch {
	case v.IsNil(), IsNull(s, v):
		return nil, nil
	case v.IsBool():
		return v.IsTrue(), nil
	case v.IsInt():
		return v.Int(), nil
	case v.IsFloat():
		f := v.Float()
		if !allowNonFinite && (math.IsNaN(f) || math.IsInf(f, 0)) {
			return nil, fmt.Errorf("%s: %v is not a JSON number", op, f)
		}
		return f, nil
	case v.IsString():
		str, _ := s.ToString(v)
		return str, nil
	case v.IsTable():
		tbl := s.TableOf(v)
		var scratch [8]field
		fields, asArray, n, err := classifyInto(s, tbl, op, scratch[:0], true)
		if err != nil {
			return nil, err
		}
		if asArray {
			out := make([]any, n)
			for i := int64(1); i <= n; i++ {
				item, err := toGo(s, tbl.GetInt(i), depth+1, op, allowNonFinite)
				if err != nil {
					return nil, err
				}
				out[i-1] = item
			}
			return out, nil
		}
		out := make(map[string]any, len(fields))
		for _, f := range fields {
			item, err := toGo(s, f.val, depth+1, op, allowNonFinite)
			if err != nil {
				return nil, err
			}
			out[f.key] = item
		}
		return out, nil
	}
	return nil, fmt.Errorf("%s: cannot encode a %s", op, v.TypeName())
}

// Int64Numbers is an encoding/json/v2 option that decodes integral JSON numbers
// into int64 instead of float64 whenever unmarshaling into any, delegating all
// other JSON values to the standard library decoder.
var Int64Numbers = json.WithUnmarshalers(
	json.UnmarshalFromFunc(func(dec *jsontext.Decoder, dst *any) error {
		if dec.PeekKind() != '0' {
			return errors.ErrUnsupported
		}
		tok, err := dec.ReadToken()
		if err != nil {
			return err
		}
		raw := tok.String()
		if i, perr := strconv.ParseInt(raw, 10, 64); perr == nil {
			*dst = i
			return nil
		}
		f, perr := strconv.ParseFloat(raw, 64)
		if perr != nil {
			return perr
		}
		*dst = f
		return nil
	}),
)

// MarshalJSON encodes v to JSON bytes using bcn.json rules (sorted object keys,
// array-marked tables, bcn.json.null, max depth 64, and invalid UTF-8 allowed).
func MarshalJSON(s *moelua.State, v moelua.Value) ([]byte, error) {
	return json.Marshal(luaJSON{s: s, v: v}, jsontext.AllowInvalidUTF8(true))
}

// UnmarshalJSONAny decodes JSON bytes into Go values via encoding/json/v2,
// preserving exact int64 precision for integer numbers.
func UnmarshalJSONAny(data []byte) (any, error) {
	var val any
	if err := json.Unmarshal(data, &val, Int64Numbers, jsontext.AllowInvalidUTF8(true)); err != nil {
		return nil, err
	}
	return val, nil
}

func jsonEncode(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	data, err := MarshalJSON(s, Arg(args, 0))
	if err != nil {
		return moelua.Nil(), err
	}
	return NewOwnedString(s, data)
}

func jsonDecode(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	str, err := ArgStringView(s, args, 0)
	if err != nil {
		return moelua.Nil(), fmt.Errorf("bcn.json.decode: %w", err)
	}
	out := luaJSON{s: s}
	if err := json.UnmarshalRead(strings.NewReader(str), &out); err != nil {
		return moelua.Nil(), fmt.Errorf("bcn.json.decode: %w", err)
	}
	return out.v, nil
}

func isSequenceTable(tbl *moelua.Table, n int64) (bool, error) {
	if n == 0 {
		return false, nil
	}
	var count int64
	key := moelua.Nil()
	for {
		nk, _, ok, err := tbl.Next(key)
		if err != nil {
			return false, err
		}
		if !ok {
			break
		}
		if !nk.IsInt() || nk.Int() < 1 || nk.Int() > n {
			return false, nil
		}
		count++
		key = nk
	}
	return count == n, nil
}

func jsonIsArray(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	v := Arg(args, 0)
	if !v.IsTable() {
		return moelua.Bool(false), nil
	}
	tbl := s.TableOf(v)
	if isArray(s, tbl) {
		return moelua.Bool(true), nil
	}
	seq, err := isSequenceTable(tbl, tbl.Len())
	if err != nil {
		return moelua.Nil(), err
	}
	return moelua.Bool(seq), nil
}

func jsonStripNulls(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	return stripNulls(s, Arg(args, 0), 0)
}

func stripNulls(s *moelua.State, v moelua.Value, depth int) (moelua.Value, error) {
	if depth > maxJSONDepth {
		return moelua.Nil(), errors.New("bcn.json.strip_nulls: nesting too deep")
	}
	if v.IsNil() || IsNull(s, v) {
		return moelua.Nil(), nil
	}
	if !v.IsTable() {
		return v, nil
	}
	tbl := s.TableOf(v)
	n := tbl.Len()
	if isArray(s, tbl) {
		return stripNullsList(s, v, tbl, n, depth)
	}
	seq, err := isSequenceTable(tbl, n)
	if err != nil {
		return moelua.Nil(), err
	}
	if seq {
		return stripNullsList(s, v, tbl, n, depth)
	}
	var out *moelua.Table
	var outPin *moelua.Handle
	defer func() {
		if outPin != nil {
			outPin.Release()
		}
	}()
	var seenBuf [8]moelua.Value
	seen := seenBuf[:0]
	err = tbl.ForEach(func(k, orig moelua.Value) error {
		cleaned, err := stripNulls(s, orig, depth+1)
		if err != nil {
			return err
		}
		if out == nil {
			if cleaned == orig {
				seen = append(seen, k)
				return nil
			}
			cMark := s.PinTempMark()
			defer s.UnpinTemp(cMark)
			if !cleaned.IsNil() {
				if err = s.PinTemp(cleaned); err != nil {
					return err
				}
			}
			if out, err = s.NewTable(0, len(seen)+1); err != nil {
				return err
			}
			// Keep out pinned across ForEach iterations: Table.ForEach resets
			// its per-iteration transient root mark before each next callback.
			if outPin, err = s.Pin(out.Value()); err != nil {
				return err
			}
			for _, pk := range seen {
				if err := out.Set(pk, tbl.Get(pk)); err != nil {
					return err
				}
			}
		}
		if !cleaned.IsNil() {
			return out.Set(k, cleaned)
		}
		return nil
	})
	if err != nil || out == nil {
		return v, err
	}
	return out.Value(), nil
}

func stripNullsList(s *moelua.State, v moelua.Value, tbl *moelua.Table, n int64, depth int) (moelua.Value, error) {
	mark := s.PinTempMark()
	defer s.UnpinTemp(mark)
	var arr *moelua.Table
	var next int64 = 1
	for i := int64(1); i <= n; i++ {
		orig := tbl.GetInt(i)
		cleaned, err := stripNulls(s, orig, depth+1)
		if err != nil {
			return moelua.Nil(), err
		}
		if arr == nil && !orig.IsNil() && cleaned == orig {
			continue
		}
		if arr == nil {
			if !cleaned.IsNil() && cleaned != orig {
				if err = s.PinTemp(cleaned); err != nil {
					return moelua.Nil(), err
				}
			}
			if arr, err = s.NewTable(int(n), 0); err != nil {
				return moelua.Nil(), err
			}
			if err = s.PinTemp(arr.Value()); err != nil {
				return moelua.Nil(), err
			}
			if err = MarkArray(s, arr); err != nil {
				return moelua.Nil(), err
			}
			for j := int64(1); j < i; j++ {
				if err = arr.SetInt(next, tbl.GetInt(j)); err != nil {
					return moelua.Nil(), err
				}
				next++
			}
		}
		if !cleaned.IsNil() {
			if err = arr.SetInt(next, cleaned); err != nil {
				return moelua.Nil(), err
			}
			next++
		}
	}
	if arr == nil {
		return v, nil
	}
	return arr.Value(), nil
}

// jsonArray marks its table argument, or a new empty table, to encode as a JSON array.
func jsonArray(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	v := Arg(args, 0)
	mark := s.PinTempMark()
	defer s.UnpinTemp(mark)
	var tbl *moelua.Table
	switch {
	case v.IsNil():
		var err error
		if tbl, err = s.NewTable(0, 0); err != nil {
			return moelua.Nil(), err
		}
	case v.IsTable():
		tbl = s.TableOf(v)
	default:
		return moelua.Nil(), errors.New("bcn.json.array: optional argument must be a table")
	}
	if err := s.PinTemp(tbl.Value()); err != nil {
		return moelua.Nil(), err
	}
	if err := MarkArray(s, tbl); err != nil {
		return moelua.Nil(), err
	}
	return tbl.Value(), nil
}
