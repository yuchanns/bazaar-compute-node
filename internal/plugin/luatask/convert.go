package luatask

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/yuchanns/moelua"
)

const (
	// ArrayMetatableName tags Lua tables that should serialize as JSON/Go arrays even when empty.
	ArrayMetatableName = "__bazaar_json_array"
	// NullMetatableName identifies the JSON null sentinel userdata exposed as bazaar.json.null.
	NullMetatableName = "__bazaar_json_null"
	nullRegistryKey   = "__bazaar_json_null_val"
	maxConvertDepth   = 64
)

// LuaMarshaler is implemented by Go types that convert themselves directly into
// a MoeLua value without reflection.
type LuaMarshaler interface {
	MarshalLua(s *moelua.State) (moelua.Value, error)
}

// LuaUnmarshaler is implemented by Go types that decode themselves directly from
// a MoeLua value without reflection or intermediate JSON round-trips.
type LuaUnmarshaler interface {
	UnmarshalLua(s *moelua.State, v moelua.Value) error
}

type jsonNullTag struct{}

// JSONNull is a Go sentinel that converts to/from the Lua bazaar.json.null userdata so
// explicit JSON nulls survive Lua round-trips without deleting array slots or object keys.
type JSONNull struct{}

// Null is the Go sentinel value corresponding to Lua bazaar.json.null.
var Null = JSONNull{}

// NullValue returns the per-State singleton Lua userdata representing JSON null,
// creating and caching it in the State registry on first access.
func NullValue(s *moelua.State) (moelua.Value, error) {
	reg := s.Registry()
	if existing := reg.GetString(nullRegistryKey); IsNull(s, existing) {
		return existing, nil
	}
	mt, created, err := s.TryNewMetatable(NullMetatableName)
	if err != nil {
		return moelua.Nil(), err
	}
	if created {
		toStr, err := s.TryNewFunc1("__tostring", func(s *moelua.State, _ []moelua.Value) (moelua.Value, error) {
			return s.TryString("null")
		})
		if err != nil {
			return moelua.Nil(), err
		}
		if err := mt.SetString("__tostring", toStr); err != nil {
			return moelua.Nil(), err
		}
	}
	ud, err := s.NewUserdataWithMeta(&jsonNullTag{}, mt)
	if err != nil {
		return moelua.Nil(), err
	}
	pin := s.Pin(ud)
	defer pin.Release()
	if err := reg.SetString(nullRegistryKey, ud); err != nil {
		return moelua.Nil(), err
	}
	return ud, nil
}

// IsNull reports whether v is the JSON null sentinel userdata.
func IsNull(s *moelua.State, v moelua.Value) bool {
	if !v.IsUserdata() {
		return false
	}
	_, ok := s.CheckUserdata[*jsonNullTag](v, NullMetatableName)
	return ok
}

// MarkArray attaches the array marker metatable to tbl so empty tables preserve Go slice / JSON [] semantics.
func MarkArray(s *moelua.State, tbl *moelua.Table) error {
	if tbl == nil {
		return nil
	}
	mt, _, err := s.TryNewMetatable(ArrayMetatableName)
	if err != nil {
		return err
	}
	return tbl.SetMetatable(mt)
}

// IsArrayMarked reports whether tbl has been tagged with ArrayMetatableName.
func IsArrayMarked(s *moelua.State, tbl *moelua.Table) bool {
	if tbl == nil {
		return false
	}
	mt := tbl.Metatable()
	if mt == nil {
		return false
	}
	want := s.GetMetatableByName(ArrayMetatableName)
	return want != nil && mt.Raw() == want.Raw()
}

// MarshalSlice converts a typed slice of LuaMarshaler values into an array-marked Lua table
// without reflection.
func MarshalSlice[T LuaMarshaler](s *moelua.State, items []T) (moelua.Value, error) {
	tbl, err := s.TryNewTable(len(items), 0)
	if err != nil {
		return moelua.Nil(), err
	}
	pin := s.Pin(tbl.Value())
	defer pin.Release()
	if err := MarkArray(s, tbl); err != nil {
		return moelua.Nil(), err
	}
	for i, item := range items {
		lv, err := item.MarshalLua(s)
		if err != nil {
			return moelua.Nil(), err
		}
		if lv.IsNil() {
			lv, err = NullValue(s)
			if err != nil {
				return moelua.Nil(), err
			}
		}
		if err := tbl.SetInt(int64(i+1), lv); err != nil {
			return moelua.Nil(), err
		}
	}
	return tbl.Value(), nil
}

// UnmarshalLua decodes v into dst using its LuaUnmarshaler implementation.
func UnmarshalLua(s *moelua.State, v moelua.Value, dst LuaUnmarshaler) error {
	if dst == nil {
		return errors.New("luatask: nil LuaUnmarshaler target")
	}
	return dst.UnmarshalLua(s, v)
}

// FromGo converts concrete Go values (scalars, []byte, slices/maps of standard Go types,
// LuaMarshaler implementations, moelua.Value, moelua.GoFunc, moelua.GoFunc1) into a Lua Value
// owned by s without reflection.
// Intermediate tables are GC-pinned during construction so emergency GC under MemoryLimit is safe.
func FromGo(s *moelua.State, v any) (moelua.Value, error) {
	return fromGoDepth(s, v, 0)
}

func fromGoDepth(s *moelua.State, v any, depth int) (moelua.Value, error) {
	if depth > maxConvertDepth {
		return moelua.Nil(), errors.New("luatask: value nesting exceeds maximum depth")
	}
	if v == nil {
		return moelua.Nil(), nil
	}
	switch x := v.(type) {
	case LuaMarshaler:
		return x.MarshalLua(s)
	case JSONNull:
		return NullValue(s)
	case moelua.Value:
		return x, nil
	case moelua.GoFunc:
		if x == nil {
			return moelua.Nil(), nil
		}
		return s.TryNewFunc("go", x)
	case moelua.GoFunc1:
		if x == nil {
			return moelua.Nil(), nil
		}
		return s.TryNewFunc1("go", x)
	case bool:
		return moelua.Bool(x), nil
	case int:
		return moelua.Int(int64(x)), nil
	case int8:
		return moelua.Int(int64(x)), nil
	case int16:
		return moelua.Int(int64(x)), nil
	case int32:
		return moelua.Int(int64(x)), nil
	case int64:
		return moelua.Int(x), nil
	case uint:
		if uint64(x) <= math.MaxInt64 {
			return moelua.Int(int64(x)), nil
		}
		return moelua.Float(float64(x)), nil
	case uint8:
		return moelua.Int(int64(x)), nil
	case uint16:
		return moelua.Int(int64(x)), nil
	case uint32:
		return moelua.Int(int64(x)), nil
	case uint64:
		if x <= math.MaxInt64 {
			return moelua.Int(int64(x)), nil
		}
		return moelua.Float(float64(x)), nil
	case float32:
		return moelua.Float(float64(x)), nil
	case float64:
		// Normalize exact integral float64 values (e.g. from JSON-decoded maps)
		// to Lua integers so tostring(id) formats "42" instead of "42.0".
		if !math.IsNaN(x) && !math.IsInf(x, 0) && math.Trunc(x) == x && !(x == 0 && math.Signbit(x)) && x >= -9007199254740992 && x <= 9007199254740992 {
			return moelua.Int(int64(x)), nil
		}
		return moelua.Float(x), nil
	case json.Number:
		if !strings.ContainsAny(x.String(), ".eE") {
			if i, err := x.Int64(); err == nil {
				return moelua.Int(i), nil
			}
		}
		if f, err := x.Float64(); err == nil {
			return moelua.Float(f), nil
		}
		return s.TryString(x.String())
	case string:
		return s.TryString(x)
	case []byte:
		return s.TryString(string(x))
	case time.Time:
		return s.TryString(x.UTC().Format(time.RFC3339Nano))
	case map[string]any:
		if x == nil {
			return moelua.Nil(), nil
		}
		tbl, err := s.TryNewTable(0, len(x))
		if err != nil {
			return moelua.Nil(), err
		}
		pin := s.Pin(tbl.Value())
		defer pin.Release()
		for k, elem := range x {
			lv, err := fromGoDepth(s, elem, depth+1)
			if err != nil {
				return moelua.Nil(), err
			}
			if lv.IsNil() {
				lv, err = NullValue(s)
				if err != nil {
					return moelua.Nil(), err
				}
			}
			if err := tbl.SetString(k, lv); err != nil {
				return moelua.Nil(), err
			}
		}
		return tbl.Value(), nil
	case map[string]string:
		if x == nil {
			return moelua.Nil(), nil
		}
		tbl, err := s.TryNewTable(0, len(x))
		if err != nil {
			return moelua.Nil(), err
		}
		pin := s.Pin(tbl.Value())
		defer pin.Release()
		for k, elem := range x {
			lv, err := s.TryString(elem)
			if err != nil {
				return moelua.Nil(), err
			}
			if err := tbl.SetString(k, lv); err != nil {
				return moelua.Nil(), err
			}
		}
		return tbl.Value(), nil
	case []any:
		if x == nil {
			return moelua.Nil(), nil
		}
		tbl, err := s.TryNewTable(len(x), 0)
		if err != nil {
			return moelua.Nil(), err
		}
		pin := s.Pin(tbl.Value())
		defer pin.Release()
		if err := MarkArray(s, tbl); err != nil {
			return moelua.Nil(), err
		}
		for i, elem := range x {
			lv, err := fromGoDepth(s, elem, depth+1)
			if err != nil {
				return moelua.Nil(), err
			}
			if lv.IsNil() {
				lv, err = NullValue(s)
				if err != nil {
					return moelua.Nil(), err
				}
			}
			if err := tbl.SetInt(int64(i+1), lv); err != nil {
				return moelua.Nil(), err
			}
		}
		return tbl.Value(), nil
	case []string:
		if x == nil {
			return moelua.Nil(), nil
		}
		tbl, err := s.TryNewTable(len(x), 0)
		if err != nil {
			return moelua.Nil(), err
		}
		pin := s.Pin(tbl.Value())
		defer pin.Release()
		if err := MarkArray(s, tbl); err != nil {
			return moelua.Nil(), err
		}
		for i, elem := range x {
			lv, err := s.TryString(elem)
			if err != nil {
				return moelua.Nil(), err
			}
			if err := tbl.SetInt(int64(i+1), lv); err != nil {
				return moelua.Nil(), err
			}
		}
		return tbl.Value(), nil
	case []map[string]any:
		if x == nil {
			return moelua.Nil(), nil
		}
		tbl, err := s.TryNewTable(len(x), 0)
		if err != nil {
			return moelua.Nil(), err
		}
		pin := s.Pin(tbl.Value())
		defer pin.Release()
		if err := MarkArray(s, tbl); err != nil {
			return moelua.Nil(), err
		}
		for i, elem := range x {
			lv, err := fromGoDepth(s, elem, depth+1)
			if err != nil {
				return moelua.Nil(), err
			}
			if lv.IsNil() {
				lv, err = NullValue(s)
				if err != nil {
					return moelua.Nil(), err
				}
			}
			if err := tbl.SetInt(int64(i+1), lv); err != nil {
				return moelua.Nil(), err
			}
		}
		return tbl.Value(), nil
	default:
		return moelua.Nil(), fmt.Errorf("luatask: unsupported Go type %T (implement luatask.LuaMarshaler)", v)
	}
}

// ToGo converts a Lua Value into plain Go types (nil, bool, int64, float64, string, []any, map[string]any).
// Tables with consecutive integer keys 1..N (or empty tables marked via MarkArray) become []any;
// all other tables become map[string]any. Cycles are detected and rejected cleanly.
func ToGo(s *moelua.State, v moelua.Value) (any, error) {
	var visitedBuf [16]uint64
	return toGoDepth(s, v, 0, visitedBuf[:0])
}

func toGoDepth(s *moelua.State, v moelua.Value, depth int, visiting []uint64) (any, error) {
	if depth > maxConvertDepth {
		return nil, errors.New("luatask: Lua value nesting exceeds maximum depth")
	}
	switch {
	case v.IsNil():
		return nil, nil
	case v.IsBool():
		return v.IsTrue(), nil
	case v.IsInt():
		return v.Int(), nil
	case v.IsFloat():
		return v.Float(), nil
	case v.IsString():
		str, _ := s.ToString(v)
		return str, nil
	case v.IsTable():
		tbl := s.TableOf(v)
		if tbl == nil {
			return nil, errors.New("luatask: invalid table value")
		}
		ref := uint64(v.Ref())
		if slices.Contains(visiting, ref) {
			return nil, errors.New("luatask: cyclic table cannot be converted to Go")
		}
		visiting = append(visiting, ref)

		k, val, ok, err := tbl.Next(moelua.Nil())
		if err != nil {
			return nil, err
		}
		if !ok {
			if IsArrayMarked(s, tbl) {
				return []any{}, nil
			}
			return map[string]any{}, nil
		}

		// Fast path for object tables: if the first key is not a positive integer,
		// build map[string]any in a single Next() pass with zero temporary entry slice.
		firstIdx, firstIsPosInt := toGoPosIntKey(k)
		if !firstIsPosInt {
			return toGoObjectFrom(s, tbl, k, val, depth, visiting)
		}

		var count int64 = 1
		maxIdx := firstIdx
		allSeqInt := true
		curK := k
		for {
			nk, _, nok, nerr := tbl.Next(curK)
			if nerr != nil {
				return nil, nerr
			}
			if !nok {
				break
			}
			idx, isPos := toGoPosIntKey(nk)
			if !isPos {
				allSeqInt = false
				break
			}
			count++
			if idx > maxIdx {
				maxIdx = idx
			}
			curK = nk
		}

		if allSeqInt && maxIdx == count {
			arr := make([]any, count)
			for i := int64(1); i <= count; i++ {
				elem := tbl.GetInt(i)
				gv, err := toGoDepth(s, elem, depth+1, visiting)
				if err != nil {
					return nil, err
				}
				arr[i-1] = gv
			}
			return arr, nil
		}

		return toGoObjectFrom(s, tbl, k, val, depth, visiting)
	case v.IsUserdata():
		if IsNull(s, v) {
			return nil, nil
		}
		return nil, fmt.Errorf("luatask: cannot convert Lua value (%s) to Go", s.FormatValue(v))
	default:
		return nil, fmt.Errorf("luatask: cannot convert Lua value (%s) to Go", s.FormatValue(v))
	}
}

func toGoPosIntKey(k moelua.Value) (int64, bool) {
	if k.IsInt() {
		idx := k.Int()
		return idx, idx >= 1
	}
	if k.IsFloat() {
		f := k.Float()
		if !math.IsNaN(f) && !math.IsInf(f, 0) && math.Trunc(f) == f && f >= 1 && f < 0x1p63 {
			return int64(f), true
		}
	}
	return 0, false
}

func toGoObjectFrom(s *moelua.State, tbl *moelua.Table, k, val moelua.Value, depth int, visiting []uint64) (map[string]any, error) {
	out := make(map[string]any)
	for {
		var ks string
		if k.IsString() {
			ks, _ = s.ToString(k)
		} else if k.IsInt() {
			ks = strconv.FormatInt(k.Int(), 10)
		} else {
			ks = s.FormatValue(k)
		}
		gv, err := toGoDepth(s, val, depth+1, visiting)
		if err != nil {
			return nil, err
		}
		out[ks] = gv

		var ok bool
		var err2 error
		k, val, ok, err2 = tbl.Next(k)
		if err2 != nil {
			return nil, err2
		}
		if !ok {
			break
		}
	}
	return out, nil
}

// TableString reads an optional string field from tbl, returning ("", nil) when absent or nil.
func TableString(s *moelua.State, tbl *moelua.Table, key string) (string, error) {
	if tbl == nil {
		return "", nil
	}
	v := tbl.GetString(key)
	if v.IsNil() {
		return "", nil
	}
	if !v.IsString() {
		return "", fmt.Errorf("field %q must be a string", key)
	}
	str, _ := s.ToString(v)
	return str, nil
}

// TableInt64 reads an optional finite numeric field from tbl as int64, returning (0, nil) when absent or nil.
func TableInt64(tbl *moelua.Table, key string) (int64, error) {
	if tbl == nil {
		return 0, nil
	}
	v := tbl.GetString(key)
	if v.IsNil() {
		return 0, nil
	}
	if v.IsInt() {
		return v.Int(), nil
	}
	if v.IsFloat() {
		f := v.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) || f >= 0x1p63 || f < -0x1p63 {
			return 0, fmt.Errorf("field %q must be a finite int64-range number", key)
		}
		return int64(f), nil
	}
	return 0, fmt.Errorf("field %q must be a number", key)
}

// TableBool reads an optional boolean field from tbl, returning (false, nil) when absent or nil.
func TableBool(tbl *moelua.Table, key string) (bool, error) {
	if tbl == nil {
		return false, nil
	}
	v := tbl.GetString(key)
	if v.IsNil() {
		return false, nil
	}
	if !v.IsBool() {
		return false, fmt.Errorf("field %q must be a boolean", key)
	}
	return v.IsTrue(), nil
}

// TableStringMap reads an optional string-keyed subtable from tbl into map[string]string.
func TableStringMap(s *moelua.State, tbl *moelua.Table, key string) (map[string]string, error) {
	if tbl == nil {
		return nil, nil
	}
	v := tbl.GetString(key)
	if v.IsNil() {
		return nil, nil
	}
	if !v.IsTable() {
		return nil, fmt.Errorf("field %q must be a table", key)
	}
	sub := s.TableOf(v)
	out := make(map[string]string)
	if err := sub.ForEach(func(k, fv moelua.Value) error {
		var ks string
		if k.IsString() {
			ks, _ = s.ToString(k)
		} else {
			ks = s.FormatValue(k)
		}
		if fv.IsString() {
			vs, _ := s.ToString(fv)
			out[ks] = vs
		} else {
			out[ks] = s.FormatValue(fv)
		}
		return nil
	}); err != nil {
		return nil, fmt.Errorf("field %q: %w", key, err)
	}
	return out, nil
}

// TableToMap converts a Lua object table directly into map[string]any without reflection or JSON round-trips.
func TableToMap(s *moelua.State, v moelua.Value) (map[string]any, error) {
	if !v.IsTable() {
		return nil, errors.New("expected table")
	}
	tbl := s.TableOf(v)
	if tbl == nil {
		return nil, errors.New("invalid table value")
	}
	var visitedBuf [16]uint64
	visited := append(visitedBuf[:0], uint64(v.Ref()))
	k, val, ok, err := tbl.Next(moelua.Nil())
	if err != nil {
		return nil, err
	}
	if !ok {
		return map[string]any{}, nil
	}
	return toGoObjectFrom(s, tbl, k, val, 0, visited)
}

// Arg returns args[idx] if within bounds, or moelua.Nil().
func Arg(args []moelua.Value, idx int) moelua.Value {
	if idx < 0 || idx >= len(args) {
		return moelua.Nil()
	}
	return args[idx]
}

// ArgString extracts a required string argument at idx.
func ArgString(s *moelua.State, args []moelua.Value, idx int) (string, error) {
	v := Arg(args, idx)
	if !v.IsString() {
		return "", fmt.Errorf("argument %d must be a string", idx+1)
	}
	str, _ := s.ToString(v)
	return str, nil
}

// ArgBytes extracts a binary-safe byte slice from a Lua string argument at idx.
func ArgBytes(s *moelua.State, args []moelua.Value, idx int) ([]byte, error) {
	str, err := ArgString(s, args, idx)
	if err != nil {
		return nil, err
	}
	return []byte(str), nil
}

// ArgNumber extracts a finite number argument at idx as float64.
func ArgNumber(args []moelua.Value, idx int) (float64, error) {
	v := Arg(args, idx)
	if v.IsInt() {
		return float64(v.Int()), nil
	}
	if v.IsFloat() {
		f := v.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, fmt.Errorf("argument %d must be a finite number", idx+1)
		}
		return f, nil
	}
	return 0, fmt.Errorf("argument %d must be a number", idx+1)
}

// IsCallable reports whether v is a Lua function or has a non-nil __call metafield.
func IsCallable(s *moelua.State, v moelua.Value) bool {
	if v.IsFunction() {
		return true
	}
	return !s.GetMetafield(v, "__call").IsNil()
}
