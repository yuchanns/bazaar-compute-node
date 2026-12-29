package lualib

import (
	"fmt"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet/runtime"
)

const (
	// ArrayMetatableName tags tables that encode as JSON arrays even when empty.
	ArrayMetatableName = "__bcn_json_array"
	// NullMetatableName identifies the bcn.json.null sentinel.
	NullMetatableName = "__bcn_json_null"
	nullRegistryKey   = "__bcn_json_null_val"

	// externalStringMinBytes is the empirically measured crossover (M1 Max / Go 1.27)
	// above which handing an exclusively owned byte slice to MoeLua NewExternalString
	// beats NewString in both time and allocations on unrestricted internal VMs.
	externalStringMinBytes = 256
)

// NewOwnedString turns an exclusively owned, immutable byte slice into a Lua string.
// On unrestricted internal VMs (s.MemoryLimit() == 0), payloads of at least
// externalStringMinBytes without oversized backing slack are handed directly to
// NewExternalString to avoid extra copies; memory-limited plugin VMs always use
// NewString so Lua memory accounting bills the full payload size.
func NewOwnedString(s *moelua.State, data []byte) (moelua.Value, error) {
	if s.MemoryLimit() == 0 && len(data) >= externalStringMinBytes && cap(data) <= len(data)*2 {
		return s.NewExternalString(data, nil)
	}
	return s.NewString(string(data))
}

type jsonNullTag struct{}

// NullToken is how bcn.json.null travels between Lua services: SpaceNet carries it as
// a light-userdata token that Lua reads back as bcn.json.null and Go unpacks as uint64.
// Note: SpaceNet's PackGoValues encodes uint64 as an integer, so NullToken does not
// round-trip back to Lua as bcn.json.null via PackGoValues.
var NullToken = runtime.MakeToken(runtime.KindNull, 0, 0x6e756c6c)

func (*jsonNullTag) LightUDToken() uint64 { return NullToken }

// NullValue returns the State's bcn.json.null sentinel, creating it on first use.
func NullValue(s *moelua.State) (moelua.Value, error) {
	reg := s.Registry()
	if existing := reg.GetString(nullRegistryKey); IsNull(s, existing) {
		return existing, nil
	}
	mt, created, err := s.NewMetatable(NullMetatableName)
	if err != nil {
		return moelua.Nil(), err
	}
	if created {
		toStr, err := s.NewFunc1("__tostring", func(s *moelua.State, _ []moelua.Value) (moelua.Value, error) {
			return s.NewString("null")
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
	if err := reg.SetString(nullRegistryKey, ud); err != nil {
		return moelua.Nil(), err
	}
	return ud, nil
}

// IsNull reports whether v is the bcn.json.null sentinel.
func IsNull(s *moelua.State, v moelua.Value) bool {
	if token, ok := runtime.ExtractToken(v); ok {
		return token == NullToken
	}
	if !v.IsUserdata() {
		return false
	}
	if _, ok := s.UserdataData[*jsonNullTag](v); !ok {
		return false
	}
	mt := s.GetMetatable(v)
	if mt == nil {
		return false
	}
	reg := s.Registry()
	if reg == nil {
		return false
	}
	want := reg.GetString(NullMetatableName)
	return want.IsTable() && s.RawEqual(mt.Value(), want)
}

// MarkArray makes tbl encode as a JSON array even when it is empty.
func MarkArray(s *moelua.State, tbl *moelua.Table) error {
	mt, _, err := s.NewMetatable(ArrayMetatableName)
	if err != nil {
		return err
	}
	return tbl.SetMetatable(mt)
}

// UnpackToGo turns a SpaceNet-unpacked Lua value into JSON-shaped Go values:
// lualib.NullToken becomes nil, non-empty 1..n integer tables become []any,
// and empty or non-sequence tables become map[string]any.
func UnpackToGo(v any) any {
	out, _ := normalizeUnpacked(v, true)
	return out
}

// PackableValue normalizes unpacked Lua tables (map[any]any) nested inside Go values
// into JSON-shaped []any / map[string]any without rewriting lualib.NullToken to nil.
// Already-normalized Go maps and slices are returned as-is without copying.
func PackableValue(v any) any {
	out, _ := normalizeUnpacked(v, false)
	return out
}

// PackableValues applies PackableValue across a slice of arguments, returning values
// unchanged with zero allocations when every element is already SpaceNet-packable.
func PackableValues(values []any) []any {
	out, _ := normalizeSlice(values, false)
	return out
}

func isSequenceMap(t map[any]any) bool {
	if len(t) == 0 {
		return false
	}
	for i := 1; i <= len(t); i++ {
		if _, ok := t[int64(i)]; !ok {
			return false
		}
	}
	return true
}

func normalizeSlice(t []any, decodeNull bool) ([]any, bool) {
	var items []any
	for i, item := range t {
		norm, changed := normalizeUnpacked(item, decodeNull)
		if changed && items == nil {
			items = make([]any, len(t))
			copy(items, t[:i])
		}
		if items != nil {
			items[i] = norm
		}
	}
	if items == nil {
		return t, false
	}
	return items, true
}

func normalizeUnpacked(v any, decodeNull bool) (any, bool) {
	if decodeNull && v == NullToken {
		return nil, true
	}
	switch t := v.(type) {
	case map[any]any:
		if isSequenceMap(t) {
			items := make([]any, len(t))
			for i := range items {
				items[i], _ = normalizeUnpacked(t[int64(i+1)], decodeNull)
			}
			return items, true
		}
		obj := make(map[string]any, len(t))
		for k, item := range t {
			ks, ok := k.(string)
			if !ok {
				ks = fmt.Sprint(k)
			}
			obj[ks], _ = normalizeUnpacked(item, decodeNull)
		}
		return obj, true
	case map[string]any:
		var obj map[string]any
		for k, item := range t {
			norm, changed := normalizeUnpacked(item, decodeNull)
			if changed && obj == nil {
				obj = make(map[string]any, len(t))
				for ck, cv := range t {
					obj[ck] = cv
				}
			}
			if obj != nil {
				obj[k] = norm
			}
		}
		if obj == nil {
			return v, false
		}
		return obj, true
	case []any:
		items, changed := normalizeSlice(t, decodeNull)
		if !changed {
			return v, false
		}
		return items, true
	}
	return v, false
}

// Arg returns args[idx], or nil past the end.
func Arg(args []moelua.Value, idx int) moelua.Value {
	if idx < 0 || idx >= len(args) {
		return moelua.Nil()
	}
	return args[idx]
}

// ArgString returns the string argument at idx.
func ArgString(s *moelua.State, args []moelua.Value, idx int) (string, error) {
	v := Arg(args, idx)
	if !v.IsString() {
		return "", fmt.Errorf("argument %d must be a string", idx+1)
	}
	str, _ := s.ToString(v)
	return str, nil
}

// ArgInt returns the integral int64 argument at idx, rejecting NaN, ±Inf, non-integers,
// and out-of-range floats.
func ArgInt(args []moelua.Value, idx int) (int64, error) {
	v := Arg(args, idx)
	if n, ok := v.ToInt(); ok {
		return n, nil
	}
	if v.IsFloat() {
		return 0, fmt.Errorf("argument %d must be a valid integer", idx+1)
	}
	return 0, fmt.Errorf("argument %d must be an integer", idx+1)
}
