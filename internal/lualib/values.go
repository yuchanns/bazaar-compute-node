package lualib

import (
	"fmt"
	"math"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet/runtime"
)

const (
	// ArrayMetatableName tags tables that encode as JSON arrays even when empty.
	ArrayMetatableName = "__bcn_json_array"
	// NullMetatableName identifies the bcn.json.null sentinel.
	NullMetatableName = "__bcn_json_null"
	nullRegistryKey   = "__bcn_json_null_val"
)

type jsonNullTag struct{}

// NullToken is how bcn.json.null travels between services: SpaceNet carries it as
// this token, which a Lua service reads back as null and Go as NullToken.
var NullToken = runtime.MakeToken(runtime.KindNull, 0, 0x6e756c6c)

func (*jsonNullTag) LightUDToken() uint64 { return NullToken }

// NullValue returns the State's bcn.json.null sentinel, creating it on first use.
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

// IsNull reports whether v is the bcn.json.null sentinel.
func IsNull(s *moelua.State, v moelua.Value) bool {
	if token, ok := runtime.ExtractToken(v); ok {
		return token == NullToken
	}
	if !v.IsUserdata() {
		return false
	}
	_, ok := s.CheckUserdata[*jsonNullTag](v, NullMetatableName)
	return ok
}

// MarkArray makes tbl encode as a JSON array even when it is empty.
func MarkArray(s *moelua.State, tbl *moelua.Table) error {
	mt, _, err := s.TryNewMetatable(ArrayMetatableName)
	if err != nil {
		return err
	}
	return tbl.SetMetatable(mt)
}

// IsArray reports whether tbl was marked as a JSON array by MarkArray.
func IsArray(s *moelua.State, tbl *moelua.Table) bool {
	mt, want := tbl.Metatable(), s.GetMetatableByName(ArrayMetatableName)
	return mt != nil && want != nil && mt.Raw() == want.Raw()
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
	if v.IsInt() {
		return v.Int(), nil
	}
	if v.IsFloat() {
		f := v.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) || math.Trunc(f) != f || f < float64(math.MinInt64) || f >= 9223372036854775808.0 {
			return 0, fmt.Errorf("argument %d must be a valid integer", idx+1)
		}
		return int64(f), nil
	}
	return 0, fmt.Errorf("argument %d must be an integer", idx+1)
}
