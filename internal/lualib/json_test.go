package lualib

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"reflect"
	"testing"

	"github.com/yuchanns/moelua"
)

func TestInt64NumbersOption(t *testing.T) {
	raw := []byte(`{"big":9007199254740993,"neg":-42,"flt":1.5,"empty_arr":[],"empty_obj":{},"nil":null,"nested":[1,{"k":2,"s":"ok","b":true}]}`)
	got, err := UnmarshalJSONAny(raw)
	if err != nil {
		t.Fatalf("UnmarshalJSONAny: %v", err)
	}
	want := map[string]any{
		"big":       int64(9007199254740993),
		"neg":       int64(-42),
		"flt":       float64(1.5),
		"empty_arr": []any{},
		"empty_obj": map[string]any{},
		"nil":       nil,
		"nested":    []any{int64(1), map[string]any{"k": int64(2), "s": "ok", "b": true}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got  %#v\nwant %#v", got, want)
	}

	var envelope struct {
		Args   []any          `json:"args"`
		Kwargs map[string]any `json:"kwargs"`
	}
	if err := json.Unmarshal([]byte(`{"args":[9007199254740993,1.25],"kwargs":{"seq":7}}`), &envelope, Int64Numbers); err != nil {
		t.Fatalf("struct Unmarshal: %v", err)
	}
	if !reflect.DeepEqual(envelope.Args, []any{int64(9007199254740993), float64(1.25)}) {
		t.Fatalf("Args = %#v", envelope.Args)
	}
	if !reflect.DeepEqual(envelope.Kwargs, map[string]any{"seq": int64(7)}) {
		t.Fatalf("Kwargs = %#v", envelope.Kwargs)
	}

	if _, err := UnmarshalJSONAny([]byte(`{"a":1} trailing`)); err == nil {
		t.Fatal("expected trailing token error")
	}
}

func TestToGoMatchesMarshalJSONContract(t *testing.T) {
	s := moelua.New()
	defer s.Close()
	coreVals, err := Core(s, nil)
	if err != nil {
		t.Fatalf("Core: %v", err)
	}
	if err := s.Globals().SetString("core", coreVals[0]); err != nil {
		t.Fatalf("set core: %v", err)
	}

	cases := []struct {
		name string
		expr string
		want string
	}{
		{name: "nil", expr: `nil`, want: `null`},
		{name: "null_sentinel", expr: `core.json.null`, want: `null`},
		{name: "empty_object", expr: `{}`, want: `{}`},
		{name: "empty_array", expr: `core.json.array()`, want: `[]`},
		{name: "empty_array_table", expr: `core.json.array({})`, want: `[]`},
		{name: "int64_precision", expr: `{ big = 9007199254740993, neg = -9007199254740993, flt = 1.5 }`, want: `{"big":9007199254740993,"flt":1.5,"neg":-9007199254740993}`},
		{name: "sequence_with_null", expr: `{ 1, core.json.null, "ok", true }`, want: `[1,null,"ok",true]`},
		{name: "sparse_int_keys", expr: `{ [-1] = "neg", [1] = "one", [3] = "three" }`, want: `{"-1":"neg","1":"one","3":"three"}`},
		{name: "nested_shapes", expr: `{ arr = core.json.array(), obj = {}, items = { { k = core.json.null }, {} } }`, want: `{"arr":[],"items":[{"k":null},{}],"obj":{}}`},
		{name: "invalid_utf8", expr: `"\255abc"`, want: "\"\ufffdabc\""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			vals, err := s.DoString("return " + tc.expr)
			if err != nil {
				t.Fatalf("DoString(%s): %v", tc.expr, err)
			}
			v := Arg(vals, 0)

			gotMarshal, err := MarshalJSON(s, v)
			if err != nil {
				t.Fatalf("MarshalJSON: %v", err)
			}
			goVal, err := ToGo(s, v)
			if err != nil {
				t.Fatalf("ToGo: %v", err)
			}
			gotToGo, err := json.Marshal(goVal, json.Deterministic(true), jsontext.AllowInvalidUTF8(true))
			if err != nil {
				t.Fatalf("json.Marshal(ToGo): %v", err)
			}
			if !bytes.Equal(gotMarshal, []byte(tc.want)) {
				t.Fatalf("MarshalJSON = %q, want %q", gotMarshal, tc.want)
			}
			if !bytes.Equal(gotToGo, gotMarshal) {
				t.Fatalf("ToGo JSON = %q != MarshalJSON = %q", gotToGo, gotMarshal)
			}
		})
	}

	errCases := []struct {
		name string
		expr string
	}{
		{name: "nan", expr: `0/0`},
		{name: "inf", expr: `1/0`},
		{name: "function", expr: `function() end`},
		{name: "bool_key", expr: `{ [true] = 1 }`},
		{name: "max_depth", expr: `(function() local t = {}; local cur = t; for i = 1, 70 do cur.next = {}; cur = cur.next end; return t end)()`},
	}
	for _, tc := range errCases {
		t.Run("error_"+tc.name, func(t *testing.T) {
			vals, err := s.DoString("return " + tc.expr)
			if err != nil {
				t.Fatalf("DoString(%s): %v", tc.expr, err)
			}
			v := Arg(vals, 0)
			if _, err := MarshalJSON(s, v); err == nil {
				t.Fatalf("MarshalJSON(%s): expected error", tc.name)
			}
			if _, err := ToGo(s, v); err == nil {
				t.Fatalf("ToGo(%s): expected error", tc.name)
			}
		})
	}
}

func TestUnpackToGoContract(t *testing.T) {
	in := map[any]any{
		"null_val":  NullToken,
		"empty_obj": map[any]any{},
		"seq":       map[any]any{int64(1): "a", int64(2): NullToken, int64(3): int64(9007199254740993)},
		"sparse":    map[any]any{int64(1): "one", int64(3): "three"},
		"nested":    map[any]any{"inner": map[any]any{}},
	}
	got := UnpackToGo(in)
	want := map[string]any{
		"null_val":  nil,
		"empty_obj": map[string]any{},
		"seq":       []any{"a", nil, int64(9007199254740993)},
		"sparse":    map[string]any{"1": "one", "3": "three"},
		"nested":    map[string]any{"inner": map[string]any{}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got  %#v\nwant %#v", got, want)
	}
	if UnpackToGo(NullToken) != nil {
		t.Fatalf("top-level NullToken = %#v, want nil", UnpackToGo(NullToken))
	}
}
