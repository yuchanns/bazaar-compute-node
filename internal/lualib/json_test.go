package lualib

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"os"
	"path/filepath"
	"reflect"
	"strings"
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
	s, err := moelua.New()
	if err != nil {
		t.Fatalf("moelua.New: %v", err)
	}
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
		want string
	}{
		{name: "nan", expr: `0/0`, want: "not a JSON number"},
		{name: "inf", expr: `1/0`, want: "not a JSON number"},
		{name: "function", expr: `function() end`, want: "cannot encode a function"},
		{name: "bool_key", expr: `{ [true] = 1 }`, want: "cannot use a boolean as an object key"},
		{name: "duplicate_mixed_key", expr: `{ [1] = "numeric", ["1"] = "text" }`, want: `duplicate object key "1"`},
		{name: "nested_nan", expr: `{ a = { b = { 1, 0/0 } } }`, want: "not a JSON number"},
		{name: "nested_function", expr: `{ items = { { cb = function() end } } }`, want: "cannot encode a function"},
		{name: "nested_duplicate_mixed_key", expr: `{ nested = { [1] = "num", ["1"] = "str" } }`, want: `duplicate object key "1"`},
		{name: "nested_bool_key", expr: `{ items = { { [false] = 1 } } }`, want: "cannot use a boolean as an object key"},
		{name: "max_depth", expr: `(function() local t = {}; local cur = t; for i = 1, 70 do cur.next = {}; cur = cur.next end; return t end)()`, want: "nesting too deep"},
	}
	for _, tc := range errCases {
		t.Run("error_"+tc.name, func(t *testing.T) {
			vals, err := s.DoString("return " + tc.expr)
			if err != nil {
				t.Fatalf("DoString(%s): %v", tc.expr, err)
			}
			v := Arg(vals, 0)
			if _, err := MarshalJSON(s, v); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("MarshalJSON(%s) err = %v, want substring %q", tc.name, err, tc.want)
			}
			if _, err := ToGo(s, v); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("ToGo(%s) err = %v, want substring %q", tc.name, err, tc.want)
			}
		})
	}
}

func TestJSONDecodeAndEncodeEdgeCases(t *testing.T) {
	s := newCoreState(t)

	// Dense 256-int sequence, 64-key object, mixed non-colliding table, depth 64 boundary.
	script := `
local dense = {}
for i = 1, 256 do dense[i] = i end
assert(bcn.json.is_array(dense))
local dense_dec = bcn.json.decode(bcn.json.encode(dense))
assert(bcn.json.is_array(dense_dec) and #dense_dec == 256 and dense_dec[1] == 1 and dense_dec[256] == 256)

local many = {}
for i = 1, 64 do many[string.format("k%02d", i)] = i end
local many_enc = bcn.json.encode(many)
local many_dec = bcn.json.decode(many_enc)
assert(not bcn.json.is_array(many_dec) and many_dec.k01 == 1 and many_dec.k64 == 64)

local mixed = { [1] = "one", [3] = "three", kind = "mix" }
assert(not bcn.json.is_array(mixed))
assert(bcn.json.encode(mixed) == '{"1":"one","3":"three","kind":"mix"}')

-- Depth 64 succeeds; depth 65 fails on both encode and decode.
local ok_depth = {}
local cur = ok_depth
for i = 1, 64 do cur.a = {}; cur = cur.a end
local enc64 = bcn.json.encode(ok_depth)
local dec64 = bcn.json.decode(enc64)
assert(type(dec64) == "table")

cur.a = {}
local ok_enc65, err_enc65 = pcall(bcn.json.encode, ok_depth)
assert(not ok_enc65 and string.find(tostring(err_enc65), "nesting too deep", 1, true))

local bad_dec_inputs = {
	'{"a":1,"a":2}',
	'{"a":1} trailing',
	'[1, 2',
	'{"a":',
	'{"a": [1, {"b": 1, "b": 2}]}',
	string.rep("[", 66) .. string.rep("]", 66),
}
for _, raw in ipairs(bad_dec_inputs) do
	local ok = pcall(bcn.json.decode, raw)
	assert(not ok, "expected decode error for: " .. raw)
end

-- strip_nulls copy-on-write and GC safety across nested modifications.
local src = { keep = "x", drop = bcn.json.null, nested = { { a = bcn.json.null, b = 2 }, bcn.json.null, { c = 3 } } }
collectgarbage("collect")
local cleaned = bcn.json.strip_nulls(src)
collectgarbage("collect")
assert(src.drop == bcn.json.null and cleaned.drop == nil)
assert(bcn.json.encode(cleaned) == '{"keep":"x","nested":[{"b":2},{"c":3}]}')

-- Large JSON object across decoder buffer refills with short and >32-byte keys.
local big = {}
for i = 1, 16 do
	local short_k = "k" .. i
	local long_k = string.rep("long_key_prefix_", 3) .. i
	big[short_k] = string.rep("v", 2048) .. i
	big[long_k] = { nested = string.rep("w", 2048) .. i, idx = i }
end
local big_dec = bcn.json.decode(bcn.json.encode(big))
for i = 1, 16 do
	local short_k = "k" .. i
	local long_k = string.rep("long_key_prefix_", 3) .. i
	assert(big_dec[short_k] == big[short_k], "short key corrupted across refill: " .. short_k)
	assert(big_dec[long_k].nested == big[long_k].nested and big_dec[long_k].idx == i, "long key corrupted across refill: " .. long_k)
end
`
	if _, err := s.DoString(script); err != nil {
		t.Fatalf("TestJSONDecodeAndEncodeEdgeCases: %v", err)
	}

	// isSequenceTable propagates state errors instead of folding them to false.
	s2, err := moelua.New()
	if err != nil {
		t.Fatalf("moelua.New: %v", err)
	}
	tbl, err := s2.NewTable(2, 0)
	if err != nil {
		s2.Close()
		t.Fatalf("NewTable: %v", err)
	}
	if err := tbl.SetInt(1, moelua.Int(10)); err != nil {
		s2.Close()
		t.Fatalf("SetInt: %v", err)
	}
	s2.Close()
	if seq, err := isSequenceTable(tbl, 1); err == nil || seq {
		t.Fatalf("isSequenceTable on closed state = (%v, %v), want (false, non-nil error)", seq, err)
	}
}

func TestNewOwnedStringRespectsDynamicMemoryLimitAndThreshold(t *testing.T) {
	const payloadSize = 1 << 20 // 1 MiB

	// 1. Plugin-style lifecycle: load Core BEFORE SetMemoryLimit(64 MiB), matching plugin.lua.
	//    Encoding a 1 MiB payload MUST still bill the full payload to Lua MemoryStats().Budget().
	limited := newCoreState(t)
	limited.SetMemoryLimit(64 << 20)
	if _, err := limited.DoString(`collectgarbage("collect")`); err != nil {
		t.Fatal(err)
	}
	beforeLimited := limited.MemoryStats().Budget()
	if _, err := limited.DoString(`
		local payload = { blob = string.rep("a", 1048576) }
		_G.encoded = bcn.json.encode(payload)
		assert(#_G.encoded > 1048576)
		payload = nil
		collectgarbage("collect")
	`); err != nil {
		t.Fatalf("limited encode: %v", err)
	}
	afterLimited := limited.MemoryStats().Budget()
	if delta := afterLimited - beforeLimited; delta < payloadSize {
		t.Fatalf("memory-limited VM bypassed quota accounting: budget delta = %d, want >= %d", delta, payloadSize)
	}
	if _, err := limited.DoString(`_G.encoded = nil; collectgarbage("collect")`); err != nil {
		t.Fatal(err)
	}

	// 2. Unrestricted internal VM (MemoryLimit() == 0): >= 256 B uses external string
	//    (only Lua string header + Go handle metadata billed), and reclaims cleanly after GC.
	unrestricted := newCoreState(t)
	if _, err := unrestricted.DoString(`collectgarbage("collect")`); err != nil {
		t.Fatal(err)
	}
	beforeUnrestricted := unrestricted.MemoryStats().Budget()
	if _, err := unrestricted.DoString(`
		local payload = { blob = string.rep("b", 1048576) }
		_G.encoded = bcn.json.encode(payload)
		assert(#_G.encoded > 1048576 and string.sub(_G.encoded, 1, 9) == '{"blob":"')
		payload = nil
		collectgarbage("collect")
	`); err != nil {
		t.Fatalf("unrestricted encode: %v", err)
	}
	afterUnrestricted := unrestricted.MemoryStats().Budget()
	if delta := afterUnrestricted - beforeUnrestricted; delta >= 128<<10 {
		t.Fatalf("unrestricted VM did not use external string: budget delta = %d, want < 128 KiB", delta)
	}
	if _, err := unrestricted.DoString(`_G.encoded = nil; collectgarbage("collect")`); err != nil {
		t.Fatal(err)
	}
	reclaimed := unrestricted.MemoryStats().Budget()
	if reclaimed > beforeUnrestricted+64<<10 {
		t.Fatalf("unrestricted VM budget did not settle after GC: before=%d after_gc=%d", beforeUnrestricted, reclaimed)
	}

	// 3. Oversized backing array slack (cap > 2*len) must fall back to NewString so a small slice
	//    never pins a large backing array.
	const slackLen = 64 << 10
	huge := make([]byte, slackLen, 1<<20)
	for i := range huge {
		huge[i] = 'z'
	}
	beforeSlack := unrestricted.MemoryStats().Budget()
	v, err := NewOwnedString(unrestricted, huge)
	if err != nil {
		t.Fatalf("NewOwnedString slack: %v", err)
	}
	got, _ := unrestricted.ToString(v)
	if len(got) != slackLen {
		t.Fatalf("slack string len = %d, want %d", len(got), slackLen)
	}
	if err := unrestricted.Globals().SetString("slack_str", v); err != nil {
		t.Fatal(err)
	}
	if _, err := unrestricted.DoString(`collectgarbage("collect")`); err != nil {
		t.Fatal(err)
	}
	if delta := unrestricted.MemoryStats().Budget() - beforeSlack; delta < slackLen-4096 {
		t.Fatalf("oversized-slack slice unexpectedly used external string: budget delta = %d, want ~%d", delta, slackLen)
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

func TestPackableValuePreservesNullTokenAndNormalizesNested(t *testing.T) {
	in := map[string]any{
		"null_val": NullToken,
		"raw_seq":  map[any]any{int64(1): "a", int64(2): NullToken},
		"raw_map":  map[any]any{"k": NullToken, int64(2): "two"},
		"slice":    []any{NullToken, map[any]any{"nested": map[any]any{int64(1): "x"}}},
	}

	gotPack := PackableValue(in)
	wantPack := map[string]any{
		"null_val": NullToken,
		"raw_seq":  []any{"a", NullToken},
		"raw_map":  map[string]any{"k": NullToken, "2": "two"},
		"slice":    []any{NullToken, map[string]any{"nested": []any{"x"}}},
	}
	if !reflect.DeepEqual(gotPack, wantPack) {
		t.Fatalf("PackableValue:\ngot  %#v\nwant %#v", gotPack, wantPack)
	}
	if PackableValue(NullToken) != NullToken {
		t.Fatalf("top-level PackableValue(NullToken) = %#v, want NullToken", PackableValue(NullToken))
	}

	gotUnpack := UnpackToGo(in)
	wantUnpack := map[string]any{
		"null_val": nil,
		"raw_seq":  []any{"a", nil},
		"raw_map":  map[string]any{"k": nil, "2": "two"},
		"slice":    []any{nil, map[string]any{"nested": []any{"x"}}},
	}
	if !reflect.DeepEqual(gotUnpack, wantUnpack) {
		t.Fatalf("UnpackToGo:\ngot  %#v\nwant %#v", gotUnpack, wantUnpack)
	}
	// Copy-on-write must leave caller's original containers untouched when normalizing nested tables.
	if _, ok := in["raw_seq"].(map[any]any); !ok {
		t.Fatalf("PackableValue/UnpackToGo mutated original input: %#v", in)
	}

	// Already-packable Go containers must be returned without cloning or heap allocations.
	clean := []any{
		"turn_event",
		"sess-1",
		"turn-1",
		map[string]any{
			"type":  "text.delta",
			"delta": "hello",
			"meta":  map[string]any{"seq": int64(7), "null": NullToken},
			"items": []any{"a", int64(2), NullToken},
		},
	}
	if allocs := testing.AllocsPerRun(200, func() {
		out := PackableValues(clean)
		if len(out) != len(clean) {
			t.Fatal("unexpected length")
		}
	}); allocs != 0 {
		t.Fatalf("PackableValues on already-packable Go values allocated %.2f allocs/run, want 0", allocs)
	}
}

func TestScopeLuaInjectivityAndAllocation(t *testing.T) {
	src, err := os.ReadFile(filepath.Join("..", "..", "lua", "lualib", "agent", "scope.lua"))
	if err != nil {
		t.Fatalf("read scope.lua: %v", err)
	}
	s, err := moelua.New()
	if err != nil {
		t.Fatalf("moelua.New: %v", err)
	}
	defer s.Close()
	vals, err := s.DoString(string(src))
	if err != nil {
		t.Fatalf("load scope.lua: %v", err)
	}
	if err := s.Globals().SetString("scope", Arg(vals, 0)); err != nil {
		t.Fatalf("set scope global: %v", err)
	}

	res, err := s.DoString(`
		-- R1: delimiter-containing keys/values must never collide
		assert(scope.key(nil) == "", "nil scope key")
		assert(scope.key({}) == "", "empty scope key")
		local k_nul_a = scope.key({ a = "b\0c=d" })
		local k_nul_b = scope.key({ a = "b", c = "d" })
		assert(k_nul_a ~= k_nul_b, "NUL delimiter collision: " .. k_nul_a)

		local k_eq_a = scope.key({ ["a=1"] = "b" })
		local k_eq_b = scope.key({ a = "1=b" })
		assert(k_eq_a ~= k_eq_b, "equals delimiter collision: " .. k_eq_a)

		local k_lp_a = scope.key({ ["1:a=1:b;"] = "x" })
		local k_lp_b = scope.key({ a = "b", c = "d" })
		assert(k_lp_a ~= k_lp_b, "length-prefix collision")

		-- Deterministic ordering for 2-key and 3-key scopes
		assert(scope.key({ b = "2", a = "1" }) == scope.key({ a = "1", b = "2" }), "2-key order")
		assert(scope.key({ c = "3", a = "1", b = "2" }) == scope.key({ a = "1", b = "2", c = "3" }), "3-key order")

		-- R1: scoped(sk, id) must never collide between default and non-empty scopes or embedded \1
		local sk_ab = scope.key({ a = "b" })
		assert(scope.scoped("", #sk_ab .. ":" .. sk_ab .. ":x") ~= scope.scoped(sk_ab, "x"), "empty vs non-empty scoped collision")
		assert(scope.scoped(scope.key({ a = "b\1c" }), "d") ~= scope.scoped(scope.key({ a = "b" }), "c\1d"), "SOH scoped collision")

		-- equal fast path and value comparison
		local t1 = { tenant = "a", workspace = "w" }
		local t2 = { tenant = "a", workspace = "w" }
		local t3 = { tenant = "a", workspace = "x" }
		assert(scope.equal(t1, t1), "equal identity")
		assert(scope.equal(t1, t2), "equal value")
		assert(not scope.equal(t1, t3), "not equal")
		assert(scope.equal(nil, {}), "nil equals empty")

		-- R5: measure Lua-accounted bytes/call for 0-key and 2-key scope.key
		local two = { tenant = "tenant-a", workspace = "workspace-a" }
		local empty = {}
		local n = 10000
		-- warm up
		for i = 1, 200 do
			scope.key(two)
			scope.key(empty)
		end

		collectgarbage("collect")
		collectgarbage("stop")
		local before_empty = collectgarbage("count")
		for i = 1, n do
			scope.key(empty)
		end
		local after_empty = collectgarbage("count")
		collectgarbage("restart")

		collectgarbage("collect")
		collectgarbage("stop")
		local before_two = collectgarbage("count")
		for i = 1, n do
			scope.key(two)
		end
		local after_two = collectgarbage("count")
		collectgarbage("restart")

		return (after_empty - before_empty) * 1024 / n, (after_two - before_two) * 1024 / n
	`)
	if err != nil {
		t.Fatalf("scope.lua assertions failed: %v", err)
	}
	asFloat := func(v moelua.Value) float64 {
		if v.IsInt() {
			return float64(v.Int())
		}
		return v.Float()
	}
	emptyB := asFloat(Arg(res, 0))
	twoB := asFloat(Arg(res, 1))
	t.Logf("scope.key Lua-accounted bytes/call: empty=%.2f, 2-key=%.2f", emptyB, twoB)
	if emptyB > 1 {
		t.Fatalf("empty scope.key allocated %.2f bytes/call, want ~0", emptyB)
	}
	if twoB > 100 {
		t.Fatalf("2-key scope.key allocated %.2f bytes/call, want <= 100 (zero intermediate tables)", twoB)
	}
}

func BenchmarkUnpackToGoObject(b *testing.B) {
	record := map[any]any{
		"agent_id": "agent-1",
		"thread":   "thread-1",
		"seq":      int64(42),
		"ok":       true,
	}
	b.ReportAllocs()
	for b.Loop() {
		out := UnpackToGo(record)
		if out == nil {
			b.Fatal("nil output")
		}
	}
}

func BenchmarkPackableValuesClean(b *testing.B) {
	args := []any{
		"turn_event",
		"sess-1",
		"turn-1",
		map[string]any{
			"type":  "text.delta",
			"delta": "hello",
			"meta":  map[string]any{"seq": int64(7), "null": NullToken},
			"items": []any{"a", int64(2), NullToken},
		},
	}
	b.ReportAllocs()
	for b.Loop() {
		out := PackableValues(args)
		if len(out) != len(args) {
			b.Fatal("unexpected length")
		}
	}
}
