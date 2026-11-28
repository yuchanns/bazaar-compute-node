package host_test

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/yuchanns/moelua"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin/luatask"
)

func newJSONTestState(t testing.TB) *moelua.State {
	t.Helper()
	s := moelua.New()
	t.Cleanup(func() { s.Close() })

	if _, err := s.RequireLib("bazaar.json", func(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		v, err := luatask.FromGo(s, host.NewJSONNamespace(s))
		if err != nil {
			return nil, err
		}
		return []moelua.Value{v}, nil
	}, false); err != nil {
		t.Fatalf("RequireLib bazaar.json: %v", err)
	}
	return s
}

func TestBazaarJSONDirectCorrectness(t *testing.T) {
	s := newJSONTestState(t)

	_, err := s.DoString(`
		local json = require("bazaar.json")

		-- Primitives
		assert(json.encode(nil) == "null")
		assert(json.encode(json.null) == "null")
		assert(json.encode(true) == "true")
		assert(json.encode(false) == "false")
		assert(json.encode(0) == "0")
		assert(json.encode(-42) == "-42")
		assert(json.encode(9007199254740993) == "9007199254740993")
		assert(json.encode(3.25) == "3.25")
		assert(json.encode("hello") == '"hello"')
		assert(json.encode("") == '""')

		-- String escaping (RFC 8259 control chars, quotes, backslash, UTF-8)
		local esc = json.encode('a"b\\c\nd\re\tf\b\f\x00\x1f中文🚀')
		assert(json.decode(esc) == 'a"b\\c\nd\re\tf\b\f\x00\x1f中文🚀', "roundtrip failed: " .. esc)

		-- Empty table vs marked empty array
		assert(json.encode({}) == "{}")
		assert(json.encode(json.array()) == "[]")
		assert(json.encode(json.array({})) == "[]")
		assert(json.encode(json.array({ 1, 2, 3 })) == "[1,2,3]")

		-- Sequential array vs sparse/mixed object
		assert(json.encode({ 10, 20, 30 }) == "[10,20,30]")
		assert(json.encode({ [1] = "a", [3] = "c" }):find('"1":"a"', 1, true) ~= nil)
		assert(json.encode({ [0] = "zero", [1] = "one" }):find('"0":"zero"', 1, true) ~= nil)

		-- Explicit null preservation in arrays & objects
		local arrWithNull = json.decode('[1, null, "x", null]')
		assert(#arrWithNull == 4)
		assert(arrWithNull[1] == 1)
		assert(arrWithNull[2] == json.null)
		assert(arrWithNull[3] == "x")
		assert(arrWithNull[4] == json.null)
		assert(json.encode(arrWithNull) == '[1,null,"x",null]')

		local objWithNull = json.decode('{"a":null,"b":[]}')
		assert(objWithNull.a == json.null)
		assert(type(objWithNull.b) == "table" and json.encode(objWithNull.b) == "[]")
		local reObj = json.decode(json.encode(objWithNull))
		assert(reObj.a == json.null)
		assert(json.encode(reObj.b) == "[]")

		-- Unicode escapes and UTF-16 surrogate pairs (🚀 = U+1F680 = \uD83D\uDE80)
		assert(json.decode('"\\u4E2D\\u6587\\uD83D\\uDE80"') == "中文🚀")
		assert(json.decode('"\\/"') == "/")
		assert(json.decode('"\\b\\f\\n\\r\\t\\\\\\""') == '\b\f\n\r\t\\"')

		-- Numbers: int vs float, negative zero, scientific notation
		local nums = json.decode('[0, -0, 42, -9223372036854775808, 9223372036854775807, 1.5, 1e3, 1.25e-2]')
		assert(math.type(nums[1]) == "integer" and nums[1] == 0)
		assert(nums[3] == 42 and math.type(nums[3]) == "integer")
		assert(nums[4] == math.mininteger and math.type(nums[4]) == "integer")
		assert(nums[5] == math.maxinteger and math.type(nums[5]) == "integer")
		assert(nums[6] == 1.5)
		assert(nums[7] == 1000)
		assert(math.abs(nums[8] - 0.0125) < 1e-12)

		-- Whitespace & top-level primitives
		assert(json.decode(" \t\r\n null \n ") == json.null)
		assert(json.decode("  true  ") == true)
		assert(json.decode("  false ") == false)
		assert(json.decode("  123  ") == 123)

		-- Reject invalid JSON / trailing garbage / bad numbers / unescaped control chars / cycles / NaN / Inf / depth
		local badInputs = {
			"",
			"   ",
			"{",
			"}",
			"[1,]",
			'{"a":1,}',
			'{"a":1} trailing',
			"123 456",
			"01",
			"-01",
			".5",
			"1.",
			"1e",
			"1e+",
			"+1",
			"NaN",
			"Infinity",
			'"unterminated',
			'"raw\nnewline"',
			'"\\x41"',
			'"\\u123"',
			'"\\uZZZZ"',
			"[1 2]",
			'{"a" 1}',
			'{1:2}',
			"tru",
			"fals",
			"nul",
		}
		for _, bad in ipairs(badInputs) do
			local ok = pcall(json.decode, bad)
			assert(not ok, "expected decode to reject: " .. bad)
		end

		-- Lone surrogates decode to U+FFFD (matching encoding/json) or stay valid UTF-8
		local lone = json.decode('"\\uD800"')
		assert(type(lone) == "string" and lone == "\xEF\xBF\xBD")
		local loneLow = json.decode('"\\uDC00"')
		assert(type(loneLow) == "string" and loneLow == "\xEF\xBF\xBD")

		-- Encode rejects NaN, Inf, cycles, functions, excessive depth
		assert(not pcall(json.encode, 0/0))
		assert(not pcall(json.encode, math.huge))
		assert(not pcall(json.encode, -math.huge))
		assert(not pcall(json.encode, function() end))
		local cyc = {}
		cyc.self = cyc
		assert(not pcall(json.encode, cyc))

		-- Deep nesting rejected on both decode and encode
		local deepJson = string.rep("[", 100) .. string.rep("]", 100)
		assert(not pcall(json.decode, deepJson))
		local deepTbl = {}
		local cur = deepTbl
		for _ = 1, 100 do
			local nxt = {}
			cur.n = nxt
			cur = nxt
		end
		assert(not pcall(json.encode, deepTbl))

		-- Exponential diamond-DAG expansion is bounded cleanly without exhausting host memory
		local dag = { string.rep("x", 64) }
		for _ = 1, 22 do
			dag = { dag, dag }
		end
		assert(not pcall(json.encode, dag))
	`)
	if err != nil {
		t.Fatalf("bazaar.json correctness test failed: %v", err)
	}
}

func TestBazaarJSONMemoryLimitSafe(t *testing.T) {
	s := newJSONTestState(t)

	res, err := s.DoString(`
		local json = require("bazaar.json")
		local item = '{"id":1,"msg":"hello world","tags":["a","b","c"],"meta":{"ok":true,"n":null}}'
		local big = "[" .. string.rep(item .. ",", 2000) .. item .. "]"
		return function()
			return json.decode(big)
		end
	`)
	if err != nil {
		t.Fatalf("prepare memory limit test: %v", err)
	}
	// Tighten memory limit to just above current usage so json.decode trips OOM mid-parse.
	s.SetMemoryLimit(s.MemoryUsage() + (64 << 10))
	if _, err := s.Call1(res[0]); err == nil {
		t.Fatal("expected tight memory limit to reject huge JSON decode")
	} else if !errors.Is(luatask.WrapError(err), luatask.ErrMemoryLimit) {
		t.Fatalf("expected luatask.ErrMemoryLimit, got: %v", err)
	}
}

func TestFromGoPreservesExplicitNullMapFields(t *testing.T) {
	s := newJSONTestState(t)
	v, err := luatask.FromGo(s, map[string]any{"a": nil, "b": "ok"})
	if err != nil {
		t.Fatalf("FromGo failed: %v", err)
	}
	res, err := s.DoString(`
		local json = require("bazaar.json")
		return function(tbl)
			assert(tbl.a == json.null, "expected explicit null field to equal json.null")
			assert(tbl.b == "ok")
			return json.encode(tbl)
		end
	`)
	if err != nil {
		t.Fatal(err)
	}
	outVal, err := s.Call1(res[0], v)
	if err != nil {
		t.Fatalf("Lua assertion failed: %v", err)
	}
	encoded, ok := s.ToString(outVal)
	if !ok {
		t.Fatalf("expected string result, got %v", outVal)
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(encoded), &decoded); err != nil {
		t.Fatalf("unmarshal %q: %v", encoded, err)
	}
	if v, ok := decoded["a"]; !ok || v != nil || decoded["b"] != "ok" {
		t.Fatalf("expected explicit null preserved in JSON round-trip, got %s", encoded)
	}
}

const benchPayloadJSON = `{"jsonrpc":"2.0","id":42,"method":"session/update","params":{"sessionId":"conv-0192837465","turnId":"turn-998877","update":{"sessionUpdate":"tool_call_update","toolCallId":"call_abc123","title":"Run unit tests","kind":"execute","status":"in_progress","locations":[{"path":"internal/plugin/host/json.go","line":128},{"path":"internal/plugin/luatask/scheduler.go","line":310}],"content":[{"type":"content","content":{"type":"text","text":"Line 1: hello \"world\"\nLine 2: 中文日志输出 🚀\tpath\\to\\file\nLine 3: ok github.com/yuchanns/bazaar-compute-node/internal/plugin/host 3.214s"}}],"rawInput":{"command":"go test -race ./...","timeoutMs":30000,"env":{"CGO_ENABLED":"0","GOARCH":"arm64"},"flags":["-race","-count=1","-v"]},"rawOutput":null,"metrics":{"tokens":1532,"latencyMs":42.75,"cached":true,"retries":0,"warnings":[]}}}}`

func BenchmarkBazaarJSONDecode(b *testing.B) {
	s := newJSONTestState(b)
	res, err := s.DoString(`
		local json = require("bazaar.json")
		return function(src)
			return json.decode(src)
		end
	`)
	if err != nil {
		b.Fatal(err)
	}
	fn := res[0]
	fnPin := s.Pin(fn)
	defer fnPin.Release()

	srcVal, err := s.TryString(benchPayloadJSON)
	if err != nil {
		b.Fatal(err)
	}
	srcPin := s.Pin(srcVal)
	defer srcPin.Release()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := s.Call1(fn, srcVal); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBazaarJSONEncode(b *testing.B) {
	s := newJSONTestState(b)
	res, err := s.DoString(`
		local json = require("bazaar.json")
		local payload = json.decode([==[` + benchPayloadJSON + `]==])
		return function()
			return json.encode(payload)
		end
	`)
	if err != nil {
		b.Fatal(err)
	}
	fn := res[0]
	fnPin := s.Pin(fn)
	defer fnPin.Release()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := s.Call1(fn); err != nil {
			b.Fatal(err)
		}
	}
}
