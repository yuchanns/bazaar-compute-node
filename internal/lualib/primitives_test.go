package lualib

import (
	"path/filepath"
	"runtime"
	"testing"

	"github.com/yuchanns/moelua"
)

func newCoreState(t *testing.T) *moelua.State {
	t.Helper()
	s := moelua.New()
	t.Cleanup(s.Close)
	vals, err := Core(s, nil)
	if err != nil {
		t.Fatalf("Core: %v", err)
	}
	if err := s.Globals().SetString("bcn", vals[0]); err != nil {
		t.Fatalf("set bcn: %v", err)
	}
	return s
}

func TestJSONIsArray(t *testing.T) {
	s := newCoreState(t)
	script := `
assert(bcn.json.is_array({}) == false)
assert(bcn.json.is_array(bcn.json.decode("[]")) == true)
assert(bcn.json.is_array(bcn.json.array()) == true)
assert(bcn.json.is_array(bcn.json.array({})) == true)
assert(bcn.json.is_array({"a", "b"}) == true)
assert(bcn.json.is_array({[1] = "a", [3] = "c"}) == false)
assert(bcn.json.is_array({[1] = "a", a = true}) == false)
assert(bcn.json.is_array(setmetatable({}, {})) == false)
assert(bcn.json.is_array(nil) == false)
assert(bcn.json.is_array(true) == false)
assert(bcn.json.is_array(42) == false)
assert(bcn.json.is_array("abc") == false)
assert(bcn.json.is_array(bcn.json.null) == false)
assert(bcn.json.is_array(function() end) == false)
assert(bcn.yaml.is_array(bcn.yaml.decode("[]")) == true)
assert(bcn.yaml.is_array({}) == false)
`
	if _, err := s.DoString(script); err != nil {
		t.Fatalf("TestJSONIsArray: %v", err)
	}
}

func TestJSONDecodeOmitNull(t *testing.T) {
	s := newCoreState(t)
	script := `
-- Default decode still retains bcn.json.null
local keep = bcn.json.decode('{"a":null,"b":[1,null,2]}')
assert(keep.a == bcn.json.null)
assert(keep.b[2] == bcn.json.null)

local keep_false = bcn.json.decode('{"a":null}', { omit_null = false })
assert(keep_false.a == bcn.json.null)

-- omit_null = true removes object fields and compacts arrays while preserving array mark
local a1 = bcn.json.decode('[1,null,2]', { omit_null = true })
assert(bcn.json.is_array(a1) == true and #a1 == 2 and a1[1] == 1 and a1[2] == 2)
assert(bcn.json.encode(a1) == '[1,2]')

local a2 = bcn.json.decode('[null,null]', { omit_null = true })
assert(bcn.json.is_array(a2) == true and #a2 == 0)
assert(bcn.json.encode(a2) == '[]')

local a3 = bcn.json.decode('[null,{"x":null},null,[null]]', { omit_null = true })
assert(bcn.json.encode(a3) == '[{},[]]')
assert(bcn.json.is_array(a3) == true and bcn.json.is_array(a3[1]) == false and bcn.json.is_array(a3[2]) == true)

local obj = bcn.json.decode('{"x":null,"f":false,"z":0,"e":"","big":9007199254740993}', { omit_null = true })
assert(obj.x == nil and obj.f == false and obj.z == 0 and obj.e == "" and obj.big == 9007199254740993)

-- Duplicate object keys still rejected by json/v2 under omit_null = true
local ok_dup = pcall(bcn.json.decode, '{"a":1,"a":null}', { omit_null = true })
assert(not ok_dup)

-- Top-level null decodes to nil; encode(nil) remains "null"
local top = bcn.json.decode('null', { omit_null = true })
assert(top == nil and bcn.json.encode(top) == 'null')

-- Option and malformed JSON validation
local ok1 = pcall(bcn.json.decode, '{}', 123)
assert(not ok1)
local ok2 = pcall(bcn.json.decode, '{}', { omit_null = "yes" })
assert(not ok2)
local ok3 = pcall(bcn.json.decode, '{"a":', { omit_null = true })
assert(not ok3)

-- Depth limit (64) enforced under omit_null = true
local deep = string.rep("[", 70) .. "null" .. string.rep("]", 70)
local ok4 = pcall(bcn.json.decode, deep, { omit_null = true })
assert(not ok4)

-- GC survival under repeated allocations
for i = 1, 200 do
	local v = bcn.json.decode('{"k":null,"arr":[null,1,{"n":null,"v":2},null]}', { omit_null = true })
	if i % 25 == 0 then collectgarbage("collect") end
	assert(bcn.json.encode(v) == '{"arr":[1,{"v":2}]}')
end
`
	if _, err := s.DoString(script); err != nil {
		t.Fatalf("TestJSONDecodeOmitNull: %v", err)
	}
}

func TestJSONStripNulls(t *testing.T) {
	s := newCoreState(t)
	script := `
local N = bcn.json.null

assert(bcn.json.strip_nulls(nil) == nil)
assert(bcn.json.strip_nulls(N) == nil)
assert(bcn.json.strip_nulls(false) == false)
assert(bcn.json.strip_nulls(0) == 0)
assert(bcn.json.strip_nulls("") == "")

-- Arrays compacted and marked; original untouched
local orig_arr = bcn.json.decode('[1,null,2]')
local clean_arr = bcn.json.strip_nulls(orig_arr)
assert(orig_arr[2] == N)
assert(bcn.json.is_array(clean_arr) == true and bcn.json.encode(clean_arr) == '[1,2]')

local all_null_arr = { N, N }
local empty_arr = bcn.json.strip_nulls(all_null_arr)
assert(all_null_arr[1] == N)
assert(bcn.json.is_array(empty_arr) == true and bcn.json.encode(empty_arr) == '[]')

local nested = bcn.json.decode('[null,{"x":null},null,[null]]')
local clean_nested = bcn.json.strip_nulls(nested)
assert(bcn.json.encode(clean_nested) == '[{},[]]')

local orig_obj = { x = N, f = false, z = 0, e = "" }
local clean_obj = bcn.json.strip_nulls(orig_obj)
assert(orig_obj.x == N)
assert(clean_obj.x == nil and clean_obj.f == false and clean_obj.z == 0 and clean_obj.e == "")

-- Copy-on-write: clean trees returned as-is without allocation
local clean_marked = bcn.json.array({ 1, 2, 3 })
assert(rawequal(bcn.json.strip_nulls(clean_marked), clean_marked))
local clean_plain_obj = { a = 1, b = { c = "ok" } }
assert(rawequal(bcn.json.strip_nulls(clean_plain_obj), clean_plain_obj))

-- Empty table with arbitrary non-array metatable remains an object (not coerced to array)
local custom_empty = setmetatable({}, {})
local stripped_empty = bcn.json.strip_nulls(custom_empty)
assert(bcn.json.is_array(stripped_empty) == false and bcn.json.encode(stripped_empty) == '{}')

-- Cyclic / over-nested table hits depth limit cleanly
local cyc = {}
cyc.self = cyc
local ok = pcall(bcn.json.strip_nulls, cyc)
assert(not ok)

-- yaml alias works identically
assert(bcn.json.encode(bcn.yaml.strip_nulls({ a = N, b = 1 })) == '{"b":1}')
`
	if _, err := s.DoString(script); err != nil {
		t.Fatalf("TestJSONStripNulls: %v", err)
	}
}

func TestTextPrimitives(t *testing.T) {
	s := newCoreState(t)

	// Verify all 29 Python str.isspace() codepoints individually.
	pythonSpaces := []rune{
		0x0009, 0x000A, 0x000B, 0x000C, 0x000D,
		0x001C, 0x001D, 0x001E, 0x001F, 0x0020,
		0x0085, 0x00A0, 0x1680,
		0x2000, 0x2001, 0x2002, 0x2003, 0x2004,
		0x2005, 0x2006, 0x2007, 0x2008, 0x2009, 0x200A,
		0x2028, 0x2029, 0x202F, 0x205F, 0x3000,
	}
	if len(pythonSpaces) != 29 {
		t.Fatalf("expected 29 whitespace codepoints, got %d", len(pythonSpaces))
	}
	for _, r := range pythonSpaces {
		ch := string(r)
		if err := s.Globals().SetString("ch", mustLuaStr(t, s, ch)); err != nil {
			t.Fatal(err)
		}
		code := `
assert(bcn.text.is_blank(ch) == true)
assert(bcn.text.trim(ch) == "")
assert(bcn.text.trim(ch .. "hi" .. ch) == "hi")
`
		if _, err := s.DoString(code); err != nil {
			t.Fatalf("whitespace U+%04X failed: %v", r, err)
		}
	}

	// Non-whitespace codepoints & raw invalid UTF-8 bytes must not be stripped or considered blank.
	nonSpaces := []string{"\x00", "\u200b", "\ufeff", "a", "中", "\xff", "\x80\xff"}
	for _, ns := range nonSpaces {
		if err := s.Globals().SetString("ns", mustLuaStr(t, s, ns)); err != nil {
			t.Fatal(err)
		}
		code := `
assert(bcn.text.is_blank(ns) == false)
assert(bcn.text.trim(ns) == ns)
assert(bcn.text.trim(" \t" .. ns .. "\n") == ns)
`
		if _, err := s.DoString(code); err != nil {
			t.Fatalf("non-space %q failed: %v", ns, err)
		}
	}

	// Replace & splitlines semantics (including all 16 Telegram/Python splitlines baselines).
	script := `
-- Literal replace
assert(bcn.text.replace("a.b%1%0c", ".", "-") == "a-b%1%0c")
assert(bcn.text.replace("a%1b%0", "%1", "%0") == "a%0b%0")
assert(bcn.text.replace("a\0b\0c", "\0", "|") == "a|b|c")
assert(bcn.text.replace("你好世界", "世界", "地球") == "你好地球")
assert(bcn.text.replace("aaa", "aa", "b") == "ba")
assert(bcn.text.replace("abc", "z", "X") == "abc")
-- Empty needle returns original string unchanged
assert(bcn.text.replace("abc", "", "X") == "abc")
assert(bcn.text.replace("", "", "X") == "")

-- splitlines cases
local function eq_list(got, want)
	assert(bcn.json.is_array(got) == true, "splitlines must return array-marked table")
	assert(#got == #want, "len mismatch: " .. tostring(#got) .. " vs " .. tostring(#want))
	for i = 1, #want do
		assert(got[i] == want[i], "item " .. i .. " mismatch")
	end
end

eq_list(bcn.text.splitlines(""), {})
eq_list(bcn.text.splitlines("abc"), {"abc"})
eq_list(bcn.text.splitlines("abc\n"), {"abc"})
eq_list(bcn.text.splitlines("abc\n\n"), {"abc", ""})
eq_list(bcn.text.splitlines("\n"), {""})
eq_list(bcn.text.splitlines("\r\n"), {""})
eq_list(bcn.text.splitlines("\n\r"), {"", ""})
eq_list(bcn.text.splitlines("a\r\nb\nc\rd"), {"a", "b", "c", "d"})
eq_list(bcn.text.splitlines("a\vb\fc"), {"a", "b", "c"})
eq_list(bcn.text.splitlines("a\x1cb\x1dc\x1ed"), {"a", "b", "c", "d"})
eq_list(bcn.text.splitlines("a\u{0085}b\u{2028}c\u{2029}d"), {"a", "b", "c", "d"})
-- U+001F is NOT a line break
eq_list(bcn.text.splitlines("a\x1fb"), {"a\x1fb"})
eq_list(bcn.text.splitlines("a\0b\nc\r\n"), {"a\0b", "c"})
`
	if _, err := s.DoString(script); err != nil {
		t.Fatalf("TestTextPrimitives replace/splitlines: %v", err)
	}
}

func TestPathPrimitives(t *testing.T) {
	s := newCoreState(t)

	// Host-platform lexical filepath operations
	joined := filepath.Join("a", "b", "c.md")
	cleaned := filepath.Clean(filepath.Join("a", "b", "..", "c.md"))
	dir := filepath.Dir(joined)
	if err := s.Globals().SetString("want_join", mustLuaStr(t, s, joined)); err != nil {
		t.Fatal(err)
	}
	if err := s.Globals().SetString("want_clean", mustLuaStr(t, s, cleaned)); err != nil {
		t.Fatal(err)
	}
	if err := s.Globals().SetString("want_dir", mustLuaStr(t, s, dir)); err != nil {
		t.Fatal(err)
	}

	script := `
assert(bcn.path.join() == "")
assert(bcn.path.join("a", "b", "c.md") == want_join)
assert(bcn.path.clean(bcn.path.join("a", "b", "..", "c.md")) == want_clean)
assert(bcn.path.base(want_join) == "c.md")
assert(bcn.path.dir(want_join) == want_dir)
assert(bcn.path.ext("photo.tar.gz") == ".gz")
assert(bcn.path.ext("README") == "")
assert(bcn.path.ext("目录/照片 #1%.jpeg") == ".jpeg")

-- to_file_uri: POSIX, Windows drive, UNC, percent encoding, rejection of relative/empty
assert(bcn.path.to_file_uri("/tmp/a b/c#d?e%20f/中文") == "file:///tmp/a%20b/c%23d%3Fe%2520f/%E4%B8%AD%E6%96%87")
assert(bcn.path.to_file_uri("/tmp/a\\b.txt") == "file:///tmp/a%5Cb.txt")
assert(bcn.path.to_file_uri("C:\\Users\\me\\a?b#c%20d") == "file:///C:/Users/me/a%3Fb%23c%2520d")
assert(bcn.path.to_file_uri("C:/Users/me/file.txt") == "file:///C:/Users/me/file.txt")
assert(bcn.path.to_file_uri("\\\\server\\share\\a?b#c%20d") == "file://server/share/a%3Fb%23c%2520d")
assert(bcn.path.to_file_uri("\\\\server\\share") == "file://server/share")

assert(not pcall(bcn.path.to_file_uri, ""))
assert(not pcall(bcn.path.to_file_uri, "relative/path"))
assert(not pcall(bcn.path.to_file_uri, "C:relative"))
assert(not pcall(bcn.path.to_file_uri, "\\\\server"))
assert(not pcall(bcn.path.to_file_uri, "\\\\server\\"))
`
	if _, err := s.DoString(script); err != nil {
		t.Fatalf("TestPathPrimitives: %v", err)
	}

	// Verify POSIX backslash inside filename is NOT treated as a directory separator.
	if runtime.GOOS != "windows" {
		posixScript := `
assert(bcn.path.base("/tmp/a\\b.txt") == "a\\b.txt")
assert(bcn.path.dir("/tmp/a\\b.txt") == "/tmp")
assert(bcn.path.to_file_uri("///tmp/x") == "file://///tmp/x")
`
		if _, err := s.DoString(posixScript); err != nil {
			t.Fatalf("POSIX backslash semantics: %v", err)
		}
	} else {
		winScript := `
assert(bcn.path.to_file_uri("//server/share/a.txt") == "file://server/share/a.txt")
`
		if _, err := s.DoString(winScript); err != nil {
			t.Fatalf("Windows forward-slash UNC: %v", err)
		}
	}
}

func mustLuaStr(t *testing.T, s *moelua.State, v string) moelua.Value {
	t.Helper()
	lv, err := s.TryString(v)
	if err != nil {
		t.Fatalf("TryString(%q): %v", v, err)
	}
	return lv
}
