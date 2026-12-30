package lualib

import (
	"path/filepath"
	"runtime"
	"testing"

	"github.com/yuchanns/moelua"
)

func newCoreState(t *testing.T) *moelua.State {
	t.Helper()
	s, err := moelua.New()
	if err != nil {
		t.Fatalf("moelua.New: %v", err)
	}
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

func TestJSONArrayAndStripNulls(t *testing.T) {
	s := newCoreState(t)
	script := `
local N = bcn.json.null
assert(bcn.json.is_array({}) == false)
assert(bcn.json.is_array(bcn.json.decode("[]")) == true)
assert(bcn.json.is_array(bcn.json.array()) == true)
assert(bcn.json.is_array({"a", "b"}) == true)
assert(bcn.json.is_array({[1] = "a", [3] = "c"}) == false)
assert(bcn.json.is_array({[1] = "a", a = true}) == false)
assert(bcn.json.is_array(setmetatable({}, {})) == false)
assert(bcn.json.is_array(nil) == false and bcn.json.is_array(1) == false and bcn.json.is_array(N) == false)

assert(bcn.json.strip_nulls(nil) == nil and bcn.json.strip_nulls(N) == nil)
assert(bcn.json.strip_nulls(false) == false and bcn.json.strip_nulls(0) == 0 and bcn.json.strip_nulls("") == "")

local orig = bcn.json.decode('[null,{"x":null,"f":false,"z":0,"e":""},null,[null,1,null,2]]')
local clean = bcn.json.strip_nulls(orig)
assert(orig[1] == N)
assert(bcn.json.encode(clean) == '[{"e":"","f":false,"z":0},[1,2]]')
assert(bcn.json.is_array(clean) == true and bcn.json.is_array(clean[1]) == false and bcn.json.is_array(clean[2]) == true)

local empty_arr = bcn.json.strip_nulls({ N, N })
assert(bcn.json.is_array(empty_arr) == true and bcn.json.encode(empty_arr) == '[]')
local holed = bcn.json.array({ 1, 2, 3, 4, N })
holed[2] = nil
assert(bcn.json.encode(holed) == '[1,null,3,4,null]')
assert(bcn.json.encode(bcn.json.strip_nulls(holed)) == '[1,3,4]')

local clean_arr = bcn.json.array({ 1, 2 })
local clean_obj = { a = 1, b = { c = "ok" } }
assert(rawequal(bcn.json.strip_nulls(clean_arr), clean_arr))
assert(rawequal(bcn.json.strip_nulls(clean_obj), clean_obj))

local cyc = {}
cyc.self = cyc
assert(not pcall(bcn.json.strip_nulls, cyc))
`
	if _, err := s.DoString(script); err != nil {
		t.Fatalf("TestJSONArrayAndStripNulls: %v", err)
	}
}

func TestTextAndPathPrimitives(t *testing.T) {
	s := newCoreState(t)
	pythonSpaces := []rune{
		0x0009, 0x000A, 0x000B, 0x000C, 0x000D, 0x001C, 0x001D, 0x001E, 0x001F, 0x0020,
		0x0085, 0x00A0, 0x1680, 0x2000, 0x2001, 0x2002, 0x2003, 0x2004, 0x2005, 0x2006,
		0x2007, 0x2008, 0x2009, 0x200A, 0x2028, 0x2029, 0x202F, 0x205F, 0x3000,
	}
	for _, r := range pythonSpaces {
		v, err := s.NewString(string(r))
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Globals().SetString("ch", v); err != nil {
			t.Fatal(err)
		}
		if _, err := s.DoString(`assert(bcn.text.is_blank(ch) and bcn.text.trim(ch.."x"..ch) == "x" and bcn.text.first_non_space(ch) == nil and bcn.text.first_non_space(ch.."x") == #ch + 1 and bcn.text.first_space(ch) == 1 and bcn.text.first_space("x"..ch) == 2 and bcn.text.is_space_at(ch.."x", 1) and not bcn.text.is_space_at(ch.."x", #ch + 1) and bcn.text.last_space_end("a"..ch.."b") == 2 + #ch)`); err != nil {
			t.Fatalf("whitespace U+%04X: %v", r, err)
		}
	}
	for _, ns := range []string{"\x00", "\u200b", "\ufeff", "a", "中", "\xff"} {
		v, err := s.NewString(ns)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Globals().SetString("ns", v); err != nil {
			t.Fatal(err)
		}
		if _, err := s.DoString(`assert(not bcn.text.is_blank(ns) and bcn.text.trim(" "..ns.."\n") == ns and bcn.text.first_non_space(" "..ns) == 2 and bcn.text.first_space(ns) == nil and bcn.text.first_space(ns.." ") == #ns + 1 and not bcn.text.is_space_at(ns, 1) and bcn.text.last_space_end(ns) == nil)`); err != nil {
			t.Fatalf("non-space %q: %v", ns, err)
		}
	}

	wantJoin, err := s.NewString(filepath.Join("a", "b", "c.md"))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Globals().SetString("want_join", wantJoin); err != nil {
		t.Fatal(err)
	}
	wantClean, err := s.NewString(filepath.Clean(filepath.Join("a", "b", "..", "c.md")))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Globals().SetString("want_clean", wantClean); err != nil {
		t.Fatal(err)
	}

	script := `
assert(bcn.text.first_non_space("") == nil and bcn.text.first_non_space("abc", 1) == 1 and bcn.text.first_non_space("abc", 4) == nil)
assert(bcn.text.first_non_space("~~~\u{3000} ", 4) == nil and bcn.text.first_non_space("~~~\u{3000}x", 4) == 7)
assert(bcn.text.first_non_space("  x", 0) == 3 and bcn.text.first_non_space("  x", -5) == 3)
assert(bcn.text.first_space("") == nil and bcn.text.first_space("abc") == nil and bcn.text.first_space("abc", 4) == nil)
assert(bcn.text.first_space("a\u{3000}b", 1) == 2 and bcn.text.first_space("a\u{3000}b", 2) == 2 and bcn.text.first_space("a\u{3000}b", 3) == nil)
assert(bcn.text.first_space("a b", 0) == 2 and bcn.text.first_space("a b", -5) == 2)
assert(not bcn.text.is_space_at(" ", 0) and not bcn.text.is_space_at(" ", 2) and not bcn.text.is_space_at("", 1))
assert(not bcn.text.is_space_at("\u{3000}", 2))
assert(bcn.text.last_space_end("") == nil and bcn.text.last_space_end("abc") == nil)
assert(bcn.text.last_space_end("a b c", 1, 5) == 5 and bcn.text.last_space_end("a b c", 1, 3) == 3 and bcn.text.last_space_end("a b c", 3, 3) == nil)
assert(bcn.text.last_space_end("a b c", 4, 4) == 5 and bcn.text.last_space_end("a b c", 5, 4) == nil and bcn.text.last_space_end("a b c", 0, 99) == 5 and bcn.text.last_space_end("a b c", 1, 0) == nil)
assert(bcn.text.last_space_end("ab\u{3000}cd", 1, 7) == 6 and bcn.text.last_space_end("ab\u{3000}cd", 1, 4) == nil and bcn.text.last_space_end("ab\u{3000}cd", 4, 7) == nil)
assert(bcn.text.last_space_end("\u{3000}\x80x", 1, 5) == 4)
assert(not pcall(bcn.text.first_non_space, "a", "bad") and not pcall(bcn.text.first_space, "a", "bad") and not pcall(bcn.text.is_space_at, "a", "bad") and not pcall(bcn.text.last_space_end, "a", "bad") and not pcall(bcn.text.last_space_end, "a", 1, "bad"))
assert(bcn.text.replace("a.b%1%0\0", "%1", "$") == "a.b$%0\0")
assert(bcn.text.replace("aaa", "aa", "b") == "ba")
assert(bcn.text.replace("abc", "", "X") == "abc")

local function eq(a, b)
	assert(bcn.json.is_array(a) and #a == #b)
	for i = 1, #b do assert(a[i] == b[i]) end
end
eq(bcn.text.splitlines(""), {})
eq(bcn.text.splitlines("a\n"), {"a"})
eq(bcn.text.splitlines("a\n\n"), {"a", ""})
eq(bcn.text.splitlines("\r\n"), {""})
eq(bcn.text.splitlines("\n\r"), {"", ""})
eq(bcn.text.splitlines("a\r\nb\nc\rd\ve\ff\x1cg\x1dh\x1ei\u{0085}j\u{2028}k\u{2029}l"), {"a","b","c","d","e","f","g","h","i","j","k","l"})
eq(bcn.text.splitlines("a\x1fb"), {"a\x1fb"})

assert(bcn.path.join() == "" and bcn.path.join("a", "b", "c.md") == want_join)
assert(bcn.path.clean(bcn.path.join("a", "b", "..", "c.md")) == want_clean)
assert(bcn.path.base(want_join) == "c.md" and bcn.path.ext("photo.tar.gz") == ".gz" and bcn.path.ext("README") == "")
assert(bcn.path.to_file_uri("/tmp/a b/c#d?e%20f/中文") == "file:///tmp/a%20b/c%23d%3Fe%2520f/%E4%B8%AD%E6%96%87")
assert(bcn.path.to_file_uri("/tmp/a\\b.txt") == "file:///tmp/a%5Cb.txt")
assert(bcn.path.to_file_uri("C:\\Users\\me\\a?b#c%20d") == "file:///C:/Users/me/a%3Fb%23c%2520d")
assert(bcn.path.to_file_uri("\\\\server\\share\\a?b") == "file://server/share/a%3Fb")
assert(not pcall(bcn.path.to_file_uri, "") and not pcall(bcn.path.to_file_uri, "rel/path"))
`
	if _, err := s.DoString(script); err != nil {
		t.Fatalf("TestTextAndPathPrimitives: %v", err)
	}
	if runtime.GOOS != "windows" {
		if _, err := s.DoString(`assert(bcn.path.base("/tmp/a\\b.txt") == "a\\b.txt" and bcn.path.dir("/tmp/a\\b.txt") == "/tmp")`); err != nil {
			t.Fatalf("POSIX backslash: %v", err)
		}
	}
}
