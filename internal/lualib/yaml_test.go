package lualib

import (
	"bytes"
	"strings"
	"testing"

	"github.com/yuchanns/moelua"
)

func TestYAMLDecode(t *testing.T) {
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
		yaml string
		want string
	}{
		{
			name: "empty_document",
			yaml: "# just a comment\n",
			want: `null`,
		},
		{
			name: "explicit_null",
			yaml: "null\n",
			want: `null`,
		},
		{
			name: "inline_comment_and_multiline_blocks",
			yaml: strings.Join([]string{
				"name: demo # inline comment",
				"quoted: \"demo # not a comment\"",
				"description: |",
				"  first paragraph",
				"",
				"  second paragraph",
				"folded: >-",
				"  line one",
				"  line two",
				"",
				"  next para",
				"tags: []",
				"meta: {}",
			}, "\n"),
			want: `{"description":"first paragraph\n\nsecond paragraph\n","folded":"line one line two\nnext para","meta":{},"name":"demo","quoted":"demo # not a comment","tags":[]}`,
		},
		{
			name: "scalars_and_types",
			yaml: "big: 9007199254740993\nhex: 0x10\nfl: 1.5\nflag: true\nempty:\ndate: 2026-12-02\nlist:\n  - 1\n  - null\n  - two\n",
			want: `{"big":9007199254740993,"date":"2026-12-02T00:00:00Z","empty":null,"fl":1.5,"flag":true,"hex":16,"list":[1,null,"two"]}`,
		},
		{
			name: "binary_scalar_and_key",
			yaml: "payload: !!binary SGVsbG8=\n!!binary a2V5: ok\n",
			want: `{"key":"ok","payload":"Hello"}`,
		},
		{
			name: "anchors_and_merge",
			yaml: "defaults: &def\n  a: 1\n  b: 2\nchild:\n  <<: *def\n  b: 20\n  c: 3\n",
			want: `{"child":{"a":1,"b":20,"c":3},"defaults":{"a":1,"b":2}}`,
		},
		{
			name: "document_end_marker",
			yaml: "name: ok\n...\n",
			want: `{"name":"ok"}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := s.Globals().SetString("input", mustLuaString(t, s, tc.yaml)); err != nil {
				t.Fatal(err)
			}
			vals, err := s.DoString(`return core.yaml.decode(input)`)
			if err != nil {
				t.Fatalf("yaml.decode(%s): %v", tc.name, err)
			}
			got, err := MarshalJSON(s, Arg(vals, 0))
			if err != nil {
				t.Fatalf("MarshalJSON: %v", err)
			}
			if !bytes.Equal(got, []byte(tc.want)) {
				t.Fatalf("got  %s\nwant %s", got, tc.want)
			}
		})
	}

	// Empty document specifically returns Lua nil (distinct from bcn.yaml.null / bcn.json.null).
	if vals, err := s.DoString(`return core.yaml.decode("") == nil, core.yaml.decode("null") == core.yaml.null, core.yaml.null == core.json.null, core.yaml.encode(core.yaml.array()) == "[]\n"`); err != nil {
		t.Fatal(err)
	} else if !Arg(vals, 0).IsTrue() || !Arg(vals, 1).IsTrue() || !Arg(vals, 2).IsTrue() || !Arg(vals, 3).IsTrue() {
		t.Fatalf("empty vs null/array check failed: %#v", vals)
	}

	errCases := []struct {
		name string
		yaml string
	}{
		{name: "syntax_error", yaml: "name: [unterminated"},
		{name: "multi_document", yaml: "a: 1\n---\nb: 2\n"},
		{name: "complex_key", yaml: "[1, 2]: value\n"},
		{name: "duplicate_key", yaml: "a: 1\na: 2\n"},
		{name: "duplicate_mixed_key", yaml: "1: one\n\"1\": two\n"},
		{name: "bad_merge", yaml: "<<: 123\n"},
		{name: "max_depth", yaml: strings.Repeat("[", 70) + strings.Repeat("]", 70)},
		{name: "alias_bomb", yaml: "a: &a [1, 1, 1, 1, 1, 1, 1, 1]\nb: &b [*a, *a, *a, *a, *a, *a, *a, *a]\nc: &c [*b, *b, *b, *b, *b, *b, *b, *b]\nd: &d [*c, *c, *c, *c, *c, *c, *c, *c]\ne: &e [*d, *d, *d, *d, *d, *d, *d, *d]\nf: [*e, *e, *e, *e, *e, *e, *e, *e]\n"},
	}
	for _, tc := range errCases {
		t.Run("err_"+tc.name, func(t *testing.T) {
			if err := s.Globals().SetString("input", mustLuaString(t, s, tc.yaml)); err != nil {
				t.Fatal(err)
			}
			if _, err := s.DoString(`return core.yaml.decode(input)`); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestYAMLEncode(t *testing.T) {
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
		name     string
		expr     string
		wantJSON string
	}{
		{name: "nil", expr: `nil`, wantJSON: `null`},
		{name: "null_sentinel", expr: `core.json.null`, wantJSON: `null`},
		{name: "empty_object", expr: `{}`, wantJSON: `{}`},
		{name: "empty_array", expr: `core.json.array()`, wantJSON: `[]`},
		{name: "scalars_and_nested", expr: `{ name = "demo", big = 9007199254740993, flt = 1.5, ok = true, empty = core.json.null, items = { 1, "two", core.json.array(), {} } }`, wantJSON: `{"big":9007199254740993,"empty":null,"flt":1.5,"items":[1,"two",[],{}],"name":"demo","ok":true}`},
		{name: "multiline_text", expr: `{ desc = "first\n\nsecond\n" }`, wantJSON: `{"desc":"first\n\nsecond\n"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			vals, err := s.DoString(`local encoded = core.yaml.encode(` + tc.expr + `); return encoded, core.yaml.decode(encoded)`)
			if err != nil {
				t.Fatalf("yaml.encode(%s): %v", tc.name, err)
			}
			got, err := MarshalJSON(s, Arg(vals, 1))
			if err != nil {
				t.Fatalf("MarshalJSON: %v", err)
			}
			if !bytes.Equal(got, []byte(tc.wantJSON)) {
				yamlText, _ := s.ToString(Arg(vals, 0))
				t.Fatalf("roundtrip got %s, want %s (yaml=%q)", got, tc.wantJSON, yamlText)
			}
		})
	}

	// Non-finite floats and binary strings round-trip via yaml/v3.
	if vals, err := s.DoString(`
		local inf = core.yaml.decode(core.yaml.encode(1/0))
		local nan = core.yaml.decode(core.yaml.encode(0/0))
		local bin = string.char(0xff, 0x00, 0x80)
		local bin_rt = core.yaml.decode(core.yaml.encode({ payload = bin }))
		return inf == math.huge, nan ~= nan, bin_rt.payload == bin
	`); err != nil {
		t.Fatal(err)
	} else if !Arg(vals, 0).IsTrue() || !Arg(vals, 1).IsTrue() || !Arg(vals, 2).IsTrue() {
		t.Fatalf("special roundtrip failed: %#v", vals)
	}

	errCases := []struct {
		name string
		expr string
	}{
		{name: "function", expr: `function() end`},
		{name: "bool_key", expr: `{ [true] = 1 }`},
		{name: "duplicate_mixed_key", expr: `{ [1] = "numeric", ["1"] = "text" }`},
		{name: "max_depth", expr: `(function() local t = {}; local cur = t; for i = 1, 70 do cur.next = {}; cur = cur.next end; return t end)()`},
	}
	for _, tc := range errCases {
		t.Run("err_"+tc.name, func(t *testing.T) {
			if _, err := s.DoString(`return core.yaml.encode(` + tc.expr + `)`); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func mustLuaString(t *testing.T, s *moelua.State, v string) moelua.Value {
	t.Helper()
	lv, err := s.NewString(v)
	if err != nil {
		t.Fatal(err)
	}
	return lv
}
