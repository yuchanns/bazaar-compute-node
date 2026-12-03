package bcn

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"uuid"

	"github.com/yuchanns/moelua"
)

// Exercise the public plugin sandbox, including its exports and actual .io path.
func TestPluginHostCodecsAndFiles(t *testing.T) {
	const script = `
local bcn = require "bcn"
local attachments = require "bcn.attachments"
local fs = require "bcn.fs"

bcn.start({
 codecs = function()
  assert(#bcn.random_token(18) == 24 and bcn.random_int(1) == 0)
  local binary = string.char(0, 255, 128)
  assert(bcn.base64.encode(binary) == "AP+A")
  assert(bcn.base64.decode("AP-A", "rawurl") == binary)
  assert(bcn.url.quote("a/+中 ") == "a%2F%2B%E4%B8%AD%20")
  assert(bcn.url.unquote("a%2Bb+") == "a+b+")
  assert(bcn.url.query_encode({x={"a+b", "c d"}}) == "x=a%2Bb&x=c+d")
  local q = bcn.url.query_decode("x=a%2Bb&x=c+d")
  assert(q.x[1] == "a+b" and q.x[2] == "c d")
  assert(bcn.url.query_decode("x=%FF%00").x[1] == string.char(255, 0))
  assert(bcn.mime.extension("image/jpeg; charset=binary") == ".jpg")
  assert(bcn.time.parse("1970-01-01T08:00:00.123+08:00") == 123)
  local doc = bcn.yaml.decode("name: demo # comment\ndescription: |\n  first\n\n  second\ntags: []\n")
  assert(doc.name == "demo" and doc.description == "first\n\nsecond\n" and bcn.json.encode(doc.tags) == "[]")
  local rt = bcn.yaml.decode(bcn.yaml.encode(doc))
  assert(rt.name == "demo" and rt.description == "first\n\nsecond\n" and bcn.json.encode(rt.tags) == "[]")
  assert(bcn.json.is_array(doc.tags) and not bcn.json.is_array({}))
  assert(bcn.json.encode(bcn.json.strip_nulls({a=bcn.json.null, b={1, bcn.json.null, 2}})) == '{"b":[1,2]}')
  assert(bcn.text.trim(" \u{3000}hi\t") == "hi" and bcn.text.is_blank("\u{00a0}\x1f\n"))
  assert(bcn.text.replace("a%1b", "%1", "$") == "a$b" and #bcn.text.splitlines("a\r\nb\n") == 2)
  assert(bcn.path.ext("foo/bar.md") == ".md" and bcn.path.to_file_uri("/tmp/a b") == "file:///tmp/a%20b")

  return true
 end,
 files = function(url, id)
  local result = attachments.download{url=url, attachment_id=id, name="image", kind="image"}
  assert(result.name == "照片.jpeg" and result.media_type == "image/jpeg")
  local facts = attachments.inspect{path=result.relative_path, max_bytes=100}
  assert(facts.inside and facts.relative_path == result.relative_path)
  assert(facts.size_bytes == 5 and facts.md5 == "5d41402abc4b2a76b9719d911017c592")
  local outside = attachments.inspect{path="../outside.txt", max_bytes=100}
  assert(not outside.inside and outside.relative_path == nil and outside.stamp == nil)
  local chunk = attachments.read_chunk{stamp=facts.stamp, offset=1, size=3, encoding="base64"}
  assert(chunk.data == "ZWxs")
  assert(fs.read(result.relative_path, {max_bytes=3, tail=true}) == "llo")
  attachments.release(facts.stamp)
  assert(not pcall(attachments.read_chunk, {stamp=facts.stamp, offset=0, size=1}))
  return result.relative_path
 end,
})`
	pkg := &LuaPlugin{Manifest: Manifest{Name: "support", Kind: KindChannel, Main: "main.lua"}, Files: fstest.MapFS{"main.lua": {Data: []byte(script)}}}
	n := pluginNode(t, pkg)
	workspace := t.TempDir()
	started, err := nodeCall(t, n, ".plugins", "start", "support-1", "support", "agent-1", workspace)
	if err != nil || started[0] != "ok" {
		t.Fatalf("start: %v %v", started, err)
	}
	address := started[1].(string)
	if out, err := nodeCall(t, n, address, "codecs"); err != nil || len(out) != 1 || out[0] != true {
		t.Fatalf("codecs: %v %v", out, err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "image/jpeg")
		w.Header().Set("Content-Disposition", "attachment; filename*=UTF-8''%E7%85%A7%E7%89%87.jpeg")
		io.WriteString(w, "hello")
	}))
	defer server.Close()
	result, err := nodeCall(t, n, address, "files", server.URL, uuid.NewV7().String())
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range result {
		file := value.(string)
		data, err := os.ReadFile(filepath.Join(workspace, file))
		if err != nil || string(data) != "hello" || !strings.HasSuffix(file, ".jpeg") {
			t.Fatalf("file %s: %q %v", file, data, err)
		}
	}

}

type languageSource struct{ lang string }

func (s languageSource) Load(context.Context) ([]byte, string, error) {
	return []byte("lang = \"" + s.lang + "\"\n"), "", nil
}
func (languageSource) Save(context.Context, []byte, string) (string, error) { return "", nil }

func TestPluginLanguageAndPackReload(t *testing.T) {
	pkg := &LuaPlugin{Manifest: Manifest{Name: "localized", Kind: KindChannel, Main: "main.lua", Locales: map[string]string{"en": "en.json", "zh-CN": "zh-CN.json"}}, Files: fstest.MapFS{
		"main.lua":   {Data: []byte(`local bcn = require "bcn"; bcn.start({text=function() return bcn.locale.current(), bcn.locale.t("hello", {Name="小明"}), bcn.locale.t("fallback"), bcn.locale.t("approval.approve") end})`)},
		"en.json":    {Data: []byte(`{"hello":"Hello {{.Name}}", "fallback":"English fallback"}`)},
		"zh-CN.json": {Data: []byte(`{"hello":"你好，{{.Name}}"}`)},
	}}
	n, err := New(WithHome(testHome(t)), WithConfigSource(languageSource{"zh-CN"}), WithPlugin(pkg))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() { cancel(); n.Close() })
	go n.Run(ctx)
	waitFor(t, func() bool { _, err := nodeCall(t, n, ".plugins", "stop", "none"); return err == nil })
	address := startInstance(t, n, "localized-1", "localized")
	out, err := nodeCall(t, n, address, "text")
	if err != nil || len(out) != 4 || out[0] != "zh-CN" || out[1] != "你好，小明" || out[2] != "English fallback" || out[3] != "允许" {
		t.Fatalf("text=%v %v", out, err)
	}
	pack := &LuaPlugin{Manifest: Manifest{Name: "locale-pack", Kind: KindLocale, Locales: map[string]string{"zh-CN": "zh-CN.json"}}, Files: fstest.MapFS{"zh-CN.json": {Data: []byte(`{"approval.approve":"同意"}`)}}}
	if err := n.Apply(t.Context(), pkg, pack); err != nil {
		t.Fatal(err)
	}
	out, err = nodeCall(t, n, address, "text")
	if err != nil || out[3] != "同意" {
		t.Fatalf("after language pack: %v %v", out, err)
	}
	if err := n.Apply(t.Context(), pkg); err != nil {
		t.Fatal(err)
	}
	out, err = nodeCall(t, n, address, "text")
	if err != nil || out[3] != "允许" {
		t.Fatalf("after removal: %v %v", out, err)
	}
}

func TestPluginInjectedLuaModule(t *testing.T) {
	for _, tc := range []struct {
		name         string
		inject, deny bool
	}{{"absent", false, false}, {"injected", true, false}, {"denied", true, true}} {
		t.Run(tc.name, func(t *testing.T) {
			pkg := &LuaPlugin{Manifest: Manifest{Name: "module-user", Kind: KindChannel, Main: "main.lua"}, Files: fstest.MapFS{
				"main.lua": {Data: []byte(`local bcn = require "bcn"; bcn.start({load=function() local ok, value = pcall(require, "fixture.codec"); return ok, ok and value or "unavailable" end})`)},
			}}
			var supplied Plugin = pkg
			if tc.deny {
				supplied = denied{pkg, []string{"fixture.codec"}}
			}
			opts := []Option{WithHome(testHome(t)), WithPlugin(supplied)}
			if tc.inject {
				opts = append(opts, WithLuaModule("fixture.codec", func(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
					return []moelua.Value{moelua.Int(42)}, nil
				}))
			}
			n, err := New(opts...)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			t.Cleanup(func() { cancel(); n.Close() })
			go n.Run(ctx)
			waitFor(t, func() bool { _, err := nodeCall(t, n, ".plugins", "stop", "none"); return err == nil })
			address := startInstance(t, n, "module-1", "module-user")
			out, err := nodeCall(t, n, address, "load")
			want := tc.inject && !tc.deny
			if err != nil || len(out) != 2 || out[0] != want || (want && out[1] != int64(42)) {
				t.Fatalf("load = %v, %v", out, err)
			}
		})
	}
}
