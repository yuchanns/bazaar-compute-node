package bcn

import (
	"context"
	"database/sql"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"uuid"
)

// Exercise the public plugin sandbox, including its exports and actual .io path.
func TestPluginHostCodecsAndFiles(t *testing.T) {
	const script = `
local bcn = require "bcn"
local attachments = require "bcn.attachments"
local fs = require "bcn.fs"
local pb = bcn.protobuf.compile({["frame.proto"] = [[
 syntax = "proto2";
 package fixture;
 message Header { required string key = 1; required string value = 2; }
 message Frame { required uint64 seq = 1; repeated Header headers = 2; optional bytes payload = 3; oneof choice { string text = 4; bool flag = 5; } }
 message Values { enum Mode { NONE = 0; ACTIVE = 1; } optional Mode mode = 1; repeated sint32 nums = 2 [packed=true]; map<string,uint64> totals = 3; }
]]}, "frame.proto")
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
  assert(bcn.mime.extension("image/jpeg; charset=binary") == ".jpg")
  assert(bcn.time.parse("1970-01-01T08:00:00.123+08:00") == 123)
  local raw = pb.encode("fixture.Frame", {seq=150, headers={{key="type", value="event"}}, payload=binary})
  assert(bcn.base64.encode(raw) == "CJYBEg0KBHR5cGUSBWV2ZW50GgMA/4A=")
  local value = pb.decode("fixture.Frame", raw .. string.char(32,1))
  assert(value.seq == 150 and value.headers[1].value == "event" and value.payload == binary)
  assert(not pcall(pb.decode, "fixture.Frame", string.char(8)))
  assert(not pcall(pb.encode, "fixture.Frame", {headers={}}))
  assert(not pcall(pb.encode, "fixture.Frame", {seq=-1}))
  local big = pb.decode("fixture.Frame", pb.encode("fixture.Frame", {seq="18446744073709551615"}))
  assert(big.seq == "18446744073709551615")
  assert(not pcall(pb.encode, "fixture.Frame", {seq=1, text="x", flag=false}))
  local vals = pb.decode("fixture.Values", pb.encode("fixture.Values", {mode="ACTIVE", nums={-1000,0,1000}, totals={big="18446744073709551615"}}))
  assert(vals.mode == 1 and vals.nums[1] == -1000 and vals.nums[3] == 1000 and vals.totals.big == "18446744073709551615")
  return true
 end,
 files = function(url, id, copy_id)
  local result = attachments.download{url=url, attachment_id=id, name="image", kind="image"}
  assert(result.name == "照片.jpeg" and result.media_type == "image/jpeg")
  local facts = attachments.inspect{path=result.relative_path, max_bytes=100}
  assert(facts.size_bytes == 5 and facts.md5 == "5d41402abc4b2a76b9719d911017c592")
  local chunk = attachments.read_chunk{stamp=facts.stamp, offset=1, size=3, encoding="base64"}
  assert(chunk.data == "ZWxs")
  local copy = attachments.copy{stamp=facts.stamp, attachment_id=copy_id, name=result.name, media_type=result.media_type}
  assert(fs.read(copy.relative_path, {max_bytes=3, tail=true}) == "llo")
  attachments.release(facts.stamp)
  assert(not pcall(attachments.read_chunk, {stamp=facts.stamp, offset=0, size=1}))
  return result.relative_path, copy.relative_path
 end,
 sqlite = function(path)
  local rows = fs.sqlite_select{path=path, table="steps", columns={"idx", "step_payload"}, order_by="idx", descending=true, limit=1}
  assert(rows[1].idx == 2)
  return rows[1].step_payload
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
	result, err := nodeCall(t, n, address, "files", server.URL, uuid.NewV7().String(), uuid.NewV7().String())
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
	database := filepath.Join(workspace, "steps.db")
	db, err := sql.Open("sqlite", database)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`CREATE TABLE steps (idx INTEGER, step_payload TEXT); INSERT INTO steps VALUES (1, 'first'), (2, 'last')`)
	db.Close()
	if err != nil {
		t.Fatal(err)
	}
	rows, err := nodeCall(t, n, address, "sqlite", database)
	if err != nil || len(rows) != 1 || rows[0] != "last" {
		t.Fatalf("sandbox SQLite: %v %v", rows, err)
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
