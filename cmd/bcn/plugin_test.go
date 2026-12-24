package main

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func pluginZip(t *testing.T, dir, version, exec string) string {
	t.Helper()
	var buf bytes.Buffer
	w := zip.NewWriter(&buf)
	for name, body := range map[string]string{
		"plugin.toml": "name = \"echo\"\nversion = \"" + version + "\"\nkind = \"harness\"\nmain = \"main.lua\"\n[permissions]\nexec = [" + exec + "]\n",
		"main.lua":    "local bcn = require \"bcn\"\nbcn.start({ echo = function(...) return ... end })\n",
	} {
		f, _ := w.Create(name)
		f.Write([]byte(body))
	}
	w.Close()
	path := filepath.Join(dir, "echo-"+version+".zip")
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func bcnCommand(t *testing.T, n *node, args ...string) (string, error) {
	t.Helper()
	root := command(n)
	var out bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&out)
	root.SetIn(strings.NewReader(""))
	root.SetArgs(args)
	err := root.ExecuteContext(t.Context())
	return out.String(), err
}

func TestPluginInstallReachesRunningNode(t *testing.T) {
	t.Setenv("NO_COLOR", "1")
	// a short home: the socket path must fit AF_UNIX
	home, err := os.MkdirTemp("", "bcn")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	n := &node{home: home}
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- run(ctx, n) }()
	t.Cleanup(func() { cancel(); <-stopped })
	deadline := time.Now().Add(10 * time.Second)
	for {
		_, err := n.remote(t.Context(), "agent-configuration", "list")
		if err == nil {
			break
		}
		// the socket is served before .supervisor registers; both must be up
		if time.Now().After(deadline) {
			t.Fatalf("node did not come up: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	dir := t.TempDir()

	if _, err := bcnCommand(t, n, "plugin", "install", pluginZip(t, dir, "1.0.0", `"codex"`)); err == nil || !strings.Contains(err.Error(), "--approve") {
		t.Fatalf("installed without approval: %v", err)
	}
	if out, err := bcnCommand(t, n, "plugin", "install", pluginZip(t, dir, "1.0.0", `"codex"`), "--approve"); err != nil || !strings.Contains(out, "run codex") {
		t.Fatalf("install = %q %v", out, err)
	}
	if out, err := bcnCommand(t, n, "plugin", "install", pluginZip(t, dir, "2.0.0", `"codex", "git"`)); err != nil || !strings.Contains(out, "run git") || !strings.Contains(out, "bcn plugin approve echo") {
		t.Fatalf("widening upgrade = %q %v", out, err)
	}
	if out, err := bcnCommand(t, n, "plugin", "list"); err != nil || !strings.Contains(out, "2.0.0 waits for approval") {
		t.Fatalf("list = %q %v", out, err)
	}
	if out, err := bcnCommand(t, n, "plugin", "approve", "echo"); err != nil || !strings.Contains(out, "Approved echo 2.0.0") {
		t.Fatalf("approve = %q %v", out, err)
	}
	if out, err := bcnCommand(t, n, "plugin", "show", "echo"); err != nil || !strings.Contains(out, "run git") {
		t.Fatalf("show = %q %v", out, err)
	}
	if _, err := bcnCommand(t, n, "plugin", "remove", "echo"); err != nil {
		t.Fatal(err)
	}
	if out, err := bcnCommand(t, n, "plugin", "list"); err != nil || !strings.Contains(out, "No plugins") {
		t.Fatalf("list after remove = %q %v", out, err)
	}
}

func TestPluginsProvidersRemote(t *testing.T) {
	t.Setenv("NO_COLOR", "1")
	t.Setenv("LANG", "en_US.UTF-8")
	t.Setenv("LC_ALL", "en_US.UTF-8")
	home, err := os.MkdirTemp("", "bcn")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	n := &node{home: home}
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- run(ctx, n) }()
	t.Cleanup(func() { cancel(); <-stopped })
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := n.remote(t.Context(), "agent-configuration", "list"); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("node did not come up")
		}
		time.Sleep(50 * time.Millisecond)
	}

	dir := t.TempDir()
	writeZip := func(name string, files map[string]string) string {
		var buf bytes.Buffer
		w := zip.NewWriter(&buf)
		for f, body := range files {
			entry, _ := w.Create(f)
			_, _ = entry.Write([]byte(body))
		}
		_ = w.Close()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, buf.Bytes(), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}

	chanZip := writeZip("tg.zip", map[string]string{
		"plugin.toml": `
name = "telegram"
version = "1.0.0"
kind = "channel"
main = "main.lua"
description = "Telegram EN"

[locales]
en = "locales/en.json"
zh-CN = "locales/zh-CN.json"

[permissions]
env = ["token"]

[options.token]
type = "string"
write_only = true
description = "Bot token EN"
`,
		"locales/en.json":    `{"plugin.description":"Telegram EN","options.token.description":"Bot token EN"}`,
		"locales/zh-CN.json": `{"plugin.description":"Telegram 中文","options.token.description":"机器人令牌"}`,
		"main.lua":           "local bcn = require \"bcn\"\nbcn.start({})\n",
	})
	if _, err := bcnCommand(t, n, "plugin", "install", chanZip, "--approve"); err != nil {
		t.Fatalf("install channel: %v", err)
	}
	if _, err := bcnCommand(t, n, "plugin", "install", pluginZip(t, dir, "1.0.0", `"codex"`), "--approve"); err != nil {
		t.Fatalf("install harness: %v", err)
	}

	raw, err := n.remote(t.Context(), "plugins", "providers", "zh-CN")
	if err != nil {
		t.Fatalf("plugins.providers(zh-CN): %v", err)
	}
	m, ok := raw.(map[string]any)
	if !ok {
		t.Fatalf("providers = %#v, want map", raw)
	}
	chs, _ := m["channel"].([]any)
	hs, _ := m["harness"].([]any)
	if len(chs) != 1 || len(hs) != 1 {
		t.Fatalf("providers channel=%v harness=%v", chs, hs)
	}
	tg := chs[0].(map[string]any)
	if tg["name"] != "telegram" || tg["description"] != "Telegram 中文" {
		t.Fatalf("telegram provider = %#v", tg)
	}
	opts := tg["options"].(map[string]any)
	tok := opts["token"].(map[string]any)
	if tok["description"] != "机器人令牌" || tok["write_only"] != true {
		t.Fatalf("token option = %#v", tok)
	}
	// Omitting lang reads the current config.toml lang dynamically instead of caching startup config.
	if err := os.WriteFile(filepath.Join(home, "config.toml"), []byte("version = \"6\"\nlang = \"zh-CN\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	rawDefault, err := n.remote(t.Context(), "plugins", "providers")
	if err != nil {
		t.Fatalf("plugins.providers(): %v", err)
	}
	defaultChs := rawDefault.(map[string]any)["channel"].([]any)
	if defaultChs[0].(map[string]any)["description"] != "Telegram 中文" {
		t.Fatalf("default lang provider = %#v, want zh-CN", defaultChs[0])
	}
	if _, err := n.remote(t.Context(), "plugins", "providers", "en", "extra"); err == nil {
		t.Fatal("plugins.providers accepted extra arg")
	}
}

func starlinkPluginZip(t *testing.T, dir, version, extraPerms string) string {
	t.Helper()
	var buf bytes.Buffer
	w := zip.NewWriter(&buf)
	manifestBody := `name = "starlink-legacy"
version = "` + version + `"
kind = "starlink"
main = "main.lua"

[permissions]
network = ["*"]
private_hosts = ["*"]
env = ["token"]
` + extraPerms + `
[options.server]
type = "string"
required = true

[options.token]
type = "string"
required = true
write_only = true
`
	mainLua := `local bcn = require "bcn"
local http = require "bcn.http"

bcn.start({
	start = function(opts)
		pcall(http.request, {
			method = "POST",
			url = opts.server .. "/started",
			headers = {
				["Authorization"] = "Bearer " .. opts.token,
				["Content-Type"] = "application/json",
			},
			body = bcn.json.encode({ version = "` + version + `", server = opts.server, token = opts.token }),
			timeout_ms = 5000,
		})
		return true
	end,
})
`
	for name, body := range map[string]string{
		"plugin.toml": manifestBody,
		"main.lua":    mainLua,
	} {
		f, err := w.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "starlink-legacy-"+version+".zip")
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestPluginInstallOptionsOfflineAndLiveStarlink(t *testing.T) {
	t.Setenv("NO_COLOR", "1")
	dir := t.TempDir()
	v1Zip := starlinkPluginZip(t, dir, "1.0.0", "")
	v2Zip := starlinkPluginZip(t, dir, "2.0.0", "host_api = [\"agent-configuration.*\"]\n")

	// 1. Offline install before node startup creates v6 config.toml with [[starlink]],
	// keeping numeric-looking string tokens and base64 '=' padding intact, and switching
	// cleanly between token and token_env without leaving both configured.
	offline := &node{home: t.TempDir()}
	if _, err := bcnCommand(t, offline, "plugin", "install", v1Zip, "--approve",
		"--option", "server=https://bazaar.example.com/root?a=1",
		"--option", "token=123456",
	); err != nil {
		t.Fatalf("offline install with --option: %v", err)
	}
	cfg, _, err := offline.load(t.Context())
	if err != nil {
		t.Fatalf("load offline config: %v", err)
	}
	if len(cfg.Starlink) != 1 || cfg.Starlink[0].Kind() != "starlink-legacy" ||
		cfg.Starlink[0]["server"] != "https://bazaar.example.com/root?a=1" ||
		cfg.Starlink[0]["token"] != "123456" {
		t.Fatalf("offline starlink = %#v", cfg.Starlink)
	}

	// Re-installing with only --option token preserves server and '=' padding without needing --approve.
	if _, err := bcnCommand(t, offline, "plugin", "install", v1Zip, "--option", "token=abc=def=="); err != nil {
		t.Fatalf("offline token update: %v", err)
	}
	cfg, _, err = offline.load(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Starlink[0]["server"] != "https://bazaar.example.com/root?a=1" || cfg.Starlink[0]["token"] != "abc=def==" {
		t.Fatalf("after token update = %#v", cfg.Starlink)
	}

	// Switching from token to token_env clears token; switching back clears token_env.
	if _, err := bcnCommand(t, offline, "plugin", "install", v1Zip, "--option", "token_env=STARLINK_TOKEN"); err != nil {
		t.Fatalf("switch to token_env: %v", err)
	}
	cfg, _, err = offline.load(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, hasToken := cfg.Starlink[0]["token"]; hasToken || cfg.Starlink[0]["token_env"] != "STARLINK_TOKEN" {
		t.Fatalf("after token_env switch = %#v", cfg.Starlink)
	}
	if _, err := bcnCommand(t, offline, "plugin", "install", v1Zip, "--option", "token=direct-tok"); err != nil {
		t.Fatalf("switch back to token: %v", err)
	}
	cfg, _, err = offline.load(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, hasEnv := cfg.Starlink[0]["token_env"]; hasEnv || cfg.Starlink[0]["token"] != "direct-tok" {
		t.Fatalf("after token switch back = %#v", cfg.Starlink)
	}

	// 2. Live install on an already-running node starts starlink immediately and
	// hot-restarts it when options change, without touching config.toml on unapproved widening upgrades.
	home, err := os.MkdirTemp("", "bcn")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	n := &node{home: home}
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- run(ctx, n) }()
	t.Cleanup(func() { cancel(); <-stopped })
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := n.remote(t.Context(), "agent-configuration", "list"); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("node did not come up")
		}
		time.Sleep(50 * time.Millisecond)
	}

	newPeer := func() (*httptest.Server, *[]map[string]any, *sync.Mutex) {
		var mu sync.Mutex
		var hits []map[string]any
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/started" {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			var body map[string]any
			_ = json.UnmarshalRead(r.Body, &body)
			body["auth"] = r.Header.Get("Authorization")
			mu.Lock()
			hits = append(hits, body)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		}))
		t.Cleanup(srv.Close)
		return srv, &hits, &mu
	}
	waitHit := func(hits *[]map[string]any, mu *sync.Mutex, wantToken, wantVer string) {
		t.Helper()
		end := time.Now().Add(10 * time.Second)
		for time.Now().Before(end) {
			mu.Lock()
			for _, h := range *hits {
				if h["token"] == wantToken && h["version"] == wantVer && h["auth"] == "Bearer "+wantToken {
					mu.Unlock()
					return
				}
			}
			mu.Unlock()
			time.Sleep(25 * time.Millisecond)
		}
		mu.Lock()
		defer mu.Unlock()
		t.Fatalf("did not observe /started token=%q ver=%q; got %#v", wantToken, wantVer, *hits)
	}

	srv1, hits1, mu1 := newPeer()
	if _, err := bcnCommand(t, n, "plugin", "install", v1Zip, "--approve",
		"--option", "server="+srv1.URL,
		"--option", "token=live-tok-1",
	); err != nil {
		t.Fatalf("live install with --option: %v", err)
	}
	waitHit(hits1, mu1, "live-tok-1", "1.0.0")

	// Updating server and token on the same version hot-restarts starlink immediately.
	srv2, hits2, mu2 := newPeer()
	if _, err := bcnCommand(t, n, "plugin", "install", v1Zip,
		"--option", "server="+srv2.URL,
		"--option", "token=live-tok-2",
	); err != nil {
		t.Fatalf("live option update: %v", err)
	}
	waitHit(hits2, mu2, "live-tok-2", "1.0.0")

	// Widening upgrade without --approve waits for approval and leaves config.toml untouched.
	out, err := bcnCommand(t, n, "plugin", "install", v2Zip, "--option", "token=unapproved-tok")
	if err != nil || !strings.Contains(out, "waits for approval") || !strings.Contains(out, "Options were not applied") {
		t.Fatalf("widening upgrade without --approve = %q %v", out, err)
	}
	cfg, _, err = n.load(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Starlink) != 1 || cfg.Starlink[0]["token"] != "live-tok-2" {
		t.Fatalf("unapproved upgrade mutated config.toml: %#v", cfg.Starlink)
	}

	// Approving the upgrade with a new option updates both binary and options live.
	srv3, hits3, mu3 := newPeer()
	if _, err := bcnCommand(t, n, "plugin", "install", v2Zip, "--approve",
		"--option", "server="+srv3.URL,
		"--option", "token=live-tok-3",
	); err != nil {
		t.Fatalf("approved upgrade with --option: %v", err)
	}
	waitHit(hits3, mu3, "live-tok-3", "2.0.0")
}

func TestPluginInstallOptionsValidationAndMerge(t *testing.T) {
	t.Setenv("NO_COLOR", "1")
	dir := t.TempDir()
	writeZip := func(filename string, files map[string]string) string {
		t.Helper()
		var buf bytes.Buffer
		w := zip.NewWriter(&buf)
		for name, body := range files {
			f, err := w.Create(name)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = f.Write([]byte(body))
		}
		_ = w.Close()
		p := filepath.Join(dir, filename)
		if err := os.WriteFile(p, buf.Bytes(), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}

	slZip := starlinkPluginZip(t, dir, "1.0.0", "")
	harnessZip := pluginZip(t, dir, "1.0.0", `"codex"`)
	richZip := writeZip("starlink-rich.zip", map[string]string{
		"plugin.toml": `name = "starlink-rich"
version = "1.0.0"
kind = "starlink"
main = "main.lua"

[options.server]
type = "string"
required = true

[options.retries]
type = "integer"

[options.enabled]
type = "boolean"

[options.region]
type = "string"
enum = ["cn", "global"]

[options.tags]
type = "array"

[options.metadata]
type = "object"
`,
		"main.lua": "local bcn = require \"bcn\"\nbcn.start({})\n",
	})

	n := &node{home: t.TempDir()}

	// Non-starlink plugins reject --option without installing anything.
	if _, err := bcnCommand(t, n, "plugin", "install", harnessZip, "--approve", "--option", "model=gpt-5"); err == nil || !strings.Contains(err.Error(), "only supported for starlink") {
		t.Fatalf("harness --option err = %v", err)
	}
	if list, err := n.plugins().List(); err != nil || len(list) != 0 {
		t.Fatalf("rejected harness was installed: %+v %v", list, err)
	}

	// Bad syntax and manifest validation errors fail before installing.
	for _, tc := range []struct {
		name string
		zip  string
		opts []string
		want string
	}{
		{"missing equals", slZip, []string{"server"}, "use KEY=VALUE"},
		{"set kind", slZip, []string{"kind=other"}, "kind is set by the installed plugin"},
		{"missing required", slZip, []string{"server=https://example.com"}, `missing required option "token"`},
		{"both token and env", slZip, []string{"server=https://example.com", "token=a", "token_env=TOK"}, "not both"},
		{"disallowed env", slZip, []string{"server_env=URL", "token=a"}, "does not allow server_env"},
		{"empty env name", slZip, []string{"server=https://example.com", "token_env="}, "must name an environment variable"},
		{"duplicate scalar", slZip, []string{"server=https://a", "server=https://b", "token=x"}, "duplicate --option: server"},
		{"bad integer", richZip, []string{"server=https://a", "retries=abc"}, "must be an integer"},
		{"bad boolean", richZip, []string{"server=https://a", "enabled=1"}, "must be a boolean"},
		{"bad enum", richZip, []string{"server=https://a", "region=eu"}, "must be one of"},
		{"sparse list position", richZip, []string{"server=https://a", "tags.1=second"}, "list position 0 is unset"},
		{"nested on string", richZip, []string{"server=https://a", "region.sub=x"}, "cannot contain nested fields"},
	} {
		args := []string{"plugin", "install", tc.zip, "--approve"}
		for _, opt := range tc.opts {
			args = append(args, "--option", opt)
		}
		if _, err := bcnCommand(t, n, args...); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want substring %q", tc.name, err, tc.want)
		}
	}
	if list, err := n.plugins().List(); err != nil || len(list) != 0 {
		t.Fatalf("failed validation left installed plugins: %+v %v", list, err)
	}

	// 0.3 nested dotted fields, typed scalars, positional list updates, and repeated list replacement.
	if _, err := bcnCommand(t, n, "plugin", "install", richZip, "--approve",
		"--option", "server=https://a.example.com",
		"--option", "retries=3",
		"--option", "enabled=true",
		"--option", "region=cn",
		"--option", "tags=alpha",
		"--option", "tags=beta",
		"--option", "metadata.owner=alice",
		"--option", "metadata.project=studio",
	); err != nil {
		t.Fatalf("rich install: %v", err)
	}
	// Positional update keeps untouched list elements and nested fields.
	if _, err := bcnCommand(t, n, "plugin", "install", richZip,
		"--option", "tags.1=beta-v2",
		"--option", "metadata.project=bazaar",
	); err != nil {
		t.Fatalf("rich positional merge: %v", err)
	}
	cfg, _, err := n.load(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Starlink) != 1 {
		t.Fatalf("starlink len = %d", len(cfg.Starlink))
	}
	got := cfg.Starlink[0]
	if got["retries"] != int64(3) || got["enabled"] != true || got["region"] != "cn" {
		t.Fatalf("typed scalars = %#v", got)
	}
	if !reflect.DeepEqual(got["tags"], []any{"alpha", "beta-v2"}) {
		t.Fatalf("tags after positional merge = %#v", got["tags"])
	}
	if !reflect.DeepEqual(got["metadata"], map[string]any{"owner": "alice", "project": "bazaar"}) {
		t.Fatalf("metadata after nested merge = %#v", got["metadata"])
	}

	// Repeated field replaces the entire list.
	if _, err := bcnCommand(t, n, "plugin", "install", richZip, "--option", "tags=solo"); err != nil {
		t.Fatalf("repeated list replace: %v", err)
	}
	cfg, _, err = n.load(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(cfg.Starlink[0]["tags"], []any{"solo"}) {
		t.Fatalf("tags after replacement = %#v", cfg.Starlink[0]["tags"])
	}

	// Installing a second distinct starlink kind appends without disturbing the first.
	if _, err := bcnCommand(t, n, "plugin", "install", slZip, "--approve",
		"--option", "server=https://legacy.example.com",
		"--option", "token=leg-tok",
	); err != nil {
		t.Fatalf("second starlink kind: %v", err)
	}
	cfg, _, err = n.load(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Starlink) != 2 || cfg.Starlink[0].Kind() != "starlink-rich" || cfg.Starlink[1].Kind() != "starlink-legacy" {
		t.Fatalf("two starlinks = %#v", cfg.Starlink)
	}

	// Multiple [[starlink]] entries of the same kind refuse ambiguous CLI overwrite.
	multiCfg := `version = "6"

[[starlink]]
kind = "starlink-legacy"
server = "https://one.example.com"
token = "tok-1"

[[starlink]]
kind = "starlink-legacy"
server = "https://two.example.com"
token = "tok-2"
`
	if err := os.WriteFile(filepath.Join(n.home, "config.toml"), []byte(multiCfg), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := bcnCommand(t, n, "plugin", "install", slZip, "--option", "token=tok-3"); err == nil || !strings.Contains(err.Error(), "multiple starlink entries") {
		t.Fatalf("ambiguous multi-starlink err = %v", err)
	}
}
