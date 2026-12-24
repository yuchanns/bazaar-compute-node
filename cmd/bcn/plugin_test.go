package main

import (
	"archive/zip"
	"bytes"
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/config"
)

func writePluginZip(t *testing.T, dir, filename string, files map[string]string) string {
	t.Helper()
	var buf bytes.Buffer
	w := zip.NewWriter(&buf)
	for name, body := range files {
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
	path := filepath.Join(dir, filename)
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func pluginZip(t *testing.T, dir, version, exec string) string {
	t.Helper()
	return writePluginZip(t, dir, "echo-"+version+".zip", map[string]string{
		"plugin.toml": "name = \"echo\"\nversion = \"" + version + "\"\nkind = \"harness\"\nmain = \"main.lua\"\n[permissions]\nexec = [" + exec + "]\n",
		"main.lua":    "local bcn = require \"bcn\"\nbcn.start({ echo = function(...) return ... end })\n",
	})
}

func startTestNode(t *testing.T, initialConfig string) *node {
	t.Helper()
	// a short home: the socket path must fit AF_UNIX
	home, err := os.MkdirTemp("", "bcn")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	n := &node{home: home}
	if initialConfig != "" {
		if err := os.WriteFile(n.source().Path, []byte(initialConfig), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- run(ctx, n) }()
	t.Cleanup(func() { cancel(); <-stopped })
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := n.remote(t.Context(), "agent-configuration", "list"); err == nil {
			return n
		}
		// the socket is served before .supervisor registers; both must be up
		if time.Now().After(deadline) {
			t.Fatal("node did not come up")
		}
		time.Sleep(50 * time.Millisecond)
	}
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
	n := startTestNode(t, "")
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
	n := startTestNode(t, "")
	home := n.home

	dir := t.TempDir()
	chanZip := writePluginZip(t, dir, "tg.zip", map[string]string{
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

func starlinkPluginZip(t *testing.T, dir, name, version, perms, mainLua string) string {
	t.Helper()
	return writePluginZip(t, dir, name+"-"+version+".zip", map[string]string{
		"plugin.toml": `
name = "` + name + `"
version = "` + version + `"
kind = "starlink"
main = "main.lua"
[permissions]
` + perms + `
[options.server]
type = "string"
[options.token]
type = "string"
[options.reconnect]
type = "integer"
`,
		"main.lua": mainLua,
	})
}

func TestPluginInstallOptionsOffline(t *testing.T) {
	t.Setenv("NO_COLOR", "1")
	n := &node{home: filepath.Join(t.TempDir(), ".bcn")}
	dir := t.TempDir()

	basePerms := "network = [\"bazaar.example.com\"]\nenv = [\"token\"]\n"
	noopLua := "local bcn = require \"bcn\"\nbcn.start({})\n"
	v1 := starlinkPluginZip(t, dir, "demo-sl", "1.0.0", basePerms, noopLua)
	v2 := starlinkPluginZip(t, dir, "demo-sl", "2.0.0", basePerms+"host_api = [\"agent-activity.agents\"]\n", noopLua)

	if _, err := bcnCommand(t, n, "plugin", "install", v1, "--approve",
		"--option", "server=https://bazaar.example.com/ws?room=1,2",
		"--option", "token=123456",
		"--option", "reconnect=5",
	); err != nil {
		t.Fatalf("fresh starlink install: %v", err)
	}
	if _, err := bcnCommand(t, n, "plugin", "install", pluginZip(t, dir, "1.0.0", `"codex"`), "--approve",
		"--option", "model=gpt-5",
	); err != nil {
		t.Fatalf("harness install with --option: %v", err)
	}
	cfg, _, err := n.load(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	wantSL := []config.Provider{{"kind": "demo-sl", "server": "https://bazaar.example.com/ws?room=1,2", "token": "123456", "reconnect": int64(5)}}
	if !reflect.DeepEqual(cfg.Starlink, wantSL) || !reflect.DeepEqual(cfg.Plugins["echo"], map[string]any{"model": "gpt-5"}) {
		t.Fatalf("config starlink=%#v plugins=%#v", cfg.Starlink, cfg.Plugins)
	}

	// Widening upgrade waiting for approval leaves config.toml untouched.
	if out, err := bcnCommand(t, n, "plugin", "install", v2, "--option", "token=unapproved"); err != nil || !strings.Contains(out, "waits for approval") {
		t.Fatalf("pending upgrade = %q %v", out, err)
	}
	if cfg, _, err = n.load(t.Context()); err != nil || !reflect.DeepEqual(cfg.Starlink, wantSL) {
		t.Fatalf("pending upgrade mutated starlink = %#v (%v)", cfg.Starlink, err)
	}

	// Locale packages and malformed/conflicting flags fail without installing or changing config.toml.
	localeZip := writePluginZip(t, dir, "loc.zip", map[string]string{
		"plugin.toml": "name = \"loc\"\nversion = \"1.0.0\"\nkind = \"locale\"\n[locales]\nen = \"en.json\"\n",
		"en.json":     "{}",
	})
	for _, bad := range [][]string{
		{"plugin", "install", localeZip, "--approve", "--option", "lang=en"},
		{"plugin", "install", v1, "--approve", "--option", "server"},
		{"plugin", "install", v1, "--approve", "--option", "kind=other"},
		{"plugin", "install", v1, "--approve", "--option", "server=a", "--option", "server=b"},
		{"plugin", "install", v1, "--approve", "--option", "a=1", "--option", "a.b=2"},
		{"plugin", "install", v1, "--approve", "--option", "token=a", "--option", "token_env=B"},
	} {
		if _, err := bcnCommand(t, n, bad...); err == nil {
			t.Fatalf("expected error for %v", bad)
		}
	}
	if _, err := n.plugins().Get("loc"); err == nil {
		t.Fatal("locale plugin was installed despite --option error")
	}
}

func TestPluginInstallOptionsReachesRunningNode(t *testing.T) {
	t.Setenv("NO_COLOR", "1")
	// Pre-seed unrelated uninstalled starlink + two agents whose plugins are not yet installed
	// (one inheriting [plugins.*] with an unrelated uninstalled harness, one with own overrides).
	initialConfig := `version = "6"

[plugins.live-h]
model = "m1"

[[starlink]]
kind = "uninstalled-sl"
server = "https://unused.test"

[[agents]]
id = "agent-inherit"
name = "inherit"
mode = "session"
[[agents.channel]]
kind = "live-ch"
[[agents.harness]]
kind = "live-h"
[[agents.harness]]
kind = "uninstalled-h"

[[agents]]
id = "agent-override"
name = "override"
mode = "session"
[[agents.channel]]
kind = "live-ch"
token = "own-ch"
[[agents.harness]]
kind = "live-h"
model = "own-h"
`
	n := startTestNode(t, initialConfig)
	dir := t.TempDir()
	outDir := filepath.Join(dir, "out")
	if err := os.MkdirAll(outDir, 0o700); err != nil {
		t.Fatal(err)
	}
	slFile := filepath.Join(outDir, "starlink.txt")
	makeSLZip := func(ver string) string {
		return starlinkPluginZip(t, dir, "live-sl", ver, "fs_write = ["+strconv.Quote(outDir)+"]\n", `local bcn = require "bcn"
local fs = require "bcn.fs"
bcn.start({
	start = function(opts)
		fs.write(`+strconv.Quote(slFile)+`, `+strconv.Quote(ver)+` .. "|" .. (opts.server or "") .. "|" .. (opts.token or ""))
		return true
	end,
})
`)
	}
	slV1 := makeSLZip("1.0.0")
	slV2 := makeSLZip("1.1.0")
	if _, err := bcnCommand(t, n, "plugin", "install", slV1, "--approve",
		"--option", "server=https://a.test",
		"--option", "token=t1",
	); err != nil {
		t.Fatalf("live starlink install: %v", err)
	}
	if raw, err := os.ReadFile(slFile); err != nil || string(raw) != "1.0.0|https://a.test|t1" {
		t.Fatalf("starlink start = %q (%v)", raw, err)
	}
	if _, err := bcnCommand(t, n, "plugin", "install", slV1, "--approve", "--option", "token=t2"); err != nil {
		t.Fatalf("live starlink option update: %v", err)
	}
	if raw, err := os.ReadFile(slFile); err != nil || string(raw) != "1.0.0|https://a.test|t2" {
		t.Fatalf("starlink updated = %q (%v)", raw, err)
	}
	if _, err := bcnCommand(t, n, "plugin", "install", slV2, "--approve", "--option", "token=t3"); err != nil {
		t.Fatalf("live starlink upgrade + option update: %v", err)
	}
	if raw, err := os.ReadFile(slFile); err != nil || string(raw) != "1.1.0|https://a.test|t3" {
		t.Fatalf("starlink upgraded = %q (%v)", raw, err)
	}

	// Installing channel after node startup immediately connects both inheriting and overriding agents
	// despite pending backoff; updating default token reconnects only the inheriting agent.
	chZip := writePluginZip(t, dir, "live-ch.zip", map[string]string{
		"plugin.toml": "name = \"live-ch\"\nversion = \"1.0.0\"\nkind = \"channel\"\nmain = \"main.lua\"\n[options.token]\ntype = \"string\"\n",
		"main.lua": `local bcn = require "bcn"
bcn.start({
	connect = function(_, opts)
		return { id = opts.token or "none", name = opts.token or "none" }
	end,
})
`,
	})
	hZip := writePluginZip(t, dir, "live-h.zip", map[string]string{
		"plugin.toml": "name = \"live-h\"\nversion = \"1.0.0\"\nkind = \"harness\"\nmain = \"main.lua\"\n[permissions]\nfs_write = [" + strconv.Quote(outDir) + "]\n[options.model]\ntype = \"string\"\n",
		"main.lua": `local bcn = require "bcn"
local fs = require "bcn.fs"
bcn.start({
	start = function(ctx, opts)
		fs.write(` + strconv.Quote(outDir) + ` .. "/" .. ctx.agent_id .. ".txt", opts.model or "")
		return {}
	end,
})
`,
	})
	activity := func() map[string]any {
		raw, err := n.remote(t.Context(), "agent-activity", "agents")
		if err != nil {
			t.Fatal(err)
		}
		return raw.(map[string]any)
	}
	channelID := func(act map[string]any, id string) string {
		chs := act[id].(map[string]any)["channels"].([]any)
		return chs[0].(map[string]any)["identity"].(map[string]any)["id"].(string)
	}
	if _, err := bcnCommand(t, n, "plugin", "install", chZip, "--approve", "--option", "token=c1"); err != nil {
		t.Fatalf("live channel install: %v", err)
	}
	act := activity()
	if got1, got2 := channelID(act, "agent-inherit"), channelID(act, "agent-override"); got1 != "c1" || got2 != "own-ch" {
		t.Fatalf("channel identities after install = (%q, %q), want (c1, own-ch)", got1, got2)
	}
	if _, err := bcnCommand(t, n, "plugin", "install", chZip, "--approve", "--option", "token=c2"); err != nil {
		t.Fatalf("live channel option update: %v", err)
	}
	act = activity()
	if got1, got2 := channelID(act, "agent-inherit"), channelID(act, "agent-override"); got1 != "c2" || got2 != "own-ch" {
		t.Fatalf("channel identities after update = (%q, %q), want (c2, own-ch)", got1, got2)
	}

	// Reinstalling harness with the SAME default option starts both inheriting and overriding agents
	// without failing on agent-inherit's unrelated uninstalled-h harness.
	if _, err := bcnCommand(t, n, "plugin", "install", hZip, "--approve", "--option", "model=m1"); err != nil {
		t.Fatalf("live harness install with unchanged default: %v", err)
	}
	if raw, err := os.ReadFile(filepath.Join(outDir, "agent-inherit.txt")); err != nil || string(raw) != "m1" {
		t.Fatalf("inherit harness model = %q (%v)", raw, err)
	}
	if raw, err := os.ReadFile(filepath.Join(outDir, "agent-override.txt")); err != nil || string(raw) != "own-h" {
		t.Fatalf("override harness model = %q (%v)", raw, err)
	}

	cfg, _, err := n.load(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Plugins["live-ch"]["token"] != "c2" || cfg.Agents[0].Channel[0]["token"] != nil {
		t.Fatalf("plugins=%#v agent.channel=%#v", cfg.Plugins, cfg.Agents[0].Channel)
	}
	wantStarlinks := []config.Provider{
		{"kind": "uninstalled-sl", "server": "https://unused.test"},
		{"kind": "live-sl", "server": "https://a.test", "token": "t3"},
	}
	if !reflect.DeepEqual(cfg.Starlink, wantStarlinks) {
		t.Fatalf("starlink=%#v, want %#v", cfg.Starlink, wantStarlinks)
	}
}
