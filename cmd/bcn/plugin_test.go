package main

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/plugins"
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

func TestPluginsRemoteLifecycleAndApprovalSafety(t *testing.T) {
	t.Setenv("NO_COLOR", "1")
	n := startTestNode(t, "")
	dir := t.TempDir()

	readB64 := func(path string) string {
		t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return base64.StdEncoding.EncodeToString(raw)
	}

	v1B64 := readB64(pluginZip(t, dir, "1.0.0", `"codex"`))
	v2B64 := readB64(pluginZip(t, dir, "2.0.0", `"codex", "git"`))

	// 1. plugins.inspect returns preview + permissions_hash without installing
	inspRaw, err := n.remote(t.Context(), "plugins", "inspect", map[string]any{
		"archive_base64": v1B64,
		"source":         "git.corp.local/team/echo",
	})
	if err != nil {
		t.Fatalf("plugins.inspect: %v", err)
	}
	insp := inspRaw.(map[string]any)
	v1Hash, _ := insp["permissions_hash"].(string)
	if insp["name"] != "echo" || insp["version"] != "1.0.0" || insp["needs_approval"] != true || v1Hash == "" {
		t.Fatalf("unexpected inspect: %#v", insp)
	}

	// Verify nothing was installed by inspect
	list0Raw, err := n.remote(t.Context(), "plugins", "list")
	if err != nil {
		t.Fatalf("plugins.list(0): %v", err)
	}
	if len(list0Raw.([]any)) != 0 {
		t.Fatalf("inspect unexpectedly installed plugin: %#v", list0Raw)
	}

	// 2. plugins.install rejects missing or mismatched approved_permissions_hash on first install
	if _, err := n.remote(t.Context(), "plugins", "install", map[string]any{
		"archive_base64": v1B64,
		"source":         "git.corp.local/team/echo",
	}); err == nil || !strings.Contains(err.Error(), "approval") {
		t.Fatalf("expected approval rejection without hash, got %v", err)
	}
	if _, err := n.remote(t.Context(), "plugins", "install", map[string]any{
		"archive_base64":            v1B64,
		"source":                    "git.corp.local/team/echo",
		"approved_permissions_hash": "deadbeef",
	}); err == nil || !strings.Contains(err.Error(), "approval") {
		t.Fatalf("expected approval rejection with wrong hash, got %v", err)
	}

	// 3. plugins.install with matching approved_permissions_hash + options succeeds and applies
	inst1Raw, err := n.remote(t.Context(), "plugins", "install", map[string]any{
		"archive_base64":            v1B64,
		"source":                    "git.corp.local/team/echo",
		"approved_permissions_hash": v1Hash,
		"options":                   map[string]any{"model": "gpt-5"},
	})
	if err != nil {
		t.Fatalf("plugins.install v1: %v", err)
	}
	inst1 := inst1Raw.(map[string]any)
	if inst1["version"] != "1.0.0" || inst1["pending"] != false {
		t.Fatalf("unexpected install v1 result: %#v", inst1)
	}
	cfgAfterInstall, _, err := n.load(t.Context())
	if err != nil {
		t.Fatalf("load config after remote install: %v", err)
	}
	if cfgAfterInstall.Plugins["echo"]["model"] != "gpt-5" {
		t.Fatalf("remote install did not persist options: %#v", cfgAfterInstall.Plugins)
	}

	// 4. Widening upgrade with options but without approved_permissions_hash must be rejected
	// instead of silently discarding the options.
	if _, err := n.remote(t.Context(), "plugins", "install", map[string]any{
		"archive_base64": v2B64,
		"source":         "git.corp.local/team/echo",
		"options":        map[string]any{"model": "gpt-6"},
	}); err == nil || !strings.Contains(err.Error(), "approval") {
		t.Fatalf("expected PermissionError when passing options on unapproved upgrade, got %v", err)
	}

	// 4b. Widening upgrade without hash (and without options) stores Pending and keeps v1 running
	inst2Raw, err := n.remote(t.Context(), "plugins", "install", map[string]any{
		"archive_base64": v2B64,
		"source":         "git.corp.local/team/echo",
	})
	if err != nil {
		t.Fatalf("plugins.install v2 pending: %v", err)
	}
	inst2 := inst2Raw.(map[string]any)
	v2Hash, _ := inst2["permissions_hash"].(string)
	if inst2["pending"] != true || inst2["pending_version"] != "2.0.0" || v2Hash == "" || v2Hash == v1Hash {
		t.Fatalf("unexpected pending install v2: %#v", inst2)
	}

	// 5. plugins.list reflects running v1.0.0 + pending v2.0.0
	list1Raw, err := n.remote(t.Context(), "plugins", "list")
	if err != nil {
		t.Fatalf("plugins.list(1): %v", err)
	}
	items := list1Raw.([]any)
	if len(items) != 1 {
		t.Fatalf("expected 1 plugin, got %#v", items)
	}
	item := items[0].(map[string]any)
	if item["version"] != "1.0.0" || item["pending"] == nil {
		t.Fatalf("unexpected list item: %#v", item)
	}

	// 6. plugins.approve rejects wrong hash and succeeds with exact pending hash
	if _, err := n.remote(t.Context(), "plugins", "approve", "echo", v1Hash); err == nil || !strings.Contains(err.Error(), "mismatch") {
		t.Fatalf("expected hash mismatch error on approve, got %v", err)
	}
	appRaw, err := n.remote(t.Context(), "plugins", "approve", "echo", v2Hash)
	if err != nil {
		t.Fatalf("plugins.approve v2: %v", err)
	}
	if appRaw.(map[string]any)["version"] != "2.0.0" {
		t.Fatalf("unexpected approve result: %#v", appRaw)
	}

	// 7. plugins.remove uninstalls and applies
	remRaw, err := n.remote(t.Context(), "plugins", "remove", "echo")
	if err != nil {
		t.Fatalf("plugins.remove: %v", err)
	}
	if remRaw.(map[string]any)["removed"] != true {
		t.Fatalf("unexpected remove result: %#v", remRaw)
	}
	list2Raw, err := n.remote(t.Context(), "plugins", "list")
	if err != nil || len(list2Raw.([]any)) != 0 {
		t.Fatalf("expected empty list after remove: %#v %v", list2Raw, err)
	}
}

func TestPluginsRemoteInstallFromPrivateGitLabRegistry(t *testing.T) {
	t.Setenv("NO_COLOR", "1")
	dir := t.TempDir()
	zipPath := pluginZip(t, dir, "1.0.0", `"codex"`)
	zipBytes, err := os.ReadFile(zipPath)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(zipBytes)
	zipSum := hex.EncodeToString(sum[:])

	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("PRIVATE-TOKEN") != "glpat-remote-test" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/api/v4/projects/team/echo":
			w.Header().Set("Content-Type", "application/json")
			_ = json.MarshalWrite(w, map[string]any{
				"id":                  77,
				"path_with_namespace": "team/echo",
			})
		case "/api/v4/projects/77/releases":
			w.Header().Set("Content-Type", "application/json")
			_ = json.MarshalWrite(w, []map[string]any{{
				"tag_name": "v1.0.0",
				"assets": map[string]any{
					"links": []map[string]any{
						{
							"name": "plugin.zip",
							"url":  srvURL + "/api/v4/projects/77/packages/generic/echo/1.0.0/plugin.zip",
						},
						{
							"name": "SHA256SUMS.txt",
							"url":  srvURL + "/api/v4/projects/77/packages/generic/echo/1.0.0/SHA256SUMS.txt",
						},
					},
				},
			}})
		case "/api/v4/projects/77/packages/generic/echo/1.0.0/plugin.zip":
			w.Header().Set("Content-Type", "application/zip")
			w.Header().Set("X-Checksum-SHA256", zipSum)
			_, _ = w.Write(zipBytes)
		case "/api/v4/projects/77/packages/generic/echo/1.0.0/SHA256SUMS.txt":
			_, _ = fmt.Fprintf(w, "%s  plugin.zip\n", zipSum)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	t.Setenv("CORP_GL_TOKEN", "glpat-remote-test")
	initialCfg := fmt.Sprintf("version = \"6\"\n\n[[plugin_registries]]\nname = \"corp\"\ntype = \"gitlab\"\nurl = %q\ntoken_env = \"CORP_GL_TOKEN\"\n", srvURL)
	n := startTestNode(t, initialCfg)

	inspRaw, err := n.remote(t.Context(), "plugins", "inspect", map[string]any{
		"registry": "corp",
		"repo":     "team/echo",
	})
	if err != nil {
		t.Fatalf("plugins.inspect gitlab: %v", err)
	}
	insp := inspRaw.(map[string]any)
	permHash, _ := insp["permissions_hash"].(string)
	if insp["name"] != "echo" || permHash == "" {
		t.Fatalf("unexpected gitlab inspect: %#v", insp)
	}

	instRaw, err := n.remote(t.Context(), "plugins", "install", map[string]any{
		"registry":                  "corp",
		"repo":                      "team/echo",
		"approved_permissions_hash": permHash,
	})
	if err != nil {
		t.Fatalf("plugins.install gitlab: %v", err)
	}
	inst := instRaw.(map[string]any)
	if inst["name"] != "echo" || inst["version"] != "1.0.0" || !strings.HasSuffix(inst["source"].(string), "/team/echo") {
		t.Fatalf("unexpected gitlab install: %#v", inst)
	}
	if inst["registry"] != "corp" {
		t.Fatalf("expected registry=corp on install result: %#v", inst)
	}
}

func TestRemoteRegistryBindingAndCLIUpdateRejectsSourceChange(t *testing.T) {
	dir := t.TempDir()
	versions := make(map[int][]byte, 3)
	for i := 1; i <= 3; i++ {
		raw, err := os.ReadFile(pluginZip(t, dir, fmt.Sprintf("%d.0.0", i), ""))
		if err != nil {
			t.Fatal(err)
		}
		versions[i] = raw
	}
	var phase atomic.Int32
	phase.Store(1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		host := "http://" + r.Host
		switch r.URL.Path {
		case "/api/v4/projects/dev/team/echo":
			fmt.Fprint(w, `{"id":1,"path_with_namespace":"dev/team/echo"}`)
		case "/dev/api/v4/projects/team/echo":
			fmt.Fprint(w, `{"id":2,"path_with_namespace":"team/echo"}`)
		case "/api/v4/projects/1/releases":
			v := phase.Load()
			fmt.Fprintf(w, `[{"tag_name":"v%d.0.0","assets":{"links":[{"name":"plugin.zip","url":"%s/%d.zip"}]}}]`, v, host, v)
		case "/dev/api/v4/projects/2/releases":
			fmt.Fprintf(w, `[{"tag_name":"v3.0.0","assets":{"links":[{"name":"plugin.zip","url":"%s/3.zip"}]}}]`, host)
		case "/repos/team/echo/releases":
			fmt.Fprint(w, `[{"tag_name":"v2.0.0","assets":[{"id":80,"name":"plugin.zip"}]}]`)
		case "/repos/team/echo/releases/assets/80":
			w.Header().Set("Content-Type", "application/zip")
			_, _ = w.Write(versions[2])
		case "/1.zip", "/2.zip", "/3.zip":
			w.Header().Set("Content-Type", "application/zip")
			_, _ = w.Write(versions[int(r.URL.Path[1]-'0')])
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	t.Run("RemoteListPreservesRegistryOnSameHostSubpath", func(t *testing.T) {
		cfg := fmt.Sprintf("version = \"6\"\n\n[[plugin_registries]]\nname = \"root\"\ntype = \"gitlab\"\nurl = %q\n\n[[plugin_registries]]\nname = \"dev\"\ntype = \"gitlab\"\nurl = %q\n", srv.URL, srv.URL+"/dev")
		n := startTestNode(t, cfg)

		instRaw, err := n.remote(t.Context(), "plugins", "install", map[string]any{
			"registry": "root",
			"repo":     "dev/team/echo",
		})
		if err != nil {
			t.Fatalf("install from root: %v", err)
		}
		inst := instRaw.(map[string]any)
		if inst["version"] != "1.0.0" || inst["registry"] != "root" {
			t.Fatalf("unexpected install result: %#v", inst)
		}

		phase.Store(2)
		listRaw, err := n.remote(t.Context(), "plugins", "list")
		if err != nil {
			t.Fatalf("plugins.list: %v", err)
		}
		item := listRaw.([]any)[0].(map[string]any)
		if item["registry"] != "root" {
			t.Fatalf("plugins.list missing registry=root: %#v", item)
		}
		spec := map[string]any{"repo": item["source"], "registry": item["registry"]}
		inspRaw, err := n.remote(t.Context(), "plugins", "inspect", spec)
		if err != nil {
			t.Fatalf("plugins.inspect: %v", err)
		}
		insp := inspRaw.(map[string]any)
		if insp["version"] != "2.0.0" || insp["registry"] != "root" {
			t.Fatalf("plugins.inspect picked wrong registry/version: %#v", insp)
		}
		upRaw, err := n.remote(t.Context(), "plugins", "install", spec)
		if err != nil {
			t.Fatalf("plugins.install upgrade: %v", err)
		}
		up := upRaw.(map[string]any)
		if up["version"] != "2.0.0" || up["registry"] != "root" {
			t.Fatalf("unexpected upgrade result: %#v", up)
		}
	})

	t.Run("CLIUpdateRejectsChangedRegistryHost", func(t *testing.T) {
		cfg := fmt.Sprintf("version = \"6\"\n\n[[plugin_registries]]\nname = \"corp\"\ntype = \"github\"\nurl = %q\n", srv.URL)
		n := startTestNode(t, cfg)
		store := n.plugins()
		pkg, err := store.Stage(strings.NewReader(string(versions[1])))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.InstallWithOrigin(pkg, plugins.Origin{Source: "github.com/team/echo", Registry: "corp"}, true); err != nil {
			t.Fatal(err)
		}
		if _, err := bcnCommand(t, n, "plugin", "update", "echo"); err == nil {
			t.Fatal("expected bcn plugin update to reject changed registry host")
		} else if !strings.Contains(err.Error(), "now resolves to") {
			t.Fatalf("expected descriptive source-changed error, got: %v", err)
		}
		cur, err := store.Get("echo")
		if err != nil {
			t.Fatal(err)
		}
		if cur.Version != "1.0.0" || cur.Source != "github.com/team/echo" || cur.Registry != "corp" {
			t.Fatalf("receipt was unexpectedly altered: %+v", cur.Receipt)
		}
	})

	t.Run("BulkUpdateSkipsUploadedRemoteArchives", func(t *testing.T) {
		n := startTestNode(t, "")
		store := n.plugins()
		pkg, err := store.Stage(strings.NewReader(string(versions[1])))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.Install(pkg, "remote", true); err != nil {
			t.Fatal(err)
		}
		if _, err := bcnCommand(t, n, "plugin", "update"); err != nil {
			t.Fatalf("bulk update should skip uploaded remote archives, got: %v", err)
		}
		if _, err := bcnCommand(t, n, "plugin", "update", "echo"); err == nil || !strings.Contains(err.Error(), "archive") {
			t.Fatalf("named update on remote archive = %v, want explicit archive error", err)
		}
	})

	t.Run("NamedUpdateScopeArchiveSourceSubpathAndRenamedManifest", func(t *testing.T) {
		zips := map[string][]byte{}
		for _, name := range []string{"echo", "zeta"} {
			for _, v := range []int{1, 2, 3} {
				key := fmt.Sprintf("%s%d.zip", name, v)
				raw, err := os.ReadFile(writePluginZip(t, dir, key, map[string]string{
					"plugin.toml": fmt.Sprintf("name = %q\nversion = \"%d.0.0\"\nkind = \"harness\"\nmain = \"main.lua\"\n", name, v),
					"main.lua":    "require('bcn').start({})",
				}))
				if err != nil {
					t.Fatal(err)
				}
				zips["/"+key] = raw
			}
		}
		var ver atomic.Int32
		var swapEchoToZeta atomic.Bool
		srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			p := r.URL.Path
			if swapEchoToZeta.Load() && p == "/echo2.zip" {
				p = "/zeta2.zip"
			}
			if raw, ok := zips[p]; ok {
				w.Header().Set("Content-Type", "application/zip")
				_, _ = w.Write(raw)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			switch p {
			case "/api/v4/projects/dev/team/echo":
				fmt.Fprint(w, `{"id":1,"path_with_namespace":"dev/team/echo"}`)
			case "/dev/api/v4/projects/team/echo":
				fmt.Fprint(w, `{"id":2,"path_with_namespace":"team/echo"}`)
			case "/api/v4/projects/team/zeta":
				fmt.Fprint(w, `{"id":3,"path_with_namespace":"team/zeta"}`)
			case "/api/v4/projects/1/releases":
				v := ver.Load()
				fmt.Fprintf(w, `[{"tag_name":"v%d.0.0","assets":{"links":[{"name":"plugin.zip","url":"http://%s/echo%d.zip"}]}}]`, v, r.Host, v)
			case "/dev/api/v4/projects/2/releases":
				fmt.Fprintf(w, `[{"tag_name":"v3.0.0","assets":{"links":[{"name":"plugin.zip","url":"http://%s/echo3.zip"}]}}]`, r.Host)
			case "/api/v4/projects/3/releases":
				v := ver.Load()
				fmt.Fprintf(w, `[{"tag_name":"v%d.0.0","assets":{"links":[{"name":"plugin.zip","url":"http://%s/zeta%d.zip"}]}}]`, v, r.Host, v)
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv2.Close()

		mkCfg := func(sub string) string {
			return fmt.Sprintf("version = \"6\"\n[[plugin_registries]]\nname = \"corp\"\ntype = \"gitlab\"\nurl = %q\n", srv2.URL+sub)
		}

		// 1. Named `update echo` must leave zeta untouched.
		ver.Store(1)
		n1 := startTestNode(t, mkCfg(""))
		if _, err := bcnCommand(t, n1, "plugin", "install", "--registry", "corp", "dev/team/echo"); err != nil {
			t.Fatal(err)
		}
		if _, err := bcnCommand(t, n1, "plugin", "install", "--registry", "corp", "team/zeta"); err != nil {
			t.Fatal(err)
		}
		ver.Store(2)
		if _, err := bcnCommand(t, n1, "plugin", "update", "echo"); err != nil {
			t.Fatalf("update echo: %v", err)
		}
		if got, err := n1.plugins().Get("echo"); err != nil || got.Version != "2.0.0" {
			t.Fatalf("echo = %+v err=%v, want 2.0.0", got.Receipt, err)
		}
		if got, err := n1.plugins().Get("zeta"); err != nil || got.Version != "1.0.0" {
			t.Fatalf("zeta was unexpectedly updated: %+v err=%v", got.Receipt, err)
		}

		// 2. Bulk update skips archive_base64 uploads even with a custom source label.
		ver.Store(1)
		n2 := startTestNode(t, mkCfg(""))
		if _, err := n2.remote(t.Context(), "plugins", "install", map[string]any{
			"archive_base64": base64.StdEncoding.EncodeToString(zips["/echo1.zip"]),
			"source":         "git.corp.local/team/echo",
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := bcnCommand(t, n2, "plugin", "install", "--registry", "corp", "team/zeta"); err != nil {
			t.Fatal(err)
		}
		ver.Store(2)
		if _, err := bcnCommand(t, n2, "plugin", "update"); err != nil {
			t.Fatalf("bulk update blocked by labeled archive: %v", err)
		}
		if got, err := n2.plugins().Get("echo"); err != nil || got.Version != "1.0.0" {
			t.Fatalf("echo = %+v err=%v", got.Receipt, err)
		}
		if got, err := n2.plugins().Get("zeta"); err != nil || got.Version != "2.0.0" {
			t.Fatalf("zeta = %+v err=%v, want 2.0.0", got.Receipt, err)
		}

		// 3. Same registry name retargeted from root to /dev must be rejected in both CLI and remote inspect/install.
		ver.Store(1)
		n3 := startTestNode(t, mkCfg(""))
		if _, err := bcnCommand(t, n3, "plugin", "install", "--registry", "corp", "dev/team/echo"); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(n3.source().Path, []byte(mkCfg("/dev")), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := bcnCommand(t, n3, "plugin", "update", "echo"); err == nil {
			t.Fatal("CLI update unexpectedly accepted root -> /dev subpath change")
		}
		listRaw, err := n3.remote(t.Context(), "plugins", "list")
		if err != nil {
			t.Fatal(err)
		}
		item := listRaw.([]any)[0].(map[string]any)
		spec := map[string]any{"repo": item["source"], "registry": item["registry"]}
		inspRaw, err := n3.remote(t.Context(), "plugins", "inspect", spec)
		if err != nil {
			t.Fatalf("remote inspect: %v", err)
		}
		if inspRaw.(map[string]any)["source_conflict"] == "" || inspRaw.(map[string]any)["source_conflict"] == nil {
			t.Fatalf("remote inspect should report source_conflict on root -> /dev retarget: %#v", inspRaw)
		}
		if _, err := n3.remote(t.Context(), "plugins", "install", spec); err == nil {
			t.Fatal("remote install unexpectedly accepted root -> /dev subpath change")
		}
		if got, err := n3.plugins().Get("echo"); err != nil || got.Version != "1.0.0" {
			t.Fatalf("echo was unexpectedly modified: %+v err=%v", got.Receipt, err)
		}

		// 4. Update must reject and discard a release whose manifest name changed.
		ver.Store(1)
		n4 := startTestNode(t, mkCfg(""))
		if _, err := bcnCommand(t, n4, "plugin", "install", "--registry", "corp", "dev/team/echo"); err != nil {
			t.Fatal(err)
		}
		ver.Store(2)
		swapEchoToZeta.Store(true)
		defer swapEchoToZeta.Store(false)
		if _, err := bcnCommand(t, n4, "plugin", "update", "echo"); err == nil {
			t.Fatal("update echo unexpectedly accepted renamed manifest zeta")
		}
		installed, err := n4.plugins().List()
		if err != nil || len(installed) != 1 || installed[0].Name != "echo" || installed[0].Version != "1.0.0" {
			t.Fatalf("unexpected installed plugins after renamed update: %+v err=%v", installed, err)
		}
	})

	t.Run("SameHostGitHubAPIPathAndTypeSwitchRejected", func(t *testing.T) {
		t.Setenv("GITHUB_TOKEN", "")
		var oldV, otherHits atomic.Int32
		srv3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			v := int(oldV.Load())
			p := r.URL.Path
			if strings.HasPrefix(p, "/dev/") {
				v = 3
				otherHits.Add(1)
				p = strings.TrimPrefix(p, "/dev")
			}
			if strings.HasPrefix(p, "/api/v4/") {
				v = 3
				otherHits.Add(1)
			}
			w.Header().Set("Content-Type", "application/json")
			switch p {
			case "/api/v3/repos/team/echo/releases":
				fmt.Fprintf(w, `[{"tag_name":"v%d.0.0","assets":[{"id":8,"name":"plugin.zip"}]}]`, v)
			case "/api/v3/repos/team/echo/releases/assets/8", "/3.zip":
				if p == "/3.zip" {
					v = 3
				}
				w.Header().Set("Content-Type", "application/zip")
				_, _ = w.Write(versions[v])
			case "/api/v4/projects/team/echo":
				fmt.Fprint(w, `{"id":2,"path_with_namespace":"team/echo"}`)
			case "/api/v4/projects/2/releases":
				fmt.Fprintf(w, `[{"tag_name":"v3.0.0","assets":{"links":[{"name":"plugin.zip","url":"http://%s/3.zip"}]}}]`, r.Host)
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv3.Close()

		mkCfg := func(kind, sub string) string {
			return fmt.Sprintf("version = \"6\"\n[[plugin_registries]]\nname = \"corp\"\ntype = %q\nurl = %q\n", kind, srv3.URL+sub)
		}
		initCfg := mkCfg("github", "/api/v3")
		cases := []struct {
			name   string
			cfg    string
			wantV  string
			wantOK bool
		}{
			{"NoChange", initCfg, "2.0.0", true},
			{"OtherPath", mkCfg("github", "/dev/api/v3"), "1.0.0", false},
			{"OtherType", mkCfg("gitlab", ""), "1.0.0", false},
		}
		for _, tc := range cases {
			for _, mode := range []string{"CLI", "Remote"} {
				t.Run(tc.name+"/"+mode, func(t *testing.T) {
					oldV.Store(1)
					otherHits.Store(0)
					n := startTestNode(t, initCfg)
					if _, err := bcnCommand(t, n, "plugin", "install", "--registry", "corp", "team/echo"); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(n.source().Path, []byte(tc.cfg), 0o600); err != nil {
						t.Fatal(err)
					}
					oldV.Store(2)
					var opErr error
					if mode == "CLI" {
						_, opErr = bcnCommand(t, n, "plugin", "update", "echo")
						if !tc.wantOK && otherHits.Load() != 0 {
							t.Fatalf("CLI update contacted switched registry %d times before failing", otherHits.Load())
						}
					} else {
						listRaw, err := n.remote(t.Context(), "plugins", "list")
						if err != nil {
							t.Fatal(err)
						}
						item := listRaw.([]any)[0].(map[string]any)
						spec := map[string]any{"repo": item["source"], "registry": item["registry"]}
						inspRaw, err := n.remote(t.Context(), "plugins", "inspect", spec)
						if err != nil {
							t.Fatalf("remote inspect: %v", err)
						}
						conflict, _ := inspRaw.(map[string]any)["source_conflict"].(string)
						if tc.wantOK != (conflict == "") {
							t.Fatalf("inspect source_conflict = %q, wantOK=%v", conflict, tc.wantOK)
						}
						_, opErr = n.remote(t.Context(), "plugins", "install", spec)
					}
					if tc.wantOK != (opErr == nil) {
						t.Fatalf("err = %v, wantOK=%v", opErr, tc.wantOK)
					}
					got, err := n.plugins().Get("echo")
					if err != nil || got.Version != tc.wantV {
						t.Fatalf("installed version = %q err=%v, want %s", got.Version, err, tc.wantV)
					}
				})
			}
		}
	})

	t.Run("CustomRegistryNamedGitHubSearchAndInstall", func(t *testing.T) {
		t.Setenv("GITHUB_TOKEN", "")
		t.Setenv("NO_COLOR", "1")
		var searchHits atomic.Int32
		corpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/search/repositories":
				searchHits.Add(1)
				fmt.Fprint(w, `{"items":[{"full_name":"team/echo","description":"COMPANY"}]}`)
			case "/repos/team/echo/releases":
				fmt.Fprint(w, `[{"tag_name":"v2.0.0","assets":[{"id":8,"name":"plugin.zip"}]}]`)
			case "/repos/team/echo/releases/assets/8":
				w.Header().Set("Content-Type", "application/zip")
				_, _ = w.Write(versions[2])
			default:
				http.NotFound(w, r)
			}
		}))
		defer corpSrv.Close()

		for _, name := range []string{"corp", "github", "GitHub"} {
			t.Run(name, func(t *testing.T) {
				searchHits.Store(0)
				cfg := fmt.Sprintf("version = \"6\"\n[[plugin_registries]]\nname = %q\ntype = \"github\"\nurl = %q\n", name, corpSrv.URL)
				n := startTestNode(t, cfg)
				out, err := bcnCommand(t, n, "plugin", "search", "--registry", name, "echo")
				if err != nil {
					t.Fatalf("search --registry %s: %v", name, err)
				}
				if searchHits.Load() != 1 {
					t.Fatalf("searchHits = %d, want 1", searchHits.Load())
				}
				wantLabel := name + ":team/echo"
				if !strings.Contains(out, wantLabel) {
					t.Fatalf("search output missing %q: %q", wantLabel, out)
				}
				if _, err := bcnCommand(t, n, "plugin", "install", wantLabel); err != nil {
					t.Fatalf("install %s: %v", wantLabel, err)
				}
				got, err := n.plugins().Get("echo")
				if err != nil || got.Version != "2.0.0" || got.Registry != name {
					t.Fatalf("installed = %+v err=%v, want 2.0.0 from %s", got.Receipt, err, name)
				}
			})
		}
	})
}

func TestResolveVersion(t *testing.T) {
	orig := version
	t.Cleanup(func() { version = orig })

	version = "0.6.0-rc.1"
	if got := resolveVersion(); got != "0.6.0-rc.1" {
		t.Fatalf("resolveVersion() with ldflags = %q, want 0.6.0-rc.1", got)
	}
	version = "dev"
	if got := resolveVersion(); got == "" {
		t.Fatal("resolveVersion() returned empty string")
	}
}

func TestRemotePluginsConcurrentRemoveDoesNotResurrect(t *testing.T) {
	dir := t.TempDir()
	out := filepath.Join(dir, "started")
	demoPath := filepath.Join(dir, "demo.zip")
	f, err := os.Create(demoPath)
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(f)
	for name, body := range map[string]string{
		"plugin.toml": fmt.Sprintf("name = \"demo\"\nversion = \"1.0.0\"\nkind = \"starlink\"\nmain = \"main.lua\"\n[permissions]\nfs_write = [%q]\n[options.server]\ntype = \"string\"\n", dir),
		"main.lua":    fmt.Sprintf("local bcn = require \"bcn\"\nlocal fs = require \"bcn.fs\"\nbcn.start({ start = function(opts) fs.write(%q, opts.server); return true end })\n", out),
		"data.bin":    strings.Repeat("a", 8<<20),
	} {
		w, err := zw.CreateHeader(&zip.FileHeader{Name: name, Method: zip.Store})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	echoPath := pluginZip(t, dir, "1.0.0", "")

	n := startTestNode(t, "")
	for i := range 3 {
		for _, p := range []string{demoPath, echoPath} {
			if _, err := bcnCommand(t, n, "plugin", "install", p, "--approve"); err != nil {
				t.Fatalf("round %d install %s: %v", i, p, err)
			}
		}
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		errCh := make(chan error, 2)
		remove := func(name string) {
			v, err := n.remote(ctx, "plugins", "remove", name)
			if err == nil && v.(map[string]any)["removed"] != true {
				err = fmt.Errorf("remove %s = %#v", name, v)
			}
			errCh <- err
		}
		echoReceipt := filepath.Join(n.home, "plugins", "echo", "receipt.json")
		go remove("echo")
		// Wait until the first remove drops echo's receipt so remove("demo") overlaps
		// with the first call's Plugins() scan of demo's 8 MiB archive.
		for ctx.Err() == nil {
			if _, statErr := os.Stat(echoReceipt); os.IsNotExist(statErr) {
				break
			}
			time.Sleep(time.Millisecond)
		}
		remove("demo")
		for range 2 {
			if err := <-errCh; err != nil {
				cancel()
				t.Fatalf("round %d remove: %v", i, err)
			}
		}
		listRaw, err := n.remote(ctx, "plugins", "list")
		cancel()
		if err != nil || len(listRaw.([]any)) != 0 {
			t.Fatalf("round %d list = %#v err=%v, want empty", i, listRaw, err)
		}
		if _, err := n.remote(t.Context(), "plugin-configuration", "set", "starlink", "demo", `{"server":"trial"}`); err == nil {
			t.Fatalf("round %d: removed plugin demo remained active after concurrent remove", i)
		}
		if data, statErr := os.ReadFile(out); !os.IsNotExist(statErr) {
			t.Fatalf("round %d: removed plugin demo ran start and wrote %q (err=%v)", i, string(data), statErr)
		}
	}
}
