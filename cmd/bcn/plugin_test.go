package main

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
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

func TestDuplicateRunDoesNotPruneActiveAssets(t *testing.T) {
	t.Setenv("NO_COLOR", "1")
	home, err := os.MkdirTemp("", "bcn")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = plugin.RemoveReadOnlyTree(filepath.Join(home, "plugins"))
		_ = os.RemoveAll(home)
	})
	n := &node{home: home}
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- run(ctx, n) }()
	stopNode := func() {
		cancel()
		<-stopped
	}
	stoppedOnce := false
	t.Cleanup(func() {
		if !stoppedOnce {
			stopNode()
		}
	})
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
	writeAssetZip := func(version, body string) string {
		var buf bytes.Buffer
		w := zip.NewWriter(&buf)
		for name, data := range map[string]string{
			"plugin.toml":     "name = \"assetp\"\nversion = \"" + version + "\"\nkind = \"harness\"\nmain = \"main.lua\"\n[permissions]\nassets = [\"assets/note.txt\"]\n",
			"main.lua":        "local bcn = require \"bcn\"\nbcn.start({})\n",
			"assets/note.txt": body,
		} {
			f, _ := w.Create(name)
			_, _ = f.Write([]byte(data))
		}
		_ = w.Close()
		p := filepath.Join(dir, "assetp-"+version+".zip")
		if err := os.WriteFile(p, buf.Bytes(), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}

	if _, err := bcnCommand(t, n, "plugin", "install", writeAssetZip("1.0.0", "first\n"), "--approve"); err != nil {
		t.Fatalf("install v1: %v", err)
	}
	r1, err := n.plugins().Get("assetp")
	if err != nil {
		t.Fatalf("Get v1: %v", err)
	}
	oldZip := filepath.Join(home, "plugins", "assetp", r1.SHA256+".zip")
	oldAssets := filepath.Join(home, "plugins", "assetp", r1.SHA256+".assets")
	if _, err := os.Stat(oldAssets); err != nil {
		t.Fatalf("v1 assets dir missing: %v", err)
	}

	// Upgrade to v2 and approve: v1's zip and assets dir remain on disk for running instances.
	if _, err := bcnCommand(t, n, "plugin", "install", writeAssetZip("2.0.0", "second\n")); err != nil {
		t.Fatalf("install v2: %v", err)
	}
	if _, err := bcnCommand(t, n, "plugin", "approve", "assetp"); err != nil {
		t.Fatalf("approve v2: %v", err)
	}
	if _, err := os.Stat(oldAssets); err != nil {
		t.Fatalf("v1 assets dir should still exist after hot upgrade: %v", err)
	}

	// Starting a second node against the same home must fail before pruning old v1 files.
	dupErr := run(t.Context(), &node{home: home})
	if dupErr == nil {
		t.Fatal("duplicate run succeeded, want failure")
	}
	if _, err := os.Stat(oldZip); err != nil {
		t.Fatalf("duplicate run deleted old zip: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(oldAssets, "assets", "note.txt")); err != nil || string(got) != "first\n" {
		t.Fatalf("duplicate run disturbed old assets dir: %q %v", got, err)
	}

	// After the first node exits cleanly, the next exclusive run prunes v1's zip and assets.
	stopNode()
	stoppedOnce = true
	ctx2, cancel2 := context.WithCancel(t.Context())
	stopped2 := make(chan error, 1)
	go func() { stopped2 <- run(ctx2, n) }()
	t.Cleanup(func() { cancel2(); <-stopped2 })
	deadline2 := time.Now().Add(10 * time.Second)
	for {
		if _, err := n.remote(t.Context(), "agent-configuration", "list"); err == nil {
			break
		}
		if time.Now().After(deadline2) {
			t.Fatal("restarted node did not come up")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if _, err := os.Stat(oldZip); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("old zip should be pruned on clean restart, stat err = %v", err)
	}
	if _, err := os.Stat(oldAssets); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("old assets dir should be pruned on clean restart, stat err = %v", err)
	}
}
