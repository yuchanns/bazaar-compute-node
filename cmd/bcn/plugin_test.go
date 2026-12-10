package main

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/plugins"
	cmdver "github.com/yuchanns/bazaar-compute-node/cmd/internal/version"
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

func makeZipBytes(t *testing.T, files map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := zip.NewWriter(&buf)
	for f, body := range files {
		entry, err := w.Create(f)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := entry.Write([]byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func seedInstalledPlugin(t *testing.T, store plugins.Store, r plugins.Receipt, files map[string]string) {
	t.Helper()
	data := makeZipBytes(t, files)
	sum := sha256.Sum256(data)
	r.SHA256 = hex.EncodeToString(sum[:])
	dir := filepath.Join(store.Dir, r.Name)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, r.SHA256+".zip"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "receipt.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestCLIVersionIsNeverBareDev(t *testing.T) {
	if version == "" || version == "dev" {
		t.Fatalf("CLI version = %q, must not be empty or bare dev", version)
	}
	if got := cmdver.Resolve("v0.5.0-alpha.9"); got != "0.5.0-alpha.9" {
		t.Fatalf("cmdver.Resolve(v0.5.0-alpha.9) = %q", got)
	}
	if got := cmdver.Resolve(""); got == "" || got == "dev" {
		t.Fatalf("cmdver.Resolve(\"\") = %q", got)
	}
}

func TestPluginCLICompatibilityInstallListShowInspectAndRuntimeIsolation(t *testing.T) {
	t.Setenv("NO_COLOR", "1")
	t.Setenv("LANG", "en_US.UTF-8")
	t.Setenv("LC_ALL", "en_US.UTF-8")
	home, err := os.MkdirTemp("", "bcn")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	n := &node{home: home}
	dir := t.TempDir()

	// 1. Install rejects incompatible plugin before permission prompts (even without --approve).
	incompatZip := filepath.Join(dir, "future-harness.zip")
	incompatFiles := map[string]string{
		"plugin.toml": `
name = "future-harness"
version = "2.0.0"
kind = "harness"
api_version = 1
min_bcn_version = "99.0.0"
description = "Future harness"
future_field = "ignored-in-phase-1"
main = "main.lua"
[permissions]
exec = ["future"]
`,
		"main.lua": "local bcn = require 'bcn'\nbcn.start({})\n",
	}
	if err := os.WriteFile(incompatZip, makeZipBytes(t, incompatFiles), 0o600); err != nil {
		t.Fatal(err)
	}
	if out, err := bcnCommand(t, n, "plugin", "install", incompatZip); !errors.Is(err, bcn.ErrIncompatible) || strings.Contains(out, "It asks to") {
		t.Fatalf("install incompatible = out:%q err:%v, want ErrIncompatible without permission prompt", out, err)
	}

	// 2. Install rejects package with Lua syntax error before permission prompts.
	badLuaZip := filepath.Join(dir, "bad-lua.zip")
	if err := os.WriteFile(badLuaZip, makeZipBytes(t, map[string]string{
		"plugin.toml": "name = \"badlua\"\nversion = \"1.0.0\"\nkind = \"channel\"\nmain = \"main.lua\"\n",
		"main.lua":    "function broken( end",
	}), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := bcnCommand(t, n, "plugin", "install", badLuaZip, "--approve"); err == nil {
		t.Fatal("install accepted plugin with Lua syntax error")
	}

	// 3. Install a compatible channel plugin and seed an already-installed incompatible harness.
	goodZip := filepath.Join(dir, "good-chan.zip")
	if err := os.WriteFile(goodZip, makeZipBytes(t, map[string]string{
		"plugin.toml": `
name = "good-chan"
version = "1.0.0"
kind = "channel"
api_version = 1
min_bcn_version = "0.5.0-alpha.9"
description = "Good channel"
main = "main.lua"
`,
		"main.lua": "local bcn = require 'bcn'\nbcn.start({})\n",
	}), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := bcnCommand(t, n, "plugin", "install", goodZip, "--approve"); err != nil {
		t.Fatalf("install good-chan: %v", err)
	}
	seedInstalledPlugin(t, n.plugins(), plugins.Receipt{
		Name:    "future-harness",
		Version: "2.0.0",
		Kind:    bcn.KindHarness,
		Source:  "github.com/o/future-harness",
	}, incompatFiles)

	// 4. `bcn plugin list` shows incompatible reason in State column.
	listOut, err := bcnCommand(t, n, "plugin", "list")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if !strings.Contains(listOut, "incompatible: requires BCN >= 99.0.0") || !strings.Contains(listOut, "good-chan") {
		t.Fatalf("list output = %q", listOut)
	}

	// 5. `bcn plugin show` displays API version, Min BCN version, and Compatibility for both.
	showGood, err := bcnCommand(t, n, "plugin", "show", "good-chan")
	if err != nil {
		t.Fatalf("show good-chan: %v", err)
	}
	if !strings.Contains(showGood, "API version: 1") || !strings.Contains(showGood, "Min BCN version: 0.5.0-alpha.9") || !strings.Contains(showGood, "Compatibility: compatible") {
		t.Fatalf("show good-chan = %q", showGood)
	}
	showBad, err := bcnCommand(t, n, "plugin", "show", "future-harness")
	if err != nil {
		t.Fatalf("show future-harness: %v", err)
	}
	if !strings.Contains(showBad, "API version: 1") || !strings.Contains(showBad, "Min BCN version: 99.0.0") || !strings.Contains(showBad, "Compatibility: incompatible (requires BCN >= 99.0.0") {
		t.Fatalf("show future-harness = %q", showBad)
	}

	// 6. `bcn run` boots cleanly with the incompatible plugin isolated, serves `plugins.inspect`,
	// omits it from `plugins.providers`, and reports structured incompatibility in `agent-configuration.inspect`.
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
			t.Fatal("node did not come up with incompatible installed plugin")
		}
		time.Sleep(50 * time.Millisecond)
	}

	rawProv, err := n.remote(t.Context(), "plugins", "providers")
	if err != nil {
		t.Fatalf("plugins.providers: %v", err)
	}
	provMap := rawProv.(map[string]any)
	if len(provMap["channel"].([]any)) != 1 || len(provMap["harness"].([]any)) != 0 {
		t.Fatalf("providers = %#v, want only compatible channel", provMap)
	}

	rawInsp, err := n.remote(t.Context(), "plugins", "inspect")
	if err != nil {
		t.Fatalf("plugins.inspect: %v", err)
	}
	inspMap := rawInsp.(map[string]any)
	if inspMap["host_version"] != bcn.Version {
		t.Fatalf("inspect host_version = %#v, want %q", inspMap["host_version"], bcn.Version)
	}
	inspPlugins := inspMap["plugins"].([]any)
	if len(inspPlugins) != 2 {
		t.Fatalf("inspect plugins = %#v, want 2", inspPlugins)
	}
	byName := map[string]map[string]any{}
	for _, entry := range inspPlugins {
		em := entry.(map[string]any)
		byName[em["name"].(string)] = em
	}
	badCompat := byName["future-harness"]["compatibility"].(map[string]any)
	if badCompat["compatible"] != false || badCompat["code"] != string(bcn.PluginCompatibilityBCNVersion) || badCompat["required_version"] != "99.0.0" {
		t.Fatalf("plugins.inspect future-harness compat = %#v", badCompat)
	}

	rawHarnessInsp, err := n.remote(t.Context(), "agent-configuration", "inspect", "future-harness")
	if err != nil {
		t.Fatalf("agent-configuration.inspect(future-harness): %v", err)
	}
	hInsp := rawHarnessInsp.(map[string]any)
	if hInsp["available"] != false || hInsp["compatible"] != false || hInsp["version"] != "2.0.0" {
		t.Fatalf("agent-configuration.inspect = %#v", hInsp)
	}
	if errStr, _ := hInsp["error"].(string); !strings.Contains(errStr, "99.0.0") {
		t.Fatalf("agent-configuration.inspect error = %q", errStr)
	}
}

func TestPluginUpdateSkipsIncompatibleAndUpdatesOthers(t *testing.T) {
	t.Setenv("NO_COLOR", "1")
	home := t.TempDir()
	n := &node{home: home}

	alphaV1 := map[string]string{
		"plugin.toml": "name = \"alpha\"\nversion = \"1.0.0\"\nkind = \"channel\"\nmain = \"main.lua\"\n",
		"main.lua":    "return true",
	}
	alphaV2Incompat := makeZipBytes(t, map[string]string{
		"plugin.toml": "name = \"alpha\"\nversion = \"2.0.0\"\nkind = \"channel\"\napi_version = 1\nmin_bcn_version = \"99.0.0\"\nmain = \"main.lua\"\n",
		"main.lua":    "return true",
	})
	betaV1 := map[string]string{
		"plugin.toml": "name = \"beta\"\nversion = \"1.0.0\"\nkind = \"channel\"\nmain = \"main.lua\"\n",
		"main.lua":    "return true",
	}
	betaV2Compat := makeZipBytes(t, map[string]string{
		"plugin.toml": "name = \"beta\"\nversion = \"1.1.0\"\nkind = \"channel\"\napi_version = 1\nmin_bcn_version = \"0.5.0-alpha.9\"\nmain = \"main.lua\"\n",
		"main.lua":    "return true",
	})

	seedInstalledPlugin(t, n.plugins(), plugins.Receipt{
		Name: "alpha", Version: "1.0.0", Kind: bcn.KindChannel, Source: "github.com/o/plugin-alpha",
	}, alphaV1)
	seedInstalledPlugin(t, n.plugins(), plugins.Receipt{
		Name: "beta", Version: "1.0.0", Kind: bcn.KindChannel, Source: "github.com/o/plugin-beta",
	}, betaV1)

	digestOf := func(b []byte) string {
		s := sha256.Sum256(b)
		return "sha256:" + hex.EncodeToString(s[:])
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/o/plugin-alpha/releases":
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `[{"tag_name":"v2.0.0","draft":false,"prerelease":false,"assets":[{"id":1,"name":"plugin.zip","digest":%q}]}]`, digestOf(alphaV2Incompat))
		case "/repos/o/plugin-alpha/releases/assets/1":
			_, _ = w.Write(alphaV2Incompat)
		case "/repos/o/plugin-beta/releases":
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `[{"tag_name":"v1.1.0","draft":false,"prerelease":false,"assets":[{"id":2,"name":"plugin.zip","digest":%q}]}]`, digestOf(betaV2Compat))
		case "/repos/o/plugin-beta/releases/assets/2":
			_, _ = w.Write(betaV2Compat)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	var stderr bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetContext(t.Context())
	cmd.SetErr(&stderr)
	cmd.SetOut(&stderr)
	gh := plugins.GitHub{API: srv.URL, Client: srv.Client()}
	install := func(_ *cobra.Command, pkg *plugins.Package, source string) error {
		_, err := n.plugins().Install(pkg, source, true)
		return err
	}
	if err := updatePlugins(cmd, n, gh, nil, false, install); err != nil {
		t.Fatalf("updatePlugins: %v", err)
	}
	if !strings.Contains(stderr.String(), "Skipped alpha 2.0.0") || !strings.Contains(stderr.String(), "keeping 1.0.0") {
		t.Fatalf("update stderr = %q, want skip message for alpha", stderr.String())
	}
	if strings.Contains(stderr.String(), "Plugins are up to date") {
		t.Fatalf("update stderr unexpectedly printed up to date: %q", stderr.String())
	}
	gotAlpha, err := n.plugins().Get("alpha")
	if err != nil || gotAlpha.Version != "1.0.0" {
		t.Fatalf("alpha after update = %+v err=%v, want preserved 1.0.0", gotAlpha, err)
	}
	gotBeta, err := n.plugins().Get("beta")
	if err != nil || gotBeta.Version != "1.1.0" {
		t.Fatalf("beta after update = %+v err=%v, want upgraded 1.1.0", gotBeta, err)
	}
}
