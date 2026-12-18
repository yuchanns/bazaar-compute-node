package plugins

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	bcn "github.com/yuchanns/bazaar-compute-node"
)

func zipped(t *testing.T, files map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := zip.NewWriter(&buf)
	for name, body := range files {
		f, err := w.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		f.Write([]byte(body))
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// open stages files as a package in store and ensures its stage lock is released before TempDir cleanup.
func open(t *testing.T, store Store, files map[string]string) (*Package, error) {
	t.Helper()
	pkg, err := store.Stage(bytes.NewReader(zipped(t, files)))
	if err == nil {
		t.Cleanup(func() { store.Discard(pkg) })
	}
	return pkg, err
}

func manifest(version, permissions string) string {
	return "name = \"echo\"\nversion = \"" + version + "\"\nkind = \"harness\"\nmain = \"main.lua\"\n" + permissions
}

func TestOpenChecksTheManifestAndLayout(t *testing.T) {
	scratch := Store{Dir: t.TempDir()}
	pkg, err := open(t, scratch, map[string]string{
		"plugin.toml": manifest("1.0.0", "[permissions]\nexec = [\"codex\"]\nnetwork = [\"api.openai.com\"]\n[options.model]\ntype = \"string\"\nrequired = true\n"),
		"main.lua":    "return",
	})
	if err != nil {
		t.Fatal(err)
	}
	if pkg.Manifest.Permissions.Exec[0] != "codex" || !pkg.Manifest.Options["model"].Required {
		t.Fatalf("manifest = %+v", pkg.Manifest)
	}
	for name, files := range map[string]map[string]string{
		"env not an option": {"plugin.toml": manifest("1.0.0", "[permissions]\nenv = [\"token\"]\n"), "main.lua": ""},
		"channel exec":      {"plugin.toml": strings.Replace(manifest("1.0.0", "[permissions]\nexec = [\"sh\"]\n"), "harness", "channel", 1), "main.lua": ""},
		"exec path":         {"plugin.toml": manifest("1.0.0", "[permissions]\nexec = [\"/bin/sh\"]\n"), "main.lua": ""},
		"harness attaches":  {"plugin.toml": manifest("1.0.0", "[permissions]\nattachments = true\n"), "main.lua": ""},
		"no main":           {"plugin.toml": manifest("1.0.0", "")},
		"bad version":       {"plugin.toml": manifest("1.0", ""), "main.lua": ""},
		"outside":           {"plugin.toml": manifest("1.0.0", ""), "main.lua": "", "../x.lua": ""},
		"twice":             {"plugin.toml": manifest("1.0.0", ""), "main.lua": "", "Main.lua": ""},
		"nested manifest":   {"echo/plugin.toml": manifest("1.0.0", ""), "echo/main.lua": ""},
	} {
		if _, err := open(t, scratch, files); err == nil {
			t.Errorf("%s: opened", name)
		}
	}
}

func TestStoreApprovesWideningUpgrades(t *testing.T) {
	store := Store{Dir: t.TempDir()}
	v1 := map[string]string{"plugin.toml": manifest("1.0.0", "[permissions]\nexec = [\"codex\"]\n"), "main.lua": ""}
	staged, _ := open(t, store, v1)
	if _, err := store.Install(staged, "github.com/o/echo", false); err == nil {
		t.Fatal("installed without approval")
	}
	// Install takes what it is given, installed or not
	if entries, _ := os.ReadDir(filepath.Join(store.Dir, ".staging")); len(entries) != 0 {
		t.Fatalf("staging kept %v", entries)
	}
	staged, _ = open(t, store, v1)
	if _, err := store.Install(staged, "github.com/o/echo", true); err != nil {
		t.Fatal(err)
	}
	same, _ := open(t, store, map[string]string{"plugin.toml": manifest("1.1.0", "[permissions]\nexec = [\"codex\"]\n"), "main.lua": "-- 1.1"})
	if r, err := store.Install(same, "github.com/o/echo", false); err != nil || r.Pending != nil || r.Version != "1.1.0" {
		t.Fatalf("upgrade asking for nothing new = %+v %v", r, err)
	}
	wider, _ := open(t, store, map[string]string{"plugin.toml": manifest("2.0.0", "[permissions]\nexec = [\"codex\", \"git\"]\n"), "main.lua": "-- 2"})
	r, err := store.Install(wider, "github.com/o/echo", false)
	if err != nil || r.Pending == nil || r.Version != "1.1.0" {
		t.Fatalf("widening upgrade = %+v %v", r, err)
	}
	if added := r.Approved.Added(r.Pending.Permissions); len(added.Exec) != 1 || added.Exec[0] != "git" {
		t.Fatalf("added = %+v", added)
	}
	if _, err := store.Install(wider, "github.com/someone/echo", true); err == nil {
		t.Fatal("another source took the name")
	}
	if r, err := store.Approve("echo"); err != nil || r.Version != "2.0.0" || r.Pending != nil {
		t.Fatalf("approve = %+v %v", r, err)
	}
	if err := store.Prune(); err != nil {
		t.Fatal(err)
	}
	if entries, _ := os.ReadDir(filepath.Join(store.Dir, "echo")); len(entries) != 2 {
		t.Fatalf("after prune: %v", entries)
	}
	plugins, skipped, err := store.Plugins()
	if err != nil || len(plugins) != 1 || len(skipped) != 0 {
		t.Fatalf("plugins = %v skipped = %v err = %v", plugins, skipped, err)
	}
	if _, ok := plugins[0].(bcn.Granter); !ok {
		t.Fatal("an installed plugin runs unchecked")
	}

	current, _ := store.Get("echo")
	os.WriteFile(store.file("echo", current.SHA256), zipped(t, map[string]string{"plugin.toml": manifest("2.0.0", ""), "main.lua": ""}), 0o600)
	if _, err := store.Get("echo"); err == nil {
		t.Fatal("a replaced plugin.zip was trusted")
	}
}

func TestGrantFollowsApprovedPermissions(t *testing.T) {
	// the node asks with links resolved
	workspace, _ := filepath.EvalSymlinks(t.TempDir())
	extra, _ := filepath.EvalSymlinks(t.TempDir())
	extraWrite, _ := filepath.EvalSymlinks(t.TempDir())
	g := grant{name: "echo", kind: bcn.KindHarness, workspace: workspace, approved: Permissions{
		Network: []string{"api.example.com", "*.feishu.cn"}, PrivateHosts: []string{"bazaar.lan"},
		Exec: []string{"codex"}, FSRead: []string{extra}, FSWrite: []string{extraWrite}, Env: []string{"token"},
	}}
	addr := func(s string) netip.AddrPort { return netip.MustParseAddrPort(s) }
	writeErr := func(p string) error { _, err := g.Write(p); return err }
	allowed := map[string]error{
		"dial api":        g.Dial(bcn.Endpoint{Host: "api.example.com", Addr: addr("93.184.216.34:443")}),
		"dial wildcard":   g.Dial(bcn.Endpoint{Host: "open.feishu.cn", Addr: addr("1.2.3.4:443")}),
		"dial private":    g.Dial(bcn.Endpoint{Host: "bazaar.lan", Addr: addr("10.9.60.4:443")}),
		"exec":            g.Exec(bcn.Command{Name: "codex"}),
		"env":             g.Env("token"),
		"read workspace":  g.Read(filepath.Join(workspace, "a.txt")),
		"read extra":      g.Read(filepath.Join(extra, "sessions", "x")),
		"write workspace": writeErr(filepath.Join(workspace, "out.txt")),
		"write extra":     writeErr(filepath.Join(extraWrite, "cache", "y")),
		"module":          g.Module("bcn.process"),
		"protobuf":        g.Module("bcn.protobuf"),
	}
	for name, err := range allowed {
		if err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	refused := map[string]error{
		"dial other":      g.Dial(bcn.Endpoint{Host: "evil.com", Addr: addr("1.2.3.4:443")}),
		"dial deep":       g.Dial(bcn.Endpoint{Host: "a.b.feishu.cn", Addr: addr("1.2.3.4:443")}),
		"dial inward":     g.Dial(bcn.Endpoint{Host: "api.example.com", Addr: addr("127.0.0.1:443")}),
		"exec other":      g.Exec(bcn.Command{Name: "sh"}),
		"env other":       g.Env("secret"),
		"read elsewhere":  g.Read(filepath.Join(filepath.Dir(workspace), "other")),
		"read write-only": g.Read(filepath.Join(extraWrite, "cache", "y")),
		"write elsewhere": writeErr(filepath.Join(filepath.Dir(workspace), "other")),
		"write read-only": writeErr(filepath.Join(extra, "sessions", "x")),
		"module":          g.Module("bcn.attachments"),
		"call":            g.Call("node", "upgrade"),
	}
	for name, err := range refused {
		if err == nil {
			t.Errorf("%s: allowed", name)
		}
	}

	// Wildcard network allows any public host while still refusing private/loopback addresses;
	// wildcard private_hosts additionally permits private/loopback addresses.
	pubWild := grant{name: "starlink", kind: bcn.KindStarlink, approved: Permissions{Network: []string{"*"}}}
	if err := pubWild.Dial(bcn.Endpoint{Host: "bazaar.example.com", Addr: addr("93.184.216.34:443")}); err != nil {
		t.Errorf("wildcard network refused public host: %v", err)
	}
	if err := pubWild.Dial(bcn.Endpoint{Host: "127.0.0.1", Addr: addr("127.0.0.1:8080")}); err == nil {
		t.Errorf("wildcard network allowed loopback without private_hosts")
	}
	privWild := grant{name: "starlink", kind: bcn.KindStarlink, approved: Permissions{Network: []string{"*"}, PrivateHosts: []string{"*"}}}
	if err := privWild.Dial(bcn.Endpoint{Host: "127.0.0.1", Addr: addr("127.0.0.1:8080")}); err != nil {
		t.Errorf("wildcard private_hosts refused loopback: %v", err)
	}
}

func TestSearchFindsTaggedRepositories(t *testing.T) {
	if os.Getenv("GITHUB_TOKEN") == "" {
		t.Fatal("GITHUB_TOKEN is required to search GitHub")
	}
	if _, err := (GitHub{}).Search(t.Context(), ""); err != nil {
		t.Fatal(err)
	}
	if repo, ok := ParseRepository("https://GitHub.com/open-bazaar/contrib-telegram.git"); !ok || repo != "open-bazaar/contrib-telegram" {
		t.Fatalf("repository = %q %v", repo, ok)
	}
}

func TestRemoveRetainsArchiveUntilPrune(t *testing.T) {
	store := Store{Dir: t.TempDir()}
	files := map[string]string{
		"plugin.toml":     manifest("1.0.0", ""),
		"main.lua":        "return",
		"lib/cleanup.lua": "return 'clean'",
	}
	staged, err := open(t, store, files)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Install(staged, "local", true); err != nil {
		t.Fatal(err)
	}
	running, err := store.Get("echo")
	if err != nil {
		t.Fatal(err)
	}

	if err := store.Remove("echo"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Get("echo"); !errors.Is(err, ErrNotInstalled) {
		t.Fatalf("Get after Remove = %v, want ErrNotInstalled", err)
	}
	if list, err := store.List(); err != nil || len(list) != 0 {
		t.Fatalf("List after Remove = %v %v", list, err)
	}
	if err := store.Remove("echo"); !errors.Is(err, ErrNotInstalled) {
		t.Fatalf("second Remove = %v, want ErrNotInstalled", err)
	}

	// A running instance must still be able to lazy-require files while shutting down.
	data, err := fs.ReadFile(running.Package.Files, "lib/cleanup.lua")
	if err != nil || string(data) != "return 'clean'" {
		t.Fatalf("ReadFile after Remove = %q %v", data, err)
	}

	// Reinstalling the same package before Prune succeeds cleanly.
	reinstall, err := open(t, store, files)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Install(reinstall, "local", true); err != nil {
		t.Fatalf("reinstall before Prune = %v", err)
	}
	if err := store.Remove("echo"); err != nil {
		t.Fatal(err)
	}

	// Prune removes the uninstalled plugin directory and retained archive.
	if err := store.Prune(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(store.dir("echo")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("dir after Prune = %v, want ErrNotExist", err)
	}
}

func TestStorePrunePreservesActiveStageAndConcurrentMutations(t *testing.T) {
	store := Store{Dir: t.TempDir()}
	files := map[string]string{
		"plugin.toml": manifest("1.0.0", "permissions = { network = [\"example.com\"] }\n"),
		"main.lua":    "return",
	}

	// Stage an active package and create an abandoned unlocked staging file alongside it.
	active, err := open(t, store, files)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Discard(active)
	staleZip := filepath.Join(store.Dir, ".staging", "abandoned.zip")
	if err := os.WriteFile(staleZip, []byte("junk"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(staleZip+".lock", nil, 0o600); err != nil {
		t.Fatal(err)
	}

	if err := store.Prune(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(staleZip); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("abandoned staging file should be removed by Prune, err=%v", err)
	}
	if _, err := os.Stat(active.path); err != nil {
		t.Fatalf("active locked staging file was removed by Prune: %v", err)
	}
	if _, err := store.Install(active, "local", true); err != nil {
		t.Fatalf("Install active stage after Prune: %v", err)
	}

	// Concurrent Install and Prune mutations must serialize cleanly without colliding on
	// receipt temp files or deleting actively staged packages.
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for range 4 {
				if idx%2 == 0 {
					pkg, err := store.Stage(bytes.NewReader(zipped(t, files)))
					if err != nil {
						errs <- err
						return
					}
					if _, err := store.Install(pkg, "local", true); err != nil {
						errs <- err
						return
					}
				} else {
					if err := store.Prune(); err != nil {
						errs <- err
						return
					}
				}
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent store mutation failed: %v", err)
	}

	list, err := store.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 || list[0].Package.Manifest.Name != "echo" {
		t.Fatalf("List after concurrent mutations = %+v", list)
	}
}

func TestGitHubResolveAndDownload(t *testing.T) {
	pkgBytes := zipped(t, map[string]string{
		"plugin.toml": manifest("1.2.0", ""),
		"main.lua":    "return",
	})
	sum := sha256.Sum256(pkgBytes)
	digest := "sha256:" + hex.EncodeToString(sum[:])

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/search/repositories":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"items":[{"full_name":"open-bazaar/plugin-echo","description":"echo","stargazers_count":5}]}`))
		case "/repos/open-bazaar/plugin-echo/releases":
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `[
				{"tag_name":"v1.2.0","draft":false,"prerelease":false,"assets":[{"id":10,"name":"plugin.zip","digest":%q}]},
				{"tag_name":"v1.3.0-rc.1","draft":false,"prerelease":true,"assets":[{"id":11,"name":"plugin.zip","digest":%q}]}
			]`, digest, digest)
		case "/repos/open-bazaar/plugin-echo/releases/assets/10":
			_, _ = w.Write(pkgBytes)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	gh := GitHub{API: srv.URL, Client: srv.Client()}
	repos, err := gh.Search(t.Context(), "echo")
	if err != nil || len(repos) != 1 || repos[0].FullName != "open-bazaar/plugin-echo" {
		t.Fatalf("Search = %+v err=%v", repos, err)
	}
	rel, err := gh.Resolve(t.Context(), "open-bazaar/plugin-echo", "", false)
	if err != nil || rel.Version() != "1.2.0" {
		t.Fatalf("Resolve(stable) = %+v err=%v", rel, err)
	}
	preRel, err := gh.Resolve(t.Context(), "open-bazaar/plugin-echo", "", true)
	if err != nil || preRel.Version() != "1.3.0-rc.1" {
		t.Fatalf("Resolve(pre) = %+v err=%v", preRel, err)
	}
	store := Store{Dir: t.TempDir()}
	pkg, err := gh.Download(t.Context(), rel, store)
	if err != nil || pkg.Manifest.Version != "1.2.0" {
		t.Fatalf("Download = %+v err=%v", pkg, err)
	}
	store.Discard(pkg)
	if _, err := gh.Download(t.Context(), Release{Tag: "v1.2.0", Assets: []ReleaseAsset{{Name: Asset}}}, store); err == nil {
		t.Fatal("Download with missing repo/asset ID unexpectedly succeeded")
	}
}

func TestStoreProvidersReturnsLocalizedChannelsAndHarnesses(t *testing.T) {
	store := Store{Dir: filepath.Join(t.TempDir(), "plugins")}

	empty, err := store.Providers("en")
	if err != nil {
		t.Fatalf("empty Providers: %v", err)
	}
	rawEmpty, err := json.Marshal(empty)
	if err != nil {
		t.Fatal(err)
	}
	if string(rawEmpty) != `{"channel":[],"harness":[]}` {
		t.Fatalf("empty Providers JSON = %s, want {\"channel\":[],\"harness\":[]}", rawEmpty)
	}

	installPkg := func(files map[string]string, source string) {
		t.Helper()
		pkg, err := open(t, store, files)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.Install(pkg, source, true); err != nil {
			t.Fatal(err)
		}
	}

	installPkg(map[string]string{
		"plugin.toml": `
name = "demo-chan"
version = "1.0.0"
kind = "channel"
main = "main.lua"
description = "Demo channel EN"

[locales]
en = "locales/en.json"
zh-CN = "locales/zh-CN.json"

[permissions]
env = ["token"]

[options.token]
type = "string"
write_only = true
description = "Token EN"

[options.enabled]
type = "boolean"
default = false
description = "Enabled EN"

[options.region]
type = "string"
default = "feishu"
enum = ["feishu", "lark"]
`,
		"locales/en.json":    `{"plugin.description":"Demo channel EN","options.token.description":"Token EN"}`,
		"locales/zh-CN.json": `{"plugin.description":"演示通道","options.token.description":"令牌说明"}`,
		"main.lua":           "return",
	}, "github.com/o/demo-chan")

	installPkg(map[string]string{
		"plugin.toml": `
name = "demo-harness"
version = "2.0.0"
kind = "harness"
main = "main.lua"
description = "Demo harness"

[options.retries]
type = "integer"
default = 0
required = true
`,
		"main.lua": "return",
	}, "github.com/o/demo-harness")

	installPkg(map[string]string{
		"plugin.toml": `
name = "demo-starlink"
version = "1.0.0"
kind = "starlink"
main = "main.lua"
`,
		"main.lua": "return",
	}, "github.com/o/demo-starlink")

	installPkg(map[string]string{
		"plugin.toml": `
name = "demo-locale"
version = "1.0.0"
kind = "locale"

[locales]
zh-CN = "zh-CN.json"
`,
		"zh-CN.json": `{"k":"v"}`,
	}, "github.com/o/demo-locale")

	gotZH, err := store.Providers("zh-CN")
	if err != nil {
		t.Fatalf("Providers(zh-CN): %v", err)
	}
	if len(gotZH.Channel) != 1 || len(gotZH.Harness) != 1 {
		t.Fatalf("Providers counts = ch:%d h:%d, want 1/1", len(gotZH.Channel), len(gotZH.Harness))
	}
	ch := gotZH.Channel[0]
	if ch.Name != "demo-chan" || ch.Description != "演示通道" || ch.Options["token"].Description != "令牌说明" ||
		!ch.Options["token"].WriteOnly || len(ch.Env) != 1 || ch.Env[0] != "token" {
		t.Fatalf("channel provider = %+v", ch)
	}
	if ch.Options["enabled"].Default != false {
		t.Fatalf("boolean false default lost: %#v", ch.Options["enabled"])
	}
	h := gotZH.Harness[0]
	if h.Name != "demo-harness" || !h.Options["retries"].Required {
		t.Fatalf("harness provider = %+v", h)
	}
	// Verify JSON encoding keeps default=false and default=0.
	encoded, err := json.Marshal(gotZH)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(encoded), `"default":false`) || !strings.Contains(string(encoded), `"default":0`) {
		t.Fatalf("Providers JSON omitted falsy defaults: %s", encoded)
	}
}

func TestTwoPhaseManifestInspectAndCompatibility(t *testing.T) {
	// Future manifest with unknown keys reports protocol/version incompatibility instead of unknown key.
	futureAPI := []byte(`
name = "future-api"
version = "2.0.0"
kind = "channel"
api_version = 2
future_only_field = true
main = "main.lua"
`)
	m, compat, err := InspectManifest(futureAPI, "0.5.0-alpha.9")
	if err != nil {
		t.Fatalf("InspectManifest(futureAPI) unexpected error: %v", err)
	}
	if compat.Compatible || compat.Code != bcn.PluginCompatibilityProtocol {
		t.Fatalf("futureAPI compat = %+v, want protocol incompatibility", compat)
	}
	if m.Name != "future-api" || m.Version != "2.0.0" {
		t.Fatalf("futureAPI header manifest = %+v", m)
	}
	if _, err := ParseManifest(futureAPI); !errors.Is(err, bcn.ErrIncompatible) {
		t.Fatalf("ParseManifest(futureAPI) = %v, want ErrIncompatible", err)
	}

	futureBCN := []byte(`
name = "future-bcn"
version = "1.5.0"
kind = "harness"
api_version = 1
min_bcn_version = "99.0.0"
future_nested = { enabled = true }
main = "main.lua"
`)
	_, compat, err = InspectManifest(futureBCN, "0.5.0-alpha.9")
	if err != nil {
		t.Fatalf("InspectManifest(futureBCN) unexpected error: %v", err)
	}
	if compat.Compatible || compat.Code != bcn.PluginCompatibilityBCNVersion || compat.RequiredVersion != "99.0.0" {
		t.Fatalf("futureBCN compat = %+v, want bcn_version 99.0.0", compat)
	}

	// Compatible manifest with unknown key still fails strict Phase 2 decoding.
	badUnknown := []byte(`
name = "compat-unknown"
version = "1.0.0"
kind = "channel"
api_version = 1
min_bcn_version = "0.5.0-alpha.9"
unknown_key = true
main = "main.lua"
`)
	if _, _, err := InspectManifest(badUnknown, "0.5.0-alpha.9"); err == nil || !strings.Contains(err.Error(), "unknown key") {
		t.Fatalf("InspectManifest(badUnknown) = %v, want unknown key error", err)
	}

	// Explicitly invalid compatibility fields return invalid_manifest.
	badMin := []byte(`
name = "bad-min"
version = "1.0.0"
kind = "channel"
min_bcn_version = "v0.5.0"
main = "main.lua"
`)
	_, compat, err = InspectManifest(badMin, "0.5.0")
	if err != nil || compat.Compatible || compat.Code != bcn.PluginCompatibilityInvalidManifest {
		t.Fatalf("InspectManifest(badMin) = compat:%+v err:%v, want invalid_manifest", compat, err)
	}
}

func TestStageStreamsLuaCompileCheck(t *testing.T) {
	store := Store{Dir: t.TempDir()}

	// Valid multi-file Lua compiles without executing top-level code (error() would fail if executed).
	okPkg, err := open(t, store, map[string]string{
		"plugin.toml":    manifest("1.0.0", ""),
		"main.lua":       "local h = require 'lib.helper'\nerror('must not execute during compile')\nreturn h",
		"lib/helper.lua": "return { ok = true }",
		"README.txt":     "not lua %%% syntax",
	})
	if err != nil || !okPkg.Compatibility.Compatible {
		t.Fatalf("valid multi-file Lua failed Stage: pkg=%+v err=%v", okPkg, err)
	}

	// Syntax error in main.lua is rejected and leaves no staging artifacts behind.
	if _, err := store.Stage(bytes.NewReader(zipped(t, map[string]string{
		"plugin.toml": manifest("1.0.0", ""),
		"main.lua":    "function broken( end",
	}))); err == nil {
		t.Fatal("Stage accepted syntax error in main.lua")
	}

	// Syntax error in nested module is also caught by streaming compile check.
	if _, err := store.Stage(bytes.NewReader(zipped(t, map[string]string{
		"plugin.toml": manifest("1.0.0", ""),
		"main.lua":    "return true",
		"lib/bad.lua": "local x = [==[unterminated",
	}))); err == nil {
		t.Fatal("Stage accepted syntax error in lib/bad.lua")
	}

	// Binary Lua bytecode is rejected by moelua.CompileReader.
	if _, err := store.Stage(bytes.NewReader(zipped(t, map[string]string{
		"plugin.toml": manifest("1.0.0", ""),
		"main.lua":    "\x1bLua\x55\x00binary-chunk",
	}))); err == nil {
		t.Fatal("Stage accepted binary Lua bytecode")
	}

	// Rejections clean up their staging files (only okPkg remains until test cleanup).
	store.Discard(okPkg)
	if entries, _ := os.ReadDir(filepath.Join(store.Dir, ".staging")); len(entries) != 0 {
		t.Fatalf("staging left files after rejected Stage calls: %v", entries)
	}
}

func writeInstalledRaw(t *testing.T, store Store, r Receipt, files map[string]string) {
	t.Helper()
	data := zipped(t, files)
	sum := sha256.Sum256(data)
	r.SHA256 = hex.EncodeToString(sum[:])
	dir := store.dir(r.Name)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(store.file(r.Name, r.SHA256), data, 0o600); err != nil {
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

func TestStoreIsolatesIncompatibleInstalledPluginsAndGuardsInstallApprove(t *testing.T) {
	store := Store{Dir: filepath.Join(t.TempDir(), "plugins")}

	// 1. Install rejects an incompatible package and cleans up staging.
	incompatFiles := map[string]string{
		"plugin.toml": `
name = "future-plug"
version = "2.0.0"
kind = "harness"
api_version = 1
min_bcn_version = "99.0.0"
description = "Future harness"
future_flag = true
main = "main.lua"
`,
		"main.lua": "return true",
	}
	staged, err := store.Stage(bytes.NewReader(zipped(t, incompatFiles)))
	if err != nil {
		t.Fatalf("Stage(incompatible) = %v", err)
	}
	if staged.Compatibility.Compatible || staged.Compatibility.Code != bcn.PluginCompatibilityBCNVersion {
		t.Fatalf("staged compat = %+v", staged.Compatibility)
	}
	if _, err := store.Install(staged, "github.com/o/future-plug", true); !errors.Is(err, bcn.ErrIncompatible) {
		t.Fatalf("Install(incompatible) = %v, want ErrIncompatible", err)
	}
	if entries, _ := os.ReadDir(filepath.Join(store.Dir, ".staging")); len(entries) != 0 {
		t.Fatalf("staging kept files after rejected Install: %v", entries)
	}

	// 2. Install one compatible channel plugin normally, and seed an already-installed incompatible harness on disk.
	healthyPkg, err := open(t, store, map[string]string{
		"plugin.toml": `
name = "healthy-chan"
version = "1.0.0"
kind = "channel"
api_version = 1
min_bcn_version = "0.5.0-alpha.9"
description = "Healthy channel"
main = "main.lua"
`,
		"main.lua": "return true",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Install(healthyPkg, "github.com/o/healthy-chan", true); err != nil {
		t.Fatal(err)
	}
	writeInstalledRaw(t, store, Receipt{
		Name:    "future-plug",
		Version: "2.0.0",
		Kind:    bcn.KindHarness,
		Source:  "github.com/o/future-plug",
	}, incompatFiles)

	// Get, List, and Prune succeed without deadlocking.
	gotIncompat, err := store.Get("future-plug")
	if err != nil || gotIncompat.Package.Compatibility.Compatible {
		t.Fatalf("Get(future-plug) = %+v err=%v", gotIncompat, err)
	}
	if list, err := store.List(); err != nil || len(list) != 2 {
		t.Fatalf("List = %d err=%v, want 2", len(list), err)
	}
	if err := store.Prune(); err != nil {
		t.Fatalf("Prune with incompatible plugin failed: %v", err)
	}

	// Plugins isolates the incompatible plugin into an *bcn.IncompatiblePlugin marker and skipped slice.
	loaded, skipped, err := store.Plugins()
	if err != nil {
		t.Fatalf("Plugins: %v", err)
	}
	if len(loaded) != 2 || len(skipped) != 1 || skipped[0].Name != "future-plug" {
		t.Fatalf("Plugins = loaded:%d skipped:%+v", len(loaded), skipped)
	}
	foundMarker := false
	for _, p := range loaded {
		if m, ok := p.(*bcn.IncompatiblePlugin); ok && m.Name == "future-plug" && m.Compatibility.Code == bcn.PluginCompatibilityBCNVersion {
			foundMarker = true
		}
	}
	if !foundMarker {
		t.Fatalf("expected *bcn.IncompatiblePlugin marker for future-plug in %#v", loaded)
	}

	// Providers omits the incompatible harness while keeping the healthy channel.
	providers, err := store.Providers("en")
	if err != nil {
		t.Fatalf("Providers: %v", err)
	}
	if len(providers.Channel) != 1 || providers.Channel[0].Name != "healthy-chan" || len(providers.Harness) != 0 {
		t.Fatalf("Providers = %+v, want only healthy-chan", providers)
	}

	// Inspect includes both compatible and incompatible plugins with host version metadata.
	insp, err := store.Inspect("en")
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	if insp.HostVersion != bcn.Version || insp.APIVersion != bcn.PluginAPIVersion || len(insp.Plugins) != 2 {
		t.Fatalf("Inspect = %+v", insp)
	}
	byName := map[string]InspectedPlugin{}
	for _, item := range insp.Plugins {
		byName[item.Name] = item
	}
	if !byName["healthy-chan"].Compatibility.Compatible {
		t.Fatalf("healthy-chan inspect = %+v", byName["healthy-chan"])
	}
	if byName["future-plug"].Compatibility.Compatible || byName["future-plug"].Compatibility.Code != bcn.PluginCompatibilityBCNVersion {
		t.Fatalf("future-plug inspect = %+v", byName["future-plug"])
	}

	// 3. Approve re-verifies pending package compatibility and Lua compilation.
	pendingBytes := zipped(t, map[string]string{
		"plugin.toml": `
name = "healthy-chan"
version = "2.0.0"
kind = "channel"
api_version = 2
main = "main.lua"
`,
		"main.lua": "return true",
	})
	pendingSum := sha256.Sum256(pendingBytes)
	pendingSHA := hex.EncodeToString(pendingSum[:])
	if err := os.WriteFile(store.file("healthy-chan", pendingSHA), pendingBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	cur, err := store.Get("healthy-chan")
	if err != nil {
		t.Fatal(err)
	}
	cur.Receipt.Pending = &Pending{Version: "2.0.0", SHA256: pendingSHA}
	rawReceipt, _ := json.Marshal(cur.Receipt)
	if err := os.WriteFile(filepath.Join(store.dir("healthy-chan"), "receipt.json"), rawReceipt, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Approve("healthy-chan"); !errors.Is(err, bcn.ErrIncompatible) {
		t.Fatalf("Approve(incompatible pending) = %v, want ErrIncompatible", err)
	}

	// Pending package with Lua syntax error is also rejected on Approve.
	badLuaBytes := zipped(t, map[string]string{
		"plugin.toml": `
name = "healthy-chan"
version = "2.0.1"
kind = "channel"
api_version = 1
main = "main.lua"
`,
		"main.lua": "function broken( end",
	})
	badLuaSum := sha256.Sum256(badLuaBytes)
	badLuaSHA := hex.EncodeToString(badLuaSum[:])
	if err := os.WriteFile(store.file("healthy-chan", badLuaSHA), badLuaBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	cur.Receipt.Pending = &Pending{Version: "2.0.1", SHA256: badLuaSHA}
	rawReceipt, _ = json.Marshal(cur.Receipt)
	if err := os.WriteFile(filepath.Join(store.dir("healthy-chan"), "receipt.json"), rawReceipt, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Approve("healthy-chan"); err == nil {
		t.Fatal("Approve accepted pending package with Lua syntax error")
	}

	// Tampered incompatible archive is still caught by SHA-256 check in Get.
	if err := os.WriteFile(store.file("future-plug", gotIncompat.SHA256), zipped(t, map[string]string{
		"plugin.toml": incompatFiles["plugin.toml"],
		"main.lua":    "-- tampered",
	}), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Get("future-plug"); err == nil {
		t.Fatal("Get trusted a tampered incompatible archive")
	}

	// Remove still cleans up receipt cleanly.
	if err := store.Remove("future-plug"); err != nil {
		t.Fatalf("Remove(future-plug): %v", err)
	}
}
