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
		"unknown key":       {"plugin.toml": manifest("1.0.0", "colour = \"red\"\n"), "main.lua": ""},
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
	plugins, err := store.Plugins()
	if err != nil || len(plugins) != 1 {
		t.Fatalf("plugins = %v %v", plugins, err)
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
