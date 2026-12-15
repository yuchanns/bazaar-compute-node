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
	"runtime"
	"strings"
	"sync"
	"testing"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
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
	g := grant{name: "echo", kind: bcn.KindHarness, workspace: workspace, approved: Permissions{
		Network: []string{"api.example.com", "*.feishu.cn"}, PrivateHosts: []string{"bazaar.lan"},
		Exec: []string{"codex"}, FSRead: []string{extra}, Env: []string{"token"},
	}}
	addr := func(s string) netip.AddrPort { return netip.MustParseAddrPort(s) }
	allowed := map[string]error{
		"dial api":       g.Dial(bcn.Endpoint{Host: "api.example.com", Addr: addr("93.184.216.34:443")}),
		"dial wildcard":  g.Dial(bcn.Endpoint{Host: "open.feishu.cn", Addr: addr("1.2.3.4:443")}),
		"dial private":   g.Dial(bcn.Endpoint{Host: "bazaar.lan", Addr: addr("10.9.60.4:443")}),
		"exec":           g.Exec(bcn.Command{Name: "codex"}),
		"env":            g.Env("token"),
		"read workspace": g.Read(filepath.Join(workspace, "a.txt")),
		"read extra":     g.Read(filepath.Join(extra, "sessions", "x")),
		"module":         g.Module("bcn.process"),
		"protobuf":       g.Module("bcn.protobuf"),
	}
	for name, err := range allowed {
		if err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	refused := map[string]error{
		"dial other":     g.Dial(bcn.Endpoint{Host: "evil.com", Addr: addr("1.2.3.4:443")}),
		"dial deep":      g.Dial(bcn.Endpoint{Host: "a.b.feishu.cn", Addr: addr("1.2.3.4:443")}),
		"dial inward":    g.Dial(bcn.Endpoint{Host: "api.example.com", Addr: addr("127.0.0.1:443")}),
		"exec other":     g.Exec(bcn.Command{Name: "sh"}),
		"env other":      g.Env("secret"),
		"read elsewhere": g.Read(filepath.Join(filepath.Dir(workspace), "other")),
		"module":         g.Module("bcn.attachments"),
		"call":           g.Call("node", "upgrade"),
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

func TestAssetsManifestValidationAndPermissionsHashCompatibility(t *testing.T) {
	// Empty Assets must keep the exact same permission hash as legacy receipts without an assets field.
	legacy, err := json.Marshal(struct {
		Exec        []string `json:"exec,omitempty"`
		Attachments bool     `json:"attachments,omitempty"`
	}{Exec: []string{"dsh"}})
	if err != nil {
		t.Fatal(err)
	}
	wantSum := sha256.Sum256(legacy)
	if got := (Permissions{Exec: []string{"dsh"}}).Hash(); got != hex.EncodeToString(wantSum[:]) {
		t.Fatalf("Permissions.Hash() with empty Assets changed: got %s want %s", got, hex.EncodeToString(wantSum[:]))
	}
	// Multi-entry AssetDigests maps must hash deterministically across repeated calls.
	multi := Permissions{
		Exec:   []string{"dsh"},
		Assets: []string{"assets/c.mjs", "assets/a.yml", "assets/b.mjs"},
		AssetDigests: map[string]string{
			"assets/c.mjs": "333333333333",
			"assets/a.yml": "111111111111",
			"assets/b.mjs": "222222222222",
		},
	}
	firstHash := multi.Hash()
	for i := 0; i < 64; i++ {
		if got := multi.Hash(); got != firstHash {
			t.Fatalf("Permissions.Hash() not deterministic on iter %d: got %s want %s", i, got, firstHash)
		}
	}

	for _, tc := range []struct {
		name  string
		files map[string]string
		want  string
	}{
		{
			name: "channel cannot declare assets",
			files: map[string]string{
				"plugin.toml":  "name = \"ch\"\nversion = \"1.0.0\"\nkind = \"channel\"\nmain = \"main.lua\"\n[permissions]\nassets = [\"assets/a.txt\"]\n",
				"main.lua":     "return",
				"assets/a.txt": "x",
			},
			want: "cannot ask for assets",
		},
		{
			name: "path traversal rejected",
			files: map[string]string{
				"plugin.toml": "name = \"h\"\nversion = \"1.0.0\"\nkind = \"harness\"\nmain = \"main.lua\"\n[permissions]\nassets = [\"../escape.js\"]\n",
				"main.lua":    "return",
			},
			want: "relative file path",
		},
		{
			name: "plugin.toml rejected as asset",
			files: map[string]string{
				"plugin.toml": "name = \"h\"\nversion = \"1.0.0\"\nkind = \"harness\"\nmain = \"main.lua\"\n[permissions]\nassets = [\"plugin.toml\"]\n",
				"main.lua":    "return",
			},
			want: "relative file path",
		},
		{
			name: "case collision rejected",
			files: map[string]string{
				"plugin.toml":       "name = \"h\"\nversion = \"1.0.0\"\nkind = \"harness\"\nmain = \"main.lua\"\n[permissions]\nassets = [\"assets/Bridge.mjs\", \"assets/bridge.mjs\"]\n",
				"main.lua":          "return",
				"assets/Bridge.mjs": "a",
			},
			want: "collides",
		},
		{
			name: "missing asset in zip rejected",
			files: map[string]string{
				"plugin.toml": "name = \"h\"\nversion = \"1.0.0\"\nkind = \"harness\"\nmain = \"main.lua\"\n[permissions]\nassets = [\"assets/missing.mjs\"]\n",
				"main.lua":    "return",
			},
			want: "is not in the package",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := Store{Dir: t.TempDir()}
			_, err := open(t, store, tc.files)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("open error = %v, want substring %q", err, tc.want)
			}
		})
	}
}

func TestStoreAssetsInstallUpgradePruneAndSelfHeal(t *testing.T) {
	store := Store{Dir: t.TempDir()}
	t.Cleanup(func() { _ = plugin.RemoveReadOnlyTree(store.Dir) })
	makeFiles := func(version, lua, bridge, extra string, extraDecl ...string) map[string]string {
		assets := append([]string{"assets/steer-patch.yml", "assets/bridge.mjs"}, extraDecl...)
		quoted := make([]string, len(assets))
		for i, a := range assets {
			quoted[i] = `"` + a + `"`
		}
		files := map[string]string{
			"plugin.toml":            "name = \"dsh\"\nversion = \"" + version + "\"\nkind = \"harness\"\nmain = \"main.lua\"\n\n[permissions]\nexec = [\"dsh\"]\nassets = [" + strings.Join(quoted, ", ") + "]\n",
			"main.lua":               lua,
			"assets/steer-patch.yml": "plugins:\n  ./bridge.mjs: {}\n",
			"assets/bridge.mjs":      bridge,
		}
		if extra != "" {
			files["assets/extra.mjs"] = extra
		}
		return files
	}
	assertReadOnly := func(t *testing.T, assetDir string, files ...string) {
		t.Helper()
		for _, f := range files {
			info, err := os.Lstat(f)
			if err != nil {
				t.Fatalf("stat %s: %v", f, err)
			}
			if runtime.GOOS == "windows" {
				if info.Mode().Perm()&0o222 != 0 {
					t.Fatalf("asset file %s should be read-only: mode=%v", f, info.Mode())
				}
			} else if info.Mode().Perm() != 0o400 {
				t.Fatalf("asset file %s mode = %o, want 400", f, info.Mode().Perm())
			}
		}
		if runtime.GOOS != "windows" {
			for _, d := range []string{assetDir, filepath.Join(assetDir, "assets")} {
				info, err := os.Lstat(d)
				if err != nil {
					t.Fatalf("stat dir %s: %v", d, err)
				}
				if info.Mode().Perm() != 0o500 {
					t.Fatalf("asset dir %s mode = %o, want 500", d, info.Mode().Perm())
				}
			}
		}
	}

	// Duplicate asset declarations must be normalized once without repeating approval lines.
	v1Files := makeFiles("0.1.0", "return", "export const v = 1\n", "", "assets/bridge.mjs")
	v1Files["undeclared.txt"] = "do not unpack"
	pkg1, err := open(t, store, v1Files)
	if err != nil {
		t.Fatalf("stage v1: %v", err)
	}
	if len(pkg1.Manifest.Permissions.Assets) != 2 {
		t.Fatalf("normalized assets = %v, want 2 entries", pkg1.Manifest.Permissions.Assets)
	}
	lines := pkg1.Manifest.Permissions.Lines()
	joined := strings.Join(lines, "\n")
	if strings.Count(joined, "unpack read-only package asset assets/bridge.mjs") != 1 {
		t.Fatalf("Lines() should list assets/bridge.mjs once: %v", lines)
	}
	r1, err := store.Install(pkg1, "github.com/open-bazaar/plugin-harness-dsh", true)
	if err != nil {
		t.Fatalf("install v1: %v", err)
	}

	loaded, err := store.Plugins()
	if err != nil || len(loaded) != 1 {
		t.Fatalf("Plugins() = %v %v", loaded, err)
	}
	ap := loaded[0].(approved)
	if ap.AssetDir == "" || len(ap.Manifest.Assets) != 2 {
		t.Fatalf("loaded plugin missing assets: dir=%q assets=%v", ap.AssetDir, ap.Manifest.Assets)
	}
	patchPath := filepath.Join(ap.AssetDir, "assets", "steer-patch.yml")
	bridgePath := filepath.Join(ap.AssetDir, "assets", "bridge.mjs")
	if got, err := os.ReadFile(patchPath); err != nil || !strings.Contains(string(got), "./bridge.mjs") {
		t.Fatalf("read patch asset: %q %v", got, err)
	}
	if got, err := os.ReadFile(bridgePath); err != nil || string(got) != "export const v = 1\n" {
		t.Fatalf("read bridge asset: %q %v", got, err)
	}
	if _, err := os.Stat(filepath.Join(ap.AssetDir, "undeclared.txt")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("undeclared file should not be unpacked, stat err = %v", err)
	}
	assertReadOnly(t, ap.AssetDir, patchPath, bridgePath)

	// Restoring intact bytes with writable permissions (e.g. from a backup) must re-harden
	// on both Plugins() load and reinstalling the same package.
	makeWritable := func() {
		for _, d := range []string{ap.AssetDir, filepath.Join(ap.AssetDir, "assets")} {
			if err := os.Chmod(d, 0o755); err != nil {
				t.Fatal(err)
			}
		}
		for _, f := range []string{patchPath, bridgePath} {
			if err := os.Chmod(f, 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	makeWritable()
	if _, err := store.Plugins(); err != nil {
		t.Fatalf("re-harden Plugins(): %v", err)
	}
	assertReadOnly(t, ap.AssetDir, patchPath, bridgePath)

	makeWritable()
	sameZip, err := os.Open(store.file("dsh", r1.SHA256))
	if err != nil {
		t.Fatalf("open v1 zip: %v", err)
	}
	pkg1Again, err := store.Stage(sameZip)
	_ = sameZip.Close()
	if err != nil {
		t.Fatalf("stage v1 reinstall: %v", err)
	}
	r1Again, err := store.Install(pkg1Again, "github.com/open-bazaar/plugin-harness-dsh", false)
	if err != nil || r1Again.SHA256 != r1.SHA256 {
		t.Fatalf("reinstall v1 = %+v %v, want sha %s", r1Again, err, r1.SHA256)
	}
	assertReadOnly(t, ap.AssetDir, patchPath, bridgePath)

	// Deleting the cached .assets dir rebuilds it on next Plugins() load from the intact zip.
	if err := plugin.RemoveReadOnlyTree(ap.AssetDir); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Plugins(); err != nil {
		t.Fatalf("self-heal Plugins(): %v", err)
	}
	if _, err := os.Stat(bridgePath); err != nil {
		t.Fatalf("bridge asset not restored after self-heal: %v", err)
	}
	// Truncating a cached asset while keeping it a regular file must also trigger rebuild.
	if err := os.Chmod(bridgePath, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(bridgePath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Plugins(); err != nil {
		t.Fatalf("content-repair Plugins(): %v", err)
	}
	if got, err := os.ReadFile(bridgePath); err != nil || string(got) != "export const v = 1\n" {
		t.Fatalf("bridge asset not repaired after truncation: %q %v", got, err)
	}
	assertReadOnly(t, ap.AssetDir, patchPath, bridgePath)

	// Upgrading only Lua code while keeping asset paths and bytes identical auto-approves.
	pkg11, err := open(t, store, makeFiles("0.1.1", "-- updated lua\nreturn", "export const v = 1\n", ""))
	if err != nil {
		t.Fatalf("stage v0.1.1: %v", err)
	}
	r11, err := store.Install(pkg11, "github.com/open-bazaar/plugin-harness-dsh", false)
	if err != nil || r11.Pending != nil || r11.Version != "0.1.1" {
		t.Fatalf("unchanged-asset upgrade should auto-approve: receipt=%+v err=%v", r11, err)
	}

	// Upgrading with the same asset paths but modified asset bytes must hold in Pending.
	pkg12, err := open(t, store, makeFiles("0.1.2", "return", "export const v = 12\n", ""))
	if err != nil {
		t.Fatalf("stage v0.1.2: %v", err)
	}
	r12Pending, err := store.Install(pkg12, "github.com/open-bazaar/plugin-harness-dsh", false)
	if err != nil || r12Pending.Pending == nil {
		t.Fatalf("modified-asset upgrade should wait for approval: receipt=%+v err=%v", r12Pending, err)
	}
	addedMod := r12Pending.Approved.Added(r12Pending.Pending.Permissions)
	if len(addedMod.Assets) != 1 || addedMod.Assets[0] != "assets/bridge.mjs" {
		t.Fatalf("modified Added().Assets = %v, want [assets/bridge.mjs]", addedMod.Assets)
	}
	if !strings.Contains(strings.Join(addedMod.Lines(), "\n"), "sha256:") {
		t.Fatalf("modified Added().Lines() missing sha256 fingerprint: %v", addedMod.Lines())
	}
	if _, err := os.Stat(store.assetsDir("dsh", r12Pending.Pending.SHA256)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("unapproved modified assets should not be unpacked before Approve, stat err=%v", err)
	}
	r12, err := store.Approve("dsh")
	if err != nil || r12.Version != "0.1.2" {
		t.Fatalf("Approve v0.1.2 = %+v %v", r12, err)
	}
	if got, err := os.ReadFile(filepath.Join(store.assetsDir("dsh", r12.SHA256), "assets", "bridge.mjs")); err != nil || string(got) != "export const v = 12\n" {
		t.Fatalf("v0.1.2 bridge asset = %q %v", got, err)
	}

	// Upgrading with an added asset without approval must hold in Pending.
	pkg2, err := open(t, store, makeFiles("0.2.0", "return", "export const v = 12\n", "export const extra = true\n", "assets/extra.mjs"))
	if err != nil {
		t.Fatalf("stage v2: %v", err)
	}
	r2Pending, err := store.Install(pkg2, "github.com/open-bazaar/plugin-harness-dsh", false)
	if err != nil || r2Pending.Pending == nil {
		t.Fatalf("v2 install should wait for approval: receipt=%+v err=%v", r2Pending, err)
	}
	if added := r2Pending.Approved.Added(r2Pending.Pending.Permissions); len(added.Assets) != 1 || added.Assets[0] != "assets/extra.mjs" {
		t.Fatalf("Added().Assets = %v, want [assets/extra.mjs]", added.Assets)
	}
	if _, err := os.Stat(store.assetsDir("dsh", r2Pending.Pending.SHA256)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("unapproved pending assets should not be unpacked before Approve, stat err=%v", err)
	}
	r2, err := store.Approve("dsh")
	if err != nil || r2.Version != "0.2.0" {
		t.Fatalf("Approve v2 = %+v %v", r2, err)
	}
	if err := store.Prune(); err != nil {
		t.Fatalf("Prune after upgrade: %v", err)
	}
	if _, err := os.Stat(store.assetsDir("dsh", r1.SHA256)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("old v1 read-only assets dir should be pruned, stat err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(store.assetsDir("dsh", r2.SHA256), "assets", "extra.mjs")); err != nil {
		t.Fatalf("v2 extra asset missing after prune: %v", err)
	}

	// Removing and pruning must clean up read-only .assets dirs cleanly.
	if err := store.Remove("dsh"); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if err := store.Prune(); err != nil {
		t.Fatalf("Prune after Remove: %v", err)
	}
	if _, err := os.Stat(store.dir("dsh")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("plugin dir should be removed by Prune, stat err=%v", err)
	}
}
