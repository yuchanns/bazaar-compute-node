package plugins

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func buildTestPluginZipBytes(t *testing.T, version string) ([]byte, string) {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	files := map[string]string{
		"plugin.toml": fmt.Sprintf("name = \"corp-bridge\"\nversion = %q\nkind = \"harness\"\nmain = \"main.lua\"\n[permissions]\nexec = [\"corp\"]\n", version),
		"main.lua":    "local bcn = require \"bcn\"\nbcn.start({})\n",
	}
	for name, content := range files {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(buf.Bytes())
	return buf.Bytes(), hex.EncodeToString(sum[:])
}

func TestGitLabSubpathSubgroupTokenStripAndChecksum(t *testing.T) {
	zipV1, shaV1 := buildTestPluginZipBytes(t, "1.0.0")
	zipV2Pre, shaV2Pre := buildTestPluginZipBytes(t, "2.0.0-alpha.1")

	// Cross-host object storage server (simulates S3/MinIO pre-signed redirect)
	var storageSawToken string
	storageSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		storageSawToken = r.Header.Get("PRIVATE-TOKEN") + r.Header.Get("Authorization")
		switch r.URL.Path {
		case "/bucket/v1.zip":
			_, _ = w.Write(zipV1)
		case "/bucket/v2pre.zip":
			_, _ = w.Write(zipV2Pre)
		default:
			http.NotFound(w, r)
		}
	}))
	defer storageSrv.Close()

	const wantToken = "glpat-secret-token"
	var glURL string
	glSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("PRIVATE-TOKEN") != wantToken {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch {
		// Simulate subpath /gitlab + corporate proxy rejecting %2F lookup with 404
		case strings.HasPrefix(r.URL.RawPath, "/gitlab/api/v4/projects/team%2Fsub%2Fplugin-corp"):
			http.Error(w, "proxy rejects encoded slash", http.StatusNotFound)
			return
		case r.URL.Path == "/gitlab/api/v4/projects":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[
				{"id": 42, "path_with_namespace": "team/sub/plugin-corp", "description": "Corp plugin", "star_count": 7, "last_activity_at": "2027-01-01T00:00:00Z"}
			]`))
		case r.URL.Path == "/gitlab/api/v4/projects/42/releases":
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `[
				{
					"tag_name": "v3.0.0",
					"upcoming_release": true,
					"assets": {"links": [{"name": "plugin.zip", "url": "%s/gitlab/api/v4/projects/42/packages/generic/plugin-corp/3.0.0/plugin.zip"}]}
				},
				{
					"tag_name": "v2.0.0-alpha.1",
					"upcoming_release": false,
					"assets": {"links": [
						{"name": "plugin.zip", "url": "%s/gitlab/api/v4/projects/42/packages/generic/plugin-corp/2.0.0-alpha.1/plugin.zip", "direct_asset_url": "%s/gitlab/team/sub/plugin-corp/-/releases/v2.0.0-alpha.1/downloads/plugin.zip"},
						{"name": "SHA256SUMS.txt", "url": "%s/gitlab/api/v4/projects/42/packages/generic/plugin-corp/2.0.0-alpha.1/SHA256SUMS.txt"}
					]}
				},
				{
					"tag_name": "v1.0.0",
					"upcoming_release": false,
					"assets": {"links": [
						{"name": "plugin.zip", "url": "%s/gitlab/api/v4/projects/42/packages/generic/plugin-corp/1.0.0/plugin.zip", "direct_asset_url": "%s/gitlab/users/sign_in"},
						{"name": "SHA256SUMS.txt", "url": "%s/gitlab/api/v4/projects/42/packages/generic/plugin-corp/1.0.0/SHA256SUMS.txt"}
					]}
				}
			]`, glURL, glURL, glURL, glURL, glURL, glURL, glURL)
		case r.URL.Path == "/gitlab/api/v4/projects/42/packages/generic/plugin-corp/1.0.0/plugin.zip":
			http.Redirect(w, r, storageSrv.URL+"/bucket/v1.zip", http.StatusFound)
		case r.URL.Path == "/gitlab/api/v4/projects/42/packages/generic/plugin-corp/1.0.0/SHA256SUMS.txt":
			fmt.Fprintf(w, "%s  plugin.zip\n", shaV1)
		case r.URL.Path == "/gitlab/api/v4/projects/42/packages/generic/plugin-corp/2.0.0-alpha.1/plugin.zip":
			http.Redirect(w, r, storageSrv.URL+"/bucket/v2pre.zip", http.StatusFound)
		case r.URL.Path == "/gitlab/api/v4/projects/42/packages/generic/plugin-corp/2.0.0-alpha.1/SHA256SUMS.txt":
			fmt.Fprintf(w, "%s  plugin.zip\n", shaV2Pre)
		default:
			http.NotFound(w, r)
		}
	}))
	defer glSrv.Close()
	glURL = glSrv.URL

	gl := GitLab{
		Name:    "corp",
		BaseURL: glURL + "/gitlab",
		Token:   wantToken,
	}

	// 1. Search returns topic-tagged projects with canonical source
	repos, err := gl.Search(context.Background(), "")
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if len(repos) != 1 || repos[0].FullName != "team/sub/plugin-corp" || repos[0].Registry != "corp" {
		t.Fatalf("unexpected search repos: %+v", repos)
	}

	// 2. Resolve stable skips upcoming v3.0.0 and prerelease v2.0.0-alpha.1, uses numeric project ID + Generic Package API URL
	rel, err := gl.Resolve(context.Background(), "team/sub/plugin-corp", "", false)
	if err != nil {
		t.Fatalf("Resolve stable: %v", err)
	}
	if rel.Tag != "v1.0.0" || rel.ProjectID != 42 || !strings.Contains(rel.AssetURL, "/api/v4/projects/42/packages/generic/") {
		t.Fatalf("unexpected stable release: %+v", rel)
	}

	// 3. Download follows cross-host redirect while stripping PRIVATE-TOKEN and verifying SHA256SUMS.txt
	store := Store{Dir: t.TempDir()}
	pkg, err := gl.Download(context.Background(), rel, store)
	if err != nil {
		t.Fatalf("Download stable: %v", err)
	}
	defer store.Discard(pkg)
	if pkg.Manifest.Version != "1.0.0" || pkg.SHA256 != shaV1 {
		t.Fatalf("unexpected package: ver=%s sha=%s", pkg.Manifest.Version, pkg.SHA256)
	}
	if storageSawToken != "" {
		t.Fatalf("cross-host redirect leaked auth headers: %q", storageSawToken)
	}

	// 4. Resolve with pre=true picks v2.0.0-alpha.1
	preRel, err := gl.Resolve(context.Background(), "team/sub/plugin-corp", "", true)
	if err != nil {
		t.Fatalf("Resolve pre: %v", err)
	}
	if preRel.Tag != "v2.0.0-alpha.1" || !preRel.Prerelease {
		t.Fatalf("unexpected pre release: %+v", preRel)
	}
	prePkg, err := gl.Download(context.Background(), preRel, store)
	if err != nil {
		t.Fatalf("Download pre: %v", err)
	}
	store.Discard(prePkg)

	// 5. Registry parsing + target resolution + stored source round-trip
	regs, err := ParseRegistries([]any{
		map[string]any{"name": "corp", "type": "gitlab", "url": glURL + "/gitlab", "token": wantToken},
	})
	if err != nil || len(regs) != 1 {
		t.Fatalf("ParseRegistries = %+v %v", regs, err)
	}
	for _, raw := range []string{
		"corp:team/sub/plugin-corp",
		glURL + "/gitlab/team/sub/plugin-corp.git",
		rel.Source,
	} {
		tgt, err := ResolveTarget(raw, "", regs)
		if err != nil || tgt.Registry == nil || tgt.Registry.Name != "corp" || tgt.Repo != "team/sub/plugin-corp" {
			t.Fatalf("ResolveTarget(%q) = %+v %v", raw, tgt, err)
		}
	}
	stored, err := CheckReceipt(Receipt{Source: rel.Source}, regs)
	if err != nil || stored.Registry == nil || stored.Repo != "team/sub/plugin-corp" {
		t.Fatalf("CheckReceipt(%q) = %+v %v", rel.Source, stored, err)
	}
}

func TestGitLabRejectsHTTPSDowngradeAndBadChecksum(t *testing.T) {
	zipBytes, _ := buildTestPluginZipBytes(t, "1.0.0")

	plainSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(zipBytes)
	}))
	defer plainSrv.Close()

	// TLS server redirecting to http:// (downgrade must be refused)
	tlsSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v4/projects/1/packages/generic/p/1.0.0/plugin.zip":
			http.Redirect(w, r, plainSrv.URL+"/dl.zip", http.StatusFound)
		case "/api/v4/projects/1/packages/generic/p/1.0.0/bad.zip":
			_, _ = w.Write(zipBytes)
		case "/api/v4/projects/1/packages/generic/p/1.0.0/SHA256SUMS.txt":
			_, _ = w.Write([]byte("0000000000000000000000000000000000000000000000000000000000000000  plugin.zip\n"))
		}
	}))
	defer tlsSrv.Close()

	gl := GitLab{
		Name:    "tls",
		BaseURL: tlsSrv.URL,
		Client:  tlsSrv.Client(),
	}
	store := Store{Dir: t.TempDir()}

	if _, err := gl.Download(context.Background(), GitLabRelease{
		Tag:      "v1.0.0",
		AssetURL: tlsSrv.URL + "/api/v4/projects/1/packages/generic/p/1.0.0/plugin.zip",
	}, store); err == nil || !strings.Contains(err.Error(), "downgrade") {
		t.Fatalf("expected https->http downgrade refusal, got %v", err)
	}

	if _, err := gl.Download(context.Background(), GitLabRelease{
		Tag:         "v1.0.0",
		AssetURL:    tlsSrv.URL + "/api/v4/projects/1/packages/generic/p/1.0.0/bad.zip",
		ChecksumURL: tlsSrv.URL + "/api/v4/projects/1/packages/generic/p/1.0.0/SHA256SUMS.txt",
	}, store); err == nil || !strings.Contains(err.Error(), "SHA256SUMS.txt") {
		t.Fatalf("expected SHA256SUMS mismatch error, got %v", err)
	}
}

func TestGitLabReleasePaginationAndCustomGitHubRegistrySource(t *testing.T) {
	var srvURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v4/projects/team/paged":
			// Simulate a reverse proxy rejecting %2F so lookupProject must paginate /api/v4/projects?search=...
			http.Error(w, "encoded slash rejected", http.StatusBadRequest)
		case "/api/v4/projects":
			w.Header().Set("Content-Type", "application/json")
			if r.URL.Query().Get("page") == "2" {
				_ = json.MarshalWrite(w, []map[string]any{
					{"id": 99, "path_with_namespace": "team/paged"},
				})
				return
			}
			w.Header().Set("X-Next-Page", "2")
			_ = json.MarshalWrite(w, []map[string]any{
				{"id": 10, "path_with_namespace": "other/paged"},
			})
		case "/api/v4/projects/99/releases":
			w.Header().Set("Content-Type", "application/json")
			if r.URL.Query().Get("page") == "2" {
				_ = json.MarshalWrite(w, []map[string]any{{
					"tag_name": "v1.4.0",
					"assets": map[string]any{"links": []map[string]any{{
						"name": "plugin.zip",
						"url":  srvURL + "/api/v4/projects/99/packages/generic/p/1.4.0/plugin.zip",
					}}},
				}})
				return
			}
			w.Header().Set("X-Next-Page", "2")
			// Page 1 contains only prereleases so stable resolution MUST fetch page 2.
			_ = json.MarshalWrite(w, []map[string]any{{
				"tag_name": "v2.0.0-alpha.1",
				"assets": map[string]any{"links": []map[string]any{{
					"name": "plugin.zip",
					"url":  srvURL + "/api/v4/projects/99/packages/generic/p/2.0.0-alpha.1/plugin.zip",
				}}},
			}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	gl := GitLab{Name: "paged", BaseURL: srvURL, Client: srv.Client()}
	rel, err := gl.Resolve(context.Background(), "team/paged", "", false)
	if err != nil || rel.Tag != "v1.4.0" {
		t.Fatalf("paginated Resolve() = %+v %v, want v1.4.0", rel, err)
	}

	// Custom GitHub Enterprise registry preserves its own host prefix in stored source & round-trips.
	regs, err := ParseRegistries([]any{
		map[string]any{"name": "ghe", "type": "github", "url": "https://github.corp.local/api/v3"},
	})
	if err != nil || len(regs) != 1 {
		t.Fatalf("ParseRegistries(ghe) = %+v %v", regs, err)
	}
	if got := regs[0].GitHubSourcePrefix(); got != "github.corp.local" {
		t.Fatalf("GitHubSourcePrefix = %q, want github.corp.local", got)
	}
	tgt, err := ResolveTarget("https://github.corp.local/org/my-plugin.git", "", regs)
	if err != nil || tgt.Registry == nil || tgt.Registry.Name != "ghe" || tgt.Repo != "org/my-plugin" {
		t.Fatalf("ResolveTarget(ghe url) = %+v %v", tgt, err)
	}
	stored, err := CheckReceipt(Receipt{Source: "github.corp.local/org/my-plugin"}, regs)
	if err != nil || stored.Registry == nil || stored.Registry.Name != "ghe" || stored.Repo != "org/my-plugin" {
		t.Fatalf("CheckReceipt(ghe) = %+v %v", stored, err)
	}

	// Configured GitHub registry credentials (token_env) must be sent on Search, Resolve, and Download.
	t.Setenv("TEST_GHE_REGISTRY_TOKEN", "ghe-secret-tok-99")
	zipBytes, _ := buildTestPluginZipBytes(t, "1.0.0")
	var gotSearchAuth, gotRelAuth, gotAssetAuth string
	gheSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/search/repositories":
			gotSearchAuth = r.Header.Get("Authorization")
			_ = json.MarshalWrite(w, map[string]any{
				"items": []map[string]any{{
					"full_name":        "org/ghe-demo",
					"description":      "private plugin",
					"stargazers_count": 3,
				}},
			})
		case "/repos/org/ghe-demo/releases":
			gotRelAuth = r.Header.Get("Authorization")
			_ = json.MarshalWrite(w, []map[string]any{{
				"tag_name": "v1.0.0",
				"assets": []map[string]any{{
					"id":   42,
					"name": "plugin.zip",
				}},
			}})
		case "/repos/org/ghe-demo/releases/assets/42":
			gotAssetAuth = r.Header.Get("Authorization")
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write(zipBytes)
		default:
			http.NotFound(w, r)
		}
	}))
	defer gheSrv.Close()

	gheRegs, err := ParseRegistries([]any{
		map[string]any{
			"name":      "corp-gh",
			"type":      "github",
			"url":       gheSrv.URL,
			"token_env": "TEST_GHE_REGISTRY_TOKEN",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	gheGH := gheRegs[0].GitHubClient(GitHub{Client: gheSrv.Client()})
	repos, err := gheGH.Search(context.Background(), "ghe")
	if err != nil || len(repos) != 1 || repos[0].FullName != "org/ghe-demo" {
		t.Fatalf("GitHubClient.Search = %+v %v", repos, err)
	}
	if gotSearchAuth != "Bearer ghe-secret-tok-99" {
		t.Fatalf("Search Authorization = %q, want Bearer ghe-secret-tok-99", gotSearchAuth)
	}
	tgt2, err := ResolveTarget("corp-gh:org/ghe-demo", "", gheRegs)
	if err != nil {
		t.Fatal(err)
	}
	store := Store{Dir: t.TempDir()}
	pkg, origin, err := FetchTarget(context.Background(), tgt2, "", false, store, GitHub{Client: gheSrv.Client()})
	if err != nil || pkg.Manifest.Name != "corp-bridge" || origin.Registry != "corp-gh" || origin.RegistryPrefix != "github:"+gheSrv.URL {
		t.Fatalf("FetchTarget(corp-gh) = %+v %+v %v", pkg, origin, err)
	}
	defer store.Discard(pkg)
	if gotRelAuth != "Bearer ghe-secret-tok-99" || gotAssetAuth != "Bearer ghe-secret-tok-99" {
		t.Fatalf("Resolve/Download Authorization = %q / %q, want Bearer ghe-secret-tok-99", gotRelAuth, gotAssetAuth)
	}

	// Configured public GitHub registry (omitted url or api.github.com) with credentials keeps clean
	// github.com/owner/repo Source while recording Registry so updates recover its token.
	t.Setenv("TEST_PUBLIC_GH_REG_TOKEN", "pub-gh-reg-tok-77")
	pubRegs, err := ParseRegistries([]any{
		map[string]any{
			"name":      "private-gh",
			"type":      "github",
			"token_env": "TEST_PUBLIC_GH_REG_TOKEN",
		},
		map[string]any{
			"name":      "api-gh",
			"type":      "github",
			"url":       "https://api.github.com",
			"token_env": "TEST_PUBLIC_GH_REG_TOKEN",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	pubTgt, err := ResolveTarget("private-gh:org/ghe-demo", "", pubRegs)
	if err != nil || pubTgt.Registry == nil || pubTgt.Registry.Name != "private-gh" {
		t.Fatalf("ResolveTarget(private-gh) = %+v %v", pubTgt, err)
	}
	gotRelAuth, gotAssetAuth = "", ""
	pkg2, origin2, err := FetchTarget(context.Background(), pubTgt, "", false, store, GitHub{API: gheSrv.URL, Client: gheSrv.Client()})
	if err != nil {
		t.Fatalf("FetchTarget(private-gh) = %v", err)
	}
	defer store.Discard(pkg2)
	if origin2.Source != "github.com/org/ghe-demo" || origin2.Registry != "private-gh" || origin2.RegistryPrefix != "github:https://api.github.com" {
		t.Fatalf("FetchTarget(private-gh) = %+v, want github.com/org/ghe-demo private-gh", origin2)
	}
	if gotRelAuth != "Bearer pub-gh-reg-tok-77" || gotAssetAuth != "Bearer pub-gh-reg-tok-77" {
		t.Fatalf("private-gh Authorization = %q / %q, want Bearer pub-gh-reg-tok-77", gotRelAuth, gotAssetAuth)
	}
	recovered, err := CheckReceipt(Receipt{Source: origin2.Source, Registry: origin2.Registry, RegistryPrefix: origin2.RegistryPrefix}, pubRegs)
	if err != nil || recovered.Registry == nil || recovered.Registry.Name != "private-gh" || recovered.Registry.EffectiveToken() != "pub-gh-reg-tok-77" || recovered.Repo != "org/ghe-demo" {
		t.Fatalf("CheckReceipt(%+v) = %+v %v", origin2, recovered, err)
	}
	if _, err := CheckReceipt(Receipt{Source: origin2.Source, Registry: origin2.Registry, RegistryPrefix: origin2.RegistryPrefix}, nil); err == nil {
		t.Fatalf("CheckReceipt(%+v, nil) unexpectedly fell back to public GitHub", origin2)
	}

	// Paginated GitLab.Search must follow X-Next-Page and return items beyond page 1.
	searchRepos, err := gl.Search(context.Background(), "")
	if err != nil || len(searchRepos) != 2 || searchRepos[1].FullName != "team/paged" {
		t.Fatalf("paginated Search() = %+v %v, want 2 repos ending with team/paged", searchRepos, err)
	}

	// Same-host multiple GitLab registries: longest path prefix wins regardless of config order,
	// AND Receipt.Registry disambiguates a root registry group colliding with a subpath name.
	for _, rootFirst := range []bool{true, false} {
		pair := []RegistryConfig{
			{Name: "root", Type: "gitlab", URL: "https://git.example.test"},
			{Name: "dev", Type: "gitlab", URL: "https://git.example.test/dev"},
		}
		if !rootFirst {
			pair[0], pair[1] = pair[1], pair[0]
		}
		byURL, err := ResolveTarget("https://git.example.test/dev/org/team/plugin", "", pair)
		if err != nil || byURL.Registry == nil || byURL.Registry.Name != "dev" || byURL.Repo != "org/team/plugin" {
			t.Fatalf("ResolveTarget(rootFirst=%v) = %+v %v, want dev/org/team/plugin", rootFirst, byURL, err)
		}
		bySource, err := CheckReceipt(Receipt{Source: "git.example.test/dev/org/team/plugin"}, pair)
		if err != nil || bySource.Registry == nil || bySource.Registry.Name != "dev" || bySource.Repo != "org/team/plugin" {
			t.Fatalf("CheckReceipt(rootFirst=%v) = %+v %v, want dev/org/team/plugin", rootFirst, bySource, err)
		}
		// Ambiguous collision: group named "dev" under root instance has identical Source string,
		// recovered unambiguously via Receipt.Registry="root" vs "dev".
		fromRoot, err := CheckReceipt(Receipt{Source: "git.example.test/dev/org/team/plugin", Registry: "root", RegistryPrefix: "gitlab:https://git.example.test/api/v4"}, pair)
		if err != nil || fromRoot.Registry == nil || fromRoot.Registry.Name != "root" || fromRoot.Repo != "dev/org/team/plugin" {
			t.Fatalf("CheckReceipt(root, rootFirst=%v) = %+v %v", rootFirst, fromRoot, err)
		}
		fromDev, err := CheckReceipt(Receipt{Source: "git.example.test/dev/org/team/plugin", Registry: "dev", RegistryPrefix: "gitlab:https://git.example.test/dev/api/v4"}, pair)
		if err != nil || fromDev.Registry == nil || fromDev.Registry.Name != "dev" || fromDev.Repo != "org/team/plugin" {
			t.Fatalf("CheckReceipt(dev, rootFirst=%v) = %+v %v", rootFirst, fromDev, err)
		}
	}

	// Changing a named GitHub registry host, API path, or service type must fail CheckReceipt.
	movedGH := []RegistryConfig{
		{Name: "corp", Type: "github", URL: "https://ghe.example.test/api/v3"},
	}
	if _, err := CheckReceipt(Receipt{Source: "github.com/team/echo", Registry: "corp", RegistryPrefix: "github:https://api.github.com"}, movedGH); err == nil || !strings.Contains(err.Error(), "now resolves to") {
		t.Fatalf("CheckReceipt(movedGH) = %v, want descriptive source-changed error", err)
	}
	// Same-host GitHub API path change (/api/v3 -> /dev/api/v3) and type switch (github -> gitlab)
	// must fail CheckReceipt even though display Source strings collide.
	if _, err := CheckReceipt(
		Receipt{Source: "ghe.example.test/team/echo", Registry: "corp", RegistryPrefix: "github:https://ghe.example.test/api/v3"},
		[]RegistryConfig{{Name: "corp", Type: "github", URL: "https://ghe.example.test/dev/api/v3"}},
	); err == nil || !strings.Contains(err.Error(), "now points to") {
		t.Fatalf("CheckReceipt(same-host github path change) = %v, want prefix mismatch error", err)
	}
	if _, err := CheckReceipt(
		Receipt{Source: "ghe.example.test/team/echo", Registry: "corp", RegistryPrefix: "github:https://ghe.example.test/api/v3"},
		[]RegistryConfig{{Name: "corp", Type: "gitlab", URL: "https://ghe.example.test"}},
	); err == nil || !strings.Contains(err.Error(), "now points to") {
		t.Fatalf("CheckReceipt(same-host github->gitlab) = %v, want prefix mismatch error", err)
	}
	// Target.Prefix strips userinfo, query, fragment, and normalizes equivalent GitLab /api/v4 suffix.
	if got, err := (Target{Registry: &RegistryConfig{Name: "corp", Type: "github", URL: "https://user:secret@GHE.EXAMPLE.TEST/api/v3/?k=v#frag"}}).Prefix(); err != nil || got != "github:https://ghe.example.test/api/v3" {
		t.Fatalf("Prefix(github with creds) = %q %v", got, err)
	}
	if got, err := (Target{Registry: &RegistryConfig{Name: "corp", Type: "gitlab", URL: "https://user:secret@GIT.EXAMPLE.TEST/dev/api/v4/?k=v#frag"}}).Prefix(); err != nil || got != "gitlab:https://git.example.test/dev/api/v4" {
		t.Fatalf("Prefix(gitlab with creds) = %q %v", got, err)
	}
	// ParseRegistries rejects invalid URLs and registry names at config parse time.
	if _, err := ParseRegistries([]any{map[string]any{"name": "bad", "type": "github", "url": "ftp://example.test"}}); err == nil {
		t.Fatal("ParseRegistries unexpectedly accepted ftp:// url")
	}
	if _, err := ParseRegistries([]any{map[string]any{"name": "bad:name", "type": "github"}}); err == nil {
		t.Fatal("ParseRegistries unexpectedly accepted registry name containing ':'")
	}
	// Changing a named GitLab registry URL must also fail CheckReceipt.
	movedGL := []RegistryConfig{
		{Name: "corp", Type: "gitlab", URL: "https://git-new.example.test/sub"},
	}
	if _, err := CheckReceipt(Receipt{Source: "git-old.example.test/team/echo", Registry: "corp"}, movedGL); err == nil || !strings.Contains(err.Error(), "now resolves to") {
		t.Fatalf("CheckReceipt(movedGL) = %v, want descriptive source-changed error", err)
	}

	// Shorthand "registry:path" always keeps the relative project path intact even when
	// the top-level GitLab group shares the same name as the registry host.
	sameHostGL := []RegistryConfig{
		{Name: "corp", Type: "gitlab", URL: "http://acme"},
	}
	if tgt, err := ResolveTarget("corp:acme/team/echo", "", sameHostGL); err != nil || tgt.Registry == nil || tgt.Repo != "acme/team/echo" {
		t.Fatalf("ResolveTarget(corp:acme/team/echo) = %+v %v, want acme/team/echo", tgt, err)
	}
	if tgt, err := ResolveTarget("http://acme/acme/team/echo", "", sameHostGL); err != nil || tgt.Registry == nil || tgt.Repo != "acme/team/echo" {
		t.Fatalf("ResolveTarget(url acme/acme/team/echo) = %+v %v, want acme/team/echo", tgt, err)
	}
	if tgt, err := CheckReceipt(Receipt{Source: "acme/acme/team/echo", Registry: "corp", RegistryPrefix: "gitlab:http://acme/api/v4"}, sameHostGL); err != nil || tgt.Repo != "acme/team/echo" {
		t.Fatalf("CheckReceipt(acme/acme/team/echo) = %+v %v, want acme/team/echo", tgt, err)
	}
	if tgt, err := CheckReceipt(Receipt{Source: "acme/team/echo", Registry: "corp", RegistryPrefix: "gitlab:http://acme/api/v4"}, sameHostGL); err != nil || tgt.Repo != "team/echo" {
		t.Fatalf("CheckReceipt(acme/team/echo) = %+v %v, want team/echo", tgt, err)
	}
}
