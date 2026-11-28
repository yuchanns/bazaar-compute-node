package plugin_test

import (
	"archive/zip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

func buildTestPluginZip(t *testing.T, id, version string) string {
	t.Helper()
	return buildTestPluginZipWithPerms(t, id, version, "0.4.0", "")
}

func buildTestPluginZipWithPerms(t *testing.T, id, version, minHost, permsTOML string) string {
	t.Helper()
	zipPath := filepath.Join(t.TempDir(), id+"-"+version+".zip")
	f, err := os.Create(zipPath)
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(f)
	permsSection := ""
	if permsTOML != "" {
		permsSection = "\n[permissions]\n" + permsTOML + "\n"
	}
	manifest := "id = \"" + id + "\"\n" +
		"name = \"Plugin " + id + "\"\n" +
		"kind = \"bridge\"\n" +
		"version = \"" + version + "\"\n" +
		"api_version = 1\n" +
		"min_host_version = \"" + minHost + "\"\n" +
		"main = \"index.lua\"\n" + permsSection
	w1, err := zw.Create("plugin.toml")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = w1.Write([]byte(manifest))
	w2, err := zw.Create("index.lua")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = w2.Write([]byte("return { start = function() end, stop = function() end }\n"))
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	return zipPath
}

func readFileAndSHA(t *testing.T, p string) ([]byte, string) {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(b)
	return b, hex.EncodeToString(sum[:])
}

func TestCatalogClientTopicDiscoveryAndCheckUpdates(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	store := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0")
	autoApprove := func(_ plugin.ApprovalPrompt) (bool, error) { return true, nil }

	// 1. Outdated plugin (0.4.0 -> GitHub release 0.4.2 with expanded network permission).
	outdatedV1 := buildTestPluginZip(t, "br-outdated", "0.4.0")
	outdatedV2Bytes, outdatedV2SHA := readFileAndSHA(t, buildTestPluginZipWithPerms(t, "br-outdated", "0.4.2", "0.4.0", `network = ["api.new.example"]`))
	if _, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: outdatedV1,
		Source:      "github:open-bazaar/plugin-outdated",
		Approver:    autoApprove,
	}); err != nil {
		t.Fatal(err)
	}

	// 2. Up-to-date plugin (0.4.1 == GitHub release 0.4.1).
	currentV1 := buildTestPluginZip(t, "br-current", "0.4.1")
	currentV1Bytes, currentV1SHA := readFileAndSHA(t, currentV1)
	if _, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: currentV1,
		Source:      "github:open-bazaar/plugin-current",
		Approver:    autoApprove,
	}); err != nil {
		t.Fatal(err)
	}

	// 3. Incompatible newer release (requires minHostVersion 0.9.0 > host 0.4.0).
	incompatV1 := buildTestPluginZip(t, "br-incompat", "0.4.0")
	incompatV2Bytes, incompatV2SHA := readFileAndSHA(t, buildTestPluginZipWithPerms(t, "br-incompat", "0.5.0", "0.9.0", ""))
	if _, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: incompatV1,
		Source:      "github:open-bazaar/plugin-incompat",
		Approver:    autoApprove,
	}); err != nil {
		t.Fatal(err)
	}

	// 4. Local-only plugin (no GitHub repo -> unknown).
	localV1 := buildTestPluginZip(t, "br-local", "0.4.0")
	if _, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: localV1,
		Source:      "local:" + localV1,
		Approver:    autoApprove,
	}); err != nil {
		t.Fatal(err)
	}

	// 5. Staged pending_approval plugin.
	pendingV1 := buildTestPluginZip(t, "br-pending", "0.4.0")
	if _, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: pendingV1,
		Source:      "github:open-bazaar/plugin-pending",
		PendingOnly: true,
	}); err != nil {
		t.Fatal(err)
	}

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/search/repositories":
			q := r.URL.Query().Get("q")
			if !strings.Contains(q, "topic:bazaar-compute-plugin") || !strings.Contains(q, "archived:false") {
				http.Error(w, "unexpected topic query: "+q, http.StatusBadRequest)
				return
			}
			w.Header().Set("ETag", `"etag-page-1"`)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"total_count": 2,
				"items": []map[string]any{
					{"id": 101, "full_name": "open-bazaar/plugin-outdated", "description": "Outdated bridge", "owner": map[string]any{"login": "open-bazaar"}},
					{"id": 102, "full_name": "open-bazaar/plugin-current", "description": "Current bridge", "owner": map[string]any{"login": "open-bazaar"}},
				},
			})
		case "/repos/open-bazaar/plugin-outdated/releases":
			_ = json.NewEncoder(w).Encode([]map[string]any{{
				"id": 201, "tag_name": "v0.4.2", "draft": false, "prerelease": false,
				"assets": []map[string]any{
					{"id": 301, "name": "plugin.zip", "browser_download_url": srv.URL + "/dl/outdated.zip"},
					{"id": 302, "name": "SHA256SUMS.txt", "browser_download_url": srv.URL + "/dl/outdated.sums"},
				},
			}})
		case "/repos/open-bazaar/plugin-current/releases":
			_ = json.NewEncoder(w).Encode([]map[string]any{{
				"id": 202, "tag_name": "v0.4.1", "draft": false, "prerelease": false,
				"assets": []map[string]any{
					{"id": 303, "name": "plugin.zip", "browser_download_url": srv.URL + "/dl/current.zip", "digest": "sha256:" + currentV1SHA},
				},
			}})
		case "/repos/open-bazaar/plugin-incompat/releases":
			_ = json.NewEncoder(w).Encode([]map[string]any{{
				"id": 203, "tag_name": "v0.5.0", "draft": false, "prerelease": false,
				"assets": []map[string]any{
					{"id": 304, "name": "plugin.zip", "browser_download_url": srv.URL + "/dl/incompat.zip", "digest": "sha256:" + incompatV2SHA},
				},
			}})
		case "/repos/open-bazaar/plugin-pending/releases":
			_ = json.NewEncoder(w).Encode([]map[string]any{})
		case "/dl/outdated.zip":
			_, _ = w.Write(outdatedV2Bytes)
		case "/dl/outdated.sums":
			_, _ = w.Write([]byte(outdatedV2SHA + "  plugin.zip\n"))
		case "/dl/current.zip":
			_, _ = w.Write(currentV1Bytes)
		case "/dl/incompat.zip":
			_, _ = w.Write(incompatV2Bytes)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := plugin.NewCatalogClient(store.StagingDir())
	client.GitHubAPIBase = srv.URL
	client.HTTPClient = srv.Client()
	client.HostVersion = "0.4.0"

	// Verify decentralized GitHub Topic discovery.
	pg, err := client.FetchPage(ctx, 1, "")
	if err != nil {
		t.Fatalf("FetchPage failed: %v", err)
	}
	if len(pg.Items) != 2 || pg.ETag != `"etag-page-1"` {
		t.Fatalf("unexpected topic page: %+v", pg)
	}

	// Verify direct GitHub Release update probing.
	statuses, err := client.CheckUpdates(ctx, store)
	if err != nil {
		t.Fatalf("CheckUpdates failed: %v", err)
	}
	byID := make(map[string]plugin.PluginUpdateStatus, len(statuses))
	for _, st := range statuses {
		byID[st.ID] = st
	}

	if s := byID["br-outdated"]; !s.UpdateAvailable || s.LatestVersion != "0.4.2" || s.Status != "update_available" || len(s.AddedPermissions.Network) != 1 || s.AddedPermissions.Network[0] != "api.new.example" {
		t.Fatalf("unexpected br-outdated status: %+v", s)
	}
	if s := byID["br-current"]; s.UpdateAvailable || s.LatestVersion != "0.4.1" || s.Status != "up_to_date" {
		t.Fatalf("unexpected br-current status: %+v", s)
	}
	if s := byID["br-incompat"]; s.UpdateAvailable || s.Compatible || s.Status != "incompatible" {
		t.Fatalf("unexpected br-incompat status: %+v", s)
	}
	if s := byID["br-local"]; s.UpdateAvailable || s.Status != "unknown" {
		t.Fatalf("unexpected br-local status: %+v", s)
	}
	if s := byID["br-pending"]; !s.PendingApproval || s.Status != "pending_approval" {
		t.Fatalf("unexpected br-pending status: %+v", s)
	}
}

func TestCatalogClientResolvesPrereleaseOnlyGitHubRepoAndRateLimit(t *testing.T) {
	ctx := t.Context()
	zipPath := buildTestPluginZipWithPerms(t, "br-rc", "0.4.0-rc.2", "0.4.0-rc.1", "")
	zipBytes, zipSHA := readFileAndSHA(t, zipPath)

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/search/repositories":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"total_count": 1,
				"items": []map[string]any{
					{"id": 501, "full_name": "open-bazaar/plugin-br-rc", "owner": map[string]any{"login": "open-bazaar"}},
				},
			})
		case "/repos/open-bazaar/plugin-br-rc/releases":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"id": 600, "tag_name": "v0.4.0-rc.3", "draft": true, "prerelease": true},
				{
					"id": 601, "tag_name": "v0.4.0-rc.2", "draft": false, "prerelease": true,
					"assets": []map[string]any{
						{"id": 701, "name": "plugin.zip", "browser_download_url": srv.URL + "/dl/plugin.zip"},
						{"id": 702, "name": "SHA256SUMS.txt", "browser_download_url": srv.URL + "/dl/SHA256SUMS.txt"},
					},
				},
			})
		case "/repos/open-bazaar/plugin-br-rc/releases/tags/v0.4.0-rc.2":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": 601, "tag_name": "v0.4.0-rc.2", "draft": false, "prerelease": true,
				"assets": []map[string]any{
					{"id": 701, "name": "plugin.zip", "browser_download_url": srv.URL + "/dl/plugin.zip"},
					{"id": 702, "name": "SHA256SUMS.txt", "browser_download_url": srv.URL + "/dl/SHA256SUMS.txt"},
				},
			})
		case "/dl/plugin.zip":
			w.Header().Set("Content-Type", "application/zip")
			_, _ = w.Write(zipBytes)
		case "/dl/SHA256SUMS.txt":
			_, _ = w.Write([]byte(zipSHA + "  plugin.zip\n"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := plugin.NewCatalogClient(t.TempDir())
	client.GitHubAPIBase = srv.URL
	client.HTTPClient = srv.Client()

	// 1. Direct owner/repo resolution when repo only has a prerelease (skips draft).
	res, err := client.Resolve(ctx, "open-bazaar/plugin-br-rc")
	if err != nil {
		t.Fatalf("Resolve owner/repo with prerelease-only repo failed: %v", err)
	}
	defer res.Cleanup()
	if res.Source != "github:open-bazaar/plugin-br-rc" || res.ExpectedSHA256 != zipSHA {
		t.Fatalf("unexpected resolved source: %+v", res)
	}

	// 2. Short plugin ID resolution via GitHub Topic search.
	res2, err := client.Resolve(ctx, "br-rc")
	if err != nil {
		t.Fatalf("Resolve topic-discovered prerelease id failed: %v", err)
	}
	defer res2.Cleanup()
	if res2.AssetName != "plugin.zip" || res2.ExpectedSHA256 != zipSHA {
		t.Fatalf("unexpected topic-resolved asset: %+v", res2)
	}

	// 3. Installed rc.1 detects rc.2 prerelease update via CheckUpdates.
	store := plugin.NewPackageStore(t.TempDir(), plugin.HostNode, "0.4.0-rc.1")
	if _, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: buildTestPluginZipWithPerms(t, "br-rc", "0.4.0-rc.1", "0.4.0-rc.1", ""),
		Source:      "github:open-bazaar/plugin-br-rc",
		Approver:    func(plugin.ApprovalPrompt) (bool, error) { return true, nil },
	}); err != nil {
		t.Fatal(err)
	}
	client.HostVersion = "0.4.0-rc.1"
	statuses, err := client.CheckUpdates(ctx, store)
	if err != nil || len(statuses) != 1 || !statuses[0].UpdateAvailable || statuses[0].LatestVersion != "0.4.0-rc.2" {
		t.Fatalf("expected rc.1 -> rc.2 prerelease update, got statuses=%+v err=%v", statuses, err)
	}

	// 4. Rate limit responses return typed *RateLimitError.
	rlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-RateLimit-Remaining", "0")
		w.Header().Set("Retry-After", "60")
		http.Error(w, "rate limited", http.StatusForbidden)
	}))
	defer rlSrv.Close()
	rlClient := plugin.NewCatalogClient(t.TempDir())
	rlClient.GitHubAPIBase = rlSrv.URL
	rlClient.HTTPClient = rlSrv.Client()
	_, err = rlClient.FetchPage(ctx, 1, "")
	if _, ok := errors.AsType[*plugin.RateLimitError](err); !ok {
		t.Fatalf("expected *RateLimitError, got %v", err)
	}
}

func TestCatalogClientPrefersOlderStableBehindManyPrereleases(t *testing.T) {
	ctx := t.Context()
	stableBytes, stableSHA := readFileAndSHA(t, buildTestPluginZip(t, "br-stable", "1.2.0"))
	preBytes, preSHA := readFileAndSHA(t, buildTestPluginZip(t, "br-stable", "2.0.0-rc.35"))

	makePreRelease := func(i int) map[string]any {
		return map[string]any{
			"id": 1000 + i, "tag_name": fmt.Sprintf("v2.0.0-rc.%d", i), "draft": false, "prerelease": true,
			"assets": []map[string]any{
				{"id": 2000 + i, "name": "plugin.zip", "browser_download_url": "", "digest": "sha256:" + preSHA},
			},
		}
	}

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/search/repositories":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"total_count": 2,
				"items": []map[string]any{
					{"id": 1, "full_name": "open-bazaar/plugin-latest", "owner": map[string]any{"login": "open-bazaar"}},
					{"id": 2, "full_name": "open-bazaar/plugin-paginated", "owner": map[string]any{"login": "open-bazaar"}},
				},
			})
		case "/repos/open-bazaar/plugin-latest/releases/latest":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": 900, "tag_name": "v1.2.0", "draft": false, "prerelease": false,
				"assets": []map[string]any{
					{"id": 901, "name": "plugin.zip", "browser_download_url": srv.URL + "/dl/stable.zip", "digest": "sha256:" + stableSHA},
				},
			})
		case "/repos/open-bazaar/plugin-latest/releases":
			// Only prereleases on page 1; /releases/latest must win.
			var page []map[string]any
			for i := 35; i >= 6; i-- {
				rel := makePreRelease(i)
				rel["assets"].([]map[string]any)[0]["browser_download_url"] = srv.URL + "/dl/pre.zip"
				page = append(page, rel)
			}
			_ = json.NewEncoder(w).Encode(page)
		case "/repos/open-bazaar/plugin-paginated/releases/latest":
			// Latest stable lacks plugin.zip, forcing pagination past 30 recent prereleases.
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": 910, "tag_name": "v1.3.0", "draft": false, "prerelease": false,
				"assets": []map[string]any{
					{"id": 911, "name": "README.md", "browser_download_url": srv.URL + "/dl/readme"},
				},
			})
		case "/repos/open-bazaar/plugin-paginated/releases":
			if r.URL.Query().Get("page") == "2" {
				_ = json.NewEncoder(w).Encode([]map[string]any{{
					"id": 920, "tag_name": "v1.2.0", "draft": false, "prerelease": false,
					"assets": []map[string]any{
						{"id": 921, "name": "plugin.zip", "browser_download_url": srv.URL + "/dl/stable.zip", "digest": "sha256:" + stableSHA},
					},
				}})
				return
			}
			var page []map[string]any
			for i := 35; i >= 6; i-- {
				rel := makePreRelease(i)
				rel["assets"].([]map[string]any)[0]["browser_download_url"] = srv.URL + "/dl/pre.zip"
				page = append(page, rel)
			}
			_ = json.NewEncoder(w).Encode(page)
		case "/repos/open-bazaar/plugin-preonly/releases":
			rel := makePreRelease(35)
			rel["assets"].([]map[string]any)[0]["browser_download_url"] = srv.URL + "/dl/pre.zip"
			_ = json.NewEncoder(w).Encode([]map[string]any{rel})
		case "/dl/stable.zip":
			_, _ = w.Write(stableBytes)
		case "/dl/pre.zip":
			_, _ = w.Write(preBytes)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := plugin.NewCatalogClient(t.TempDir())
	client.GitHubAPIBase = srv.URL
	client.HTTPClient = srv.Client()
	client.HostVersion = "0.4.0"

	// 1. Discovery selects v1.2.0 for both /releases/latest and paginated page-2 repos.
	pg, err := client.FetchPage(ctx, 1, "")
	if err != nil {
		t.Fatalf("FetchPage failed: %v", err)
	}
	if len(pg.Items) != 2 {
		t.Fatalf("expected 2 entries, got %+v", pg.Items)
	}
	for _, item := range pg.Items {
		if item.LatestVersion != "1.2.0" || item.Prerelease {
			t.Fatalf("expected stable 1.2.0 behind prereleases, got %+v", item)
		}
	}

	// 2. Untagged Resolve selects v1.2.0 for both repos.
	for _, repo := range []string{"open-bazaar/plugin-latest", "open-bazaar/plugin-paginated"} {
		res, err := client.Resolve(ctx, repo)
		if err != nil {
			t.Fatalf("Resolve(%s) failed: %v", repo, err)
		}
		res.Cleanup()
		if res.ExpectedSHA256 != stableSHA {
			t.Fatalf("Resolve(%s) picked prerelease instead of stable: %+v", repo, res)
		}
	}

	// 3. CheckUpdates for an installed stable plugin prefers v1.2.0 and never upgrades onto a prerelease-only repo.
	store := plugin.NewPackageStore(t.TempDir(), plugin.HostNode, "0.4.0")
	autoApprove := func(plugin.ApprovalPrompt) (bool, error) { return true, nil }
	if _, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: buildTestPluginZip(t, "br-stable", "1.0.0"),
		Source:      "github:open-bazaar/plugin-paginated",
		Approver:    autoApprove,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: buildTestPluginZip(t, "br-preonly", "1.0.0"),
		Source:      "github:open-bazaar/plugin-preonly",
		Approver:    autoApprove,
	}); err != nil {
		t.Fatal(err)
	}

	statuses, err := client.CheckUpdates(ctx, store)
	if err != nil {
		t.Fatalf("CheckUpdates failed: %v", err)
	}
	byID := make(map[string]plugin.PluginUpdateStatus, len(statuses))
	for _, st := range statuses {
		byID[st.ID] = st
	}
	if st := byID["br-stable"]; !st.UpdateAvailable || st.LatestVersion != "1.2.0" || st.Status != "update_available" {
		t.Fatalf("expected br-stable update to stable 1.2.0, got %+v", st)
	}
	if st := byID["br-preonly"]; st.UpdateAvailable || st.LatestVersion != "" || st.Status != "unknown" {
		t.Fatalf("expected stable install not to upgrade onto prerelease-only repo, got %+v", st)
	}
}

func TestCatalogClientResolveForUpdateMatchesPrereleasePolicy(t *testing.T) {
	ctx := t.Context()
	stableBytes, stableSHA := readFileAndSHA(t, buildTestPluginZip(t, "br-track", "1.0.0"))
	rc2Bytes, rc2SHA := readFileAndSHA(t, buildTestPluginZip(t, "br-track", "1.1.0-rc.2"))

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/open-bazaar/plugin-track/releases/latest":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": 10, "tag_name": "v1.0.0", "draft": false, "prerelease": false,
				"assets": []map[string]any{
					{"id": 11, "name": "plugin.zip", "browser_download_url": srv.URL + "/dl/1.0.0.zip", "digest": "sha256:" + stableSHA},
				},
			})
		case "/repos/open-bazaar/plugin-track/releases":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"id": 20, "tag_name": "v1.1.0-rc.2", "draft": false, "prerelease": true,
					"assets": []map[string]any{
						{"id": 21, "name": "plugin.zip", "browser_download_url": srv.URL + "/dl/1.1.0-rc.2.zip", "digest": "sha256:" + rc2SHA},
					},
				},
				{
					"id": 10, "tag_name": "v1.0.0", "draft": false, "prerelease": false,
					"assets": []map[string]any{
						{"id": 11, "name": "plugin.zip", "browser_download_url": srv.URL + "/dl/1.0.0.zip", "digest": "sha256:" + stableSHA},
					},
				},
			})
		case "/dl/1.0.0.zip":
			_, _ = w.Write(stableBytes)
		case "/dl/1.1.0-rc.2.zip":
			_, _ = w.Write(rc2Bytes)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	store := plugin.NewPackageStore(t.TempDir(), plugin.HostNode, "0.4.0")
	autoApprove := func(plugin.ApprovalPrompt) (bool, error) { return true, nil }
	if _, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: buildTestPluginZip(t, "br-track", "1.1.0-rc.1"),
		Source:      "github:open-bazaar/plugin-track",
		Approver:    autoApprove,
	}); err != nil {
		t.Fatal(err)
	}

	client := plugin.NewCatalogClient(store.StagingDir())
	client.GitHubAPIBase = srv.URL
	client.HTTPClient = srv.Client()
	client.HostVersion = "0.4.0"

	// 1. CheckUpdates advertises 1.1.0-rc.2 for installed 1.1.0-rc.1 even though older stable 1.0.0 exists.
	statuses, err := client.CheckUpdates(ctx, store)
	if err != nil || len(statuses) != 1 || !statuses[0].UpdateAvailable || statuses[0].LatestVersion != "1.1.0-rc.2" {
		t.Fatalf("expected prerelease update 1.1.0-rc.2, got statuses=%+v err=%v", statuses, err)
	}

	// 2. ResolveForUpdate for installed 1.1.0-rc.1 resolves 1.1.0-rc.2 (NOT downgrading to 1.0.0).
	resPre, err := client.ResolveForUpdate(ctx, "github:open-bazaar/plugin-track", "plugin.zip", "1.1.0-rc.1")
	if err != nil {
		t.Fatalf("ResolveForUpdate(prerelease) failed: %v", err)
	}
	defer resPre.Cleanup()
	if resPre.ExpectedSHA256 != rc2SHA {
		t.Fatalf("expected ResolveForUpdate(1.1.0-rc.1) to pick 1.1.0-rc.2 (%s), got %s", rc2SHA, resPre.ExpectedSHA256)
	}

	// 3. ResolveForUpdate for installed stable 1.0.0 stays on stable 1.0.0 (NOT jumping to 1.1.0-rc.2).
	resStable, err := client.ResolveForUpdate(ctx, "github:open-bazaar/plugin-track", "plugin.zip", "1.0.0")
	if err != nil {
		t.Fatalf("ResolveForUpdate(stable) failed: %v", err)
	}
	defer resStable.Cleanup()
	if resStable.ExpectedSHA256 != stableSHA {
		t.Fatalf("expected ResolveForUpdate(1.0.0) to stay on 1.0.0 (%s), got %s", stableSHA, resStable.ExpectedSHA256)
	}

	// 4. Build metadata containing '-' (e.g. 1.0.0+build-123) is still a STABLE version,
	//    so CheckUpdates and ResolveForUpdate must stay on stable 1.0.0, NOT jump to 1.1.0-rc.2.
	storeBuild := plugin.NewPackageStore(t.TempDir(), plugin.HostNode, "0.4.0")
	if _, err := storeBuild.Install(ctx, plugin.InstallOptions{
		ArchivePath: buildTestPluginZip(t, "br-track", "1.0.0+build-123"),
		Source:      "github:open-bazaar/plugin-track",
		Approver:    autoApprove,
	}); err != nil {
		t.Fatal(err)
	}
	buildStatuses, err := client.CheckUpdates(ctx, storeBuild)
	if err != nil || len(buildStatuses) != 1 || buildStatuses[0].UpdateAvailable || buildStatuses[0].LatestVersion != "1.0.0" {
		t.Fatalf("expected 1.0.0+build-123 to stay on stable 1.0.0, got statuses=%+v err=%v", buildStatuses, err)
	}
	resBuild, err := client.ResolveForUpdate(ctx, "github:open-bazaar/plugin-track", "plugin.zip", "1.0.0+build-123")
	if err != nil {
		t.Fatalf("ResolveForUpdate(1.0.0+build-123) failed: %v", err)
	}
	defer resBuild.Cleanup()
	if resBuild.ExpectedSHA256 != stableSHA {
		t.Fatalf("expected ResolveForUpdate(1.0.0+build-123) to stay on stable 1.0.0 (%s), got %s", stableSHA, resBuild.ExpectedSHA256)
	}
}

func TestCatalogClientSkipsUnrelatedZipToFindOlderPluginZip(t *testing.T) {
	ctx := t.Context()
	pluginBytes, pluginSHA := readFileAndSHA(t, buildTestPluginZip(t, "br-docs", "1.1.0"))
	docsBytes := []byte("not a plugin archive")

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/search/repositories":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"total_count": 1,
				"items": []map[string]any{
					{"id": 77, "full_name": "open-bazaar/plugin-docs", "owner": map[string]any{"login": "open-bazaar"}},
				},
			})
		case "/repos/open-bazaar/plugin-docs/releases/latest":
			// Latest release only publishes an unrelated docs.zip.
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": 700, "tag_name": "v1.2.0", "draft": false, "prerelease": false,
				"assets": []map[string]any{
					{"id": 701, "name": "docs.zip", "browser_download_url": srv.URL + "/dl/docs.zip"},
				},
			})
		case "/repos/open-bazaar/plugin-docs/releases":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"id": 700, "tag_name": "v1.2.0", "draft": false, "prerelease": false,
					"assets": []map[string]any{
						{"id": 701, "name": "docs.zip", "browser_download_url": srv.URL + "/dl/docs.zip"},
					},
				},
				{
					"id": 699, "tag_name": "v1.1.0", "draft": false, "prerelease": false,
					"assets": []map[string]any{
						{"id": 698, "name": "plugin.zip", "browser_download_url": srv.URL + "/dl/plugin.zip", "digest": "sha256:" + pluginSHA},
					},
				},
			})
		case "/dl/docs.zip":
			_, _ = w.Write(docsBytes)
		case "/dl/plugin.zip":
			_, _ = w.Write(pluginBytes)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := plugin.NewCatalogClient(t.TempDir())
	client.GitHubAPIBase = srv.URL
	client.HTTPClient = srv.Client()
	client.HostVersion = "0.4.0"

	pg, err := client.FetchPage(ctx, 1, "")
	if err != nil {
		t.Fatalf("FetchPage failed: %v", err)
	}
	if len(pg.Items) != 1 || pg.Items[0].LatestVersion != "1.1.0" || pg.Items[0].AssetName != "plugin.zip" {
		t.Fatalf("expected discovery to skip docs.zip and find v1.1.0 plugin.zip, got %+v", pg.Items)
	}

	store := plugin.NewPackageStore(t.TempDir(), plugin.HostNode, "0.4.0")
	if _, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: buildTestPluginZip(t, "br-docs", "1.0.0"),
		Source:      "github:open-bazaar/plugin-docs",
		Approver:    func(plugin.ApprovalPrompt) (bool, error) { return true, nil },
	}); err != nil {
		t.Fatal(err)
	}
	statuses, err := client.CheckUpdates(ctx, store)
	if err != nil || len(statuses) != 1 || !statuses[0].UpdateAvailable || statuses[0].LatestVersion != "1.1.0" {
		t.Fatalf("expected CheckUpdates to skip docs.zip and advertise 1.1.0, got statuses=%+v err=%v", statuses, err)
	}

	res, err := client.Resolve(ctx, "open-bazaar/plugin-docs")
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	defer res.Cleanup()
	if res.AssetName != "plugin.zip" || res.ExpectedSHA256 != pluginSHA {
		t.Fatalf("expected Resolve to select v1.1.0 plugin.zip, got %+v", res)
	}
}
