package upgrade_test

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/upgrade"
)

func makeArchive(t *testing.T, goos string, binBytes []byte) []byte {
	t.Helper()
	binName := "bcn"
	if goos == "windows" {
		binName = "bcn.exe"
	}
	var buf bytes.Buffer
	if goos == "windows" {
		zw := zip.NewWriter(&buf)
		w, err := zw.Create(binName)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(binBytes); err != nil {
			t.Fatal(err)
		}
		if err := zw.Close(); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	if err := tw.WriteHeader(&tar.Header{
		Name: binName,
		Mode: 0o755,
		Size: int64(len(binBytes)),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(binBytes); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestCompareVersions(t *testing.T) {
	if upgrade.CompareVersions("0.4.0", "0.4.1") >= 0 {
		t.Fatal("expected 0.4.0 < 0.4.1")
	}
	if upgrade.CompareVersions("v0.4.1", "0.4.1") != 0 {
		t.Fatal("expected v0.4.1 == 0.4.1")
	}
	if upgrade.CompareVersions("0.4.0", "0.4.0-rc.1") <= 0 {
		t.Fatal("expected release 0.4.0 > prerelease 0.4.0-rc.1")
	}
	if upgrade.CompareVersions("0.4.0-rc.10", "0.4.0-rc.2") <= 0 {
		t.Fatal("expected 0.4.0-rc.10 > 0.4.0-rc.2 (numeric SemVer prerelease comparison)")
	}
	if upgrade.CompareVersions("1.0.0", "0.9.9") <= 0 {
		t.Fatal("expected 1.0.0 > 0.9.9")
	}
}

func TestUpgradeCheckApplyChecksumAndSupervisorProtection(t *testing.T) {
	ctx := context.Background()
	goos := runtime.GOOS
	goarch := runtime.GOARCH
	assetName := upgrade.ExpectedAssetName(goos, goarch)

	newBinContent := []byte("#!/bin/sh\necho bcn 0.4.2\n")
	if goos == "windows" {
		newBinContent = []byte("fake-windows-binary-0.4.2")
	}
	archiveBytes := makeArchive(t, goos, newBinContent)
	sum := sha256.Sum256(archiveBytes)
	goodSHA := hex.EncodeToString(sum[:])

	serveBadChecksum := false
	omitChecksum := false

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/yuchanns/bazaar-compute-node/releases":
			assets := []map[string]any{{
				"name":                 assetName,
				"browser_download_url": srv.URL + "/dl/" + assetName + "?token=presigned",
			}}
			if !omitChecksum {
				assets = append(assets, map[string]any{
					"name":                 "SHA256SUMS",
					"browser_download_url": srv.URL + "/dl/SHA256SUMS",
				})
			}
			_ = json.NewEncoder(w).Encode([]map[string]any{
				// Unrelated sibling command release with higher version must be ignored by bcn.
				{
					"tag_name":   "cmd/bcn-migrate/v9.9.9",
					"draft":      false,
					"prerelease": false,
					"assets":     assets,
				},
				// Higher prerelease must be skipped for stable CurrentVersion.
				{
					"tag_name":   "cmd/bcn/v0.4.3-rc.1",
					"draft":      false,
					"prerelease": true,
					"assets":     assets,
				},
				{
					"tag_name":   "cmd/bcn/v0.4.2",
					"draft":      false,
					"prerelease": false,
					"assets":     assets,
				},
			})
		case "/dl/" + assetName:
			_, _ = w.Write(archiveBytes)
		case "/dl/SHA256SUMS":
			hash := goodSHA
			if serveBadChecksum {
				hash = strings.Repeat("0", 64)
			}
			_, _ = fmt.Fprintf(w, "%s  %s\n", hash, assetName)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// 1. Check detects 0.4.0 -> 0.4.2 while ignoring cmd/bcn-migrate/v9.9.9 and cmd/bcn/v0.4.3-rc.1.
	chk, err := upgrade.Check(ctx, upgrade.Options{
		CurrentVersion: "0.4.0",
		GitHubAPIBase:  srv.URL,
		GOOS:           goos,
		GOARCH:         goarch,
	})
	if err != nil {
		t.Fatalf("Check failed: %v", err)
	}
	if chk.UpToDate || chk.LatestVersion != "0.4.2" || chk.Release.TagName != "cmd/bcn/v0.4.2" || chk.Release.SHA256 != goodSHA {
		t.Fatalf("unexpected Check result: %+v", chk)
	}

	targetDir := t.TempDir()
	targetBin := filepath.Join(targetDir, "bcn")
	if goos == "windows" {
		targetBin = filepath.Join(targetDir, "bcn.exe")
	}
	if err := os.WriteFile(targetBin, []byte("old-binary"), 0o755); err != nil {
		t.Fatal(err)
	}

	// 2. Fail-closed when SHA256SUMS is missing.
	omitChecksum = true
	_, err = upgrade.Apply(ctx, upgrade.Options{
		CurrentVersion: "0.4.0",
		GitHubAPIBase:  srv.URL,
		TargetPath:     targetBin,
		SkipVerify:     true,
	})
	if !errors.Is(err, upgrade.ErrChecksumMissing) {
		t.Fatalf("expected ErrChecksumMissing, got %v", err)
	}
	omitChecksum = false

	// 3. Fail-closed when SHA256SUMS mismatches.
	serveBadChecksum = true
	_, err = upgrade.Apply(ctx, upgrade.Options{
		CurrentVersion: "0.4.0",
		GitHubAPIBase:  srv.URL,
		TargetPath:     targetBin,
		SkipVerify:     true,
	})
	if !errors.Is(err, upgrade.ErrChecksumMismatch) {
		t.Fatalf("expected ErrChecksumMismatch, got %v", err)
	}
	serveBadChecksum = false

	// 4. Refuse overwriting ephemeral supervisor copy bcn.running.
	runningCopy := filepath.Join(targetDir, "bcn.running")
	if _, err := upgrade.Apply(ctx, upgrade.Options{
		CurrentVersion: "0.4.0",
		GitHubAPIBase:  srv.URL,
		TargetPath:     runningCopy,
		SkipVerify:     true,
	}); err == nil || !strings.Contains(err.Error(), "bcn.running") {
		t.Fatalf("expected bcn.running protection error, got %v", err)
	}

	// 5. Happy path: downloads archive with query string, verifies SHA-256, extracts, and atomically replaces binary!
	res, err := upgrade.Apply(ctx, upgrade.Options{
		CurrentVersion: "0.4.0",
		GitHubAPIBase:  srv.URL,
		TargetPath:     targetBin,
		SkipVerify:     goos == "windows", // on Unix, #!/bin/sh mock actually passes real `bcn version` smoke test!
	})
	if err != nil {
		t.Fatalf("Apply failed: %v", err)
	}
	if !res.Applied || res.LatestVersion != "0.4.2" {
		t.Fatalf("unexpected Apply result: %+v", res)
	}
	gotBytes, err := os.ReadFile(targetBin)
	if err != nil || !bytes.Equal(gotBytes, newBinContent) {
		t.Fatalf("target binary was not replaced cleanly: got=%q err=%v", string(gotBytes), err)
	}

	// 6. Repeated swap cleans up any stale .old backup files on Windows without failing.
	staleOld1 := targetBin + ".old"
	staleOld2 := targetBin + ".99999.12345.old"
	if err := os.WriteFile(staleOld1, []byte("stale1"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(staleOld2, []byte("stale2"), 0o600); err != nil {
		t.Fatal(err)
	}
	res2, err := upgrade.Apply(ctx, upgrade.Options{
		CurrentVersion: "0.4.0",
		GitHubAPIBase:  srv.URL,
		TargetPath:     targetBin,
		SkipVerify:     goos == "windows",
	})
	if err != nil || !res2.Applied {
		t.Fatalf("second Apply failed: res=%+v err=%v", res2, err)
	}
	if goos == "windows" {
		for _, stale := range []string{staleOld1, staleOld2} {
			if _, err := os.Stat(stale); !os.IsNotExist(err) {
				t.Fatalf("expected stale backup %s to be cleaned up on Windows, stat err=%v", stale, err)
			}
		}
	}
}

func TestGoProxyDiscoveryDirectDownloadAndPrereleaseSelection(t *testing.T) {
	ctx := context.Background()
	goos := runtime.GOOS
	goarch := runtime.GOARCH
	assetName := upgrade.ExpectedAssetName(goos, goarch)

	newBinContent := []byte("#!/bin/sh\necho bcn 0.4.5\n")
	if goos == "windows" {
		newBinContent = []byte("fake-windows-binary-0.4.5")
	}
	archiveBytes := makeArchive(t, goos, newBinContent)
	sum := sha256.Sum256(archiveBytes)
	goodSHA := hex.EncodeToString(sum[:])

	// First proxy intentionally fails (503) to exercise multi-proxy fallback.
	failingProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "mirror unavailable", http.StatusServiceUnavailable)
	}))
	defer failingProxy.Close()

	// Second proxy implements GOPROXY protocol including uppercase module escaping (MyOrg -> !my!org).
	goodProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/github.com/!my!org/bazaar-compute/@latest":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Version": "v0.4.5",
				"Time":    "2026-11-24T12:00:00Z",
			})
		case "/github.com/!my!org/bazaar-compute/@v/list":
			_, _ = w.Write([]byte("v0.4.0\nv0.4.5\nv0.4.6-rc.2\nv0.4.6-rc.10\nv0.0.0-20261124010203-abcdef123456\n"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer goodProxy.Close()

	// Direct GitHub Release server (ZERO api.github.com calls!).
	var apiHits int
	releaseSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/repos/") {
			apiHits++
			http.Error(w, "api.github.com must not be called", http.StatusForbidden)
			return
		}
		switch r.URL.Path {
		case "/MyOrg/bazaar-compute/releases/download/v0.4.5/SHA256SUMS",
			"/MyOrg/bazaar-compute/releases/download/v0.4.6-rc.10/SHA256SUMS":
			_, _ = fmt.Fprintf(w, "%s  %s\n", goodSHA, assetName)
		case "/MyOrg/bazaar-compute/releases/download/v0.4.5/" + assetName:
			_, _ = w.Write(archiveBytes)
		default:
			http.NotFound(w, r)
		}
	}))
	defer releaseSrv.Close()

	proxyChain := failingProxy.URL + "," + goodProxy.URL + ",direct"

	// 1. Stable check uses @latest + direct SHA256SUMS with multi-proxy fallback and uppercase escaping.
	chk, err := upgrade.Check(ctx, upgrade.Options{
		CurrentVersion:      "0.4.0",
		Repo:                "MyOrg/bazaar-compute",
		GoProxy:             proxyChain,
		ReleaseDownloadBase: releaseSrv.URL,
		GOOS:                goos,
		GOARCH:              goarch,
	})
	if err != nil {
		t.Fatalf("GOPROXY Check failed: %v", err)
	}
	if chk.UpToDate || chk.LatestVersion != "0.4.5" || chk.Release.SHA256 != goodSHA {
		t.Fatalf("unexpected GOPROXY Check result: %+v", chk)
	}

	// 2. Prerelease current version auto-enables @v/list and selects v0.4.6-rc.10 over rc.2 while ignoring pseudo-versions.
	preChk, err := upgrade.Check(ctx, upgrade.Options{
		CurrentVersion:      "0.4.6-rc.1",
		Repo:                "MyOrg/bazaar-compute",
		GoProxy:             proxyChain,
		ReleaseDownloadBase: releaseSrv.URL,
		GOOS:                goos,
		GOARCH:              goarch,
	})
	if err != nil {
		t.Fatalf("prerelease GOPROXY Check failed: %v", err)
	}
	if preChk.UpToDate || preChk.LatestVersion != "0.4.6-rc.10" {
		t.Fatalf("expected prerelease latest 0.4.6-rc.10, got %+v", preChk)
	}

	// 3. Direct Apply downloads via ReleaseDownloadBase, verifies SHA-256, and swaps binary cleanly with zero GitHub API calls.
	targetBin := filepath.Join(t.TempDir(), "bcn")
	if goos == "windows" {
		targetBin += ".exe"
	}
	if err := os.WriteFile(targetBin, []byte("old"), 0o755); err != nil {
		t.Fatal(err)
	}
	res, err := upgrade.Apply(ctx, upgrade.Options{
		CurrentVersion:      "0.4.0",
		Repo:                "MyOrg/bazaar-compute",
		GoProxy:             proxyChain,
		ReleaseDownloadBase: releaseSrv.URL,
		TargetPath:          targetBin,
		SkipVerify:          goos == "windows",
	})
	if err != nil {
		t.Fatalf("direct Apply failed: %v", err)
	}
	if !res.Applied || res.LatestVersion != "0.4.5" {
		t.Fatalf("unexpected Apply result: %+v", res)
	}
	if apiHits != 0 {
		t.Fatalf("expected zero GitHub API calls, got %d", apiHits)
	}
}

func TestUpgradeGitHubAPIDiscoveryHonorsPrerelease(t *testing.T) {
	ctx := context.Background()
	goos := runtime.GOOS
	goarch := runtime.GOARCH
	assetName := upgrade.ExpectedAssetName(goos, goarch)
	goodSHA := strings.Repeat("a", 64)

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/yuchanns/bazaar-compute-node/releases":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"tag_name":   "cmd/bcn-migrate/v9.0.0",
					"draft":      false,
					"prerelease": false,
					"assets":     []map[string]any{{"name": assetName, "browser_download_url": srv.URL + "/other-cmd", "digest": "sha256:" + goodSHA}},
				},
				{
					"tag_name":   "cmd/bcn/v0.4.1-rc.5",
					"draft":      true,
					"prerelease": true,
					"assets":     []map[string]any{{"name": assetName, "browser_download_url": srv.URL + "/draft", "digest": "sha256:" + goodSHA}},
				},
				{
					"tag_name":   "cmd/bcn/v0.4.0",
					"draft":      false,
					"prerelease": false,
					"assets":     []map[string]any{{"name": assetName, "browser_download_url": srv.URL + "/stable", "digest": "sha256:" + goodSHA}},
				},
				{
					"tag_name":   "cmd/bcn/v0.4.1-rc.2",
					"draft":      false,
					"prerelease": true,
					"assets":     []map[string]any{{"name": assetName, "browser_download_url": srv.URL + "/rc2", "digest": "sha256:" + goodSHA}},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// CurrentVersion is a prerelease -> auto-enables IncludePrerelease and selects cmd/bcn/v0.4.1-rc.2
	// over cmd/bcn/v0.4.0 while skipping draft rc.5 and unrelated cmd/bcn-migrate/v9.0.0.
	chk, err := upgrade.Check(ctx, upgrade.Options{
		CurrentVersion: "0.4.1-rc.1",
		GitHubAPIBase:  srv.URL,
		GOOS:           goos,
		GOARCH:         goarch,
	})
	if err != nil {
		t.Fatalf("prerelease GitHub API Check failed: %v", err)
	}
	if chk.UpToDate || chk.LatestVersion != "0.4.1-rc.2" || chk.Release.TagName != "cmd/bcn/v0.4.1-rc.2" {
		t.Fatalf("expected prerelease latest 0.4.1-rc.2 (cmd/bcn/v0.4.1-rc.2), got %+v", chk)
	}
}

func TestSubmoduleGoProxyAndExplicitTargetTagDiscovery(t *testing.T) {
	ctx := context.Background()
	goos := runtime.GOOS
	goarch := runtime.GOARCH
	assetName := upgrade.ExpectedAssetName(goos, goarch)
	goodSHA := strings.Repeat("b", 64)

	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/github.com/yuchanns/bazaar-compute-node/cmd/bcn/@latest":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Version": "v0.4.5",
				"Time":    "2026-11-29T00:00:00Z",
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer proxySrv.Close()

	releaseSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/yuchanns/bazaar-compute-node/releases/download/cmd/bcn/v0.4.5/SHA256SUMS":
			_, _ = fmt.Fprintf(w, "%s  %s\n", goodSHA, assetName)
		default:
			http.NotFound(w, r)
		}
	}))
	defer releaseSrv.Close()

	// Default Repo uses DefaultModulePath (cmd/bcn) and cmd/bcn/ Git tag prefix.
	chk, err := upgrade.Check(ctx, upgrade.Options{
		CurrentVersion:      "0.4.0",
		GoProxy:             proxySrv.URL,
		ReleaseDownloadBase: releaseSrv.URL,
		GOOS:                goos,
		GOARCH:              goarch,
	})
	if err != nil {
		t.Fatalf("default submodule GOPROXY Check failed: %v", err)
	}
	if chk.UpToDate || chk.LatestVersion != "0.4.5" || chk.Release.TagName != "cmd/bcn/v0.4.5" || chk.Release.SHA256 != goodSHA {
		t.Fatalf("unexpected default submodule Check result: %+v", chk)
	}

	// Explicit TargetTag accepts bare version, v-prefixed version, or full submodule tag.
	for _, rawTarget := range []string{"0.4.5", "v0.4.5", "cmd/bcn/v0.4.5"} {
		res, err := upgrade.Check(ctx, upgrade.Options{
			CurrentVersion:      "0.4.0",
			TargetTag:           rawTarget,
			ReleaseDownloadBase: releaseSrv.URL,
			GOOS:                goos,
			GOARCH:              goarch,
		})
		if err != nil {
			t.Fatalf("Check(TargetTag=%q) failed: %v", rawTarget, err)
		}
		if res.LatestVersion != "0.4.5" || res.Release.TagName != "cmd/bcn/v0.4.5" {
			t.Fatalf("Check(TargetTag=%q) unexpected result: %+v", rawTarget, res)
		}
	}
}

func TestUpgradeGitHubAPIDiscoveryPaginatesAcrossSiblingCommandReleases(t *testing.T) {
	ctx := context.Background()
	goos := runtime.GOOS
	goarch := runtime.GOARCH
	assetName := upgrade.ExpectedAssetName(goos, goarch)
	goodSHA := strings.Repeat("c", 64)

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/repos/yuchanns/bazaar-compute-node/releases" {
			http.NotFound(w, r)
			return
		}
		switch r.URL.Query().Get("page") {
		case "", "1":
			w.Header().Set("Link", fmt.Sprintf(`<%s/repos/yuchanns/bazaar-compute-node/releases?per_page=100&page=2>; rel="next"`, srv.URL))
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"tag_name":   "cmd/bcn-migrate/v0.5.0",
					"draft":      false,
					"prerelease": false,
					"assets":     []map[string]any{{"name": assetName, "browser_download_url": srv.URL + "/migrate", "digest": "sha256:" + goodSHA}},
				},
				{
					"tag_name":   "cmd/bcn/v0.4.3-rc.1",
					"draft":      false,
					"prerelease": true,
					"assets":     []map[string]any{{"name": assetName, "browser_download_url": srv.URL + "/rc1", "digest": "sha256:" + goodSHA}},
				},
			})
		case "2":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"tag_name":   "cmd/bcn/v0.4.2",
					"draft":      false,
					"prerelease": false,
					"assets":     []map[string]any{{"name": assetName, "browser_download_url": srv.URL + "/stable", "digest": "sha256:" + goodSHA}},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	chk, err := upgrade.Check(ctx, upgrade.Options{
		CurrentVersion: "0.4.0",
		GitHubAPIBase:  srv.URL,
		GOOS:           goos,
		GOARCH:         goarch,
	})
	if err != nil {
		t.Fatalf("paginated GitHub API Check failed: %v", err)
	}
	if chk.UpToDate || chk.LatestVersion != "0.4.2" || chk.Release.TagName != "cmd/bcn/v0.4.2" {
		t.Fatalf("expected paginated stable release 0.4.2 (cmd/bcn/v0.4.2), got %+v", chk)
	}
}

func TestIsReleaseTagRejectsAllGoPseudoVersionForms(t *testing.T) {
	valid := []string{"v0.4.0", "v0.4.0-rc.1", "v1.2.3-beta.2", "0.4.1"}
	for _, v := range valid {
		if !upgrade.IsReleaseTag(v) {
			t.Errorf("expected IsReleaseTag(%q) == true", v)
		}
	}
	invalid := []string{
		"v0.0.0-20261128115837-71fd02fd9fb8",
		"v0.2.4-0.20261128115837-71fd02fd9fb8",
		"v0.4.0-rc.1.0.20261128115837-71fd02fd9fb8",
		"(devel)",
	}
	for _, v := range invalid {
		if upgrade.IsReleaseTag(v) {
			t.Errorf("expected IsReleaseTag(%q) == false", v)
		}
	}
}
