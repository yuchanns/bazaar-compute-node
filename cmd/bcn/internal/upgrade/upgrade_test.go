package upgrade

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func buildVersionBinary(t *testing.T, dir, name, ver string) string {
	t.Helper()
	srcDir := filepath.Join(dir, "src-"+ver)
	if err := os.MkdirAll(srcDir, 0o755); err != nil {
		t.Fatal(err)
	}
	src := fmt.Sprintf("package main\nimport \"fmt\"\nfunc main() { fmt.Println(%q) }\n", ver)
	if err := os.WriteFile(filepath.Join(srcDir, "main.go"), []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, name)
	cmd := exec.Command("go", "build", "-o", out, filepath.Join(srcDir, "main.go"))
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build test binary %s: %v\n%s", ver, err, output)
	}
	return out
}

func packReleaseArchive(t *testing.T, goos, binName string, binBytes []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	if goos == "windows" {
		zw := zip.NewWriter(&buf)
		fw, err := zw.Create(binName)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fw.Write(binBytes); err != nil {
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
		Name:     binName,
		Mode:     0o755,
		Size:     int64(len(binBytes)),
		Typeflag: tar.TypeReg,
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

func TestUpgradeDiscoveryChecksumAndBinarySwap(t *testing.T) {
	dir := t.TempDir()
	binName := BinaryName(runtime.GOOS)
	assetName := AssetName(runtime.GOOS, runtime.GOARCH)

	targetExe := buildVersionBinary(t, dir, binName, "0.4.0-rc.1")
	rc2Path := buildVersionBinary(t, dir, "rc2-"+binName, "0.4.0-rc.2")
	rc2Bytes, err := os.ReadFile(rc2Path)
	if err != nil {
		t.Fatal(err)
	}
	archiveBytes := packReleaseArchive(t, runtime.GOOS, binName, rc2Bytes)
	sum := sha256.Sum256(archiveBytes)
	validSums := fmt.Sprintf("%s  %s\n", hex.EncodeToString(sum[:]), assetName)
	badSums := fmt.Sprintf("%s  %s\n", strings.Repeat("0", 64), assetName)

	type apiAsset struct {
		ID   int64  `json:"id"`
		Name string `json:"name"`
	}
	type apiRelease struct {
		Tag        string     `json:"tag_name"`
		Draft      bool       `json:"draft"`
		Prerelease bool       `json:"prerelease"`
		Assets     []apiAsset `json:"assets"`
	}

	var serveBadChecksum atomic.Bool
	var listCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/yuchanns/bazaar-compute-node/releases":
			listCalls.Add(1)
			rels := []apiRelease{
				{
					Tag:        "cmd/bcn/v0.4.0-rc.1",
					Prerelease: true,
					Assets:     []apiAsset{{ID: 11, Name: assetName}, {ID: 12, Name: "SHA256SUMS"}},
				},
				{
					Tag:        "cmd/bcn/v0.4.0-rc.2",
					Prerelease: true,
					Assets:     []apiAsset{{ID: 21, Name: assetName}, {ID: 22, Name: "SHA256SUMS"}},
				},
				{
					Tag:        "cmd/bcn/v0.5.0-rc.1",
					Draft:      true,
					Prerelease: true,
					Assets:     []apiAsset{{ID: 31, Name: assetName}, {ID: 32, Name: "SHA256SUMS"}},
				},
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.MarshalWrite(w, rels)
		case "/repos/yuchanns/bazaar-compute-node/releases/tags/cmd/bcn/v0.4.0-rc.2":
			rel := apiRelease{
				Tag:        "cmd/bcn/v0.4.0-rc.2",
				Prerelease: true,
				Assets:     []apiAsset{{ID: 21, Name: assetName}, {ID: 22, Name: "SHA256SUMS"}},
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.MarshalWrite(w, rel)
		case "/repos/yuchanns/bazaar-compute-node/releases/tags/cmd/bcn/v9.9.9":
			http.Error(w, `{"message":"API rate limit exceeded"}`, http.StatusForbidden)
		case "/repos/yuchanns/bazaar-compute-node/releases/assets/21":
			_, _ = w.Write(archiveBytes)
		case "/repos/yuchanns/bazaar-compute-node/releases/assets/22":
			if serveBadChecksum.Load() {
				_, _ = w.Write([]byte(badSums))
				return
			}
			_, _ = w.Write([]byte(validSums))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	mgr := &Manager{
		Running:    "0.4.0-rc.1",
		API:        srv.URL,
		Client:     srv.Client(),
		Executable: targetExe,
	}

	// Pre-release build discovers newer rc.2 and ignores draft rc.
	check, err := mgr.Check(context.Background())
	if err != nil || check.UpToDate || check.Latest != "0.4.0-rc.2" {
		t.Fatalf("Check(rc.1) = %+v err=%v", check, err)
	}

	// Stable build ignores pre-releases unless IncludePrerelease is set.
	stableMgr := &Manager{Running: "0.3.9", API: srv.URL, Client: srv.Client()}
	if got, err := stableMgr.Check(context.Background()); err != nil || !got.UpToDate {
		t.Fatalf("stable Check = %+v err=%v, want up to date", got, err)
	}
	stableMgr.IncludePrerelease = true
	if got, err := stableMgr.Check(context.Background()); err != nil || got.UpToDate || got.Latest != "0.4.0-rc.2" {
		t.Fatalf("stable Check(--prerelease) = %+v err=%v", got, err)
	}

	// Explicit tag lookup failure surfaces the original error without falling back to ListReleases.
	beforeCalls := listCalls.Load()
	if _, err := mgr.Install(context.Background(), "9.9.9"); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("explicit tag 403 err = %v, want 403 error", err)
	}
	if listCalls.Load() != beforeCalls {
		t.Fatalf("GetReleaseByTag error unexpectedly fell back to ListReleases (%d -> %d)", beforeCalls, listCalls.Load())
	}

	// Dev build skips background Watch polling without hitting the API.
	watchCalled := false
	devMgr := &Manager{Running: "dev", API: "http://127.0.0.1:1"}
	devMgr.Watch(context.Background(), time.Hour, func(string) { watchCalled = true })
	if watchCalled {
		t.Fatal("dev Watch unexpectedly polled")
	}

	// Checksum mismatch rejects installation without replacing targetExe.
	serveBadChecksum.Store(true)
	if _, err := mgr.Install(context.Background(), "cmd/bcn/v0.4.0-rc.2"); err == nil || !strings.Contains(err.Error(), "SHA256SUMS mismatch") {
		t.Fatalf("bad checksum err = %v, want SHA256SUMS mismatch", err)
	}
	serveBadChecksum.Store(false)

	// Valid install verifies SHA256SUMS and replaces targetExe atomically via minio/selfupdate.
	res, err := mgr.Install(context.Background(), "")
	if err != nil || res.UpToDate || res.Installed != "0.4.0-rc.2" || res.TargetPath != targetExe {
		t.Fatalf("Install = %+v err=%v", res, err)
	}
	out, err := exec.Command(targetExe).CombinedOutput()
	if err != nil || strings.TrimSpace(string(out)) != "0.4.0-rc.2" {
		t.Fatalf("upgraded binary output = %q err=%v, want 0.4.0-rc.2", string(out), err)
	}

	// Watch delivers update notice callback on release builds.
	watchCtx, cancelWatch := context.WithCancel(context.Background())
	gotNotice := make(chan string, 1)
	go mgr.Watch(watchCtx, time.Hour, func(latest string) {
		select {
		case gotNotice <- latest:
		default:
		}
	})
	select {
	case v := <-gotNotice:
		cancelWatch()
		if v != "0.4.0-rc.2" {
			t.Fatalf("Watch callback = %q, want 0.4.0-rc.2", v)
		}
	case <-time.After(5 * time.Second):
		cancelWatch()
		t.Fatal("timed out waiting for Watch callback")
	}
}
