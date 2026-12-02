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
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func buildVersionBinary(t *testing.T, ver string) []byte {
	t.Helper()
	dir := t.TempDir()
	src := fmt.Sprintf("package main\nimport \"fmt\"\nfunc main() { fmt.Print(%q) }\n", ver)
	srcPath := filepath.Join(dir, "main.go")
	if err := os.WriteFile(srcPath, []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	outPath := filepath.Join(dir, BinaryName(runtime.GOOS))
	if out, err := exec.Command("go", "build", "-o", outPath, srcPath).CombinedOutput(); err != nil {
		t.Fatalf("go build %s: %v\n%s", ver, err, string(out))
	}
	data, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func packReleaseArchive(t *testing.T, goos string, bin []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	name := BinaryName(goos)
	if goos == "windows" {
		zw := zip.NewWriter(&buf)
		w, err := zw.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(bin); err != nil {
			t.Fatal(err)
		}
		if err := zw.Close(); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}
	gw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gw)
	if err := tw.WriteHeader(&tar.Header{
		Name:     name,
		Mode:     0o755,
		Size:     int64(len(bin)),
		Typeflag: tar.TypeReg,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(bin); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestCheckVerifyAndRCUpgrade(t *testing.T) {
	v1Bin := buildVersionBinary(t, "0.4.0-rc.1")
	v2Bin := buildVersionBinary(t, "0.4.0-rc.2")
	assetName := AssetName(runtime.GOOS, runtime.GOARCH)
	v2Archive := packReleaseArchive(t, runtime.GOOS, v2Bin)
	v2Sum := sha256.Sum256(v2Archive)
	badArchive := []byte("corrupted archive bytes")

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rel := func(ver string, pre, draft bool, assetPath, sumsPath string) githubRelease {
			return githubRelease{
				Tag:        TagPrefix + ver,
				Prerelease: pre,
				Draft:      draft,
				Assets: []githubAsset{
					{Name: assetName, URL: srv.URL + assetPath},
					{Name: checksumAssetName, URL: srv.URL + sumsPath},
				},
			}
		}
		switch r.URL.Path {
		case "/repos/" + DefaultRepo + "/releases":
			_ = json.MarshalWrite(w, []githubRelease{
				rel("0.4.0-rc.1", true, false, "/assets/v2", "/sums/v2"),
				rel("0.4.0-rc.2", true, false, "/assets/v2", "/sums/v2"),
				rel("0.4.0-rc.10", true, false, "/assets/bad", "/sums/v2"),
				rel("0.4.0-rc.99", true, true, "/assets/v2", "/sums/v2"), // draft ignored
			})
		case "/repos/" + DefaultRepo + "/releases/tags/cmd/bcn/v0.4.0-rc.2":
			_ = json.MarshalWrite(w, rel("0.4.0-rc.2", true, false, "/assets/v2", "/sums/v2"))
		case "/repos/" + DefaultRepo + "/releases/tags/cmd/bcn/v0.4.0-rc.10":
			_ = json.MarshalWrite(w, rel("0.4.0-rc.10", true, false, "/assets/bad", "/sums/v2"))
		case "/assets/v2":
			_, _ = w.Write(v2Archive)
		case "/assets/bad":
			_, _ = w.Write(badArchive)
		case "/sums/v2":
			fmt.Fprintf(w, "%s  %s\n", hex.EncodeToString(v2Sum[:]), assetName)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// Install initial rc.1 binary to a temp executable path.
	binDir := t.TempDir()
	exePath := filepath.Join(binDir, BinaryName(runtime.GOOS))
	if err := os.WriteFile(exePath, v1Bin, 0o755); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()

	// 1. RC build discovers numeric-highest non-draft RC (rc.10 > rc.2 > rc.1).
	mgr := &Manager{
		Running:         "0.4.0-rc.1",
		API:             srv.URL,
		Client:          srv.Client(),
		Executable:      exePath,
		ForegroundCheck: func() bool { return false },
	}
	gotAvail, err := mgr.Check(ctx)
	if err != nil || gotAvail != "0.4.0-rc.10" || mgr.Available() != "0.4.0-rc.10" {
		t.Fatalf("Check(rc.1) = (%q, %v), want 0.4.0-rc.10", gotAvail, err)
	}

	// 2. Stable build ignores prereleases; dev build skips network cleanly.
	stable := &Manager{Running: "0.4.0", API: srv.URL, Client: srv.Client()}
	if avail, err := stable.Check(ctx); err != nil || avail != "" {
		t.Fatalf("Check(0.4.0) = (%q, %v), want empty", avail, err)
	}
	dev := &Manager{Running: "dev", API: "http://127.0.0.1:1"}
	if avail, err := dev.Check(ctx); err != nil || avail != "" {
		t.Fatalf("Check(dev) = (%q, %v), want empty without network", avail, err)
	}

	// 3. SHA256SUMS mismatch rejects upgrade and leaves v1 binary untouched.
	if _, err := mgr.Install(ctx, "0.4.0-rc.10"); err == nil || !strings.Contains(err.Error(), "SHA256SUMS mismatch") {
		t.Fatalf("expected SHA256SUMS mismatch, got %v", err)
	}

	// 4. Foreground Windows guard rejects upgrade with ErrUnsupportedUpgrade.
	fgMgr := &Manager{
		Running:         "0.4.0-rc.1",
		API:             srv.URL,
		Client:          srv.Client(),
		Executable:      exePath,
		ForegroundCheck: func() bool { return true },
	}
	if _, err := fgMgr.Install(ctx, "0.4.0-rc.2"); !errors.Is(err, ErrUnsupportedUpgrade) {
		t.Fatalf("foreground Install err = %v, want ErrUnsupportedUpgrade", err)
	}

	// 5. Real RC-to-RC upgrade (0.4.0-rc.1 -> 0.4.0-rc.2) swaps executable and runs v2.
	if ver, err := mgr.Install(ctx, "0.4.0-rc.2"); err != nil || ver != "0.4.0-rc.2" {
		t.Fatalf("Install(0.4.0-rc.2) = (%q, %v)", ver, err)
	}
	// Running process's in-memory version stays rc.1 until restart!
	if mgr.Version() != "0.4.0-rc.1" {
		t.Fatalf("in-memory version changed before restart: %q", mgr.Version())
	}
	out, err := exec.Command(exePath).Output()
	if err != nil || string(out) != "0.4.0-rc.2" {
		t.Fatalf("upgraded binary output = %q err=%v, want 0.4.0-rc.2", string(out), err)
	}
	if runtime.GOOS == "windows" {
		if _, err := os.Stat(exePath + ".old"); err != nil {
			t.Fatalf("expected .old backup on Windows: %v", err)
		}
		_ = os.Remove(exePath + ".old")
	}
}
