package plugin_test

import (
	"archive/zip"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

func buildMinimalPluginZip(t *testing.T, id, version string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), id+"-"+version+".zip")
	f, err := os.Create(p)
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(f)
	manifest := `
id = "` + id + `"
name = "` + id + `"
kind = "channel"
version = "` + version + `"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
capabilities = ["turn_events"]
`
	w, err := zw.Create("plugin.toml")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte(manifest)); err != nil {
		t.Fatal(err)
	}
	w2, err := zw.Create("index.lua")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w2.Write([]byte("return { connect = function() end, send = function() return { status = 'sent' } end, disconnect = function() end, onTurnEvent = function() end }\n")); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	return p
}

// Verifies 0.3 / Opus 5.5 plugin lifecycle & security parity:
// 1) RequireUpgrade rejects downgrades with ErrDowngrade.
// 2) Re-installing after --pending restores Enabled=true.
// 3) Reconcile recovers an interrupted atomicReplacePackage (.bak left behind).
// 4) Permissions.IsEmpty accounts for Crypto.
// 5) Direct-URL install rejects non-loopback http:// and HTTPS->HTTP downgrade redirects.
func TestPluginLifecycleDowngradePendingBakRecoveryAndHTTPSParity(t *testing.T) {
	ctx := context.Background()

	// 1. Permissions.IsEmpty must return false when Crypto=true.
	if (plugin.Permissions{Crypto: true}).IsEmpty() {
		t.Fatal("Permissions{Crypto: true}.IsEmpty() must be false")
	}

	home := t.TempDir()
	store := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0")
	allowAll := func(plugin.ApprovalPrompt) (bool, error) { return true, nil }

	v100 := buildMinimalPluginZip(t, "test-chan", "1.0.0")
	v120 := buildMinimalPluginZip(t, "test-chan", "1.2.0")

	const src = "github:open-bazaar/plugin-test-chan"

	// 2. Stage pending install (--pending sets Enabled=false), then normal install must restore Enabled=true!
	resPending, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: v100,
		Source:      src,
		PendingOnly: true,
	})
	if err != nil || !resPending.Pending {
		t.Fatalf("pending install: res=%+v err=%v", resPending, err)
	}
	if rec, ok, _ := store.Get("test-chan"); !ok || rec.Enabled {
		t.Fatalf("expected pending receipt Enabled=false, got ok=%v rec=%+v", ok, rec)
	}

	resInstalled, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: v120,
		Source:      src,
		Approver:    allowAll,
	})
	if err != nil || resInstalled.Pending {
		t.Fatalf("install after pending: res=%+v err=%v", resInstalled, err)
	}
	if rec, ok, _ := store.Get("test-chan"); !ok || !rec.Enabled || rec.Version != "1.2.0" {
		t.Fatalf("install after --pending must enable plugin 1.2.0, got ok=%v rec=%+v", ok, rec)
	}

	// 3. RequireUpgrade refuses silent downgrade (1.2.0 -> 1.0.0) with ErrDowngrade!
	if _, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath:    v100,
		Source:         src,
		RequireUpgrade: true,
		Approver:       allowAll,
	}); !errors.Is(err, plugin.ErrDowngrade) {
		t.Fatalf("expected ErrDowngrade when updating 1.2.0 -> 1.0.0 with RequireUpgrade, got %v", err)
	}

	// 4. ReleaseVersionMatches checks tag vs manifest version.
	if !plugin.ReleaseVersionMatches("v1.2.0", "1.2.0") {
		t.Fatal("expected v1.2.0 to match 1.2.0")
	}
	if plugin.ReleaseVersionMatches("v1.0.0", "1.2.0") {
		t.Fatal("expected v1.0.0 NOT to match 1.2.0")
	}

	// 5. Reconcile recovers interrupted atomicReplacePackage where plugin.zip is missing and plugin.zip.bak remains.
	pkgPath := store.PackagePath("test-chan")
	bakPath := pkgPath + ".bak"
	if err := os.Rename(pkgPath, bakPath); err != nil {
		t.Fatalf("simulate crash mid-replace: %v", err)
	}
	issues, err := store.Reconcile(ctx)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if _, statErr := os.Stat(pkgPath); statErr != nil {
		t.Fatalf("expected Reconcile to restore plugin.zip from .bak, stat err=%v issues=%+v", statErr, issues)
	}
	if _, bakStat := os.Stat(bakPath); !errors.Is(bakStat, os.ErrNotExist) {
		t.Fatalf("expected .bak to be removed after recovery, err=%v", bakStat)
	}

	// 6. Direct-URL download rejects non-loopback http:// and HTTPS -> HTTP downgrade redirect.
	cat := plugin.NewCatalogClient(t.TempDir())
	if _, err := cat.Resolve(ctx, "http://example.com/plugin.zip"); err == nil || !strings.Contains(strings.ToLower(err.Error()), "https") {
		t.Fatalf("expected non-loopback http:// to be rejected, got %v", err)
	}

	httpTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer httpTarget.Close()
	tlsRedirect := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, httpTarget.URL+"/plugin.zip", http.StatusFound)
	}))
	defer tlsRedirect.Close()

	catTLS := plugin.NewCatalogClient(t.TempDir())
	catTLS.HTTPClient = tlsRedirect.Client()
	if _, err := catTLS.Resolve(ctx, tlsRedirect.URL+"/start.zip"); err == nil || !strings.Contains(strings.ToLower(err.Error()), "refusing https to http redirect") {
		t.Fatalf("expected HTTPS->HTTP downgrade redirect to fail, got %v", err)
	}
}
