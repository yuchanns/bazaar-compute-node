package host

import (
	"context"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Verifies Opus 5.5 host security & reliability fixes:
// 1) PathGuard allows reading inside an approved root that did not exist yet when PathGuard was created
//    (including through a symlinked ancestor like macOS /tmp -> /private/tmp).
// 2) SSRF policy blocks 0.0.0.0/8, 198.18.0.0/15, 240.0.0.0/4, 64:ff9b::/96, 2002::/16.
// 3) DiskAttachmentStore.Delete removes both .bin and .meta.json cleanly.
func TestPathGuardDeferredRootSSRFBlocklistAndAttachmentDelete(t *testing.T) {
	// 1. Deferred root created after NewPathGuard behind a symlinked ancestor.
	base := t.TempDir()
	realParent := filepath.Join(base, "real-parent")
	if err := os.MkdirAll(realParent, 0o700); err != nil {
		t.Fatal(err)
	}
	linkParent := filepath.Join(base, "link-parent")
	if err := os.Symlink(realParent, linkParent); err != nil {
		t.Skipf("symlink unavailable on this platform: %v", err)
	}
	deferredRoot := filepath.Join(linkParent, "nested-not-created-yet", "claude")

	pg, err := NewPathGuard("", []string{deferredRoot})
	if err != nil {
		t.Fatalf("NewPathGuard: %v", err)
	}

	// Create the directory AFTER NewPathGuard was initialized!
	if err := os.MkdirAll(deferredRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	credFile := filepath.Join(deferredRoot, "credentials.json")
	if err := os.WriteFile(credFile, []byte(`{"ok":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	resolved, err := pg.Resolve(credFile)
	if err != nil {
		t.Fatalf("PathGuard.Resolve failed for deferred root behind symlink: %v", err)
	}
	if err := pg.CheckAllowedRoot(resolved); err != nil {
		t.Fatalf("PathGuard.CheckAllowedRoot failed for deferred root: %v", err)
	}

	// 2. Extended SSRF private/special IP blocklist.
	for _, rawIP := range []string{
		"0.0.0.1",
		"198.18.0.1",
		"198.19.255.254",
		"240.0.0.1",
		"64:ff9b::192.0.2.1",
		"2002:c000:0201::1",
	} {
		addr := netip.MustParseAddr(rawIP)
		if !isRestrictedIP(addr) {
			t.Fatalf("expected SSRF isRestrictedIP(%s) == true, got false", rawIP)
		}
	}

	// 3. DiskAttachmentStore.Delete removes files and invalidates Open/Stat.
	attDir := filepath.Join(t.TempDir(), "att")
	st, err := NewDiskAttachmentStore(attDir)
	if err != nil {
		t.Fatal(err)
	}
	meta, err := st.PutStream(context.Background(), "doc.txt", "text/plain", strings.NewReader("hello"), 1024)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Delete(meta.ID); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := st.Stat(meta.ID); err == nil {
		t.Fatal("expected Stat to fail after Delete")
	}
	if _, err := os.Stat(filepath.Join(attDir, meta.ID+".bin")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected .bin file deleted, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(attDir, meta.ID+".meta.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected .meta.json file deleted, got %v", err)
	}
}
