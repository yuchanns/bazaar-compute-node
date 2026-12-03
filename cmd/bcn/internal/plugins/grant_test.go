package plugins

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	bcn "github.com/yuchanns/bazaar-compute-node"
)

func TestGrantReadNonExistentRootUnderSymlink(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink test requires Unix")
	}
	base := t.TempDir()
	realHome := filepath.Join(base, "real-home")
	linkHome := filepath.Join(base, "link-home")
	if err := os.MkdirAll(realHome, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(realHome, linkHome); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", linkHome)

	realRoot, err := filepath.EvalSymlinks(realHome)
	if err != nil {
		t.Fatal(err)
	}
	ws := filepath.Join(base, "ws")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatal(err)
	}

	g := grant{
		name:      "harness",
		kind:      bcn.KindHarness,
		workspace: ws,
		approved:  Permissions{FSRead: []string{"~/.claude"}},
	}

	// ~/.claude does not exist yet; canonical target resolves link-home -> real-home.
	canonicalTarget := filepath.Join(realRoot, ".claude", "CLAUDE.md")
	if err := g.Read(canonicalTarget); err != nil {
		t.Fatalf("expected non-existent ~/.claude target to be allowed, got: %v", err)
	}
	// Sibling directory ~/.ssh must still be refused.
	if err := g.Read(filepath.Join(realRoot, ".ssh", "id_rsa")); err == nil {
		t.Fatal("expected ~/.ssh target to be refused")
	}
}
