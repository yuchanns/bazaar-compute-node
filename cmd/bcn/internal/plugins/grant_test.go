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
	realHome, linkHome := filepath.Join(base, "real-home"), filepath.Join(base, "link-home")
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
	g := grant{name: "harness", kind: bcn.KindHarness, workspace: ws, approved: Permissions{FSRead: []string{"~/.claude"}}}
	if err := g.Read(filepath.Join(realRoot, ".claude", "CLAUDE.md")); err != nil {
		t.Fatalf("expected ~/.claude target allowed: %v", err)
	}
	if err := g.Read(filepath.Join(realRoot, ".ssh", "id_rsa")); err == nil {
		t.Fatal("expected ~/.ssh target refused")
	}
}

func TestStarlinkFSReadManifestAndGrant(t *testing.T) {
	m, err := ParseManifest([]byte(`
name = "starlink-legacy"
version = "1.0.0"
kind = "starlink"
main = "main.lua"

[permissions]
fs_read = ["$BCN_HOME/.bcn/workspaces"]
host_api = ["agent-configuration.*"]
`))
	if err != nil {
		t.Fatalf("starlink fs_read manifest rejected: %v", err)
	}
	if len(m.Permissions.FSRead) != 1 || m.Permissions.FSRead[0] != "$BCN_HOME/.bcn/workspaces" {
		t.Fatalf("fs_read = %v", m.Permissions.FSRead)
	}
	// Channel still cannot request fs_read; starlink still cannot request exec.
	if _, err := ParseManifest([]byte("name = \"ch\"\nversion = \"1.0.0\"\nkind = \"channel\"\nmain = \"main.lua\"\n[permissions]\nfs_read = [\"~/.bcn\"]\n")); err == nil {
		t.Fatal("channel fs_read unexpectedly accepted")
	}
	if _, err := ParseManifest([]byte("name = \"sl\"\nversion = \"1.0.0\"\nkind = \"starlink\"\nmain = \"main.lua\"\n[permissions]\nexec = [\"sh\"]\n")); err == nil {
		t.Fatal("starlink exec unexpectedly accepted")
	}

	bcnHome, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	wsFile := filepath.Join(bcnHome, ".bcn", "workspaces", "agent-1", "note.txt")
	if err := os.MkdirAll(filepath.Dir(wsFile), 0o700); err != nil {
		t.Fatal(err)
	}

	denied := grant{name: "sl", kind: bcn.KindStarlink, bcnHome: bcnHome}
	if err := denied.Module("bcn.fs"); err == nil {
		t.Fatal("starlink without fs_read allowed bcn.fs")
	}
	if err := denied.Read(wsFile); err == nil {
		t.Fatal("starlink without fs_read allowed Read")
	}

	allowed := grant{
		name:     "sl",
		kind:     bcn.KindStarlink,
		bcnHome:  bcnHome,
		approved: Permissions{FSRead: []string{"$BCN_HOME/.bcn/workspaces"}},
	}
	if err := allowed.Module("bcn.fs"); err != nil {
		t.Fatalf("starlink with fs_read refused bcn.fs: %v", err)
	}
	if err := allowed.Read(wsFile); err != nil {
		t.Fatalf("starlink with $BCN_HOME/.bcn/workspaces refused workspace file: %v", err)
	}
	if err := allowed.Read(filepath.Join(bcnHome, ".bcn", "config.toml")); err == nil {
		t.Fatal("starlink with $BCN_HOME/.bcn/workspaces allowed reading config.toml")
	}
	if err := allowed.Read(filepath.Join(bcnHome, "workspaces", "agent-1", "note.txt")); err == nil {
		t.Fatal("starlink with $BCN_HOME/.bcn/workspaces allowed reading sibling workspaces outside .bcn")
	}

	// Empty bcnHome does not fall back to process BCN_HOME env var.
	t.Setenv("BCN_HOME", bcnHome)
	noHome := grant{
		name:     "sl",
		kind:     bcn.KindStarlink,
		approved: Permissions{FSRead: []string{"$BCN_HOME/.bcn/workspaces"}},
	}
	if err := noHome.Read(wsFile); err == nil {
		t.Fatal("starlink with empty bcnHome unexpectedly fell back to BCN_HOME env")
	}
}

func TestFSWriteManifestAndGrant(t *testing.T) {
	m, err := ParseManifest([]byte(`
name = "dsh-helper"
version = "1.0.0"
kind = "harness"
main = "main.lua"

[permissions]
exec = ["dsh"]
fs_write = ["~/.dsh-cache"]
`))
	if err != nil {
		t.Fatalf("harness fs_write manifest rejected: %v", err)
	}
	if len(m.Permissions.FSWrite) != 1 || m.Permissions.FSWrite[0] != "~/.dsh-cache" {
		t.Fatalf("fs_write = %v", m.Permissions.FSWrite)
	}
	if (Permissions{FSWrite: []string{"~/.dsh-cache"}}).Empty() {
		t.Fatal("fs_write-only permissions unexpectedly reported Empty")
	}
	added := (Permissions{Exec: []string{"dsh"}}).Added(m.Permissions)
	if len(added.FSWrite) != 1 || added.FSWrite[0] != "~/.dsh-cache" {
		t.Fatalf("Added.FSWrite = %v", added.FSWrite)
	}
	lines := added.Lines()
	if len(lines) != 1 || lines[0] != "write outside the workspace ~/.dsh-cache" {
		t.Fatalf("Lines = %v", lines)
	}

	// Starlink may request fs_write; channel and locale may not.
	if _, err := ParseManifest([]byte("name = \"sl\"\nversion = \"1.0.0\"\nkind = \"starlink\"\nmain = \"main.lua\"\n[permissions]\nfs_write = [\"$BCN_HOME/cache\"]\n")); err != nil {
		t.Fatalf("starlink fs_write manifest rejected: %v", err)
	}
	if _, err := ParseManifest([]byte("name = \"ch\"\nversion = \"1.0.0\"\nkind = \"channel\"\nmain = \"main.lua\"\n[permissions]\nfs_write = [\"~/.bcn\"]\n")); err == nil {
		t.Fatal("channel fs_write unexpectedly accepted")
	}

	bcnHome, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ws, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	// Harness without fs_write can still write inside its own workspace, but not outside.
	h := grant{name: "dsh", kind: bcn.KindHarness, workspace: ws, bcnHome: bcnHome}
	if err := h.Module("bcn.fs"); err != nil {
		t.Fatalf("harness without fs_write refused bcn.fs: %v", err)
	}
	if root, err := h.Write(filepath.Join(ws, ".bcn-dsh", "bridge.mjs")); err != nil || root != ws {
		t.Fatalf("harness workspace write = (%q, %v), want (%q, nil)", root, err, ws)
	}
	if _, err := h.Write(filepath.Join(bcnHome, "cache", "x")); err == nil {
		t.Fatal("harness without fs_write allowed outside write")
	}

	// Starlink with only fs_write gets bcn.fs and Write under approved root, not Read.
	sl := grant{
		name:     "sl",
		kind:     bcn.KindStarlink,
		bcnHome:  bcnHome,
		approved: Permissions{FSWrite: []string{"$BCN_HOME/cache"}},
	}
	if err := sl.Module("bcn.fs"); err != nil {
		t.Fatalf("starlink with fs_write refused bcn.fs: %v", err)
	}
	wantRoot := filepath.Join(bcnHome, "cache")
	target := filepath.Join(wantRoot, "item.json")
	if root, err := sl.Write(target); err != nil || root != wantRoot {
		t.Fatalf("starlink approved write = (%q, %v), want (%q, nil)", root, err, wantRoot)
	}
	if err := sl.Read(target); err == nil {
		t.Fatal("starlink with only fs_write unexpectedly allowed Read")
	}
	if _, err := sl.Write(filepath.Join(bcnHome, "other", "item.json")); err == nil {
		t.Fatal("starlink allowed write outside fs_write root")
	}
}
