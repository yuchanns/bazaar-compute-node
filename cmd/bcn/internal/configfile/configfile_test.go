package configfile

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/config"
)

func TestSaveChecksTheRevision(t *testing.T) {
	f := File{Path: filepath.Join(t.TempDir(), "nested", "config.toml")}
	data, revision, err := f.Load(t.Context())
	if err != nil || data != nil || revision != "" {
		t.Fatalf("missing file = %q %q %v", data, revision, err)
	}
	first, err := f.Save(t.Context(), []byte("version = \"6\"\n"), "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Save(t.Context(), []byte("version = \"6\"\n# stale\n"), ""); !errors.Is(err, config.ErrConflict) {
		t.Fatalf("stale save: %v", err)
	}
	if _, err := f.Save(t.Context(), []byte("version = \"6\"\n# edited\n"), first); err != nil {
		t.Fatal(err)
	}
	data, revision, _ = f.Load(t.Context())
	if string(data) != "version = \"6\"\n# edited\n" || revision == first {
		t.Fatalf("after save %q %q", data, revision)
	}
	if info, _ := os.Stat(f.Path); info.Mode().Perm() != 0o600 && os.PathSeparator == '/' {
		t.Fatalf("mode %v", info.Mode())
	}
}

func TestVersions(t *testing.T) {
	f := File{Path: filepath.Join(t.TempDir(), "config.toml")}
	if _, err := f.Save(t.Context(), []byte("[logging]\nlevel = \"info\"\n"), ""); err != nil {
		t.Fatal(err)
	}
	data, _, err := f.Load(t.Context())
	if err != nil || !bytes.Contains(data, []byte(`version = "6"`)) {
		t.Fatalf("stamped %q %v", data, err)
	}
	for _, oldVer := range []string{"1", "2", "3", "4", "5"} {
		os.WriteFile(f.Path, []byte("version = \""+oldVer+"\"\n"), 0o600)
		if _, _, err := f.Load(t.Context()); err == nil || !strings.Contains(err.Error(), "bcn-migrate") {
			t.Fatalf("v%s config: %v", oldVer, err)
		}
	}
	for _, versionless := range []string{
		"[node]\nchannel = \"telegram\"\nruntime = \"codex\"\n",
		"[logging]\nlevel = \"info\"\n",
		"[[agents]]\nid = \"a1\"\n",
	} {
		os.WriteFile(f.Path, []byte(versionless), 0o600)
		if _, _, err := f.Load(t.Context()); err == nil || !strings.Contains(err.Error(), "v1") || !strings.Contains(err.Error(), "bcn-migrate") {
			t.Fatalf("versionless config %q: %v", versionless, err)
		}
	}
	os.WriteFile(f.Path, []byte("# comment only\n"), 0o600)
	if _, _, err := f.Load(t.Context()); err != nil {
		t.Fatalf("comment-only config: %v", err)
	}
	os.WriteFile(f.Path, []byte("version = \"99\"\n"), 0o600)
	if _, _, err := f.Load(t.Context()); err == nil || !strings.Contains(err.Error(), "unsupported version") {
		t.Fatalf("v99 config: %v", err)
	}
}
