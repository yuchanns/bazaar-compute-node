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
	first, err := f.Save(t.Context(), []byte("[logging]\nlevel = \"info\"\n"), "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Save(t.Context(), []byte("[logging]\nlevel = \"warning\"\n"), ""); !errors.Is(err, config.ErrConflict) {
		t.Fatalf("stale save: %v", err)
	}
	if _, err := f.Save(t.Context(), []byte("[logging]\nlevel = \"debug\"\n"), first); err != nil {
		t.Fatal(err)
	}
	data, revision, _ = f.Load(t.Context())
	if !bytes.Contains(data, []byte(`level = "debug"`)) || bytes.Contains(data, []byte("version")) || revision == first {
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
	data, err := os.ReadFile(f.Path)
	if err != nil || !bytes.Contains(data, []byte(`version = "6"`)) {
		t.Fatalf("stamped %q %v", data, err)
	}
	data, _, err = f.Load(t.Context())
	if err != nil || bytes.Contains(data, []byte("version")) {
		t.Fatalf("core received file version: %q %v", data, err)
	}
	for _, data := range []string{
		"[node]\n", "version = \"1\"\n", "version = \"2\"\n", "version = \"3\"\n", "version = \"4\"\n", "version = \"5\"\n",
	} {
		if err := os.WriteFile(f.Path, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, _, err := f.Load(t.Context()); err == nil || !strings.Contains(err.Error(), "bcn-migrate") {
			t.Fatalf("legacy config %q: %v", data, err)
		}
	}
}
