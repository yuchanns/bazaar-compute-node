package config

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestResolveDataDirAndLoadDefaults(t *testing.T) {
	tmp := t.TempDir()
	dir, err := ResolveDataDir(tmp)
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(tmp, ".bcs")
	if dir != want {
		t.Fatalf("ResolveDataDir = %q, want %q", dir, want)
	}
	cfg, err := Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Server.Listen != DefaultListen || cfg.Server.SessionTTLDays != DefaultSessionTTLDays {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if cfg.Database.Driver != "sqlite" || cfg.Database.DSN != filepath.Join(dir, "bcs.sqlite3") {
		t.Fatalf("unexpected db defaults: %+v", cfg.Database)
	}
}

func TestSecretBoxRoundTripAndAAD(t *testing.T) {
	t.Setenv("BCS_MASTER_KEY", "")
	dir := filepath.Join(t.TempDir(), ".bcs")
	box1, err := OpenSecretBox(dir)
	if err != nil {
		t.Fatal(err)
	}
	ct, err := box1.Encrypt([]byte("gitlab-pat-secret"), []byte("registry/corp"))
	if err != nil {
		t.Fatal(err)
	}
	if ct == "gitlab-pat-secret" {
		t.Fatal("secret stored in plaintext")
	}

	// Reopening from persisted master.key must decrypt identically.
	box2, err := OpenSecretBox(dir)
	if err != nil {
		t.Fatal(err)
	}
	pt, err := box2.Decrypt(ct, []byte("registry/corp"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(pt, []byte("gitlab-pat-secret")) {
		t.Fatalf("plaintext mismatch: %q", pt)
	}
	if _, err := box2.Decrypt(ct, []byte("registry/other")); err == nil {
		t.Fatal("expected AAD mismatch failure")
	}
	if _, err := os.Stat(filepath.Join(dir, "master.key")); err != nil {
		t.Fatalf("master.key missing: %v", err)
	}
}
