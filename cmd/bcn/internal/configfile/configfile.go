// Package configfile is cmd/bcn's configuration source: a TOML file, as 0.3's
// config-filesystem.
package configfile

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"uuid"

	"github.com/BurntSushi/toml"
	"github.com/gofrs/flock"

	"github.com/yuchanns/bazaar-compute-node/internal/config"
)

// Version is the version of the documents this source reads and writes; 0.3 wrote "5".
const Version = "6"

// File is the configuration at Path; its revision is the sha256 of the bytes on disk.
type File struct {
	Path string
}

// checkLoadedVersion validates a document read from disk; a non-empty file without
// a version is treated as v1 (matching 0.3) and requires bcn-migrate.
func checkLoadedVersion(data []byte) error {
	if len(bytes.TrimSpace(data)) == 0 {
		return nil
	}
	doc := map[string]any{}
	if _, err := toml.Decode(string(data), &doc); err != nil {
		return fmt.Errorf("config: %w", err)
	}
	if len(doc) == 0 {
		return nil
	}
	switch doc["version"] {
	case Version:
		return nil
	case nil:
		return errors.New("config: this is a v1 configuration; run bcn-migrate to convert it")
	case "1", "2", "3", "4", "5":
		return fmt.Errorf("config: this is a v%s configuration; run bcn-migrate to convert it", doc["version"])
	}
	return fmt.Errorf("config: unsupported version %v", doc["version"])
}

// stampVersion refuses a document of another version and stamps a newly encoded
// unversioned document with the current version before saving.
func stampVersion(data []byte) ([]byte, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return data, nil
	}
	doc := map[string]any{}
	if _, err := toml.Decode(string(data), &doc); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	switch doc["version"] {
	case Version:
		return data, nil
	case nil:
		doc["version"] = Version
		var buf bytes.Buffer
		if err := toml.NewEncoder(&buf).Encode(doc); err != nil {
			return nil, fmt.Errorf("config: %w", err)
		}
		return buf.Bytes(), nil
	case "1", "2", "3", "4", "5":
		return nil, fmt.Errorf("config: this is a v%s configuration; run bcn-migrate to convert it", doc["version"])
	}
	return nil, fmt.Errorf("config: unsupported version %v", doc["version"])
}

func revision(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// Load reads the file; a missing file is no configuration.
func (f File) Load(context.Context) ([]byte, string, error) {
	data, err := os.ReadFile(f.Path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, "", nil
	}
	if err != nil {
		return nil, "", fmt.Errorf("cannot read %s: %w", f.Path, err)
	}
	if err := checkLoadedVersion(data); err != nil {
		return nil, "", err
	}
	return data, revision(data), nil
}

// Save replaces the file under its lock when it still has revision expected: the new
// content goes to a temporary file that is synced and renamed over it.
func (f File) Save(_ context.Context, data []byte, expected string) (string, error) {
	data, err := stampVersion(data)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(filepath.Dir(f.Path), 0o700); err != nil {
		return "", fmt.Errorf("cannot write %s: %w", f.Path, err)
	}
	lock := flock.New(f.Path + ".lock")
	if err := lock.Lock(); err != nil {
		return "", fmt.Errorf("cannot lock %s: %w", f.Path, err)
	}
	defer lock.Unlock()
	current, err := os.ReadFile(f.Path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		if expected != "" {
			return "", config.ErrConflict
		}
	case err != nil:
		return "", fmt.Errorf("cannot read %s: %w", f.Path, err)
	case revision(current) != expected:
		return "", config.ErrConflict
	}
	temporary := filepath.Join(filepath.Dir(f.Path), "."+filepath.Base(f.Path)+"."+uuid.NewV7().String()+".tmp")
	defer os.Remove(temporary)
	out, err := os.OpenFile(temporary, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return "", fmt.Errorf("cannot write %s: %w", f.Path, err)
	}
	if _, err := out.Write(data); err != nil {
		out.Close()
		return "", fmt.Errorf("cannot write %s: %w", f.Path, err)
	}
	if err := out.Sync(); err != nil {
		out.Close()
		return "", fmt.Errorf("cannot write %s: %w", f.Path, err)
	}
	if err := out.Close(); err != nil {
		return "", fmt.Errorf("cannot write %s: %w", f.Path, err)
	}
	if err := os.Rename(temporary, f.Path); err != nil {
		return "", fmt.Errorf("cannot write %s: %w", f.Path, err)
	}
	if runtime.GOOS != "windows" {
		if dir, err := os.Open(filepath.Dir(f.Path)); err == nil {
			dir.Sync()
			dir.Close()
		}
	}
	return revision(data), nil
}
