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

	"github.com/BurntSushi/toml"
	"github.com/gofrs/flock"

	"github.com/yuchanns/bazaar-compute-node/cmd/internal/configwrite"
	"github.com/yuchanns/bazaar-compute-node/internal/config"
)

// Version is the version of the documents this source reads and writes; 0.3 wrote "5".
const Version = "6"

// File is the configuration at Path; its revision is the sha256 of the bytes on disk.
type File struct {
	Path string
}

// versioned refuses a document of another version and stamps one without a version.
func versioned(data []byte) ([]byte, error) {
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

// Load validates the file format and gives the core an unversioned document.
// The revision still describes the original bytes on disk.
func (f File) Load(context.Context) ([]byte, string, error) {
	data, err := os.ReadFile(f.Path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, "", nil
	}
	if err != nil {
		return nil, "", fmt.Errorf("cannot read %s: %w", f.Path, err)
	}
	var doc map[string]any
	if _, err := toml.Decode(string(data), &doc); err != nil {
		return nil, "", err
	}
	if doc["version"] == nil && len(bytes.TrimSpace(data)) > 0 {
		return nil, "", errors.New("config: this is a v1 configuration; run bcn-migrate to convert it")
	}
	if _, err := versioned(data); err != nil {
		return nil, "", err
	}
	delete(doc, "version")
	var buf bytes.Buffer
	if err := toml.NewEncoder(&buf).Encode(doc); err != nil {
		return nil, "", err
	}
	return buf.Bytes(), revision(data), nil
}

// Save replaces the file under its lock when it still has revision expected: the new
// content goes to a temporary file that is synced and renamed over it.
func (f File) Save(_ context.Context, data []byte, expected string) (string, error) {
	data, err := versioned(data)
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
	if err := configwrite.Write(f.Path, data); err != nil {
		return "", fmt.Errorf("cannot write %s: %w", f.Path, err)
	}
	return revision(data), nil
}
