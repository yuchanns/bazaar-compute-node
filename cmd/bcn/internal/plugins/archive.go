package plugins

import (
	"archive/zip"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"strings"

	"github.com/gofrs/flock"
	"github.com/yuchanns/bazaar-compute-node/internal/localize"
)

// Package is a plugin.zip on disk. Its files are read from the archive when they are
// opened, so neither the archive nor its files are held in memory.
type Package struct {
	Manifest  Manifest
	Files     fs.FS
	SHA256    string
	path      string
	stageLock *flock.Flock
}

// OpenFile reads the plugin.zip at file: plugin.toml at its root, its main file
// present, and every entry a plain file at a relative path inside the package.
func OpenFile(file string) (*Package, error) {
	sum, err := hashFile(file)
	if err != nil {
		return nil, err
	}
	zr, err := zip.OpenReader(file)
	if err != nil {
		return nil, fmt.Errorf("plugin.zip: %w", err)
	}
	defer zr.Close()
	seen := map[string]bool{}
	for _, f := range zr.File {
		name := f.Name
		if strings.HasSuffix(name, "/") && f.Mode().IsDir() {
			continue
		}
		folded := strings.ToLower(name)
		switch {
		case strings.Contains(name, `\`) || path.IsAbs(name) || path.Clean(name) != name || name == ".." || strings.HasPrefix(name, "../"):
			return nil, fmt.Errorf("plugin.zip: %q is not a relative path inside the package", name)
		case !f.Mode().IsRegular():
			return nil, fmt.Errorf("plugin.zip: %q is not a plain file", name)
		case seen[folded]:
			return nil, fmt.Errorf("plugin.zip: %q is in the package twice", name)
		}
		seen[folded] = true
	}
	toml, err := fs.ReadFile(zr, "plugin.toml")
	if errors.Is(err, fs.ErrNotExist) {
		return nil, errors.New("plugin.zip: plugin.toml must be at the root")
	}
	if err != nil {
		return nil, err
	}
	m, err := ParseManifest(toml)
	if err != nil {
		return nil, err
	}
	if m.Main != "" {
		if _, err := fs.Stat(zr, m.Main); err != nil {
			return nil, fmt.Errorf("plugin.zip: main %s is not in the package", m.Main)
		}
	}
	if err := localize.New("en").Add(zr, m.Locales); err != nil {
		return nil, fmt.Errorf("plugin.zip: %w", err)
	}
	if len(m.Permissions.Assets) > 0 {
		digests := make(map[string]string, len(m.Permissions.Assets))
		for _, asset := range m.Permissions.Assets {
			f, err := zr.Open(asset)
			if err != nil {
				return nil, fmt.Errorf("plugin.zip: asset %s is not in the package", asset)
			}
			info, statErr := f.Stat()
			if statErr != nil {
				f.Close()
				return nil, fmt.Errorf("plugin.zip: asset %s: %w", asset, statErr)
			}
			if !info.Mode().IsRegular() {
				f.Close()
				return nil, fmt.Errorf("plugin.zip: asset %s is not a plain file", asset)
			}
			h := sha256.New()
			_, copyErr := io.Copy(h, f)
			closeErr := f.Close()
			if copyErr != nil {
				return nil, fmt.Errorf("plugin.zip: asset %s: %w", asset, copyErr)
			}
			if closeErr != nil {
				return nil, fmt.Errorf("plugin.zip: asset %s: %w", asset, closeErr)
			}
			digests[asset] = hex.EncodeToString(h.Sum(nil))
		}
		m.Permissions.AssetDigests = digests
	}
	return &Package{Manifest: m, Files: archive(file), SHA256: sum, path: file}, nil
}

func hashFile(file string) (string, error) {
	f, err := os.Open(file)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// archive opens the zip at its path for each file it opens, and closes it with the file.
type archive string

func (a archive) Open(name string) (fs.File, error) {
	zr, err := zip.OpenReader(string(a))
	if err != nil {
		return nil, err
	}
	f, err := zr.Open(name)
	if err != nil {
		zr.Close()
		return nil, err
	}
	return entry{f, zr}, nil
}

type entry struct {
	fs.File
	zip *zip.ReadCloser
}

func (e entry) Close() error {
	return errors.Join(e.File.Close(), e.zip.Close())
}
