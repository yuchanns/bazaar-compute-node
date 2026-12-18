package plugins

import (
	"archive/zip"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"os"
	"path"
	"strings"

	"github.com/gofrs/flock"
	"github.com/yuchanns/moelua"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/internal/localize"
)

// Package is a plugin.zip on disk. Its files are read from the archive when they are
// opened, so neither the archive nor its files are held in memory.
type Package struct {
	Manifest      Manifest
	Compatibility bcn.PluginCompatibility
	Files         fs.FS
	SHA256        string
	path          string
	stageLock     *flock.Flock
}

// OpenFile reads the plugin.zip at file against the running SDK version: plugin.toml
// at its root, every entry a plain file at a relative path inside the package, and
// for compatible manifests its main file and locale catalogs present.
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
	tomlData, err := fs.ReadFile(zr, "plugin.toml")
	if errors.Is(err, fs.ErrNotExist) {
		return nil, errors.New("plugin.zip: plugin.toml must be at the root")
	}
	if err != nil {
		return nil, err
	}
	m, compat, err := InspectManifest(tomlData, bcn.Version)
	if err != nil {
		return nil, err
	}
	if compat.Compatible {
		if m.Main != "" {
			if _, err := fs.Stat(zr, m.Main); err != nil {
				return nil, fmt.Errorf("plugin.zip: main %s is not in the package", m.Main)
			}
		}
		if err := localize.New("en").Add(zr, m.Locales); err != nil {
			return nil, fmt.Errorf("plugin.zip: %w", err)
		}
	}
	return &Package{Manifest: m, Compatibility: compat, Files: archive(file), SHA256: sum, path: file}, nil
}

type luaSource struct {
	Path   string
	Reader io.Reader
}

// luaEntries streams each .lua file in zr one at a time, opening each entry lazily
// and closing it immediately after the consumer finishes reading it so archives are
// never materialized wholly in memory.
func luaEntries(zr *zip.Reader) iter.Seq2[luaSource, error] {
	return func(yield func(luaSource, error) bool) {
		for _, f := range zr.File {
			if strings.HasSuffix(f.Name, "/") && f.Mode().IsDir() {
				continue
			}
			if !strings.EqualFold(path.Ext(f.Name), ".lua") {
				continue
			}
			if !yieldLuaEntry(f, yield) {
				return
			}
		}
	}
}

func yieldLuaEntry(f *zip.File, yield func(luaSource, error) bool) bool {
	rc, err := f.Open()
	if err != nil {
		return yield(luaSource{Path: f.Name}, err)
	}
	defer rc.Close()
	return yield(luaSource{Path: f.Name, Reader: rc}, nil)
}

// CompileLua streams every .lua entry in the package through moelua.CompileReader
// to reject syntax errors and binary bytecode without loading the archive into memory
// or executing plugin code.
func (p *Package) CompileLua() error {
	zr, err := zip.OpenReader(p.path)
	if err != nil {
		return fmt.Errorf("plugin.zip: %w", err)
	}
	defer zr.Close()
	for src, err := range luaEntries(&zr.Reader) {
		if err != nil {
			return fmt.Errorf("plugin.zip: %s: %w", src.Path, err)
		}
		if _, err := moelua.CompileReader("@"+p.Manifest.Name+"/"+src.Path, src.Reader); err != nil {
			return fmt.Errorf("plugin.zip: %s: %w", src.Path, err)
		}
	}
	return nil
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
