package plugins

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"

	bcn "github.com/yuchanns/bazaar-compute-node"
)

// Store keeps installed packages under Dir, one directory each holding receipt.json
// and its packages named by their sha256: the running one, and an upgrade waiting for
// approval. A package is written once and never changed, so an instance still
// reading the one it started from is not disturbed by an upgrade.
type Store struct{ Dir string }

// Receipt is what was installed from where, and what was approved.
type Receipt struct {
	Name     string      `json:"name"`
	Version  string      `json:"version"`
	Kind     bcn.Kind    `json:"kind"`
	Source   string      `json:"source"`
	SHA256   string      `json:"sha256"`
	Approved Permissions `json:"approved"`
	Pending  *Pending    `json:"pending,omitempty"`
}

// Pending is an upgrade that asks for more than was approved.
type Pending struct {
	Version     string      `json:"version"`
	SHA256      string      `json:"sha256"`
	Permissions Permissions `json:"permissions"`
}

// Installed is a receipt and the package it runs.
type Installed struct {
	Receipt
	Package *Package
}

var ErrNotInstalled = errors.New("plugin is not installed")

func (s Store) dir(name string) string { return filepath.Join(s.Dir, name) }

// Get reads one installed plugin, checking its package against the receipt.
func (s Store) Get(name string) (Installed, error) {
	data, err := os.ReadFile(filepath.Join(s.dir(name), "receipt.json"))
	if errors.Is(err, fs.ErrNotExist) {
		return Installed{}, fmt.Errorf("%s: %w", name, ErrNotInstalled)
	}
	if err != nil {
		return Installed{}, err
	}
	var r Receipt
	if err := json.Unmarshal(data, &r); err != nil {
		return Installed{}, fmt.Errorf("%s: receipt: %w", name, err)
	}
	pkg, err := OpenFile(s.file(name, r.SHA256))
	if err != nil {
		return Installed{}, err
	}
	switch {
	case pkg.SHA256 != r.SHA256:
		return Installed{}, fmt.Errorf("%s: its package changed since it was installed", name)
	case pkg.Manifest.Permissions.Hash() != r.Approved.Hash():
		return Installed{}, fmt.Errorf("%s: its permissions are not the approved ones", name)
	}
	return Installed{r, pkg}, nil
}

func (s Store) file(name, sha string) string { return filepath.Join(s.dir(name), sha+".zip") }

// Stage copies a package from r into the store, ready for Install to take.
func (s Store) Stage(r io.Reader) (*Package, error) {
	dir := filepath.Join(s.Dir, ".staging")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(dir, "*.zip")
	if err != nil {
		return nil, err
	}
	_, err = io.Copy(f, r)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		os.Remove(f.Name())
		return nil, err
	}
	pkg, err := OpenFile(f.Name())
	if err != nil {
		os.Remove(f.Name())
		return nil, err
	}
	return pkg, nil
}

// Discard drops a staged package Install did not take.
func (s Store) Discard(pkg *Package) {
	if filepath.Dir(pkg.path) == filepath.Join(s.Dir, ".staging") {
		os.Remove(pkg.path)
	}
}

// List reads every installed plugin, sorted by name.
func (s Store) List() ([]Installed, error) {
	entries, err := os.ReadDir(s.Dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []Installed
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		i, err := s.Get(e.Name())
		if errors.Is(err, ErrNotInstalled) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, i)
	}
	slices.SortFunc(out, func(a, b Installed) int {
		switch {
		case a.Name < b.Name:
			return -1
		case a.Name > b.Name:
			return 1
		}
		return 0
	})
	return out, nil
}

// Install takes the staged pkg from source. A first install runs once approve is true;
// an upgrade that asks for nothing new replaces the running package, and one that
// does waits as pending until Approve. A plugin stays bound to the source and kind it
// was first installed with.
func (s Store) Install(pkg *Package, source string, approve bool) (Receipt, error) {
	r, err := s.install(pkg, source, approve)
	s.Discard(pkg)
	return r, err
}

func (s Store) install(pkg *Package, source string, approve bool) (Receipt, error) {
	m := pkg.Manifest
	current, err := s.Get(m.Name)
	if errors.Is(err, ErrNotInstalled) {
		if !approve {
			return Receipt{}, errors.New("its permissions are not approved")
		}
		r := Receipt{Name: m.Name, Version: m.Version, Kind: m.Kind, Source: source, SHA256: pkg.SHA256, Approved: m.Permissions.normalized()}
		return r, s.write(r, pkg)
	}
	if err != nil {
		return Receipt{}, err
	}
	r := current.Receipt
	switch {
	case r.Source != source:
		return Receipt{}, fmt.Errorf("%s was installed from %s, not %s", m.Name, r.Source, source)
	case r.Kind != m.Kind:
		return Receipt{}, fmt.Errorf("%s is a %s plugin; an upgrade cannot make it %s", m.Name, r.Kind, m.Kind)
	}
	if !r.Approved.Added(m.Permissions).Empty() && !approve {
		r.Pending = &Pending{Version: m.Version, SHA256: pkg.SHA256, Permissions: m.Permissions.normalized()}
		return r, s.write(r, pkg)
	}
	r.Version, r.SHA256, r.Approved, r.Pending = m.Version, pkg.SHA256, m.Permissions.normalized(), nil
	return r, s.write(r, pkg)
}

// Approve runs the upgrade waiting for approval.
func (s Store) Approve(name string) (Receipt, error) {
	current, err := s.Get(name)
	if err != nil {
		return Receipt{}, err
	}
	if current.Pending == nil {
		return Receipt{}, fmt.Errorf("%s has no upgrade waiting for approval", name)
	}
	pkg, err := OpenFile(s.file(name, current.Pending.SHA256))
	if err != nil {
		return Receipt{}, err
	}
	if pkg.SHA256 != current.Pending.SHA256 {
		return Receipt{}, fmt.Errorf("%s: its waiting package changed since it was downloaded", name)
	}
	return s.install(pkg, current.Source, true)
}

// Remove uninstalls name by removing its receipt; package archives remain on disk
// until Prune so running instances can still read from them while shutting down.
func (s Store) Remove(name string) error {
	err := os.Remove(filepath.Join(s.dir(name), "receipt.json"))
	if errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("%s: %w", name, ErrNotInstalled)
	}
	return err
}

// write moves pkg into place, unless it is there already, then saves the receipt
// through a temporary file.
func (s Store) write(r Receipt, pkg *Package) error {
	dir := s.dir(r.Name)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	if file := s.file(r.Name, pkg.SHA256); pkg.path != file {
		if existing, err := hashFile(file); err == nil && existing == pkg.SHA256 {
			os.Remove(pkg.path)
		} else if err := os.Rename(pkg.path, file); err != nil {
			return err
		}
		pkg.path = file
	}
	data, err := json.Marshal(r, json.Deterministic(true))
	if err != nil {
		return err
	}
	return replace(filepath.Join(dir, "receipt.json"), data)
}

// replace writes data aside, flushes it to disk and only then moves it over path,
// so a crash leaves either the old receipt or the new one, never a torn file.
func replace(path string, data []byte) error {
	tmp := path + ".tmp"
	defer os.Remove(tmp)
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	if runtime.GOOS != "windows" {
		if dir, err := os.Open(filepath.Dir(path)); err == nil {
			dir.Sync()
			dir.Close()
		}
	}
	return nil
}

// Prune deletes uninstalled plugin directories, packages no receipt names any more,
// and abandoned staging; the node does it when it starts, before any instance reads
// a package.
func (s Store) Prune() error {
	if err := os.RemoveAll(filepath.Join(s.Dir, ".staging")); err != nil {
		return err
	}
	dirs, err := os.ReadDir(s.Dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, d := range dirs {
		if !d.IsDir() {
			continue
		}
		i, err := s.Get(d.Name())
		if errors.Is(err, ErrNotInstalled) {
			if err := os.RemoveAll(s.dir(d.Name())); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
		keep := map[string]bool{i.SHA256 + ".zip": true, "receipt.json": true}
		if i.Pending != nil {
			keep[i.Pending.SHA256+".zip"] = true
		}
		entries, err := os.ReadDir(s.dir(i.Name))
		if err != nil {
			return err
		}
		for _, e := range entries {
			if !keep[e.Name()] {
				if err := os.Remove(filepath.Join(s.dir(i.Name), e.Name())); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// approved is an installed package handed to the node; its instances may do what was
// approved for it.
type approved struct {
	*bcn.LuaPlugin
	permissions Permissions
}

func (a approved) Grant(i bcn.Instance) (bcn.Grant, error) {
	return grant{name: i.Plugin, kind: i.Kind, approved: a.permissions, workspace: i.Workspace}, nil
}

// Plugins are the installed packages for the node to run.
func (s Store) Plugins() ([]bcn.Plugin, error) {
	installed, err := s.List()
	if err != nil {
		return nil, err
	}
	out := make([]bcn.Plugin, len(installed))
	for i, p := range installed {
		m := p.Package.Manifest
		out[i] = approved{&bcn.LuaPlugin{
			Manifest: bcn.Manifest{Name: m.Name, Version: m.Version, Kind: m.Kind, Main: m.Main},
			Files:    p.Package.Files,
			Revision: p.SHA256,
		}, p.Approved}
	}
	return out, nil
}
