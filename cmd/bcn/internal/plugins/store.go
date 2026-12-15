package plugins

import (
	"archive/zip"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"github.com/gofrs/flock"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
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

func (s Store) file(name, sha string) string      { return filepath.Join(s.dir(name), sha+".zip") }
func (s Store) assetsDir(name, sha string) string { return filepath.Join(s.dir(name), sha+".assets") }

func (s Store) verifyCachedAssetContents(dir string, perms Permissions) error {
	if err := plugin.VerifyAssets(dir, perms.Assets); err != nil {
		return err
	}
	for _, asset := range perms.Assets {
		want := perms.AssetDigests[asset]
		if want == "" {
			return fmt.Errorf("cached asset %q missing expected digest", asset)
		}
		got, err := hashFile(filepath.Join(dir, filepath.FromSlash(asset)))
		if err != nil {
			return err
		}
		if got != want {
			return fmt.Errorf("cached asset %q digest mismatch", asset)
		}
	}
	return nil
}

func assetCacheDirs(root string, assets []string) []string {
	cleanRoot := filepath.Clean(root)
	dirs := make([]string, 0, len(assets)+1)
	seen := map[string]bool{cleanRoot: true}
	dirs = append(dirs, cleanRoot)
	for _, asset := range assets {
		for cur := filepath.Dir(filepath.Join(cleanRoot, filepath.FromSlash(asset))); cur != cleanRoot && !seen[cur]; cur = filepath.Dir(cur) {
			seen[cur] = true
			dirs = append(dirs, cur)
		}
	}
	slices.SortFunc(dirs, func(a, b string) int {
		switch {
		case len(a) > len(b):
			return -1
		case len(a) < len(b):
			return 1
		default:
			return strings.Compare(a, b)
		}
	})
	return dirs
}

func verifyCachedAssetModes(dir string, assets []string) error {
	for _, asset := range assets {
		info, err := os.Lstat(filepath.Join(dir, filepath.FromSlash(asset)))
		if err != nil {
			return err
		}
		if runtime.GOOS == "windows" {
			if info.Mode().Perm()&0o222 != 0 {
				return fmt.Errorf("cached asset %q is writable", asset)
			}
			continue
		}
		if info.Mode().Perm() != 0o400 {
			return fmt.Errorf("cached asset %q mode %o != 400", asset, info.Mode().Perm())
		}
	}
	if runtime.GOOS == "windows" {
		return nil
	}
	for _, d := range assetCacheDirs(dir, assets) {
		info, err := os.Lstat(d)
		if err != nil {
			return err
		}
		if info.Mode().Perm() != 0o500 {
			return fmt.Errorf("cached asset dir %q mode %o != 500", d, info.Mode().Perm())
		}
	}
	return nil
}

func hardenCachedAssetModes(dir string, assets []string) error {
	for _, asset := range assets {
		if err := os.Chmod(filepath.Join(dir, filepath.FromSlash(asset)), 0o400); err != nil {
			return err
		}
	}
	if runtime.GOOS == "windows" {
		return nil
	}
	for _, d := range assetCacheDirs(dir, assets) {
		if err := os.Chmod(d, 0o500); err != nil {
			return err
		}
	}
	return nil
}

func (s Store) materializeAssets(name, sha string, pkg *Package) (string, error) {
	perms := pkg.Manifest.Permissions
	if len(perms.Assets) == 0 {
		return "", nil
	}
	dir, err := filepath.Abs(s.assetsDir(name, sha))
	if err != nil {
		return "", err
	}
	if s.verifyCachedAssetContents(dir, perms) == nil {
		if verifyCachedAssetModes(dir, perms.Assets) == nil {
			return dir, nil
		}
		if err := hardenCachedAssetModes(dir, perms.Assets); err == nil && verifyCachedAssetModes(dir, perms.Assets) == nil {
			return dir, nil
		}
	}
	if err := plugin.RemoveReadOnlyTree(dir); err != nil {
		return "", err
	}
	zr, err := zip.OpenReader(pkg.path)
	if err != nil {
		return "", err
	}
	defer zr.Close()
	if err := plugin.ExtractAssets(zr, perms.Assets, dir); err != nil {
		return "", err
	}
	return dir, nil
}

func (s Store) ensureAssets(name, sha string, pkg *Package) (string, error) {
	perms := pkg.Manifest.Permissions
	if len(perms.Assets) == 0 {
		return "", nil
	}
	dir, err := filepath.Abs(s.assetsDir(name, sha))
	if err != nil {
		return "", err
	}
	if s.verifyCachedAssetContents(dir, perms) == nil && verifyCachedAssetModes(dir, perms.Assets) == nil {
		return dir, nil
	}
	unlock, err := s.lock()
	if err != nil {
		return "", err
	}
	defer unlock()
	return s.materializeAssets(name, sha, pkg)
}

func (s Store) lock() (func(), error) {
	if err := os.MkdirAll(s.Dir, 0o700); err != nil {
		return nil, err
	}
	fl := flock.New(filepath.Join(s.Dir, ".store.lock"))
	if err := fl.Lock(); err != nil {
		return nil, err
	}
	return func() { _ = fl.Unlock() }, nil
}

// Stage copies a package from r into the store, ready for Install to take.
// It creates the staging archive and acquires its per-stage file lock under
// .store.lock so Prune never races with an un-locked newly created archive.
func (s Store) Stage(r io.Reader) (*Package, error) {
	dir := filepath.Join(s.Dir, ".staging")
	unlock, err := s.lock()
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		unlock()
		return nil, err
	}
	f, err := os.CreateTemp(dir, "*.zip")
	if err != nil {
		unlock()
		return nil, err
	}
	stageLock := flock.New(f.Name() + ".lock")
	if err := stageLock.Lock(); err != nil {
		f.Close()
		os.Remove(f.Name())
		unlock()
		return nil, err
	}
	unlock()
	releaseLock := func() {
		_ = stageLock.Unlock()
		_ = os.Remove(stageLock.Path())
	}
	_, err = io.Copy(f, r)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		os.Remove(f.Name())
		releaseLock()
		return nil, err
	}
	pkg, err := OpenFile(f.Name())
	if err != nil {
		os.Remove(f.Name())
		releaseLock()
		return nil, err
	}
	pkg.stageLock = stageLock
	return pkg, nil
}

// Discard drops a staged package Install did not take and releases its stage lock.
func (s Store) Discard(pkg *Package) {
	if pkg == nil {
		return
	}
	if filepath.Dir(pkg.path) == filepath.Join(s.Dir, ".staging") {
		os.Remove(pkg.path)
	}
	if pkg.stageLock != nil {
		path := pkg.stageLock.Path()
		_ = pkg.stageLock.Unlock()
		_ = os.Remove(path)
		pkg.stageLock = nil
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
		if !e.IsDir() || strings.HasPrefix(e.Name(), ".") {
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
	unlock, err := s.lock()
	if err != nil {
		s.Discard(pkg)
		return Receipt{}, err
	}
	defer unlock()
	defer s.Discard(pkg)
	return s.install(pkg, source, approve)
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
	unlock, err := s.lock()
	if err != nil {
		return Receipt{}, err
	}
	defer unlock()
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
	if _, err := os.Stat(s.Dir); errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("%s: %w", name, ErrNotInstalled)
	}
	unlock, err := s.lock()
	if err != nil {
		return err
	}
	defer unlock()
	err = os.Remove(filepath.Join(s.dir(name), "receipt.json"))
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
		pkg.Files = archive(file)
	}
	if r.Pending == nil {
		if _, err := s.materializeAssets(r.Name, pkg.SHA256, pkg); err != nil {
			return err
		}
	}
	data, err := json.Marshal(r, json.Deterministic(true))
	if err != nil {
		return err
	}
	return replace(filepath.Join(dir, "receipt.json"), data)
}

// replace writes data to a unique temporary file, flushes it to disk and moves it
// over path, so a crash leaves either the old receipt or the new one, never a torn file.
func replace(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".receipt-*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	if err := f.Chmod(0o600); err != nil {
		f.Close()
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
// and abandoned staging archives (preserving any archive actively locked by Stage);
// the node runs it when it starts, serialized with store mutations via .store.lock.
func (s Store) Prune() error {
	if _, err := os.Stat(s.Dir); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	unlock, err := s.lock()
	if err != nil {
		return err
	}
	defer unlock()
	if err := s.pruneStaging(); err != nil {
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
		if !d.IsDir() || strings.HasPrefix(d.Name(), ".") {
			continue
		}
		i, err := s.Get(d.Name())
		if errors.Is(err, ErrNotInstalled) {
			if err := plugin.RemoveReadOnlyTree(s.dir(d.Name())); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
		keep := map[string]bool{i.SHA256 + ".zip": true, "receipt.json": true}
		if len(i.Approved.Assets) > 0 {
			keep[i.SHA256+".assets"] = true
		}
		if i.Pending != nil {
			keep[i.Pending.SHA256+".zip"] = true
		}
		entries, err := os.ReadDir(s.dir(i.Name))
		if err != nil {
			return err
		}
		for _, e := range entries {
			if !keep[e.Name()] {
				if err := plugin.RemoveReadOnlyTree(filepath.Join(s.dir(i.Name), e.Name())); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (s Store) pruneStaging() error {
	staging := filepath.Join(s.Dir, ".staging")
	entries, err := os.ReadDir(staging)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range entries {
		name := e.Name()
		full := filepath.Join(staging, name)
		if e.IsDir() {
			if err := os.RemoveAll(full); err != nil {
				return err
			}
			continue
		}
		if strings.HasSuffix(name, ".lock") {
			zipPath := strings.TrimSuffix(full, ".lock")
			if _, statErr := os.Stat(zipPath); errors.Is(statErr, fs.ErrNotExist) {
				fl := flock.New(full)
				if locked, lockErr := fl.TryLock(); lockErr == nil && locked {
					_ = fl.Unlock()
					_ = os.Remove(full)
				}
			}
			continue
		}
		fl := flock.New(full + ".lock")
		locked, lockErr := fl.TryLock()
		if lockErr != nil || !locked {
			continue
		}
		remErr := os.Remove(full)
		_ = fl.Unlock()
		_ = os.Remove(fl.Path())
		if remErr != nil && !errors.Is(remErr, fs.ErrNotExist) {
			return remErr
		}
	}
	return nil
}

// approved is an installed package handed to the node; its instances may do what was
// approved for it.
type approved struct {
	*bcn.LuaPlugin
	permissions Permissions
	bcnHome     string
}

func (a approved) Grant(i bcn.Instance) (bcn.Grant, error) {
	return grant{name: i.Plugin, kind: i.Kind, approved: a.permissions, workspace: i.Workspace, bcnHome: a.bcnHome}, nil
}

// Provider describes one installed channel or harness plugin's configuration contract.
type Provider struct {
	Name        string            `json:"name"`
	Version     string            `json:"version"`
	Kind        bcn.Kind          `json:"kind"`
	Description string            `json:"description,omitempty"`
	Options     map[string]Option `json:"options,omitempty"`
	Env         []string          `json:"env,omitempty"`
}

// Providers groups installed channel and harness providers by kind.
type Providers struct {
	Channel []Provider `json:"channel"`
	Harness []Provider `json:"harness"`
}

// Providers returns localized metadata for every installed channel and harness plugin.
func (s Store) Providers(preferred string) (Providers, error) {
	installed, err := s.List()
	if err != nil {
		return Providers{}, err
	}
	out := Providers{
		Channel: []Provider{},
		Harness: []Provider{},
	}
	for _, p := range installed {
		if p.Kind != bcn.KindChannel && p.Kind != bcn.KindHarness {
			continue
		}
		m, err := p.Package.Localized(preferred)
		if err != nil {
			return Providers{}, fmt.Errorf("%s: %w", p.Name, err)
		}
		item := Provider{
			Name:        m.Name,
			Version:     m.Version,
			Kind:        m.Kind,
			Description: m.Description,
			Options:     m.Options,
			Env:         slices.Clone(p.Approved.Env),
		}
		if p.Kind == bcn.KindChannel {
			out.Channel = append(out.Channel, item)
		} else {
			out.Harness = append(out.Harness, item)
		}
	}
	return out, nil
}

// Plugins are the installed packages for the node to run.
func (s Store) Plugins() ([]bcn.Plugin, error) {
	installed, err := s.List()
	if err != nil {
		return nil, err
	}
	var bcnHome string
	if dataDir := filepath.Dir(filepath.Clean(s.Dir)); filepath.Base(dataDir) == ".bcn" {
		bcnHome = filepath.Dir(dataDir)
	}
	out := make([]bcn.Plugin, len(installed))
	for i, p := range installed {
		m := p.Package.Manifest
		assetDir, err := s.ensureAssets(p.Name, p.SHA256, p.Package)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", p.Name, err)
		}
		out[i] = approved{&bcn.LuaPlugin{
			Manifest: bcn.Manifest{
				Name:    m.Name,
				Version: m.Version,
				Kind:    m.Kind,
				Main:    m.Main,
				Locales: m.Locales,
				Assets:  slices.Clone(p.Approved.Assets),
			},
			Files:    p.Package.Files,
			AssetDir: assetDir,
			Revision: p.SHA256,
		}, p.Approved, bcnHome}
	}
	return out, nil
}
