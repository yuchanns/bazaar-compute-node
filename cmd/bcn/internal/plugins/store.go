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
	"strings"

	"github.com/gofrs/flock"

	bcn "github.com/yuchanns/bazaar-compute-node"
)

// Store keeps installed packages under Dir, one directory each holding receipt.json
// and its packages named by their sha256: the running one, and an upgrade waiting for
// approval. A package is written once and never changed, so an instance still
// reading the one it started from is not disturbed by an upgrade.
type Store struct{ Dir string }

// Origin records the provenance of an installed plugin so upgrades and updates
// verify that neither the registry instance prefix nor the install mode changed.
type Origin struct {
	Source         string
	Registry       string
	RegistryPrefix string
	Archive        bool
}

// Receipt is what was installed from where, and what was approved.
type Receipt struct {
	Name           string      `json:"name"`
	Version        string      `json:"version"`
	Kind           bcn.Kind    `json:"kind"`
	Source         string      `json:"source"`
	Registry       string      `json:"registry,omitempty"`
	RegistryPrefix string      `json:"registry_prefix,omitempty"`
	Archive        bool        `json:"archive,omitempty"`
	SHA256         string      `json:"sha256"`
	Approved       Permissions `json:"approved"`
	Pending        *Pending    `json:"pending,omitempty"`
}

// IsArchive reports whether the receipt came from a local .zip or uploaded
// archive_base64 payload rather than a registry or GitHub repository.
func (r Receipt) IsArchive() bool {
	return r.Archive || ((r.Source == "local" || r.Source == "remote") && r.Registry == "")
}

// CheckUpgradeOrigin reports whether a candidate package with (name, kind, origin)
// is allowed to upgrade this receipt without silently switching source, registry,
// registry instance prefix, install mode, or plugin kind.
func (r Receipt) CheckUpgradeOrigin(name string, kind bcn.Kind, origin Origin) error {
	switch {
	case r.Source != origin.Source:
		return fmt.Errorf("%s was installed from %s, not %s", name, r.Source, origin.Source)
	case r.IsArchive() != origin.Archive && !(r.IsArchive() && origin.Source == r.Source && origin.Registry == "" && origin.RegistryPrefix == ""):
		return fmt.Errorf("%s cannot switch between archive and registry installation", name)
	case r.Registry != "" && r.Registry != origin.Registry:
		if origin.Registry == "" {
			return fmt.Errorf("%s was installed from registry %s", name, r.Registry)
		}
		return fmt.Errorf("%s was installed from registry %s, not %s", name, r.Registry, origin.Registry)
	case r.RegistryPrefix != "" && origin.RegistryPrefix != "" && r.RegistryPrefix != origin.RegistryPrefix:
		return fmt.Errorf("%s was installed from registry %s (%s), not %s", name, r.Registry, r.RegistryPrefix, origin.RegistryPrefix)
	case r.Kind != kind:
		return fmt.Errorf("%s is a %s plugin; an upgrade cannot make it %s", name, r.Kind, kind)
	}
	return nil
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

// ErrPermissionHashMismatch is returned by ApproveWithHash when the pending
// package's permissions changed before approval acquired the store lock.
type ErrPermissionHashMismatch struct {
	Name   string
	Want   string
	Actual string
}

func (e *ErrPermissionHashMismatch) Error() string {
	return fmt.Sprintf("%s pending permissions hash mismatch (got %s, current %s)", e.Name, e.Want, e.Actual)
}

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

// ErrApprovalRequired is returned by InstallRemote when an install or an
// option-bearing upgrade requires explicit permission approval for PermHash.
type ErrApprovalRequired struct {
	Name       string
	Version    string
	PermHash   string
	HasOptions bool
}

func (e *ErrApprovalRequired) Error() string {
	if e.HasOptions {
		return fmt.Sprintf("%s %s requires explicit permission approval before applying options (permissions_hash=%s)", e.Name, e.Version, e.PermHash)
	}
	return fmt.Sprintf("%s %s requires explicit permission approval (permissions_hash=%s)", e.Name, e.Version, e.PermHash)
}

// Install takes the staged pkg from source. A first install runs once approve is true;
// an upgrade that asks for nothing new replaces the running package, and one that
// does waits as pending until Approve. A plugin stays bound to the source and kind it
// was first installed with.
func (s Store) Install(pkg *Package, source string, approve bool) (Receipt, error) {
	return s.InstallFromRegistry(pkg, source, "", approve)
}

// InstallFromRegistry installs pkg recording an optional configured registry name
// alongside source so updates unambiguously recover the originating registry.
func (s Store) InstallFromRegistry(pkg *Package, source, registry string, approve bool) (Receipt, error) {
	return s.InstallWithOrigin(pkg, Origin{Source: source, Registry: registry}, approve)
}

// InstallWithOrigin installs pkg recording its full provenance (source, registry,
// canonical registry host[/subpath] prefix, and whether it came from an archive).
func (s Store) InstallWithOrigin(pkg *Package, origin Origin, approve bool) (Receipt, error) {
	unlock, err := s.lock()
	if err != nil {
		s.Discard(pkg)
		return Receipt{}, err
	}
	defer unlock()
	defer s.Discard(pkg)
	return s.install(pkg, origin, approve)
}

// InstallRemote atomically evaluates the current receipt, approvedHash, and
// whether options were supplied under the store mutation lock before installing
// or staging a pending upgrade.
func (s Store) InstallRemote(pkg *Package, origin Origin, approvedHash string, hasOptions bool) (Receipt, error) {
	unlock, err := s.lock()
	if err != nil {
		s.Discard(pkg)
		return Receipt{}, err
	}
	defer unlock()
	defer s.Discard(pkg)

	m := pkg.Manifest
	permHash := m.Permissions.Hash()
	asks := m.Permissions
	current, err := s.Get(m.Name)
	upgrade := err == nil
	if upgrade {
		asks = current.Approved.Added(m.Permissions)
	} else if !errors.Is(err, ErrNotInstalled) {
		return Receipt{}, err
	}
	approved := asks.Empty() || (approvedHash != "" && approvedHash == permHash)
	if !approved && (hasOptions || !upgrade) {
		return Receipt{}, &ErrApprovalRequired{
			Name:       m.Name,
			Version:    m.Version,
			PermHash:   permHash,
			HasOptions: hasOptions,
		}
	}
	return s.installKnown(pkg, origin, approved, current, err)
}

func (s Store) install(pkg *Package, origin Origin, approve bool) (Receipt, error) {
	current, err := s.Get(pkg.Manifest.Name)
	return s.installKnown(pkg, origin, approve, current, err)
}

func (s Store) installKnown(pkg *Package, origin Origin, approve bool, current Installed, err error) (Receipt, error) {
	m := pkg.Manifest
	if errors.Is(err, ErrNotInstalled) {
		if !approve {
			return Receipt{}, errors.New("its permissions are not approved")
		}
		r := Receipt{
			Name:           m.Name,
			Version:        m.Version,
			Kind:           m.Kind,
			Source:         origin.Source,
			Registry:       origin.Registry,
			RegistryPrefix: origin.RegistryPrefix,
			Archive:        origin.Archive,
			SHA256:         pkg.SHA256,
			Approved:       m.Permissions.normalized(),
		}
		return r, s.write(r, pkg)
	}
	if err != nil {
		return Receipt{}, err
	}
	r := current.Receipt
	if err := r.CheckUpgradeOrigin(m.Name, m.Kind, origin); err != nil {
		return Receipt{}, err
	}
	if r.Registry == "" && origin.Registry != "" {
		r.Registry = origin.Registry
	}
	if r.RegistryPrefix == "" && origin.RegistryPrefix != "" {
		r.RegistryPrefix = origin.RegistryPrefix
	}
	if origin.Archive {
		r.Archive = true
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
	return s.approve(name, "")
}

// ApproveWithHash atomically verifies under the store mutation lock that the
// pending upgrade's permissions hash matches expectedHash before promoting it.
func (s Store) ApproveWithHash(name, expectedHash string) (Receipt, error) {
	if strings.TrimSpace(expectedHash) == "" {
		return Receipt{}, errors.New("expected permissions hash is required")
	}
	return s.approve(name, strings.TrimSpace(expectedHash))
}

func (s Store) approve(name, expectedHash string) (Receipt, error) {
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
	if expectedHash != "" {
		actualHash := current.Pending.Permissions.Hash()
		if actualHash != expectedHash {
			return Receipt{}, &ErrPermissionHashMismatch{Name: name, Want: expectedHash, Actual: actualHash}
		}
	}
	pkg, err := OpenFile(s.file(name, current.Pending.SHA256))
	if err != nil {
		return Receipt{}, err
	}
	if pkg.SHA256 != current.Pending.SHA256 {
		return Receipt{}, fmt.Errorf("%s: its waiting package changed since it was downloaded", name)
	}
	if expectedHash != "" && pkg.Manifest.Permissions.Hash() != expectedHash {
		return Receipt{}, &ErrPermissionHashMismatch{Name: name, Want: expectedHash, Actual: pkg.Manifest.Permissions.Hash()}
	}
	return s.installKnown(pkg, Origin{
		Source:         current.Source,
		Registry:       current.Registry,
		RegistryPrefix: current.RegistryPrefix,
		Archive:        current.Archive,
	}, true, current, nil)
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
		out[i] = approved{&bcn.LuaPlugin{
			Manifest: bcn.Manifest{Name: m.Name, Version: m.Version, Kind: m.Kind, Main: m.Main, Locales: m.Locales},
			Files:    p.Package.Files,
			Revision: p.SHA256,
		}, p.Approved, bcnHome}
	}
	return out, nil
}
