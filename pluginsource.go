package bcn

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"slices"
	"strings"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

// ErrPluginNotFound indicates no plugin with the requested ID exists in the PluginSource.
var ErrPluginNotFound = plugin.ErrNotInstalled

// PluginSpec describes a Lua plugin bundle resolved by a PluginSource (from memory, fs.FS,
// remote config/registry, or disk) without requiring plugin.toml or receipts.json on disk.
type PluginSpec struct {
	ID             string
	Name           string
	Description    string
	Kind           PluginKind
	Version        string
	MinHostVersion string
	Main           string
	Capabilities   []string
	Files          map[string][]byte
	WriteOnly      []string
	Collections    map[string]map[string]string
	ExecOverrides  map[string]string
}

// PluginSummary is a lightweight metadata entry returned by PluginSource.ListPlugins.
type PluginSummary struct {
	ID              string     `json:"id"`
	Name            string     `json:"name"`
	Description     string     `json:"description,omitempty"`
	Kind            PluginKind `json:"kind"`
	Version         string     `json:"version"`
	Source          string     `json:"source,omitempty"`
	Enabled         bool       `json:"enabled"`
	Status          string     `json:"status,omitempty"`
	WriteOnlyFields []string   `json:"writeOnlyFields,omitempty"`
}

// PluginSource resolves plugin bundles by ID and lists available plugins.
// Implementations may load plugins from memory, //go:embed fs.FS, a database/RPC service,
// or local disk (~/.bcn/plugins/ in the standalone bcn CLI).
type PluginSource interface {
	LoadPlugin(ctx context.Context, id string) (*PluginSpec, error)
	ListPlugins(ctx context.Context) ([]PluginSummary, error)
}

// PluginUpdateChecker is an optional PluginSource extension implemented by sources that support
// checking for newer plugin versions via the "plugins.check_updates" control method.
type PluginUpdateChecker interface {
	CheckPluginUpdates(ctx context.Context) (any, error)
}

// PluginAccessChecker is an optional PluginSource extension implemented by sources that enforce
// per-plugin permission checks (startup, module preloading including custom HostModules,
// network/private IP access, process execution, filesystem reads, HostAPI scopes, and env secrets).
// Returning nil permits the action; returning a non-nil error rejects it.
// When a PluginSource does not implement PluginAccessChecker, all plugin actions are permitted.
type PluginAccessChecker interface {
	CheckAccess(req AccessRequest) error
}

// MemoryPluginSource builds a pure in-memory PluginSource from Go PluginSpec definitions
// with zero filesystem, plugin.toml, or receipts.json dependency.
func MemoryPluginSource(specs ...PluginSpec) (PluginSource, error) {
	internalSpecs := make([]plugin.PluginSpec, len(specs))
	for i, s := range specs {
		internalSpecs[i] = toInternalPluginSpec(s)
	}
	ms, err := plugin.NewMemorySource(internalSpecs...)
	if err != nil {
		return nil, err
	}
	return &internalSourceWrapper{inner: ms}, nil
}

// FSPluginSource discovers plugin.toml + .lua bundles from any fs.FS (such as //go:embed or os.DirFS).
func FSPluginSource(fsys fs.FS) (PluginSource, error) {
	if fsys == nil {
		return nil, errors.New("bcn: FSPluginSource requires a non-nil fs.FS")
	}
	src, err := plugin.NewFSSource(fsys, plugin.HostNode, "", plugin.DefaultArchiveLimits())
	if err != nil {
		return nil, err
	}
	return &internalSourceWrapper{inner: src}, nil
}

type internalSourceWrapper struct {
	inner plugin.Source
}

func (w *internalSourceWrapper) LoadPlugin(ctx context.Context, id string) (*PluginSpec, error) {
	lp, err := w.inner.LoadPlugin(ctx, id)
	if err != nil {
		return nil, err
	}
	return fromInternalLoadedPlugin(lp), nil
}

func (w *internalSourceWrapper) ListPlugins(ctx context.Context) ([]PluginSummary, error) {
	recs, err := w.inner.ListPlugins(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]PluginSummary, len(recs))
	for i, r := range recs {
		out[i] = PluginSummary{
			ID:              r.ID,
			Name:            r.Name,
			Description:     r.Description,
			Kind:            PluginKind(r.Kind),
			Version:         r.Version,
			Source:          r.Source,
			Enabled:         r.Enabled,
			Status:          string(r.Status),
			WriteOnlyFields: slices.Clone(r.WriteOnlyFields),
		}
	}
	return out, nil
}

type pluginSourceAdapter struct {
	pub PluginSource
}

type pluginUpdateSourceAdapter struct {
	pluginSourceAdapter
	uc PluginUpdateChecker
}

func (a *pluginUpdateSourceAdapter) CheckPluginUpdates(ctx context.Context) (any, error) {
	return a.uc.CheckPluginUpdates(ctx)
}

func toInternalPluginSource(pub PluginSource) plugin.Source {
	if pub == nil {
		ms, _ := plugin.NewMemorySource()
		return ms
	}
	if w, ok := pub.(*internalSourceWrapper); ok {
		return w.inner
	}
	base := pluginSourceAdapter{pub: pub}
	if uc, ok := pub.(PluginUpdateChecker); ok {
		return &pluginUpdateSourceAdapter{pluginSourceAdapter: base, uc: uc}
	}
	return &base
}

func (a *pluginSourceAdapter) LoadPlugin(ctx context.Context, id string) (*plugin.LoadedPlugin, error) {
	spec, err := a.pub.LoadPlugin(ctx, id)
	if err != nil {
		return nil, err
	}
	if spec == nil {
		return nil, ErrPluginNotFound
	}
	normalized := *spec
	if strings.TrimSpace(normalized.ID) == "" {
		normalized.ID = id
	} else if strings.TrimSpace(normalized.ID) != id {
		return nil, fmt.Errorf("bcn: PluginSource.LoadPlugin(%q) returned mismatched plugin id %q", id, normalized.ID)
	}
	ms, err := plugin.NewMemorySource(toInternalPluginSpec(normalized))
	if err != nil {
		return nil, err
	}
	lp, err := ms.LoadPlugin(ctx, normalized.ID)
	if err != nil {
		return nil, err
	}
	if len(normalized.ExecOverrides) > 0 {
		lp.ExecOverrides = make(map[string]string, len(normalized.ExecOverrides))
		maps.Copy(lp.ExecOverrides, normalized.ExecOverrides)
	}
	return lp, nil
}

func (a *pluginSourceAdapter) ListPlugins(ctx context.Context) ([]plugin.Receipt, error) {
	items, err := a.pub.ListPlugins(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]plugin.Receipt, len(items))
	for i, it := range items {
		status := plugin.ReceiptStatus(it.Status)
		if status == "" {
			status = plugin.StatusApproved
		}
		out[i] = plugin.Receipt{
			ID:              it.ID,
			Name:            it.Name,
			Description:     it.Description,
			Kind:            plugin.Kind(it.Kind),
			Version:         it.Version,
			Source:          it.Source,
			Enabled:         it.Enabled,
			Status:          status,
			WriteOnlyFields: slices.Clone(it.WriteOnlyFields),
		}
	}
	return out, nil
}

func toInternalPluginSpec(s PluginSpec) plugin.PluginSpec {
	var files map[string][]byte
	if len(s.Files) > 0 {
		files = make(map[string][]byte, len(s.Files))
		for k, v := range s.Files {
			files[k] = slices.Clone(v)
		}
	}
	var cols map[string]map[string]string
	if len(s.Collections) > 0 {
		cols = make(map[string]map[string]string, len(s.Collections))
		for cn, idx := range s.Collections {
			idxCopy := make(map[string]string, len(idx))
			maps.Copy(idxCopy, idx)
			cols[cn] = idxCopy
		}
	}
	var execOverrides map[string]string
	if len(s.ExecOverrides) > 0 {
		execOverrides = make(map[string]string, len(s.ExecOverrides))
		maps.Copy(execOverrides, s.ExecOverrides)
	}
	return plugin.PluginSpec{
		ID:             s.ID,
		Name:           s.Name,
		Description:    s.Description,
		Kind:           plugin.Kind(s.Kind),
		Version:        s.Version,
		MinHostVersion: s.MinHostVersion,
		Main:           s.Main,
		Capabilities:   slices.Clone(s.Capabilities),
		Files:          files,
		WriteOnly:      slices.Clone(s.WriteOnly),
		Collections:    cols,
		ExecOverrides:  execOverrides,
	}
}

func fromInternalLoadedPlugin(lp *plugin.LoadedPlugin) *PluginSpec {
	if lp == nil || lp.Archive == nil || lp.Archive.Manifest == nil {
		return nil
	}
	m := lp.Archive.Manifest
	files := make(map[string][]byte, len(lp.Archive.Files))
	for k, v := range lp.Archive.Files {
		files[k] = slices.Clone(v)
	}
	var cols map[string]map[string]string
	if len(m.Collections) > 0 {
		cols = make(map[string]map[string]string, len(m.Collections))
		for cn, cs := range m.Collections {
			idx := make(map[string]string, len(cs.Indexes))
			maps.Copy(idx, cs.Indexes)
			cols[cn] = idx
		}
	}
	var execOverrides map[string]string
	if len(lp.ExecOverrides) > 0 {
		execOverrides = make(map[string]string, len(lp.ExecOverrides))
		maps.Copy(execOverrides, lp.ExecOverrides)
	}
	return &PluginSpec{
		ID:             m.ID,
		Name:           m.Name,
		Description:    m.Description,
		Kind:           PluginKind(m.Kind),
		Version:        m.Version,
		MinHostVersion: m.MinHostVersion,
		Main:           m.Main,
		Capabilities:   slices.Clone(m.Capabilities),
		Files:          files,
		WriteOnly:      m.WriteOnlyFields(),
		Collections:    cols,
		ExecOverrides:  execOverrides,
	}
}
