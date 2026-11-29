package plugin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"net/netip"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
)

// LoadedPlugin holds an in-memory plugin archive and optional host-supplied exec overrides.
type LoadedPlugin struct {
	Archive       *Archive
	ExecOverrides map[string]string
}

// Source resolves plugin archives and lists available plugins without coupling the runtime
// to on-disk ~/.bcn/plugins/, receipts.json, or plugin.toml files.
type Source interface {
	LoadPlugin(ctx context.Context, id string) (*LoadedPlugin, error)
	ListPlugins(ctx context.Context) ([]Receipt, error)
}

// UpdateChecker is an optional Source extension implemented by plugin sources that support
// checking for newer plugin versions (e.g., PackageStore in the standalone bcn CLI).
type UpdateChecker interface {
	CheckPluginUpdates(ctx context.Context) (any, error)
}

// PluginSpec defines a plugin purely in memory (no plugin.toml or filesystem required).
type PluginSpec struct {
	ID             string
	Name           string
	Description    string
	Kind           Kind
	Version        string
	MinHostVersion string
	Main           string
	Capabilities   []string
	Files          map[string][]byte
	WriteOnly      []string
	Collections    map[string]map[string]string
	ExecOverrides  map[string]string
}

// MemorySource is an in-memory Source constructed from Go PluginSpec definitions
// with zero filesystem, plugin.toml, or receipts.json dependency.
type MemorySource struct {
	mu      sync.RWMutex
	order   []string
	plugins map[string]*LoadedPlugin
	summary map[string]Receipt
}

// NewMemorySource validates specs and constructs an in-memory Source.
func NewMemorySource(specs ...PluginSpec) (*MemorySource, error) {
	ms := &MemorySource{
		plugins: make(map[string]*LoadedPlugin, len(specs)),
		summary: make(map[string]Receipt, len(specs)),
	}
	for _, spec := range specs {
		if err := ms.Add(spec); err != nil {
			return nil, err
		}
	}
	return ms, nil
}

// Add registers a PluginSpec into ms.
func (m *MemorySource) Add(spec PluginSpec) error {
	id := strings.TrimSpace(spec.ID)
	if id == "" {
		return errors.New("plugin: memory spec id is required")
	}
	if !spec.Kind.UsesCode() && spec.Kind != KindTheme {
		return fmt.Errorf("plugin: memory spec %q has invalid kind %q", id, spec.Kind)
	}
	mainPath := strings.TrimSpace(spec.Main)
	if mainPath == "" && spec.Kind.UsesCode() {
		mainPath = "index.lua"
	}
	mainPath = path.Clean(strings.TrimPrefix(mainPath, "./"))
	files := make(map[string][]byte, len(spec.Files))
	h := sha256.New()
	fileNames := make([]string, 0, len(spec.Files))
	for name := range spec.Files {
		fileNames = append(fileNames, name)
	}
	slices.Sort(fileNames)
	for _, rawName := range fileNames {
		clean := path.Clean(strings.TrimPrefix(strings.ReplaceAll(rawName, "\\", "/"), "./"))
		if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") || strings.HasPrefix(clean, "/") {
			return fmt.Errorf("plugin: memory spec %q has invalid file path %q", id, rawName)
		}
		data := slices.Clone(spec.Files[rawName])
		files[clean] = data
		_, _ = h.Write([]byte(clean))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write(data)
		_, _ = h.Write([]byte{0})
	}
	if spec.Kind.UsesCode() {
		if _, ok := files[mainPath]; !ok {
			return fmt.Errorf("plugin: memory spec %q missing main entrypoint %q", id, mainPath)
		}
	}

	name := strings.TrimSpace(spec.Name)
	if name == "" {
		name = id
	}
	version := strings.TrimSpace(spec.Version)
	if version == "" {
		version = "0.0.0"
	}

	var schema *ConfigSchema
	if len(spec.WriteOnly) > 0 {
		props := make(map[string]ConfigProperty, len(spec.WriteOnly))
		for _, field := range spec.WriteOnly {
			f := strings.TrimSpace(field)
			if f != "" {
				props[f] = ConfigProperty{Type: "string", WriteOnly: true}
			}
		}
		if len(props) > 0 {
			schema = &ConfigSchema{Type: "object", Properties: props}
		}
	}

	var cols map[string]CollectionSpec
	if len(spec.Collections) > 0 {
		cols = make(map[string]CollectionSpec, len(spec.Collections))
		for colName, idx := range spec.Collections {
			idxCopy := make(map[string]string, len(idx))
			maps.Copy(idxCopy, idx)
			cols[colName] = CollectionSpec{Indexes: idxCopy}
		}
	}

	manifest := &Manifest{
		ID:             id,
		Name:           name,
		Description:    strings.TrimSpace(spec.Description),
		Kind:           spec.Kind,
		Version:        version,
		APIVersion:     APIVersion,
		MinHostVersion: strings.TrimSpace(spec.MinHostVersion),
		Main:           mainPath,
		Capabilities: slices.Clone(spec.Capabilities),
		ConfigSchema: schema,
		Collections:  cols,
	}
	digest := hex.EncodeToString(h.Sum(nil))
	arc := &Archive{
		Manifest: manifest,
		Files:    files,
		SHA256:   digest,
	}
	rec := Receipt{
		ID:              id,
		Name:            name,
		Description:     manifest.Description,
		Kind:            spec.Kind,
		Version:         version,
		SHA256:          digest,
		Source:          "memory",
		Enabled:         true,
		Status:          StatusApproved,
		WriteOnlyFields: manifest.WriteOnlyFields(),
	}

	var execOverrides map[string]string
	if len(spec.ExecOverrides) > 0 {
		execOverrides = make(map[string]string, len(spec.ExecOverrides))
		maps.Copy(execOverrides, spec.ExecOverrides)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if _, dup := m.plugins[id]; dup {
		return fmt.Errorf("plugin: duplicate plugin id %q in memory source", id)
	}
	m.order = append(m.order, id)
	m.plugins[id] = &LoadedPlugin{Archive: arc, ExecOverrides: execOverrides}
	m.summary[id] = rec
	return nil
}

func (m *MemorySource) LoadPlugin(_ context.Context, id string) (*LoadedPlugin, error) {
	m.mu.RLock()
	lp, ok := m.plugins[id]
	m.mu.RUnlock()
	if !ok || lp == nil {
		return nil, fmt.Errorf("%w: %s", ErrNotInstalled, id)
	}
	var overrides map[string]string
	if len(lp.ExecOverrides) > 0 {
		overrides = make(map[string]string, len(lp.ExecOverrides))
		maps.Copy(overrides, lp.ExecOverrides)
	}
	return &LoadedPlugin{
		Archive:       lp.Archive,
		ExecOverrides: overrides,
	}, nil
}

func (m *MemorySource) ListPlugins(_ context.Context) ([]Receipt, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]Receipt, 0, len(m.summary))
	for _, r := range m.summary {
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b Receipt) int {
		return strings.Compare(a.ID, b.ID)
	})
	return out, nil
}

// FSSource is an in-memory Source discovered from one or more fs.FS trees (such as //go:embed).
type FSSource struct {
	plugins map[string]*LoadedPlugin
	summary map[string]Receipt
}

// NewFSSource discovers and validates plugins from fsys without touching disk.
func NewFSSource(fsys fs.FS, hostKind HostKind, hostVersion string, limits ArchiveLimits) (*FSSource, error) {
	archives, err := InspectPluginsFS(fsys, hostKind, hostVersion, limits)
	if err != nil {
		return nil, err
	}
	s := &FSSource{
		plugins: make(map[string]*LoadedPlugin, len(archives)),
		summary: make(map[string]Receipt, len(archives)),
	}
	for _, arc := range archives {
		m := arc.Manifest
		if _, dup := s.plugins[m.ID]; dup {
			return nil, fmt.Errorf("plugin: duplicate plugin id %q in fs source", m.ID)
		}
		s.plugins[m.ID] = &LoadedPlugin{Archive: arc}
		s.summary[m.ID] = Receipt{
			ID:                  m.ID,
			Name:                m.Name,
			Description:         m.Description,
			Kind:                m.Kind,
			Version:             m.Version,
			SHA256:              arc.SHA256,
			Source:              "fs",
			Enabled:             true,
			Status:              StatusApproved,
			ApprovedPermissions: m.Permissions.Normalize(),
			WriteOnlyFields:     m.WriteOnlyFields(),
		}
	}
	return s, nil
}

func (s *FSSource) LoadPlugin(_ context.Context, id string) (*LoadedPlugin, error) {
	if s == nil {
		return nil, fmt.Errorf("%w: %s", ErrNotInstalled, id)
	}
	lp, ok := s.plugins[id]
	if !ok || lp == nil {
		return nil, fmt.Errorf("%w: %s", ErrNotInstalled, id)
	}
	return lp, nil
}

func (s *FSSource) ListPlugins(_ context.Context) ([]Receipt, error) {
	if s == nil {
		return nil, nil
	}
	out := make([]Receipt, 0, len(s.summary))
	for _, r := range s.summary {
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b Receipt) int {
		return strings.Compare(a.ID, b.ID)
	})
	return out, nil
}

// WriteOnlyFieldsFromSource returns manifest-declared write_only config fields for pluginID.
// It consults ListPlugins metadata first (so disk receipts keep redaction working even if an
// archive is missing) and falls back to LoadPlugin, failing closed on any lookup error.
func WriteOnlyFieldsFromSource(ctx context.Context, src Source, pluginID string) ([]string, error) {
	if src == nil || pluginID == "" {
		return nil, errors.New("plugin: nil source or empty plugin id")
	}
	recs, err := src.ListPlugins(ctx)
	if err != nil {
		return nil, err
	}
	for _, r := range recs {
		if r.ID == pluginID && len(r.WriteOnlyFields) > 0 {
			return slices.Clone(r.WriteOnlyFields), nil
		}
	}
	lp, err := src.LoadPlugin(ctx, pluginID)
	if err != nil {
		return nil, err
	}
	if lp == nil || lp.Archive == nil || lp.Archive.Manifest == nil {
		return nil, fmt.Errorf("plugin: %q returned empty manifest", pluginID)
	}
	return lp.Archive.Manifest.WriteOnlyFields(), nil
}

// ExtractWriteOnlySecretsFromSource loads pluginID from src and extracts write_only secret values.
func ExtractWriteOnlySecretsFromSource(
	ctx context.Context,
	src Source,
	checker host.AccessChecker,
	pluginID, instanceID string,
	opts map[string]any,
) map[string]string {
	if len(opts) == 0 || src == nil || pluginID == "" {
		return nil
	}
	lp, err := src.LoadPlugin(ctx, pluginID)
	if err != nil || lp == nil {
		return nil
	}
	return ExtractWriteOnlySecretsFromArchive(lp.Archive, checker, pluginID, instanceID, opts)
}

// ExtractWriteOnlySecretsFromArchive extracts write_only secret values for a loaded Archive.
// Environment variable references (*Env / *_env) are resolved via os.Getenv only when checker
// allows AccessEnv (defaulting to host.AllowAllAccessChecker when checker is nil).
func ExtractWriteOnlySecretsFromArchive(
	arc *Archive,
	checker host.AccessChecker,
	pluginID, instanceID string,
	opts map[string]any,
) map[string]string {
	if len(opts) == 0 || arc == nil || arc.Manifest == nil || pluginID == "" {
		return nil
	}
	fields := arc.Manifest.WriteOnlyFields()
	if len(fields) == 0 {
		return nil
	}
	if checker == nil {
		checker = host.AllowAllAccessChecker
	}
	kindStr := string(arc.Manifest.Kind)
	out := make(map[string]string)
	for _, field := range fields {
		if s, ok := opts[field].(string); ok && strings.TrimSpace(s) != "" {
			out[field] = s
			continue
		}
		snakeField := camelToSnake(field)
		if snakeField != field {
			if s, ok := opts[snakeField].(string); ok && strings.TrimSpace(s) != "" {
				out[field] = s
				continue
			}
		}
		envName := ""
		if s, ok := opts[field+"Env"].(string); ok && strings.TrimSpace(s) != "" {
			envName = strings.TrimSpace(s)
		} else if snakeEnv := snakeField + "_env"; snakeEnv != field+"Env" {
			if s, ok := opts[snakeEnv].(string); ok && strings.TrimSpace(s) != "" {
				envName = strings.TrimSpace(s)
			}
		}
		if envName == "" {
			continue
		}
		if err := checker(host.AccessRequest{
			PluginID:   pluginID,
			PluginKind: kindStr,
			InstanceID: instanceID,
			Action:     host.AccessEnv,
			Target:     envName,
		}); err != nil {
			continue
		}
		if val := os.Getenv(envName); val != "" {
			out[field] = val
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

type compiledReceiptPolicy struct {
	kind       Kind
	policy     host.Policy
	netAllowed *host.HostMatcher
	netPrivate *host.HostMatcher
	pathGuard  *host.PathGuard
	allowEnv   bool
}

// AccessChecker returns the strict manifest + receipts.json AccessChecker for disk-installed
// plugins in s (used by the standalone bcn CLI).
func (s *PackageStore) AccessChecker() host.AccessChecker {
	var mu sync.RWMutex
	compiled := make(map[string]*compiledReceiptPolicy)

	instanceKey := func(req host.AccessRequest) string {
		if req.InstanceID != "" {
			return req.PluginID + "\x00" + req.InstanceID
		}
		return req.PluginID
	}

	resolvePolicy := func(req host.AccessRequest) (*compiledReceiptPolicy, error) {
		key := instanceKey(req)
		mu.RLock()
		cp := compiled[key]
		mu.RUnlock()
		if cp != nil {
			return cp, nil
		}
		rec, ok, err := s.Get(req.PluginID)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("%w: %s", ErrNotInstalled, req.PluginID)
		}
		if !rec.Enabled {
			return nil, fmt.Errorf("%w: %s", ErrPluginDisabled, req.PluginID)
		}
		if rec.Status != StatusApproved {
			return nil, fmt.Errorf("%w: %s (status=%s)", ErrNotApproved, req.PluginID, rec.Status)
		}
		p := buildHostPolicy(&Manifest{ID: rec.ID, Kind: rec.Kind}, req.InstanceID, rec.ApprovedPermissions, rec.Overrides, req.Workspace)
		pg, err := host.NewPathGuard(p.WorkspaceDir, p.AllowedFSRead)
		if err != nil {
			return nil, err
		}
		cp = &compiledReceiptPolicy{
			kind:       rec.Kind,
			policy:     p,
			netAllowed: host.NewHostMatcher(p.AllowedHosts),
			netPrivate: host.NewHostMatcher(p.PrivateHosts),
			pathGuard:  pg,
			allowEnv:   rec.ApprovedPermissions.Env,
		}
		return cp, nil
	}

	return func(req host.AccessRequest) error {
		switch req.Action {
		case host.AccessStartup:
			rec, ok, err := s.Get(req.PluginID)
			if err != nil {
				return err
			}
			if !ok {
				return fmt.Errorf("%w: %s", ErrNotInstalled, req.PluginID)
			}
			if !rec.Enabled {
				return fmt.Errorf("%w: %s", ErrPluginDisabled, req.PluginID)
			}
			if rec.Status != StatusApproved {
				return fmt.Errorf("%w: %s (status=%s)", ErrNotApproved, req.PluginID, rec.Status)
			}
			arc, err := InspectArchiveFile(s.PackagePath(req.PluginID), s.HostKind, s.HostVersion, s.Limits)
			if err != nil {
				return fmt.Errorf("plugin: verify installed archive %q: %w", req.PluginID, err)
			}
			if rec.SHA256 != "" && !strings.EqualFold(arc.SHA256, strings.TrimSpace(rec.SHA256)) {
				return fmt.Errorf("plugin: verify installed archive %q: %w: got %s, want %s", req.PluginID, ErrDigestMismatch, arc.SHA256, rec.SHA256)
			}
			if diff := AddedPermissions(rec.ApprovedPermissions, arc.Manifest.Permissions); !diff.IsEmpty() {
				return fmt.Errorf("%w: %s has unapproved permissions", ErrNotApproved, req.PluginID)
			}
			p := buildHostPolicy(arc.Manifest, req.InstanceID, rec.ApprovedPermissions, rec.Overrides, req.Workspace)
			pg, err := host.NewPathGuard(p.WorkspaceDir, p.AllowedFSRead)
			if err != nil {
				return err
			}
			mu.Lock()
			compiled[instanceKey(req)] = &compiledReceiptPolicy{
				kind:       arc.Manifest.Kind,
				policy:     p,
				netAllowed: host.NewHostMatcher(p.AllowedHosts),
				netPrivate: host.NewHostMatcher(p.PrivateHosts),
				pathGuard:  pg,
				allowEnv:   rec.ApprovedPermissions.Env,
			}
			mu.Unlock()
			return nil

		case host.AccessEnv:
			rec, ok, err := s.Get(req.PluginID)
			if err != nil {
				return err
			}
			if !ok {
				return fmt.Errorf("%w: %s", ErrNotInstalled, req.PluginID)
			}
			if !rec.Enabled {
				return fmt.Errorf("%w: %s", ErrPluginDisabled, req.PluginID)
			}
			if rec.Status != StatusApproved {
				return fmt.Errorf("%w: %s (status=%s)", ErrNotApproved, req.PluginID, rec.Status)
			}
			if !rec.ApprovedPermissions.Env {
				return fmt.Errorf("plugin %q: env permission is not approved", req.PluginID)
			}
			return nil

		case host.AccessModule:
			cp, err := resolvePolicy(req)
			if err != nil {
				return err
			}
			switch req.Target {
			case "bazaar.http", "bazaar.ws":
				if len(cp.policy.AllowedHosts) == 0 {
					return fmt.Errorf("host module %q is not permitted for %q", req.Target, req.PluginID)
				}
				return nil
			case "bazaar.attachments":
				if !cp.policy.AllowAttachments {
					return fmt.Errorf("host module %q is not permitted for %q", req.Target, req.PluginID)
				}
				return nil
			case "bazaar.process":
				if cp.kind != KindHarness || len(cp.policy.AllowedExec) == 0 {
					return fmt.Errorf("host module %q is not permitted for %q", req.Target, req.PluginID)
				}
				return nil
			case "bazaar.fs":
				if cp.kind != KindHarness || (cp.policy.WorkspaceDir == "" && len(cp.policy.AllowedFSRead) == 0) {
					return fmt.Errorf("host module %q is not permitted for %q", req.Target, req.PluginID)
				}
				return nil
			case "bazaar.api":
				if len(cp.policy.AllowedHostAPI) == 0 {
					return fmt.Errorf("host module %q is not permitted for %q", req.Target, req.PluginID)
				}
				return nil
			default:
				if IsBuiltinHostModule(req.Target) {
					return nil
				}
				return fmt.Errorf("host module %q is not permitted for %q", req.Target, req.PluginID)
			}

		case host.AccessNetworkHost:
			cp, err := resolvePolicy(req)
			if err != nil {
				return err
			}
			if len(cp.policy.AllowedHosts) == 0 {
				return errors.New("host: network access is not permitted")
			}
			if !cp.netAllowed.MatchHost(req.Target) {
				return fmt.Errorf("host: network access to %q is not allowed", req.Target)
			}
			return nil

		case host.AccessPrivateIP:
			cp, err := resolvePolicy(req)
			if err != nil {
				return err
			}
			ip, parseErr := netip.ParseAddr(req.Target)
			if parseErr == nil && cp.netPrivate != nil && (cp.netPrivate.MatchHost(req.Host) || cp.netPrivate.MatchIP(ip)) {
				return nil
			}
			return fmt.Errorf("host: connection to private/restricted IP %s (%s) is blocked", req.Target, req.Host)

		case host.AccessExec:
			cp, err := resolvePolicy(req)
			if err != nil {
				return err
			}
			if slices.Contains(cp.policy.AllowedExec, req.Target) {
				return nil
			}
			cleanCmd := filepath.Clean(req.Target)
			for name, override := range cp.policy.ExecOverrides {
				if slices.Contains(cp.policy.AllowedExec, name) && filepath.Clean(override) == cleanCmd {
					return nil
				}
			}
			return fmt.Errorf("host.process.spawn: command %q is not in approved permissions.exec", req.Target)

		case host.AccessFSRead:
			cp, err := resolvePolicy(req)
			if err != nil {
				return err
			}
			return cp.pathGuard.CheckAllowedRoot(req.Target)

		case host.AccessHostAPI:
			cp, err := resolvePolicy(req)
			if err != nil {
				return err
			}
			if !host.ScopeAllowed(cp.policy.AllowedHostAPI, req.Target) {
				return fmt.Errorf("bazaar.api.call: scope %q is not approved", req.Target)
			}
			return nil

		default:
			return nil
		}
	}
}

// CheckPluginUpdates implements UpdateChecker for disk-installed plugins in s.
func (s *PackageStore) CheckPluginUpdates(ctx context.Context) (any, error) {
	client := NewCatalogClient(s.StagingDir())
	return client.CheckUpdates(ctx, s)
}

var (
	_ Source        = (*MemorySource)(nil)
	_ Source        = (*FSSource)(nil)
	_ Source        = (*PackageStore)(nil)
	_ UpdateChecker = (*PackageStore)(nil)
)
