package main

import (
	"context"
	"maps"
	"slices"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
)

// diskPluginSource adapts BCN's local disk ~/.bcn/plugins/ PackageStore to the root SDK's
// PluginSource, PluginUpdateChecker, and PluginAccessChecker contracts.
type diskPluginSource struct {
	store *plugin.PackageStore
	check host.AccessChecker
}

func newDiskPluginSource(homeDir, hostVersion string) *diskPluginSource {
	store := plugin.NewPackageStore(homeDir, plugin.HostNode, hostVersion)
	return &diskPluginSource{
		store: store,
		check: store.AccessChecker(),
	}
}

func (s *diskPluginSource) LoadPlugin(ctx context.Context, id string) (*bcn.PluginSpec, error) {
	lp, err := s.store.LoadPlugin(ctx, id)
	if err != nil {
		return nil, err
	}
	if lp == nil || lp.Archive == nil || lp.Archive.Manifest == nil {
		return nil, bcn.ErrPluginNotFound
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
	return &bcn.PluginSpec{
		ID:             m.ID,
		Name:           m.Name,
		Description:    m.Description,
		Kind:           bcn.PluginKind(m.Kind),
		Version:        m.Version,
		MinHostVersion: m.MinHostVersion,
		Main:           m.Main,
		Capabilities:   slices.Clone(m.Capabilities),
		Files:          files,
		WriteOnly:      m.WriteOnlyFields(),
		Collections:    cols,
		ExecOverrides:  execOverrides,
	}, nil
}

func (s *diskPluginSource) ListPlugins(ctx context.Context) ([]bcn.PluginSummary, error) {
	recs, err := s.store.ListPlugins(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]bcn.PluginSummary, len(recs))
	for i, r := range recs {
		out[i] = bcn.PluginSummary{
			ID:              r.ID,
			Name:            r.Name,
			Description:     r.Description,
			Kind:            bcn.PluginKind(r.Kind),
			Version:         r.Version,
			Source:          r.Source,
			Enabled:         r.Enabled,
			Status:          string(r.Status),
			WriteOnlyFields: slices.Clone(r.WriteOnlyFields),
		}
	}
	return out, nil
}

func (s *diskPluginSource) CheckPluginUpdates(ctx context.Context) (any, error) {
	return s.store.CheckPluginUpdates(ctx)
}

func (s *diskPluginSource) CheckAccess(req bcn.AccessRequest) error {
	return s.check(host.AccessRequest{
		PluginID:   req.Plugin.ID,
		PluginKind: string(req.Plugin.Kind),
		InstanceID: req.Plugin.InstanceID,
		Action:     host.AccessAction(req.Action),
		Target:     req.Target,
		Host:       req.Host,
		Workspace:  req.Workspace,
	})
}

var (
	_ bcn.PluginSource        = (*diskPluginSource)(nil)
	_ bcn.PluginUpdateChecker = (*diskPluginSource)(nil)
	_ bcn.PluginAccessChecker = (*diskPluginSource)(nil)
)
