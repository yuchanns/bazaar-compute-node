package main

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/BurntSushi/toml"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
)

// cliConfigDoc composes the standalone CLI's optional [logging] section alongside
// the embedded Node business config at the top level of config.toml.
type cliConfigDoc struct {
	config.Config
	Logging *LoggingConfig `toml:"logging,omitempty"`
}

func checkCLIConfigUndecoded(md toml.MetaData) error {
	undecoded := md.Undecoded()
	if len(undecoded) == 0 {
		return nil
	}
	var keys []string
	for _, k := range undecoded {
		if config.IsDynamicOptionKey(k) {
			continue
		}
		keys = append(keys, k.String())
	}
	if len(keys) == 0 {
		return nil
	}
	return fmt.Errorf("unknown configuration keys: %s", strings.Join(keys, ", "))
}

func encodeCLIConfigDoc(cfg config.Config, curRaw []byte) ([]byte, error) {
	var doc cliConfigDoc
	if len(bytes.TrimSpace(curRaw)) > 0 {
		md, err := toml.Decode(string(curRaw), &doc)
		if err != nil {
			return nil, fmt.Errorf("config: decode existing cli toml: %w", err)
		}
		if err := checkCLIConfigUndecoded(md); err != nil {
			return nil, fmt.Errorf("config: %w", err)
		}
	}
	doc.Config = cfg
	var buf bytes.Buffer
	if err := toml.NewEncoder(&buf).Encode(doc); err != nil {
		return nil, fmt.Errorf("config: encode cli toml: %w", err)
	}
	return buf.Bytes(), nil
}

// cliConfigSource implements bcn.ConfigSource for the standalone CLI, preserving
// its strongly-typed [logging] table whenever config.toml is saved.
type cliConfigSource struct {
	store *config.FileStore
}

func newCLIConfigSource(path string) bcn.ConfigSource {
	return &cliConfigSource{store: &config.FileStore{
		Path:                path,
		AllowedTopLevelKeys: []string{"logging"},
	}}
}

func (s *cliConfigSource) Load(_ context.Context) (bcn.Config, error) {
	cfg, err := s.store.Load()
	if err != nil {
		return bcn.Config{}, err
	}
	return toBCNConfig(cfg), nil
}

func (s *cliConfigSource) Save(_ context.Context, cfg bcn.Config, expectedRevision int64) (bcn.Config, error) {
	saved, err := s.store.SaveWith(fromBCNConfig(cfg), expectedRevision, encodeCLIConfigDoc)
	if err != nil {
		return bcn.Config{}, err
	}
	return toBCNConfig(saved), nil
}

func (*cliConfigSource) Close() error { return nil }

func (s *cliConfigSource) ConfigPath() string {
	if s == nil || s.store == nil {
		return ""
	}
	return s.store.Path
}

func cloneCLIBoolPtr(p *bool) *bool {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func fromBCNConfig(c bcn.Config) config.Config {
	out := config.Config{
		Version:        c.Version,
		Revision:       c.Revision,
		ContentHash:    c.ContentHash,
		DiscoveryTopic: c.DiscoveryTopic,
		VersionCheck:   cloneCLIBoolPtr(c.VersionCheck),
		Agents:         make([]config.AgentConfig, len(c.Agents)),
		Bridges:        fromBCNPlugins(c.Bridges),
	}
	for i, a := range c.Agents {
		out.Agents[i] = config.AgentConfig{
			ID:                 a.ID,
			Name:               a.Name,
			Mode:               a.Mode,
			Sandbox:            a.Sandbox,
			IdleTimeoutSeconds: a.IdleTimeoutSeconds,
			ReviewReply:        a.ReviewReply,
			Channels:           fromBCNPlugins(a.Channels),
			Harnesses:          fromBCNPlugins(a.Harnesses),
		}
	}
	return out
}

func toBCNConfig(c config.Config) bcn.Config {
	out := bcn.Config{
		Version:        c.Version,
		Revision:       c.Revision,
		ContentHash:    c.ContentHash,
		DiscoveryTopic: c.DiscoveryTopic,
		VersionCheck:   cloneCLIBoolPtr(c.VersionCheck),
		Agents:         make([]bcn.AgentConfig, len(c.Agents)),
		Bridges:        toBCNPlugins(c.Bridges),
	}
	for i, a := range c.Agents {
		out.Agents[i] = bcn.AgentConfig{
			ID:                 a.ID,
			Name:               a.Name,
			Mode:               a.Mode,
			Sandbox:            a.Sandbox,
			IdleTimeoutSeconds: a.IdleTimeoutSeconds,
			ReviewReply:        a.ReviewReply,
			Channels:           toBCNPlugins(a.Channels),
			Harnesses:          toBCNPlugins(a.Harnesses),
		}
	}
	return out
}

func cloneCLIOptions(in map[string]any) map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		switch x := v.(type) {
		case map[string]any:
			out[k] = cloneCLIOptions(x)
		case map[string]string:
			out[k] = maps.Clone(x)
		case []any:
			cp := make([]any, len(x))
			for i, item := range x {
				if m, ok := item.(map[string]any); ok {
					cp[i] = cloneCLIOptions(m)
				} else {
					cp[i] = item
				}
			}
			out[k] = cp
		case []string:
			out[k] = slices.Clone(x)
		default:
			out[k] = v
		}
	}
	return out
}

func fromBCNPlugins(in []bcn.PluginConfig) []config.PluginConfig {
	if len(in) == 0 {
		return nil
	}
	out := make([]config.PluginConfig, len(in))
	for i, p := range in {
		var enabled *bool
		if p.Enabled != nil {
			v := *p.Enabled
			enabled = &v
		}
		out[i] = config.PluginConfig{
			ID:       p.ID,
			PluginID: p.PluginID,
			Enabled:  enabled,
			Options:  cloneCLIOptions(p.Options),
		}
	}
	return out
}

func toBCNPlugins(in []config.PluginConfig) []bcn.PluginConfig {
	if len(in) == 0 {
		return nil
	}
	out := make([]bcn.PluginConfig, len(in))
	for i, p := range in {
		var enabled *bool
		if p.Enabled != nil {
			v := *p.Enabled
			enabled = &v
		}
		out[i] = bcn.PluginConfig{
			ID:       p.ID,
			PluginID: p.PluginID,
			Enabled:  enabled,
			Options:  cloneCLIOptions(p.Options),
		}
	}
	return out
}
