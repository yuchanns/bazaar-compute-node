package bcn

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"slices"
	"sync"

	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
)

const (
	// ConfigVersion is the current Node business configuration schema version.
	ConfigVersion = config.CurrentVersion

	// ModeSession isolates each conversation into its own SpaceNet actor and harness session.
	ModeSession = config.ModeSession
	// ModeDangerousIndividual shares one SpaceNet actor across all conversations for an agent (per route).
	ModeDangerousIndividual = config.ModeDangerousIndividual

	// SandboxWorkspaceWrite restricts harness tool writes to the agent workspace.
	SandboxWorkspaceWrite = config.SandboxWorkspaceWrite
	// SandboxDangerFullAccess grants unrestricted host access to the harness.
	SandboxDangerFullAccess = config.SandboxDangerFullAccess
)

var (
	// ErrRevisionConflict indicates a concurrent configuration revision mismatch on Save.
	ErrRevisionConflict = config.ErrRevisionConflict
	// ErrAgentNotFound indicates no agent matched the requested ID or name.
	ErrAgentNotFound = config.ErrAgentNotFound
	// ErrAmbiguousAgent indicates more than one agent matched a selector.
	ErrAmbiguousAgent = config.ErrAmbiguousAgent
)

// Config is the Node business configuration describing agents, channels, harnesses, and bridges.
type Config struct {
	Version        int            `toml:"version" json:"version"`
	Revision       int64          `toml:"revision" json:"revision"`
	ContentHash    string         `toml:"-" json:"contentHash,omitempty"`
	DiscoveryTopic string         `toml:"discovery_topic,omitempty" json:"discoveryTopic,omitempty"`
	VersionCheck   *bool          `toml:"version_check,omitempty" json:"versionCheck,omitempty"`
	Agents         []AgentConfig  `toml:"agents,omitempty" json:"agents,omitempty"`
	Bridges        []PluginConfig `toml:"bridges,omitempty" json:"bridges,omitempty"`
}

// AgentConfig configures one logical AI agent hosted by the Node.
type AgentConfig struct {
	ID                 string         `toml:"id" json:"id"`
	Name               string         `toml:"name" json:"name"`
	Mode               string         `toml:"mode" json:"mode"`
	Sandbox            string         `toml:"sandbox" json:"sandbox"`
	IdleTimeoutSeconds float64        `toml:"idle_timeout" json:"idleTimeout"`
	ReviewReply        string         `toml:"review_reply,omitempty" json:"reviewReply,omitempty"`
	Channels           []PluginConfig `toml:"channels,omitempty" json:"channels,omitempty"`
	Harnesses          []PluginConfig `toml:"harnesses,omitempty" json:"harnesses,omitempty"`
}

// PluginConfig instantiates an installed or embedded plugin with configuration options.
type PluginConfig struct {
	ID       string         `toml:"id" json:"id"`
	PluginID string         `toml:"plugin" json:"plugin"`
	Enabled  *bool          `toml:"enabled,omitempty" json:"enabled,omitempty"`
	Options  map[string]any `toml:"options,omitempty" json:"options,omitempty"`
}

// IsEnabled reports whether p is enabled (defaults to true when Enabled is nil).
func (p PluginConfig) IsEnabled() bool {
	return p.Enabled == nil || *p.Enabled
}

// DefaultConfig returns an empty valid Config with Version initialized to ConfigVersion.
func DefaultConfig() Config {
	return Config{Version: ConfigVersion}
}

// NewAgentID generates a time-ordered RFC 9562 UUIDv7 identifier for a new agent.
func NewAgentID() string {
	return config.NewAgentID()
}

// ConfigSource loads and optionally persists Node business configuration.
type ConfigSource interface {
	Load(ctx context.Context) (Config, error)
	Save(ctx context.Context, cfg Config, expectedRevision int64) (Config, error)
	Close() error
}

// StaticConfigSource returns a read-only ConfigSource serving an in-memory Config snapshot.
// Save returns an error; live updates can still be pushed programmatically via Node.ApplyConfig.
func StaticConfigSource(cfg Config) ConfigSource {
	return &staticConfigSource{cfg: cloneConfig(cfg)}
}

// NewFileConfigSource returns a ConfigSource backed by a local TOML file (such as ~/.bcn/config.toml)
// with revision-checked atomic writes.
func NewFileConfigSource(path string) ConfigSource {
	return &fileConfigSource{
		inner: &config.FileConfigSource{
			Store: &config.FileStore{Path: path},
		},
	}
}

type fileConfigSource struct {
	inner *config.FileConfigSource
}

func (f *fileConfigSource) Load(ctx context.Context) (Config, error) {
	cfg, err := f.inner.Load(ctx)
	if err != nil {
		return Config{}, err
	}
	return fromInternalConfig(cfg), nil
}

func (f *fileConfigSource) Save(ctx context.Context, cfg Config, expectedRevision int64) (Config, error) {
	saved, err := f.inner.Save(ctx, toInternalConfig(cfg), expectedRevision)
	if err != nil {
		return Config{}, err
	}
	return fromInternalConfig(saved), nil
}

func (f *fileConfigSource) Close() error {
	return f.inner.Close()
}

func (f *fileConfigSource) ConfigPath() string {
	if f == nil || f.inner == nil {
		return ""
	}
	return f.inner.ConfigPath()
}

type staticConfigSource struct {
	mu  sync.RWMutex
	cfg Config
}

func (s *staticConfigSource) Load(context.Context) (Config, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return cloneConfig(s.cfg), nil
}

func (*staticConfigSource) Save(context.Context, Config, int64) (Config, error) {
	return Config{}, errors.New("bcn: static config source is read-only")
}

func (*staticConfigSource) Close() error { return nil }

type configSourceAdapter struct {
	src       ConfigSource
	closeOnce sync.Once
	closeErr  error
}

var _ config.ConfigSource = (*configSourceAdapter)(nil)

func (a *configSourceAdapter) Load(ctx context.Context) (config.Config, error) {
	cfg, err := a.src.Load(ctx)
	if err != nil {
		return config.Config{}, err
	}
	return toInternalConfig(cfg), nil
}

func (a *configSourceAdapter) Save(ctx context.Context, cfg config.Config, expectedRevision int64) (config.Config, error) {
	saved, err := a.src.Save(ctx, fromInternalConfig(cfg), expectedRevision)
	if err != nil {
		return config.Config{}, err
	}
	return toInternalConfig(saved), nil
}

func (a *configSourceAdapter) Close() error {
	a.closeOnce.Do(func() {
		a.closeErr = a.src.Close()
	})
	return a.closeErr
}

func (a *configSourceAdapter) ConfigPath() string {
	if a == nil || a.src == nil {
		return ""
	}
	if p, ok := a.src.(interface{ ConfigPath() string }); ok {
		return p.ConfigPath()
	}
	return ""
}

func cloneBoolPtr(p *bool) *bool {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func toInternalConfig(c Config) config.Config {
	out := config.Config{
		Version:        c.Version,
		Revision:       c.Revision,
		ContentHash:    c.ContentHash,
		DiscoveryTopic: c.DiscoveryTopic,
		VersionCheck:   cloneBoolPtr(c.VersionCheck),
		Agents:         make([]config.AgentConfig, len(c.Agents)),
		Bridges:        toInternalPlugins(c.Bridges),
	}
	for i, a := range c.Agents {
		out.Agents[i] = config.AgentConfig{
			ID:                 a.ID,
			Name:               a.Name,
			Mode:               a.Mode,
			Sandbox:            a.Sandbox,
			IdleTimeoutSeconds: a.IdleTimeoutSeconds,
			ReviewReply:        a.ReviewReply,
			Channels:           toInternalPlugins(a.Channels),
			Harnesses:          toInternalPlugins(a.Harnesses),
		}
	}
	return out
}

func fromInternalConfig(c config.Config) Config {
	out := Config{
		Version:        c.Version,
		Revision:       c.Revision,
		ContentHash:    c.ContentHash,
		DiscoveryTopic: c.DiscoveryTopic,
		VersionCheck:   cloneBoolPtr(c.VersionCheck),
		Agents:         make([]AgentConfig, len(c.Agents)),
		Bridges:        fromInternalPlugins(c.Bridges),
	}
	for i, a := range c.Agents {
		out.Agents[i] = AgentConfig{
			ID:                 a.ID,
			Name:               a.Name,
			Mode:               a.Mode,
			Sandbox:            a.Sandbox,
			IdleTimeoutSeconds: a.IdleTimeoutSeconds,
			ReviewReply:        a.ReviewReply,
			Channels:           fromInternalPlugins(a.Channels),
			Harnesses:          fromInternalPlugins(a.Harnesses),
		}
	}
	return out
}

func cloneOptionsMap(in map[string]any) map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = cloneOptionValue(v)
	}
	return out
}

func cloneOptionValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		return cloneOptionsMap(x)
	case map[string]string:
		return maps.Clone(x)
	case []any:
		if x == nil {
			return []any(nil)
		}
		cp := make([]any, len(x))
		for i, item := range x {
			cp[i] = cloneOptionValue(item)
		}
		return cp
	case []string:
		return slices.Clone(x)
	case []byte:
		return bytes.Clone(x)
	default:
		return v
	}
}

func cloneConfig(c Config) Config {
	return fromInternalConfig(toInternalConfig(c))
}

func toInternalPlugins(in []PluginConfig) []config.PluginConfig {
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
			Options:  cloneOptionsMap(p.Options),
		}
	}
	return out
}

func fromInternalPlugins(in []config.PluginConfig) []PluginConfig {
	if len(in) == 0 {
		return nil
	}
	out := make([]PluginConfig, len(in))
	for i, p := range in {
		var enabled *bool
		if p.Enabled != nil {
			v := *p.Enabled
			enabled = &v
		}
		out[i] = PluginConfig{
			ID:       p.ID,
			PluginID: p.PluginID,
			Enabled:  enabled,
			Options:  cloneOptionsMap(p.Options),
		}
	}
	return out
}
