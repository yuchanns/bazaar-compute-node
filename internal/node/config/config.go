package config

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"time"
	"uuid"

	"github.com/BurntSushi/toml"
)

// CurrentVersion is the 0.4 business configuration schema version.
const CurrentVersion = 1

var agentIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]*$`)

const (
	ModeSession             = "session"
	ModeDangerousIndividual = "dangerous_individual"

	SandboxWorkspaceWrite   = "workspace-write"
	SandboxDangerFullAccess = "danger-full-access"
)

var (
	ErrRevisionConflict = errors.New("config: revision mismatch (concurrent modification)")
	ErrCommitUnknown    = errors.New("config: commit durability unknown after rename")
	ErrAgentNotFound    = errors.New("config: agent not found")
	ErrAmbiguousAgent   = errors.New("config: ambiguous agent selector")
)

// Config is the Node business configuration (stored in ~/.bcn/config.toml or provided by a config-source plugin).
type Config struct {
	Version        int            `toml:"version" json:"version"`
	Revision       int64          `toml:"revision" json:"revision"`
	ContentHash    string         `toml:"-" json:"contentHash,omitempty"`
	DiscoveryTopic string         `toml:"discovery_topic,omitempty" json:"discoveryTopic,omitempty"`
	VersionCheck   *bool          `toml:"version_check,omitempty" json:"versionCheck,omitempty"`
	Agents         []AgentConfig  `toml:"agents,omitempty" json:"agents,omitempty"`
	Bridges        []PluginConfig `toml:"bridges,omitempty" json:"bridges,omitempty"`
}

// VersionCheckEnabled reports whether background host version checking is enabled (defaults to true).
func (c Config) VersionCheckEnabled() bool {
	return c.VersionCheck == nil || *c.VersionCheck
}

// AgentConfig configures one logical AI agent on the node.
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

// PluginConfig instantiates an installed plugin with user options.
type PluginConfig struct {
	ID       string         `toml:"id" json:"id"`
	PluginID string         `toml:"plugin" json:"plugin"`
	Enabled  *bool          `toml:"enabled,omitempty" json:"enabled,omitempty"`
	Options  map[string]any `toml:"options,omitempty" json:"options,omitempty"`
}

// IsEnabled reports whether p is enabled (defaults to true when nil).
func (p PluginConfig) IsEnabled() bool {
	return p.Enabled == nil || *p.Enabled
}

// Default returns an empty valid 0.4 Config.
func Default() Config {
	return Config{
		Version:  CurrentVersion,
		Revision: 0,
	}
}

// NewAgentID generates a time-ordered RFC 9562 UUIDv7 for a newly created agent.
func NewAgentID() string {
	return uuid.NewV7().String()
}

// Migrate normalizes and migrates older config snapshots via pure functions (no runtime plugins).
func Migrate(cfg Config) (Config, error) {
	if cfg.Version == 0 {
		cfg.Version = CurrentVersion
	}
	if cfg.Version > CurrentVersion {
		return Config{}, fmt.Errorf("config: unsupported version %d (host supports <= %d)", cfg.Version, CurrentVersion)
	}
	for i := range cfg.Agents {
		a := &cfg.Agents[i]
		if a.Mode == "" {
			a.Mode = ModeSession
		}
		if a.Sandbox == "" {
			if a.Mode == ModeDangerousIndividual {
				a.Sandbox = SandboxDangerFullAccess
			} else {
				a.Sandbox = SandboxWorkspaceWrite
			}
		}
		for j := range a.Channels {
			if a.Channels[j].ID == "" {
				a.Channels[j].ID = fmt.Sprintf("%s-%d", a.Channels[j].PluginID, j+1)
			}
			a.Channels[j].Options = stripNilOptions(a.Channels[j].Options)
		}
		for j := range a.Harnesses {
			if a.Harnesses[j].ID == "" {
				a.Harnesses[j].ID = fmt.Sprintf("%s-%d", a.Harnesses[j].PluginID, j+1)
			}
			a.Harnesses[j].Options = stripNilOptions(a.Harnesses[j].Options)
		}
	}
	for i := range cfg.Bridges {
		if cfg.Bridges[i].ID == "" {
			cfg.Bridges[i].ID = fmt.Sprintf("%s-%d", cfg.Bridges[i].PluginID, i+1)
		}
		cfg.Bridges[i].Options = stripNilOptions(cfg.Bridges[i].Options)
	}
	return cfg, nil
}

func stripNilOptions(m map[string]any) map[string]any {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		if v == nil {
			continue
		}
		if sub, ok := v.(map[string]any); ok {
			if cleaned := stripNilOptions(sub); len(cleaned) > 0 {
				out[k] = cleaned
			}
			continue
		}
		out[k] = v
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// Validate enforces all business config invariants without side effects.
func (c Config) Validate() error {
	if c.Version != CurrentVersion {
		return fmt.Errorf("config: unsupported version %d", c.Version)
	}
	seenIDs := make(map[string]struct{}, len(c.Agents))
	seenNames := make(map[string]struct{}, len(c.Agents))

	for i, a := range c.Agents {
		if strings.TrimSpace(a.ID) == "" {
			return fmt.Errorf("config: agents[%d] id is required", i)
		}
		if !agentIDPattern.MatchString(a.ID) {
			return fmt.Errorf("config: agent id %q must match %s", a.ID, agentIDPattern.String())
		}
		if strings.TrimSpace(a.Name) == "" {
			return fmt.Errorf("config: agent %q name is required", a.ID)
		}
		if _, dup := seenIDs[a.ID]; dup {
			return fmt.Errorf("config: duplicate agent id %q", a.ID)
		}
		seenIDs[a.ID] = struct{}{}
		if _, dup := seenNames[a.Name]; dup {
			return fmt.Errorf("config: duplicate agent name %q", a.Name)
		}
		seenNames[a.Name] = struct{}{}

		switch a.Mode {
		case ModeSession, ModeDangerousIndividual:
		default:
			return fmt.Errorf("config: agent %q has invalid mode %q", a.Name, a.Mode)
		}
		switch a.Sandbox {
		case SandboxWorkspaceWrite, SandboxDangerFullAccess:
		default:
			return fmt.Errorf("config: agent %q has invalid sandbox %q", a.Name, a.Sandbox)
		}
		if a.Mode == ModeDangerousIndividual && a.Sandbox != SandboxDangerFullAccess {
			return fmt.Errorf("config: agent %q in dangerous_individual mode must use danger-full-access sandbox", a.Name)
		}
		if math.IsNaN(a.IdleTimeoutSeconds) || math.IsInf(a.IdleTimeoutSeconds, 0) || a.IdleTimeoutSeconds < 0 {
			return fmt.Errorf("config: agent %q idle_timeout must be a finite non-negative number", a.Name)
		}
		if !hasEnabledPlugin(a.Channels) {
			return fmt.Errorf("config: agent %q must configure at least one enabled channel", a.Name)
		}
		if !hasEnabledPlugin(a.Harnesses) {
			return fmt.Errorf("config: agent %q must configure at least one enabled harness", a.Name)
		}
		if err := validatePluginList(a.Name+".channels", a.Channels); err != nil {
			return err
		}
		if err := validatePluginList(a.Name+".harnesses", a.Harnesses); err != nil {
			return err
		}
	}
	if err := validatePluginList("bridges", c.Bridges); err != nil {
		return err
	}
	return nil
}

func hasEnabledPlugin(items []PluginConfig) bool {
	for _, item := range items {
		if item.IsEnabled() {
			return true
		}
	}
	return false
}

func validatePluginList(scope string, items []PluginConfig) error {
	seen := make(map[string]struct{}, len(items))
	for i, item := range items {
		if strings.TrimSpace(item.PluginID) == "" {
			return fmt.Errorf("config: %s[%d] plugin id is required", scope, i)
		}
		if strings.TrimSpace(item.ID) == "" {
			return fmt.Errorf("config: %s[%d] instance id is required", scope, i)
		}
		if _, dup := seen[item.ID]; dup {
			return fmt.Errorf("config: %s has duplicate instance id %q", scope, item.ID)
		}
		seen[item.ID] = struct{}{}
	}
	return nil
}

// FindAgent locates an agent by exact ID or exact name (0.3 management.py:390-397 parity).
func (c *Config) FindAgent(selector string) (int, *AgentConfig, error) {
	if selector == "" {
		return -1, nil, ErrAgentNotFound
	}
	matchIdx := -1
	for i := range c.Agents {
		if c.Agents[i].ID == selector || c.Agents[i].Name == selector {
			if matchIdx >= 0 {
				return -1, nil, fmt.Errorf("%w: %q", ErrAmbiguousAgent, selector)
			}
			matchIdx = i
		}
	}
	if matchIdx >= 0 {
		return matchIdx, &c.Agents[matchIdx], nil
	}
	return -1, nil, fmt.Errorf("%w: %q", ErrAgentNotFound, selector)
}

// ParseTOML decodes, migrates, and validates a TOML business config document,
// rejecting unknown keys (0.3 extra="forbid" parity).
func ParseTOML(raw []byte) (Config, error) {
	return ParseTOMLAllowing(raw)
}

// ParseTOMLAllowing decodes, migrates, and validates a TOML business config document,
// rejecting any unknown key except top-level tables/fields explicitly named in allowedTopLevel.
func ParseTOMLAllowing(raw []byte, allowedTopLevel ...string) (Config, error) {
	var cfg Config
	if len(bytes.TrimSpace(raw)) == 0 {
		return Default(), nil
	}
	md, err := toml.Decode(string(raw), &cfg)
	if err != nil {
		// Detect legacy 0.3 config.toml (`version = "5"` string) and provide an actionable migration hint.
		var rawDoc map[string]any
		if _, rawErr := toml.Decode(string(raw), &rawDoc); rawErr == nil {
			if vs, ok := rawDoc["version"].(string); ok && strings.TrimSpace(vs) != "" {
				return Config{}, fmt.Errorf("config: detected legacy 0.3 config.toml (version = %q); run `bcn-migrate` to upgrade your configuration before starting bcn 0.4", vs)
			}
		}
		return Config{}, fmt.Errorf("config: decode toml: %w", err)
	}
	if unknown := filterUndecodedKeys(md.Undecoded(), allowedTopLevel); len(unknown) > 0 {
		return Config{}, fmt.Errorf("config: unknown configuration keys: %s", strings.Join(unknown, ", "))
	}
	cfg, err = Migrate(cfg)
	if err != nil {
		return Config{}, err
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// IsDynamicOptionKey reports whether a BurntSushi/toml key belongs to a dynamic plugin
// options map (`agents.{channels,harnesses}.options.*` or `bridges.options.*`), which
// BurntSushi/toml leaves in MetaData.Undecoded() for nested sub-tables inside map[string]any.
func IsDynamicOptionKey(k toml.Key) bool {
	if len(k) > 3 && k[0] == "agents" && (k[1] == "channels" || k[1] == "harnesses") && k[2] == "options" {
		return true
	}
	if len(k) > 2 && k[0] == "bridges" && k[1] == "options" {
		return true
	}
	return false
}

func filterUndecodedKeys(undecoded []toml.Key, allowedTopLevel []string) []string {
	if len(undecoded) == 0 {
		return nil
	}
	var out []string
	for _, k := range undecoded {
		if IsDynamicOptionKey(k) {
			continue
		}
		if len(k) > 0 && slices.Contains(allowedTopLevel, k[0]) {
			continue
		}
		out = append(out, k.String())
	}
	return out
}

// EncodeTOML serializes cfg to formatted TOML bytes.
func EncodeTOML(cfg Config) ([]byte, error) {
	var buf bytes.Buffer
	if err := toml.NewEncoder(&buf).Encode(cfg); err != nil {
		return nil, fmt.Errorf("config: encode toml: %w", err)
	}
	return buf.Bytes(), nil
}

// MaskSecrets returns a copy of options with writeOnly keys masked as "***",
// recursing into nested maps and slices of maps.
func MaskSecrets(opts map[string]any, writeOnlyFields []string) map[string]any {
	if len(opts) == 0 {
		return nil
	}
	secretSet := make(map[string]struct{}, len(writeOnlyFields))
	for _, f := range writeOnlyFields {
		secretSet[f] = struct{}{}
	}
	return maskSecretsMap(opts, secretSet)
}

func maskSecretsMap(opts map[string]any, secretSet map[string]struct{}) map[string]any {
	out := make(map[string]any, len(opts))
	for k, v := range opts {
		if _, isSec := secretSet[k]; isSec {
			if s, ok := v.(string); ok && s != "" {
				out[k] = "***"
				continue
			}
		}
		out[k] = maskSecretsValue(v, secretSet)
	}
	return out
}

func maskSecretsValue(v any, secretSet map[string]struct{}) any {
	switch x := v.(type) {
	case map[string]any:
		return maskSecretsMap(x, secretSet)
	case []any:
		cp := make([]any, len(x))
		for i, item := range x {
			cp[i] = maskSecretsValue(item, secretSet)
		}
		return cp
	default:
		return v
	}
}

// MergePreservingSecrets builds the updated options map from incoming matching 0.3
// management.py:235-260 semantics:
//   - An omitted writeOnly secret key inherits its previous value from existing.
//   - A masked "***" placeholder also preserves the existing value.
//   - An explicit nil (JSON null, e.g. from --unset or API clear) removes the secret key.
//   - Any other explicit value (including "") is kept as-is for validation.
//   - Non-secret keys omitted from incoming are removed (enabling --unset).
func MergePreservingSecrets(existing, incoming map[string]any, writeOnlyFields []string) map[string]any {
	secretSet := make(map[string]struct{}, len(writeOnlyFields))
	for _, f := range writeOnlyFields {
		secretSet[f] = struct{}{}
	}
	out := mergeSecretsMap(existing, incoming, secretSet)
	if len(out) == 0 {
		return nil
	}
	return out
}

func mergeSecretsMap(existing, incoming map[string]any, secretSet map[string]struct{}) map[string]any {
	out := make(map[string]any, len(incoming)+len(existing))
	for k, v := range incoming {
		if _, isSec := secretSet[k]; isSec {
			if v == nil {
				// Explicit null clears the secret (0.3 management.py:253 parity).
				continue
			}
			if s, ok := v.(string); ok && s == "***" {
				if prev, exists := existing[k]; exists && prev != nil {
					out[k] = prev
				}
				continue
			}
		} else if v == nil {
			continue
		}
		if subIn, ok := v.(map[string]any); ok {
			subPrev, _ := existing[k].(map[string]any)
			if mergedSub := mergeSecretsMap(subPrev, subIn, secretSet); len(mergedSub) > 0 {
				out[k] = mergedSub
			}
			continue
		}
		out[k] = v
	}
	// Restore writeOnly secrets omitted from incoming (0.3 management.py:249-250 parity).
	for k, prev := range existing {
		if prev == nil {
			continue
		}
		if _, isSec := secretSet[k]; !isSec {
			continue
		}
		if _, provided := incoming[k]; !provided {
			out[k] = prev
		}
	}
	return out
}

func rawContentHash(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// FileStore manages ~/.bcn/config.toml with atomic writes and optimistic revision checks.
type FileStore struct {
	Path                string
	AllowedTopLevelKeys []string
}

// NewFileStore binds a FileStore to <home>/config.toml.
func NewFileStore(homeDir string) *FileStore {
	return &FileStore{Path: filepath.Join(homeDir, "config.toml")}
}

// Load reads and validates config.toml (returns Default() when missing).
func (s *FileStore) Load() (Config, error) {
	raw, err := os.ReadFile(s.Path)
	if errors.Is(err, os.ErrNotExist) {
		return Default(), nil
	}
	if err != nil {
		return Config{}, fmt.Errorf("config: read %s: %w", s.Path, err)
	}
	cfg, err := ParseTOMLAllowing(raw, s.AllowedTopLevelKeys...)
	if err != nil {
		return Config{}, err
	}
	cfg.ContentHash = rawContentHash(raw)
	return cfg, nil
}

// Save validates cfg, acquires an inter-process lock, verifies expectedRevision matches
// current on-disk revision (when >= 0) and content hash (when carried from Load),
// increments Revision, and atomically writes config.toml with mode 0600.
func (s *FileStore) Save(cfg Config, expectedRevision int64) (Config, error) {
	return s.SaveWith(cfg, expectedRevision, nil)
}

// SaveWith performs the same locked, revision-checked atomic save as Save, using encode (when
// non-nil) to serialize cfg alongside any host-owned typed struct wrapper decoded from curRaw.
func (s *FileStore) SaveWith(cfg Config, expectedRevision int64, encode func(cfg Config, curRaw []byte) ([]byte, error)) (Config, error) {
	expectedHash := cfg.ContentHash
	cfg, err := Migrate(cfg)
	if err != nil {
		return Config{}, err
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}

	unlock, err := s.lock()
	if err != nil {
		return Config{}, err
	}
	defer unlock()

	curRaw, readErr := os.ReadFile(s.Path)
	var cur Config
	var curHash string
	switch {
	case errors.Is(readErr, os.ErrNotExist):
		cur = Default()
	case readErr != nil:
		return Config{}, fmt.Errorf("config: read %s: %w", s.Path, readErr)
	default:
		cur, err = ParseTOMLAllowing(curRaw, s.AllowedTopLevelKeys...)
		if err != nil {
			return Config{}, err
		}
		curHash = rawContentHash(curRaw)
	}
	if expectedRevision >= 0 && cur.Revision != expectedRevision {
		return Config{}, fmt.Errorf("%w: expected %d, current %d", ErrRevisionConflict, expectedRevision, cur.Revision)
	}
	if expectedHash != "" && curHash != expectedHash {
		return Config{}, fmt.Errorf("%w: file content changed on disk", ErrRevisionConflict)
	}
	cfg.Revision = cur.Revision + 1

	var data []byte
	if encode != nil {
		data, err = encode(cfg, curRaw)
	} else {
		data, err = EncodeTOML(cfg)
	}
	if err != nil {
		return Config{}, err
	}
	dir := filepath.Dir(s.Path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return Config{}, fmt.Errorf("config: mkdir %s: %w", dir, err)
	}
	tmp, err := os.CreateTemp(dir, "config-*.toml.tmp")
	if err != nil {
		return Config{}, err
	}
	tmpPath := tmp.Name()
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		os.Remove(tmpPath)
		return Config{}, err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tmpPath)
		return Config{}, err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		os.Remove(tmpPath)
		return Config{}, err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpPath)
		return Config{}, err
	}
	if err := renameAtomic(tmpPath, s.Path); err != nil {
		os.Remove(tmpPath)
		return Config{}, err
	}
	if err := syncDir(dir); err != nil {
		return Config{}, fmt.Errorf("%w: fsync directory %s: %v", ErrCommitUnknown, dir, err)
	}
	cfg.ContentHash = rawContentHash(data)
	return cfg, nil
}

func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// renameAtomic replaces dst with src, retrying transient sharing/access errors on Windows.
func renameAtomic(src, dst string) error {
	err := os.Rename(src, dst)
	if err == nil || runtime.GOOS != "windows" {
		return err
	}
	delay := 10 * time.Millisecond
	for range 20 {
		time.Sleep(delay)
		err = os.Rename(src, dst)
		if err == nil {
			return nil
		}
		delay = min(delay+10*time.Millisecond, 50*time.Millisecond)
	}
	return err
}
