// Package config is the node's configuration: the agents it runs, read from and saved
// to the embedder's source. It does not version documents; sources do.
package config

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"strings"
	"uuid"

	"github.com/BurntSushi/toml"
	"golang.org/x/text/language"
)

// Source is where the configuration lives. Load returns nil data when there is none
// yet. Save writes data only when the stored revision still equals expected ("" for no
// configuration) and returns the new revision; a source that cannot store returns an
// error, and the node keeps what it had.
type Source interface {
	Load(ctx context.Context) (data []byte, revision string, err error)
	Save(ctx context.Context, data []byte, expected string) (revision string, err error)
}

// ErrConflict is what a source returns when the stored revision moved.
var ErrConflict = errors.New("config: source changed; read and validate it again")

// Provider is one channel or harness entry: kind and that plugin's own options.
type Provider map[string]any

// Kind is the provider's plugin kind.
func (p Provider) Kind() string {
	kind, _ := p["kind"].(string)
	return kind
}

// Agent holds one configured agent's settings and provider lists.
type Agent struct {
	ID          string     `toml:"id"`
	Name        string     `toml:"name"`
	Mode        string     `toml:"mode"`
	Sandbox     string     `toml:"sandbox,omitempty"`
	IdleTimeout float64    `toml:"idle_timeout"`
	Harness     []Provider `toml:"harness"`
	Channel     []Provider `toml:"channel"`
}

// Config is the whole document; sections other than agents, starlink and plugins,
// such as [logging], are kept for whoever reads them.
type Config struct {
	Lang     string
	Agents   []Agent
	Starlink []Provider
	Plugins  map[string]map[string]any
	rest     map[string]any
}

// Section returns a top-level section other than agents, starlink and plugins.
func (c Config) Section(name string) any { return c.rest[name] }

var agentID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]*$`)

// Parse reads and validates a document; empty data is an empty configuration.
func Parse(data []byte) (Config, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return Config{rest: map[string]any{}}, nil
	}
	var doc struct {
		Lang     string                    `toml:"lang"`
		Agents   []Agent                   `toml:"agents"`
		Starlink []Provider                `toml:"starlink"`
		Plugins  map[string]map[string]any `toml:"plugins"`
	}
	if _, err := toml.Decode(string(data), &doc); err != nil {
		return Config{}, fmt.Errorf("config: %w", err)
	}
	rest := map[string]any{}
	if _, err := toml.Decode(string(data), &rest); err != nil {
		return Config{}, fmt.Errorf("config: %w", err)
	}
	delete(rest, "lang")
	delete(rest, "agents")
	delete(rest, "starlink")
	delete(rest, "plugins")
	c := Config{Lang: doc.Lang, Agents: doc.Agents, Starlink: doc.Starlink, Plugins: doc.Plugins, rest: rest}
	return c, c.Validate()
}

// Validate checks well-formed unique ids and unique names, a known mode
// and sandbox, a non-negative idle timeout, and at least one channel and one harness,
// each naming its kind.
func (c Config) Validate() error {
	if c.Lang != "" {
		if _, err := language.Parse(c.Lang); err != nil {
			return fmt.Errorf("config: lang: %w", err)
		}
	}
	ids, names := map[string]bool{}, map[string]bool{}
	for _, a := range c.Agents {
		switch {
		case !agentID.MatchString(a.ID):
			return fmt.Errorf("config: agent id %q is not valid", a.ID)
		case a.Name == "":
			return fmt.Errorf("config: agent %s needs a name", a.ID)
		case ids[a.ID]:
			return errors.New("config: agents.id values must be unique")
		case names[a.Name]:
			return errors.New("config: agents.name values must be unique")
		case !slices.Contains([]string{"session", "dangerous_individual"}, a.Mode):
			return fmt.Errorf("config: agent %s mode must be session or dangerous_individual", a.Name)
		case !slices.Contains([]string{"", "workspace-write", "danger-full-access"}, a.Sandbox):
			return fmt.Errorf("config: agent %s sandbox must be workspace-write or danger-full-access", a.Name)
		case math.IsNaN(a.IdleTimeout) || math.IsInf(a.IdleTimeout, 0) || a.IdleTimeout < 0:
			return fmt.Errorf("config: agent %s idle_timeout must be a finite non-negative number", a.Name)
		case len(a.Channel) == 0 || len(a.Harness) == 0:
			return fmt.Errorf("config: agent %s needs at least one channel and one harness", a.Name)
		}
		for _, p := range slices.Concat(a.Channel, a.Harness) {
			if p.Kind() == "" {
				return fmt.Errorf("config: agent %s has a provider without kind", a.Name)
			}
			if hasNonFiniteFloat(map[string]any(p)) {
				return fmt.Errorf("config: agent %s provider %s contains a non-finite number", a.Name, p.Kind())
			}
		}
		ids[a.ID], names[a.Name] = true, true
	}
	for _, p := range c.Starlink {
		if p.Kind() == "" {
			return errors.New("config: starlink provider without kind")
		}
		if hasNonFiniteFloat(map[string]any(p)) {
			return fmt.Errorf("config: starlink provider %s contains a non-finite number", p.Kind())
		}
	}
	for name, opts := range c.Plugins {
		if name == "" {
			return errors.New("config: plugin options without name")
		}
		if _, hasKind := opts["kind"]; hasKind {
			return fmt.Errorf("config: plugin %s options cannot set kind", name)
		}
		if hasNonFiniteFloat(opts) {
			return fmt.Errorf("config: plugin %s contains a non-finite number", name)
		}
	}
	return nil
}

func hasNonFiniteFloat(v any) bool {
	switch x := v.(type) {
	case float64:
		return math.IsNaN(x) || math.IsInf(x, 0)
	case float32:
		f := float64(x)
		return math.IsNaN(f) || math.IsInf(f, 0)
	case map[string]any:
		for _, item := range x {
			if hasNonFiniteFloat(item) {
				return true
			}
		}
	case []any:
		for _, item := range x {
			if hasNonFiniteFloat(item) {
				return true
			}
		}
	case []map[string]any:
		for _, item := range x {
			if hasNonFiniteFloat(item) {
				return true
			}
		}
	}
	return false
}

// Encode writes the document back, other keys included; the node itself reads only
// agents, so how a document is versioned is up to its source.
func (c Config) Encode() ([]byte, error) {
	doc := maps.Clone(c.rest)
	if doc == nil {
		doc = map[string]any{}
	}
	if c.Lang != "" {
		doc["lang"] = c.Lang
	}
	doc["agents"] = c.Agents
	if len(c.Starlink) > 0 {
		doc["starlink"] = c.Starlink
	}
	if len(c.Plugins) > 0 {
		doc["plugins"] = c.Plugins
	}
	var buf bytes.Buffer
	if err := toml.NewEncoder(&buf).Encode(doc); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	return buf.Bytes(), nil
}

// Select finds the agent whose id or name is selector.
func (c Config) Select(selector string) (Agent, error) {
	var matches []Agent
	for _, a := range c.Agents {
		if a.ID == selector || a.Name == selector {
			matches = append(matches, a)
		}
	}
	switch len(matches) {
	case 0:
		return Agent{}, fmt.Errorf("Agent not found: %s", selector)
	case 1:
		return matches[0], nil
	}
	return Agent{}, fmt.Errorf("Agent selector is ambiguous: %s", selector)
}

// Add appends a, generating a new stable id when a.ID is empty.
func (c Config) Add(a Agent) (Config, Agent, error) {
	if a.ID == "" {
		a.ID = uuid.NewV7().String()
	}
	if a.Mode == "" {
		a.Mode = "session"
	}
	c.Agents = append(slices.Clone(c.Agents), a)
	return c, a, c.Validate()
}

// Edit replaces the agent selector names with change applied to it; its id stays.
func (c Config) Edit(selector string, change func(*Agent)) (Config, Agent, error) {
	current, err := c.Select(selector)
	if err != nil {
		return c, Agent{}, err
	}
	edited := current
	change(&edited)
	edited.ID = current.ID
	c.Agents = slices.Clone(c.Agents)
	for i, a := range c.Agents {
		if a.ID == current.ID {
			c.Agents[i] = edited
		}
	}
	return c, edited, c.Validate()
}

// Remove drops the agent selector names.
func (c Config) Remove(selector string) (Config, Agent, error) {
	current, err := c.Select(selector)
	if err != nil {
		return c, Agent{}, err
	}
	c.Agents = slices.DeleteFunc(slices.Clone(c.Agents), func(a Agent) bool { return a.ID == current.ID })
	return c, current, nil
}

// Update loads, validates, mutates, encodes and saves a configuration through source.
// When expected is non-nil, the stored revision must still match it.
func Update(ctx context.Context, source Source, expected *string, change func(Config) (Config, error)) (Config, error) {
	data, revision, err := source.Load(ctx)
	if err != nil {
		return Config{}, err
	}
	if expected != nil && revision != *expected {
		return Config{}, ErrConflict
	}
	c, err := Parse(data)
	if err != nil {
		return Config{}, err
	}
	c, err = change(c)
	if err != nil {
		return Config{}, err
	}
	encoded, err := c.Encode()
	if err != nil {
		return Config{}, err
	}
	_, err = source.Save(ctx, encoded, revision)
	return c, err
}

// SetPluginOptions merges values into a plugin's node-level options: [[starlink]] for
// starlink plugins and [plugins.<name>] defaults for channel and harness plugins.
func (c Config) SetPluginOptions(kind, name string, values map[string]any) (Config, error) {
	if name == "" {
		return c, errors.New("config: plugin name is required")
	}
	for k := range values {
		if k == "kind" {
			return c, errors.New("config: plugin options cannot set kind")
		}
		if field, ok := strings.CutSuffix(k, "_env"); ok && field != "" {
			if _, both := values[field]; both {
				return c, fmt.Errorf("config: configure %s or %s, not both", field, k)
			}
		}
	}
	switch kind {
	case "starlink":
		match := -1
		for i, p := range c.Starlink {
			if p.Kind() == name {
				if match >= 0 {
					return c, fmt.Errorf("config: multiple [[starlink]] entries for %s; edit config.toml directly", name)
				}
				match = i
			}
		}
		entry := map[string]any{"kind": name}
		if match >= 0 {
			entry = cloneValue(map[string]any(c.Starlink[match])).(map[string]any)
		}
		mergeOptions(entry, values, true)
		c.Starlink = slices.Clone(c.Starlink)
		if match >= 0 {
			c.Starlink[match] = Provider(entry)
		} else {
			c.Starlink = append(c.Starlink, Provider(entry))
		}
	case "channel", "harness":
		plugins := maps.Clone(c.Plugins)
		if plugins == nil {
			plugins = map[string]map[string]any{}
		}
		entry := map[string]any{}
		if existing := plugins[name]; existing != nil {
			entry = cloneValue(existing).(map[string]any)
		}
		mergeOptions(entry, values, true)
		plugins[name] = entry
		c.Plugins = plugins
	default:
		return c, fmt.Errorf("config: %s plugins do not take options", kind)
	}
	return c, c.Validate()
}

func mergeOptions(dst, updates map[string]any, top bool) {
	for k, v := range updates {
		if top {
			if field, ok := strings.CutSuffix(k, "_env"); ok && field != "" {
				delete(dst, field)
			} else {
				delete(dst, k+"_env")
			}
		}
		if sub, ok := v.(map[string]any); ok {
			if cur, ok := dst[k].(map[string]any); ok {
				mergeOptions(cur, sub, false)
				continue
			}
		}
		dst[k] = cloneValue(v)
	}
}

func cloneValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, item := range x {
			out[k] = cloneValue(item)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = cloneValue(item)
		}
		return out
	case []map[string]any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = cloneValue(item)
		}
		return out
	}
	return v
}
