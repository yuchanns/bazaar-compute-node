// Package plugins is how bcn finds, installs and approves plugins: packages published
// as plugin.zip on the GitHub releases of repositories tagged bazaar-compute-plugin.
package plugins

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"slices"

	"github.com/BurntSushi/toml"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

// Manifest is a package's plugin.toml.
type Manifest struct {
	Name        string            `toml:"name" json:"name"`
	Version     string            `toml:"version" json:"version"`
	Kind        bcn.Kind          `toml:"kind" json:"kind"`
	Main        string            `toml:"main" json:"main"`
	Description string            `toml:"description" json:"description,omitempty"`
	Permissions Permissions       `toml:"permissions" json:"permissions"`
	Options     map[string]Option `toml:"options" json:"options,omitempty"`
	Locales     map[string]string `toml:"locales" json:"locales,omitempty"`
}

// Option is one option an agent's configuration gives the plugin.
type Option struct {
	Type        string `toml:"type" json:"type"`
	Description string `toml:"description" json:"description,omitempty"`
	Default     any    `toml:"default" json:"default,omitempty"`
	Enum        []any  `toml:"enum" json:"enum,omitempty"`
	Required    bool   `toml:"required" json:"required,omitempty"`
	// WriteOnly marks a secret, such as a token.
	WriteOnly bool `toml:"write_only" json:"write_only,omitempty"`
}

// Permissions are what a package asks to do; approving them lets its instances do it.
type Permissions struct {
	// Network hosts it may connect to: exact names, or *.example.com for one level of
	// subdomains.
	Network []string `toml:"network" json:"network,omitempty"`
	// PrivateHosts are loopback and private addresses or names it may reach as well.
	PrivateHosts []string `toml:"private_hosts" json:"private_hosts,omitempty"`
	// Exec are bare executable names a harness may start.
	Exec []string `toml:"exec" json:"exec,omitempty"`
	// Assets are package-relative regular file paths unpacked read-only for a harness.
	Assets []string `toml:"assets" json:"assets,omitempty"`
	// AssetDigests maps each declared asset path to its SHA-256 hex digest in plugin.zip
	// so upgrades that alter an existing asset's bytes require re-approval.
	AssetDigests map[string]string `toml:"-" json:"asset_digests,omitempty"`
	// FSRead are paths outside the workspace a harness or starlink plugin may read.
	FSRead []string `toml:"fs_read" json:"fs_read,omitempty"`
	// Env are option fields the user may configure as field_env, naming the
	// environment variable the node reads the field's value from; the plugin itself
	// never reads the environment.
	Env []string `toml:"env" json:"env,omitempty"`
	// Attachments lets a channel download and upload attachments.
	Attachments bool `toml:"attachments" json:"attachments,omitempty"`
	// HostAPI are the node services starlink may call, as service.method or service.*.
	HostAPI []string `toml:"host_api" json:"host_api,omitempty"`
}

var (
	namePattern   = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	semverPattern = regexp.MustCompile(`^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?$`)
	execPattern   = regexp.MustCompile(`^[A-Za-z0-9._+-]+$`)
)

// ParseManifest reads plugin.toml, refusing keys it does not know and permissions the
// kind may not ask for.
func ParseManifest(data []byte) (Manifest, error) {
	var m Manifest
	meta, err := toml.Decode(string(data), &m)
	if err != nil {
		return m, fmt.Errorf("plugin.toml: %w", err)
	}
	if undecoded := meta.Undecoded(); len(undecoded) > 0 {
		return m, fmt.Errorf("plugin.toml: unknown key %s", undecoded[0])
	}
	switch {
	case !namePattern.MatchString(m.Name):
		return m, fmt.Errorf("plugin.toml: name %q must be lower case letters, digits and hyphens", m.Name)
	case !semverPattern.MatchString(m.Version):
		return m, fmt.Errorf("plugin.toml: version %q is not semantic", m.Version)
	case !slices.Contains([]bcn.Kind{bcn.KindChannel, bcn.KindHarness, bcn.KindStarlink, bcn.KindLocale}, m.Kind):
		return m, fmt.Errorf("plugin.toml: kind %q is not channel, harness, starlink or locale", m.Kind)
	case m.Kind == bcn.KindLocale && (m.Main != "" || len(m.Locales) == 0 || len(m.Options) != 0):
		return m, fmt.Errorf("plugin.toml: locale packages require catalogs and cannot declare main or options")
	case m.Kind != bcn.KindLocale && (!fs.ValidPath(m.Main) || path.Ext(m.Main) != ".lua"):
		return m, fmt.Errorf("plugin.toml: main %q must be a .lua file in the package", m.Main)
	}
	for _, name := range m.Locales {
		if !fs.ValidPath(name) || path.Ext(name) != ".json" {
			return m, fmt.Errorf("plugin.toml: locale %q must be a JSON file in the package", name)
		}
	}
	for _, field := range m.Permissions.Env {
		if _, ok := m.Options[field]; !ok {
			return m, fmt.Errorf("plugin.toml: env %q is not one of its options", field)
		}
	}
	return m, m.Permissions.allowedFor(m.Kind)
}

// allowedFor refuses what kind has no use for: only a harness starts processes, only
// a harness or starlink plugin reads outside a workspace, only a channel moves
// attachments, only starlink calls node services.
func (p *Permissions) allowedFor(kind bcn.Kind) error {
	refuse := func(name string) error {
		return fmt.Errorf("plugin.toml: a %s plugin cannot ask for %s", kind, name)
	}
	if kind == bcn.KindLocale && p.Hash() != (Permissions{}).Hash() {
		return refuse("permissions")
	}
	if kind != bcn.KindHarness && len(p.Exec) > 0 {
		return refuse("exec")
	}
	if kind != bcn.KindHarness && len(p.Assets) > 0 {
		return refuse("assets")
	}
	if kind != bcn.KindHarness && kind != bcn.KindStarlink && len(p.FSRead) > 0 {
		return refuse("fs_read")
	}
	if kind != bcn.KindChannel && p.Attachments {
		return refuse("attachments")
	}
	if kind != bcn.KindStarlink && len(p.HostAPI) > 0 {
		return refuse("host_api")
	}
	for _, name := range p.Exec {
		if !execPattern.MatchString(name) {
			return fmt.Errorf("plugin.toml: exec %q must be a bare executable name", name)
		}
	}
	norm, err := plugin.NormalizeAssets(p.Assets)
	if err != nil {
		return fmt.Errorf("plugin.toml: %w", err)
	}
	p.Assets = norm
	return nil
}

func (p Permissions) normalized() Permissions {
	sorted := func(list []string) []string {
		out := slices.Clone(list)
		slices.Sort(out)
		return slices.Compact(out)
	}
	assets := sorted(p.Assets)
	var digests map[string]string
	if len(assets) > 0 && len(p.AssetDigests) > 0 {
		for _, a := range assets {
			if d := p.AssetDigests[a]; d != "" {
				if digests == nil {
					digests = make(map[string]string, len(assets))
				}
				digests[a] = d
			}
		}
	}
	return Permissions{
		Network: sorted(p.Network), PrivateHosts: sorted(p.PrivateHosts), Exec: sorted(p.Exec),
		Assets: assets, AssetDigests: digests, FSRead: sorted(p.FSRead), Env: sorted(p.Env),
		Attachments: p.Attachments, HostAPI: sorted(p.HostAPI),
	}
}

// Hash identifies a set of permissions regardless of order; approving records it.
func (p Permissions) Hash() string {
	data, _ := json.Marshal(p.normalized(), json.Deterministic(true))
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// Added is what next asks for that p does not grant; empty when next asks for no more.
func (p Permissions) Added(next Permissions) Permissions {
	missing := func(have, want []string) []string {
		var out []string
		for _, w := range want {
			if !slices.Contains(have, w) {
				out = append(out, w)
			}
		}
		return out
	}
	var addedAssets []string
	var addedDigests map[string]string
	for _, a := range next.Assets {
		wantDigest := next.AssetDigests[a]
		if !slices.Contains(p.Assets, a) || p.AssetDigests[a] != wantDigest {
			addedAssets = append(addedAssets, a)
			if wantDigest != "" {
				if addedDigests == nil {
					addedDigests = make(map[string]string)
				}
				addedDigests[a] = wantDigest
			}
		}
	}
	return Permissions{
		Network: missing(p.Network, next.Network), PrivateHosts: missing(p.PrivateHosts, next.PrivateHosts),
		Exec: missing(p.Exec, next.Exec), Assets: addedAssets, AssetDigests: addedDigests,
		FSRead: missing(p.FSRead, next.FSRead), Env: missing(p.Env, next.Env),
		Attachments: next.Attachments && !p.Attachments,
		HostAPI:     missing(p.HostAPI, next.HostAPI),
	}.normalized()
}

// Empty reports whether p asks for nothing.
func (p Permissions) Empty() bool {
	return len(p.Network) == 0 && len(p.PrivateHosts) == 0 && len(p.Exec) == 0 && len(p.Assets) == 0 &&
		len(p.AssetDigests) == 0 && len(p.FSRead) == 0 && len(p.Env) == 0 && !p.Attachments && len(p.HostAPI) == 0
}

// Lines describes p for a person deciding whether to approve it.
func (p Permissions) Lines() []string {
	var out []string
	for _, item := range []struct {
		label string
		list  []string
	}{
		{"connect to", p.Network}, {"reach private addresses", p.PrivateHosts}, {"run", p.Exec},
	} {
		for _, v := range item.list {
			out = append(out, item.label+" "+v)
		}
	}
	for _, a := range p.Assets {
		line := "unpack read-only package asset " + a
		if d := p.AssetDigests[a]; d != "" {
			if len(d) > 12 {
				d = d[:12]
			}
			line += " (sha256:" + d + ")"
		}
		out = append(out, line)
	}
	for _, item := range []struct {
		label string
		list  []string
	}{
		{"read outside the workspace", p.FSRead}, {"call node services", p.HostAPI},
		{"take from an environment variable you name the option", p.Env},
	} {
		for _, v := range item.list {
			out = append(out, item.label+" "+v)
		}
	}
	if p.Attachments {
		out = append(out, "download and upload attachments")
	}
	return out
}
