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
)

// Manifest is a package's plugin.toml.
type Manifest struct {
	Name          string            `toml:"name" json:"name"`
	Version       string            `toml:"version" json:"version"`
	Kind          bcn.Kind          `toml:"kind" json:"kind"`
	APIVersion    *int              `toml:"api_version" json:"api_version,omitempty"`
	MinBCNVersion *string           `toml:"min_bcn_version" json:"min_bcn_version,omitempty"`
	Main          string            `toml:"main" json:"main"`
	Description   string            `toml:"description" json:"description,omitempty"`
	Permissions   Permissions       `toml:"permissions" json:"permissions"`
	Options       map[string]Option `toml:"options" json:"options,omitempty"`
	Locales       map[string]string `toml:"locales" json:"locales,omitempty"`
}

// SDK returns the runtime manifest subset consumed by the BCN SDK.
func (m Manifest) SDK() bcn.Manifest {
	return bcn.Manifest{
		Name:          m.Name,
		Version:       m.Version,
		Kind:          m.Kind,
		APIVersion:    m.APIVersion,
		MinBCNVersion: m.MinBCNVersion,
		Main:          m.Main,
		Locales:       m.Locales,
	}
}

type manifestHeader struct {
	Name          string   `toml:"name"`
	Version       string   `toml:"version"`
	Kind          bcn.Kind `toml:"kind"`
	APIVersion    *int     `toml:"api_version"`
	MinBCNVersion *string  `toml:"min_bcn_version"`
	Description   string   `toml:"description"`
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
	// FSRead are paths outside the workspace a harness or starlink plugin may read.
	FSRead []string `toml:"fs_read" json:"fs_read,omitempty"`
	// FSWrite are paths outside the workspace a harness or starlink plugin may write or remove.
	FSWrite []string `toml:"fs_write" json:"fs_write,omitempty"`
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

// InspectManifest decodes plugin.toml in two phases against hostVersion:
//
//  1. Lenient header decode (ignoring unknown keys) checks identity and host
//     compatibility via bcn.CheckPluginCompatibility so future manifests with
//     unknown keys still surface a clear version/protocol incompatibility.
//  2. Strict full decode runs only when the header is compatible, rejecting
//     unknown keys, invalid paths, and permissions not allowed for the kind.
func InspectManifest(data []byte, hostVersion string) (Manifest, bcn.PluginCompatibility, error) {
	var h manifestHeader
	if _, err := toml.Decode(string(data), &h); err != nil {
		return Manifest{}, bcn.PluginCompatibility{}, fmt.Errorf("plugin.toml: %w", err)
	}
	switch {
	case !namePattern.MatchString(h.Name):
		return Manifest{}, bcn.PluginCompatibility{}, fmt.Errorf("plugin.toml: name %q must be lower case letters, digits and hyphens", h.Name)
	case !semverPattern.MatchString(h.Version):
		return Manifest{}, bcn.PluginCompatibility{}, fmt.Errorf("plugin.toml: version %q is not semantic", h.Version)
	}
	header := Manifest{
		Name:          h.Name,
		Version:       h.Version,
		Kind:          h.Kind,
		APIVersion:    h.APIVersion,
		MinBCNVersion: h.MinBCNVersion,
		Description:   h.Description,
	}
	compat := bcn.CheckPluginCompatibility(header.SDK(), hostVersion)
	if !compat.Compatible {
		return header, compat, nil
	}

	var m Manifest
	meta, err := toml.Decode(string(data), &m)
	if err != nil {
		return m, bcn.PluginCompatibility{}, fmt.Errorf("plugin.toml: %w", err)
	}
	if undecoded := meta.Undecoded(); len(undecoded) > 0 {
		return m, bcn.PluginCompatibility{}, fmt.Errorf("plugin.toml: unknown key %s", undecoded[0])
	}
	switch {
	case m.Kind == bcn.KindLocale && (m.Main != "" || len(m.Locales) == 0 || len(m.Options) != 0):
		return m, bcn.PluginCompatibility{}, fmt.Errorf("plugin.toml: locale packages require catalogs and cannot declare main or options")
	case m.Kind != bcn.KindLocale && (!fs.ValidPath(m.Main) || path.Ext(m.Main) != ".lua"):
		return m, bcn.PluginCompatibility{}, fmt.Errorf("plugin.toml: main %q must be a .lua file in the package", m.Main)
	}
	for _, name := range m.Locales {
		if !fs.ValidPath(name) || path.Ext(name) != ".json" {
			return m, bcn.PluginCompatibility{}, fmt.Errorf("plugin.toml: locale %q must be a JSON file in the package", name)
		}
	}
	for _, field := range m.Permissions.Env {
		if _, ok := m.Options[field]; !ok {
			return m, bcn.PluginCompatibility{}, fmt.Errorf("plugin.toml: env %q is not one of its options", field)
		}
	}
	if err := m.Permissions.allowedFor(m.Kind); err != nil {
		return m, bcn.PluginCompatibility{}, err
	}
	return m, compat, nil
}

// ParseManifest reads plugin.toml against the running SDK version, refusing
// incompatible manifests, unknown keys, and permissions the kind may not ask for.
func ParseManifest(data []byte) (Manifest, error) {
	m, compat, err := InspectManifest(data, bcn.Version)
	if err != nil {
		return Manifest{}, err
	}
	if !compat.Compatible {
		return Manifest{}, fmt.Errorf("plugin.toml: %w", compat.Err())
	}
	return m, nil
}

// allowedFor refuses what kind has no use for: only a harness starts processes, only
// a harness or starlink plugin reads or writes outside a workspace, only a channel moves
// attachments, only starlink calls node services.
func (p Permissions) allowedFor(kind bcn.Kind) error {
	refuse := func(name string) error {
		return fmt.Errorf("plugin.toml: a %s plugin cannot ask for %s", kind, name)
	}
	if kind == bcn.KindLocale && p.Hash() != (Permissions{}).Hash() {
		return refuse("permissions")
	}
	if kind != bcn.KindHarness && len(p.Exec) > 0 {
		return refuse("exec")
	}
	if kind != bcn.KindHarness && kind != bcn.KindStarlink && len(p.FSRead) > 0 {
		return refuse("fs_read")
	}
	if kind != bcn.KindHarness && kind != bcn.KindStarlink && len(p.FSWrite) > 0 {
		return refuse("fs_write")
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
	return nil
}

func (p Permissions) normalized() Permissions {
	sorted := func(list []string) []string {
		out := slices.Clone(list)
		slices.Sort(out)
		return slices.Compact(out)
	}
	return Permissions{
		Network: sorted(p.Network), PrivateHosts: sorted(p.PrivateHosts), Exec: sorted(p.Exec),
		FSRead: sorted(p.FSRead), FSWrite: sorted(p.FSWrite), Env: sorted(p.Env),
		Attachments: p.Attachments, HostAPI: sorted(p.HostAPI),
	}
}

// Hash identifies a set of permissions regardless of order; approving records it.
func (p Permissions) Hash() string {
	data, _ := json.Marshal(p.normalized())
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
	return Permissions{
		Network: missing(p.Network, next.Network), PrivateHosts: missing(p.PrivateHosts, next.PrivateHosts),
		Exec: missing(p.Exec, next.Exec), FSRead: missing(p.FSRead, next.FSRead),
		FSWrite: missing(p.FSWrite, next.FSWrite), Env: missing(p.Env, next.Env),
		Attachments: next.Attachments && !p.Attachments,
		HostAPI:     missing(p.HostAPI, next.HostAPI),
	}.normalized()
}

// Empty reports whether p asks for nothing.
func (p Permissions) Empty() bool {
	return len(p.Network) == 0 && len(p.PrivateHosts) == 0 && len(p.Exec) == 0 &&
		len(p.FSRead) == 0 && len(p.FSWrite) == 0 &&
		len(p.Env) == 0 && !p.Attachments && len(p.HostAPI) == 0
}

// Lines describes p for a person deciding whether to approve it.
func (p Permissions) Lines() []string {
	var out []string
	for _, item := range []struct {
		label string
		list  []string
	}{
		{"connect to", p.Network}, {"reach private addresses", p.PrivateHosts}, {"run", p.Exec},
		{"read outside the workspace", p.FSRead}, {"write outside the workspace", p.FSWrite},
		{"call node services", p.HostAPI},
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
