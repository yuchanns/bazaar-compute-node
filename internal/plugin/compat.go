package plugin

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"golang.org/x/mod/semver"
)

// APIVersion is the Lua plugin host protocol version supported by this SDK.
const APIVersion = 1

// ErrIncompatible reports that a Lua plugin is incompatible with this host.
var ErrIncompatible = errors.New("plugin is incompatible with this host")

// CompatibilityCode classifies the result of checking a Lua plugin against a host.
type CompatibilityCode string

const (
	CompatibilityCompatible      CompatibilityCode = "compatible"
	CompatibilityProtocol        CompatibilityCode = "protocol"
	CompatibilityBCNVersion      CompatibilityCode = "bcn_version"
	CompatibilityUnsupportedKind CompatibilityCode = "unsupported_kind"
	CompatibilityInvalidManifest CompatibilityCode = "invalid_manifest"
)

// Compatibility describes whether a Lua plugin can run on a BCN host.
type Compatibility struct {
	Compatible      bool              `json:"compatible"`
	Code            CompatibilityCode `json:"code"`
	RequiredVersion string            `json:"required_version,omitempty"`
	Detail          string            `json:"detail,omitempty"`
}

// Reason returns the human-readable incompatibility summary, or empty when compatible.
func (c Compatibility) Reason() string {
	if c.Compatible {
		return ""
	}
	if c.Detail != "" {
		return c.Detail
	}
	return string(c.Code)
}

// Err returns nil when c is compatible, or an error wrapping ErrIncompatible.
func (c Compatibility) Err() error {
	if c.Compatible {
		return nil
	}
	return fmt.Errorf("%w: %s", ErrIncompatible, c.Reason())
}

// CheckCompatibility evaluates whether m is compatible with hostVersion.
// Omitted APIVersion or MinBCNVersion fields are treated as compatible during
// rollout; explicitly supplied values are validated strictly.
func CheckCompatibility(m Manifest, hostVersion string) Compatibility {
	if m.APIVersion != nil {
		if *m.APIVersion <= 0 {
			return Compatibility{
				Compatible: false,
				Code:       CompatibilityInvalidManifest,
				Detail:     fmt.Sprintf("api_version must be a positive integer, got %d", *m.APIVersion),
			}
		}
		if *m.APIVersion != APIVersion {
			return Compatibility{
				Compatible: false,
				Code:       CompatibilityProtocol,
				Detail:     fmt.Sprintf("requires plugin API v%d (supported: v%d)", *m.APIVersion, APIVersion),
			}
		}
	}
	if m.MinBCNVersion != nil {
		minVer := *m.MinBCNVersion
		if !validMinVersion(minVer) {
			return Compatibility{
				Compatible: false,
				Code:       CompatibilityInvalidManifest,
				Detail:     fmt.Sprintf("min_bcn_version %q must be a canonical semantic version without a leading v or build metadata", minVer),
			}
		}
		if !validHostVersion(hostVersion) {
			return Compatibility{
				Compatible:      false,
				Code:            CompatibilityBCNVersion,
				RequiredVersion: minVer,
				Detail:          fmt.Sprintf("requires BCN >= %s (current host version %q is not a valid semantic version)", minVer, hostVersion),
			}
		}
		if semver.Compare("v"+hostVersion, "v"+minVer) < 0 {
			return Compatibility{
				Compatible:      false,
				Code:            CompatibilityBCNVersion,
				RequiredVersion: minVer,
				Detail:          fmt.Sprintf("requires BCN >= %s (current: %s)", minVer, hostVersion),
			}
		}
	}
	if !slices.Contains([]Kind{Channel, Harness, Starlink, Locale}, m.Kind) {
		return Compatibility{
			Compatible: false,
			Code:       CompatibilityUnsupportedKind,
			Detail:     fmt.Sprintf("unsupported plugin kind %q", m.Kind),
		}
	}
	return Compatibility{
		Compatible: true,
		Code:       CompatibilityCompatible,
	}
}

func validMinVersion(version string) bool {
	if version == "" || strings.HasPrefix(version, "v") {
		return false
	}
	v := "v" + version
	return semver.IsValid(v) && semver.Build(v) == "" && semver.Canonical(v) == v
}

func validHostVersion(version string) bool {
	if version == "" || strings.HasPrefix(version, "v") {
		return false
	}
	v := "v" + version
	return semver.IsValid(v) && semver.Canonical(v) == strings.TrimSuffix(v, semver.Build(v))
}

// Validate checks list for nil entries, duplicate plugin names, and incompatible Lua
// plugins against hostVersion. Go plugins are not compatibility-checked.
func Validate(list []Plugin, hostVersion string) error {
	_, err := index(list, hostVersion)
	return err
}

func index(list []Plugin, hostVersion string) (map[string]Plugin, error) {
	plugins := make(map[string]Plugin, len(list))
	for _, p := range list {
		if p == nil {
			return nil, errors.New("plugins: nil plugin")
		}
		b := p.base()
		if b.name == "" {
			return nil, errors.New("plugins: plugin name must not be empty")
		}
		if _, ok := plugins[b.name]; ok {
			return nil, fmt.Errorf("plugins: %s is given twice", b.name)
		}
		if b.lua != nil {
			if compat := CheckCompatibility(b.lua.Manifest, hostVersion); !compat.Compatible {
				return nil, fmt.Errorf("plugins: %s: %w", b.name, compat.Err())
			}
		}
		if b.incompatible != nil && b.incompatible.Compatibility.Compatible {
			return nil, fmt.Errorf("plugins: %s: incompatible entry must not be marked compatible", b.name)
		}
		plugins[b.name] = p
	}
	return plugins, nil
}
