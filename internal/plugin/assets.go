package plugin

import (
	"errors"
	"fmt"
	"io/fs"
	"path"
	"path/filepath"
	"slices"
	"strings"
)

// ValidateAssetPath verifies that name is a clean package-relative file path safe to
// resolve beneath a plugin's asset directory.
func ValidateAssetPath(name string) error {
	if !fs.ValidPath(name) || name == "." || strings.EqualFold(name, "plugin.toml") ||
		strings.Contains(name, `\`) || path.Clean(name) != name || !filepath.IsLocal(filepath.FromSlash(name)) {
		return fmt.Errorf("asset %q must be a relative file path inside the package", name)
	}
	return nil
}

// NormalizeAssets validates, checks case-insensitive uniqueness, and returns a sorted copy
// of declared asset paths.
func NormalizeAssets(list []string) ([]string, error) {
	if len(list) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(list))
	seen := make(map[string]string, len(list))
	for _, name := range list {
		if err := ValidateAssetPath(name); err != nil {
			return nil, err
		}
		folded := strings.ToLower(name)
		if prev, ok := seen[folded]; ok {
			if prev == name {
				continue
			}
			return nil, fmt.Errorf("asset %q collides with %q", name, prev)
		}
		seen[folded] = name
		out = append(out, name)
	}
	slices.Sort(out)
	return out, nil
}

// ResolveAssetPath returns the absolute path for a declared package asset under assetDir.
func ResolveAssetPath(assetDir string, declared []string, name string) (string, error) {
	if err := ValidateAssetPath(name); err != nil {
		return "", err
	}
	if !slices.Contains(declared, name) {
		return "", fmt.Errorf("asset %q is not declared by this plugin", name)
	}
	if assetDir == "" || !filepath.IsAbs(assetDir) {
		return "", errors.New("plugin has no asset directory")
	}
	return filepath.Join(filepath.Clean(assetDir), filepath.FromSlash(name)), nil
}
