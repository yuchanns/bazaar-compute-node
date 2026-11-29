package plugin

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path"
	"slices"
	"strings"
)

// InspectArchiveFS walks an io/fs.FS containing a single plugin (with plugin.toml at its root),
// enforces ArchiveLimits, hashes its normalized contents deterministically, and validates plugin.toml.
func InspectArchiveFS(fsys fs.FS, hostKind HostKind, hostVersion string, limits ArchiveLimits) (*Archive, error) {
	if fsys == nil {
		return nil, errors.New("plugin: nil plugin fs.FS")
	}
	limits = limits.withDefaults()

	files := make(map[string][]byte)
	seenLower := make(map[string]string)
	var totalBytes int64
	var fileCount int

	err := fs.WalkDir(fsys, ".", func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if p == "." {
			return nil
		}
		if d.Type()&fs.ModeSymlink != 0 {
			return fmt.Errorf("plugin: fs entry %q is a symlink (forbidden)", p)
		}
		if d.IsDir() {
			if _, err := sanitizeArchivePath(p); err != nil {
				return fmt.Errorf("plugin: invalid directory entry %q: %w", p, err)
			}
			return nil
		}
		if d.Type()&fs.ModeType != 0 {
			return fmt.Errorf("plugin: fs entry %q is not a regular file (mode %v)", p, d.Type())
		}

		fileCount++
		if fileCount > limits.MaxFiles {
			return fmt.Errorf("plugin: fs plugin exceeds max files limit (%d)", limits.MaxFiles)
		}
		cleanName, err := sanitizeArchivePath(p)
		if err != nil {
			return fmt.Errorf("plugin: invalid fs path %q: %w", p, err)
		}
		lower := strings.ToLower(cleanName)
		if prev, dup := seenLower[lower]; dup {
			return fmt.Errorf("plugin: case-insensitive duplicate path %q (conflicts with %q)", cleanName, prev)
		}
		seenLower[lower] = cleanName

		f, err := fsys.Open(p)
		if err != nil {
			return fmt.Errorf("plugin: open fs entry %q: %w", cleanName, err)
		}
		content, readErr := io.ReadAll(io.LimitReader(f, limits.MaxFileBytes+1))
		closeErr := f.Close()
		if readErr != nil {
			return fmt.Errorf("plugin: read fs entry %q: %w", cleanName, readErr)
		}
		if closeErr != nil {
			return fmt.Errorf("plugin: close fs entry %q: %w", cleanName, closeErr)
		}
		if int64(len(content)) > limits.MaxFileBytes {
			return fmt.Errorf("plugin: fs entry %q exceeds per-file size limit (%d bytes)", cleanName, limits.MaxFileBytes)
		}
		totalBytes += int64(len(content))
		if totalBytes > limits.MaxTotalUncompressedBytes {
			return fmt.Errorf("plugin: total fs plugin size exceeds limit (%d bytes)", limits.MaxTotalUncompressedBytes)
		}
		files[cleanName] = content
		return nil
	})
	if err != nil {
		return nil, err
	}

	rawManifest, ok := files["plugin.toml"]
	if !ok {
		return nil, errors.New("plugin: embedded fs missing root plugin.toml")
	}
	manifest, err := ParseManifest(rawManifest, hostKind, hostVersion)
	if err != nil {
		return nil, err
	}
	if manifest.Kind.UsesCode() {
		if _, ok := files[manifest.Main]; !ok {
			return nil, fmt.Errorf("plugin: embedded fs missing main entrypoint %q", manifest.Main)
		}
	}

	// Deterministic SHA-256 over sorted relative paths and contents.
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	slices.Sort(names)
	h := sha256.New()
	for _, name := range names {
		_, _ = io.WriteString(h, name)
		_, _ = h.Write([]byte{0})
		_, _ = h.Write(files[name])
		_, _ = h.Write([]byte{0})
	}

	return &Archive{
		SHA256:      hex.EncodeToString(h.Sum(nil)),
		Size:        totalBytes,
		Files:       files,
		Manifest:    manifest,
		RawManifest: rawManifest,
	}, nil
}

// InspectPluginsFS discovers and validates one or more plugins inside fsys.
// It supports a single plugin rooted at fsys ("plugin.toml" at root) or any number of plugins
// placed in subdirectories (including nested //go:embed roots such as "plugins/<name>/plugin.toml").
func InspectPluginsFS(fsys fs.FS, hostKind HostKind, hostVersion string, limits ArchiveLimits) ([]*Archive, error) {
	if fsys == nil {
		return nil, errors.New("plugin: nil plugin fs.FS")
	}
	var manifestDirs []string
	err := fs.WalkDir(fsys, ".", func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		if path.Base(p) == "plugin.toml" {
			manifestDirs = append(manifestDirs, path.Dir(p))
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("plugin: walk embedded fs: %w", err)
	}
	if len(manifestDirs) == 0 {
		return nil, errors.New("plugin: embedded fs contains no plugin.toml")
	}
	slices.Sort(manifestDirs)

	// Reject nested plugin.toml inside another plugin's directory tree.
	for i := range manifestDirs {
		if manifestDirs[i] == "." && len(manifestDirs) > 1 {
			return nil, fmt.Errorf("plugin: embedded fs has root plugin.toml and nested plugin directory %q", manifestDirs[1])
		}
		for j := i + 1; j < len(manifestDirs); j++ {
			if strings.HasPrefix(manifestDirs[j], manifestDirs[i]+"/") {
				return nil, fmt.Errorf("plugin: nested plugin directory %q inside %q", manifestDirs[j], manifestDirs[i])
			}
		}
	}

	archives := make([]*Archive, 0, len(manifestDirs))
	seenIDs := make(map[string]struct{}, len(manifestDirs))
	for _, dir := range manifestDirs {
		sub := fsys
		if dir != "." {
			var subErr error
			sub, subErr = fs.Sub(fsys, dir)
			if subErr != nil {
				return nil, fmt.Errorf("plugin: open embedded plugin dir %q: %w", dir, subErr)
			}
		}
		arc, err := InspectArchiveFS(sub, hostKind, hostVersion, limits)
		if err != nil {
			if dir != "." {
				return nil, fmt.Errorf("plugin: embedded %q: %w", dir, err)
			}
			return nil, err
		}
		if _, dup := seenIDs[arc.Manifest.ID]; dup {
			return nil, fmt.Errorf("plugin: duplicate embedded plugin id %q", arc.Manifest.ID)
		}
		seenIDs[arc.Manifest.ID] = struct{}{}
		archives = append(archives, arc)
	}
	return archives, nil
}
