package plugin

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"slices"
	"strings"
)

// ArchiveLimits bounds plugin.zip unpacking to protect against zip bombs and resource abuse.
type ArchiveLimits struct {
	MaxZipBytes               int64
	MaxFiles                  int
	MaxFileBytes              int64
	MaxTotalUncompressedBytes int64
}

// DefaultArchiveLimits returns conservative safety limits for plugin.zip packages.
func DefaultArchiveLimits() ArchiveLimits {
	return ArchiveLimits{
		MaxZipBytes:               16 << 20, // 16 MiB compressed archive
		MaxFiles:                  256,
		MaxFileBytes:              4 << 20,  // 4 MiB single entry
		MaxTotalUncompressedBytes: 16 << 20, // 16 MiB total uncompressed
	}
}

func (l ArchiveLimits) withDefaults() ArchiveLimits {
	def := DefaultArchiveLimits()
	if l.MaxZipBytes <= 0 {
		l.MaxZipBytes = def.MaxZipBytes
	}
	if l.MaxFiles <= 0 {
		l.MaxFiles = def.MaxFiles
	}
	if l.MaxFileBytes <= 0 {
		l.MaxFileBytes = def.MaxFileBytes
	}
	if l.MaxTotalUncompressedBytes <= 0 {
		l.MaxTotalUncompressedBytes = def.MaxTotalUncompressedBytes
	}
	return l
}

// Archive is a validated, safely unpacked in-memory view of a plugin.zip package.
type Archive struct {
	SHA256      string
	Size        int64
	Files       map[string][]byte
	Manifest    *Manifest
	RawManifest []byte
}

// InspectArchiveFile reads, hashes, safely unpacks, and validates a plugin.zip file on disk.
func InspectArchiveFile(filePath string, hostKind HostKind, hostVersion string, limits ArchiveLimits) (*Archive, error) {
	limits = limits.withDefaults()
	info, err := os.Stat(filePath)
	if err != nil {
		return nil, fmt.Errorf("plugin: stat archive: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("plugin: archive path must be a regular file")
	}
	if info.Size() > limits.MaxZipBytes {
		return nil, fmt.Errorf("plugin: archive size %d exceeds limit %d", info.Size(), limits.MaxZipBytes)
	}
	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("plugin: read archive: %w", err)
	}
	return InspectArchiveBytes(data, hostKind, hostVersion, limits)
}

// InspectArchiveBytes hashes, safely unpacks, and validates a plugin.zip byte slice.
func InspectArchiveBytes(data []byte, hostKind HostKind, hostVersion string, limits ArchiveLimits) (*Archive, error) {
	limits = limits.withDefaults()
	if int64(len(data)) > limits.MaxZipBytes {
		return nil, fmt.Errorf("plugin: archive size %d exceeds limit %d", len(data), limits.MaxZipBytes)
	}

	sum := sha256.Sum256(data)
	digest := hex.EncodeToString(sum[:])

	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, fmt.Errorf("plugin: open zip: %w", err)
	}
	if len(zr.File) > limits.MaxFiles {
		return nil, fmt.Errorf("plugin: archive has %d entries (limit %d)", len(zr.File), limits.MaxFiles)
	}

	files := make(map[string][]byte, len(zr.File))
	seenLower := make(map[string]string, len(zr.File))
	var totalBytes int64

	for _, f := range zr.File {
		mode := f.Mode()
		if mode&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("plugin: archive entry %q is a symlink (forbidden)", f.Name)
		}
		if f.FileInfo().IsDir() {
			if _, err := sanitizeArchivePath(strings.TrimSuffix(f.Name, "/")); err != nil && strings.TrimSuffix(f.Name, "/") != "" {
				return nil, fmt.Errorf("plugin: invalid directory entry %q: %w", f.Name, err)
			}
			continue
		}
		// Reject FIFOs, sockets, device nodes, etc.
		if mode&os.ModeType != 0 {
			return nil, fmt.Errorf("plugin: archive entry %q is not a regular file (mode %v)", f.Name, mode)
		}

		cleanName, err := sanitizeArchivePath(f.Name)
		if err != nil {
			return nil, fmt.Errorf("plugin: invalid archive path %q: %w", f.Name, err)
		}
		lower := strings.ToLower(cleanName)
		if prev, dup := seenLower[lower]; dup {
			return nil, fmt.Errorf("plugin: case-insensitive duplicate path %q (conflicts with %q)", cleanName, prev)
		}
		seenLower[lower] = cleanName

		if f.UncompressedSize64 > uint64(limits.MaxFileBytes) {
			return nil, fmt.Errorf("plugin: archive entry %q exceeds per-file size limit (%d > %d)", cleanName, f.UncompressedSize64, limits.MaxFileBytes)
		}

		rc, err := f.Open()
		if err != nil {
			return nil, fmt.Errorf("plugin: open archive entry %q: %w", cleanName, err)
		}
		content, readErr := io.ReadAll(io.LimitReader(rc, limits.MaxFileBytes+1))
		closeErr := rc.Close()
		if readErr != nil {
			return nil, fmt.Errorf("plugin: read archive entry %q: %w", cleanName, readErr)
		}
		if closeErr != nil {
			return nil, fmt.Errorf("plugin: close archive entry %q: %w", cleanName, closeErr)
		}
		if int64(len(content)) > limits.MaxFileBytes {
			return nil, fmt.Errorf("plugin: archive entry %q exceeds per-file size limit (%d bytes)", cleanName, limits.MaxFileBytes)
		}
		totalBytes += int64(len(content))
		if totalBytes > limits.MaxTotalUncompressedBytes {
			return nil, fmt.Errorf("plugin: total uncompressed archive size exceeds limit (%d bytes)", limits.MaxTotalUncompressedBytes)
		}
		files[cleanName] = content
	}

	rawManifest, ok := files["plugin.toml"]
	if !ok {
		return nil, errors.New("plugin: archive missing root plugin.toml")
	}
	manifest, err := ParseManifest(rawManifest, hostKind, hostVersion)
	if err != nil {
		return nil, err
	}
	if manifest.Kind.UsesCode() {
		if _, ok := files[manifest.Main]; !ok {
			return nil, fmt.Errorf("plugin: archive missing main entrypoint %q", manifest.Main)
		}
	}

	return &Archive{
		SHA256:      digest,
		Size:        int64(len(data)),
		Files:       files,
		Manifest:    manifest,
		RawManifest: rawManifest,
	}, nil
}

// sanitizeArchivePath validates and normalizes a relative path inside a plugin.zip archive.
func sanitizeArchivePath(raw string) (string, error) {
	if raw == "" {
		return "", errors.New("empty path")
	}
	if strings.ContainsRune(raw, '\x00') {
		return "", errors.New("contains NUL byte")
	}
	if strings.ContainsRune(raw, '\\') {
		return "", errors.New("contains backslash")
	}
	if strings.HasPrefix(raw, "/") {
		return "", errors.New("absolute path is forbidden")
	}
	if len(raw) >= 2 && raw[1] == ':' && ((raw[0] >= 'a' && raw[0] <= 'z') || (raw[0] >= 'A' && raw[0] <= 'Z')) {
		return "", errors.New("drive-letter path is forbidden")
	}
	for seg := range strings.SplitSeq(raw, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("disallowed path segment %q", seg)
		}
	}
	cleaned := path.Clean(raw)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.HasPrefix(cleaned, "/") {
		return "", errors.New("path escapes archive root")
	}
	return cleaned, nil
}

// PackArchive builds a deterministic plugin.zip archive from a map of relative paths to contents.
func PackArchive(files map[string][]byte) ([]byte, error) {
	names := make([]string, 0, len(files))
	for name := range files {
		clean, err := sanitizeArchivePath(name)
		if err != nil {
			return nil, fmt.Errorf("plugin: pack path %q: %w", name, err)
		}
		if clean != name {
			return nil, fmt.Errorf("plugin: pack path %q must be normalized (%q)", name, clean)
		}
		names = append(names, name)
	}
	slices.Sort(names)

	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, name := range names {
		hdr := &zip.FileHeader{
			Name:   name,
			Method: zip.Deflate,
		}
		hdr.SetMode(0o644)
		w, err := zw.CreateHeader(hdr)
		if err != nil {
			return nil, err
		}
		if _, err := w.Write(files[name]); err != nil {
			return nil, err
		}
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
