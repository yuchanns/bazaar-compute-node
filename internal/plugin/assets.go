package plugin

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
)

// ValidateAssetPath verifies that name is a clean package-relative file path safe to
// unpack under a read-only asset directory.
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

// ExtractAssets unpacks only the declared assets from files into a temporary sibling of
// targetDir, hardens files and directories to read-only modes, and moves it into targetDir.
func ExtractAssets(files fs.FS, assets []string, targetDir string) error {
	norm, err := NormalizeAssets(assets)
	if err != nil {
		return err
	}
	return extractNormalizedAssets(files, norm, targetDir)
}

func extractNormalizedAssets(files fs.FS, norm []string, targetDir string) error {
	if len(norm) == 0 {
		return nil
	}
	if files == nil {
		return errors.New("plugin assets require package files")
	}
	absTarget, err := filepath.Abs(targetDir)
	if err != nil {
		return err
	}
	parent := filepath.Dir(absTarget)
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return err
	}
	tmpDir, err := os.MkdirTemp(parent, ".assets-*")
	if err != nil {
		return err
	}
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = RemoveReadOnlyTree(tmpDir)
		}
	}()

	dirs := make([]string, 0, len(norm)+1)
	seenDir := map[string]bool{tmpDir: true}
	dirs = append(dirs, tmpDir)
	recordParents := func(dir string) {
		for cur := dir; cur != tmpDir && !seenDir[cur]; cur = filepath.Dir(cur) {
			seenDir[cur] = true
			dirs = append(dirs, cur)
		}
	}

	for _, rel := range norm {
		dst := filepath.Join(tmpDir, filepath.FromSlash(rel))
		parentDir := filepath.Dir(dst)
		if err := os.MkdirAll(parentDir, 0o700); err != nil {
			return err
		}
		recordParents(parentDir)
		if err := copyPackageFile(files, rel, dst); err != nil {
			return err
		}
		if err := os.Chmod(dst, 0o400); err != nil {
			return err
		}
	}

	// Harden subdirectories deepest-first before rename, then lock the root directory
	// after rename (macOS rename(2) requires write permission on the moved directory).
	sortDirsDeepest(dirs)
	for _, d := range dirs {
		if d == tmpDir {
			continue
		}
		if err := os.Chmod(d, 0o500); err != nil {
			return err
		}
	}

	if err := os.Rename(tmpDir, absTarget); err != nil {
		return err
	}
	cleanupTmp = false
	if err := os.Chmod(absTarget, 0o500); err != nil {
		_ = RemoveReadOnlyTree(absTarget)
		return err
	}
	return nil
}

func sortDirsDeepest(dirs []string) {
	slices.SortFunc(dirs, func(a, b string) int {
		switch {
		case len(a) > len(b):
			return -1
		case len(a) < len(b):
			return 1
		default:
			return strings.Compare(a, b)
		}
	})
}

func copyPackageFile(files fs.FS, rel, dst string) error {
	src, err := files.Open(rel)
	if err != nil {
		return fmt.Errorf("asset %q: %w", rel, err)
	}
	defer src.Close()
	info, err := src.Stat()
	if err != nil {
		return fmt.Errorf("asset %q: %w", rel, err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("asset %q is not a regular file", rel)
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(out, src)
	closeErr := out.Close()
	if copyErr != nil {
		return copyErr
	}
	return closeErr
}

// VerifyAssets checks that assetDir is an absolute directory containing every declared
// asset as a regular file with no symlink components beneath assetDir.
func VerifyAssets(assetDir string, assets []string) error {
	norm, err := NormalizeAssets(assets)
	if err != nil {
		return err
	}
	return verifyNormalizedAssets(assetDir, norm)
}

func verifyNormalizedAssets(assetDir string, norm []string) error {
	return walkDeclaredAssets(assetDir, norm, nil, nil)
}

// VerifyCachedAssets verifies structure, symlinks, file contents (via checkFile), and
// read-only permissions for an already-normalized asset list in a single Lstat pass per
// unique directory and file. It returns modeDrift=true when structure and contents match
// but any cached directory or file lost its read-only mode.
func VerifyCachedAssets(assetDir string, normalizedAssets []string, checkFile func(rel, path string) error) (modeDrift bool, err error) {
	err = walkDeclaredAssets(assetDir, normalizedAssets,
		func(_ string, info fs.FileInfo) error {
			if runtime.GOOS != "windows" && info.Mode().Perm() != 0o500 {
				modeDrift = true
			}
			return nil
		},
		func(rel, full string, info fs.FileInfo) error {
			if runtime.GOOS == "windows" {
				if info.Mode().Perm()&0o222 != 0 {
					modeDrift = true
				}
			} else if info.Mode().Perm() != 0o400 {
				modeDrift = true
			}
			if checkFile != nil {
				return checkFile(rel, full)
			}
			return nil
		},
	)
	return modeDrift, err
}

// HardenAssets restores read-only permissions on a Store-managed asset cache whose
// normalized asset files and directories have already been verified.
func HardenAssets(assetDir string, normalizedAssets []string) error {
	if len(normalizedAssets) == 0 {
		return nil
	}
	cleanRoot := filepath.Clean(assetDir)
	for _, rel := range normalizedAssets {
		if err := os.Chmod(filepath.Join(cleanRoot, filepath.FromSlash(rel)), 0o400); err != nil {
			return err
		}
	}
	if runtime.GOOS == "windows" {
		return nil
	}
	dirs := make([]string, 0, len(normalizedAssets)+1)
	seen := map[string]bool{cleanRoot: true}
	dirs = append(dirs, cleanRoot)
	for _, rel := range normalizedAssets {
		for cur := filepath.Dir(filepath.Join(cleanRoot, filepath.FromSlash(rel))); cur != cleanRoot && !seen[cur]; cur = filepath.Dir(cur) {
			seen[cur] = true
			dirs = append(dirs, cur)
		}
	}
	sortDirsDeepest(dirs)
	for _, d := range dirs {
		if err := os.Chmod(d, 0o500); err != nil {
			return err
		}
	}
	return nil
}

func walkDeclaredAssets(assetDir string, norm []string, visitDir func(string, fs.FileInfo) error, visitFile func(string, string, fs.FileInfo) error) error {
	if len(norm) == 0 {
		return nil
	}
	if !filepath.IsAbs(assetDir) {
		return fmt.Errorf("asset directory %q must be absolute", assetDir)
	}
	cleanRoot := filepath.Clean(assetDir)
	rootInfo, err := os.Lstat(cleanRoot)
	if err != nil {
		return err
	}
	if !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("asset directory %q must be a real directory", assetDir)
	}
	if visitDir != nil {
		if err := visitDir(cleanRoot, rootInfo); err != nil {
			return err
		}
	}
	seenDirs := map[string]bool{cleanRoot: true}
	for _, rel := range norm {
		cur := cleanRoot
		rest := rel
		for {
			sep := strings.IndexByte(rest, '/')
			if sep < 0 {
				cur = filepath.Join(cur, rest)
				info, err := os.Lstat(cur)
				if err != nil {
					return fmt.Errorf("asset %q: %w", rel, err)
				}
				if info.Mode()&os.ModeSymlink != 0 {
					return fmt.Errorf("asset %q cannot traverse a symbolic link", rel)
				}
				if !info.Mode().IsRegular() {
					return fmt.Errorf("asset %q is not a regular file", rel)
				}
				if visitFile != nil {
					if err := visitFile(rel, cur, info); err != nil {
						return err
					}
				}
				break
			}
			cur = filepath.Join(cur, rest[:sep])
			if !seenDirs[cur] {
				info, err := os.Lstat(cur)
				if err != nil {
					return fmt.Errorf("asset %q: %w", rel, err)
				}
				if info.Mode()&os.ModeSymlink != 0 {
					return fmt.Errorf("asset %q cannot traverse a symbolic link", rel)
				}
				if !info.IsDir() {
					return fmt.Errorf("asset %q parent is not a directory", rel)
				}
				seenDirs[cur] = true
				if visitDir != nil {
					if err := visitDir(cur, info); err != nil {
						return err
					}
				}
			}
			rest = rest[sep+1:]
		}
	}
	return nil
}

// ResolveAssetPath returns the absolute on-disk path for a declared package asset.
func ResolveAssetPath(assetDir string, declared []string, name string) (string, error) {
	if err := ValidateAssetPath(name); err != nil {
		return "", err
	}
	if !slices.Contains(declared, name) {
		return "", fmt.Errorf("asset %q is not declared by this plugin", name)
	}
	if assetDir == "" || !filepath.IsAbs(assetDir) {
		return "", errors.New("plugin has no materialized asset directory")
	}
	return resolveRegularUnder(assetDir, name)
}

func resolveRegularUnder(root, rel string) (string, error) {
	parts := strings.Split(rel, "/")
	cur := filepath.Clean(root)
	for i, part := range parts {
		cur = filepath.Join(cur, part)
		info, err := os.Lstat(cur)
		if err != nil {
			return "", fmt.Errorf("asset %q: %w", rel, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("asset %q cannot traverse a symbolic link", rel)
		}
		if i < len(parts)-1 {
			if !info.IsDir() {
				return "", fmt.Errorf("asset %q parent is not a directory", rel)
			}
		} else if !info.Mode().IsRegular() {
			return "", fmt.Errorf("asset %q is not a regular file", rel)
		}
	}
	return cur, nil
}

// RemoveReadOnlyTree restores owner write bits before deleting root so read-only asset
// caches can be pruned reliably across POSIX and Windows.
func RemoveReadOnlyTree(root string) error {
	if root == "" {
		return nil
	}
	if _, err := os.Lstat(root); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			// Best-effort restore parent readability/writability and continue.
			_ = os.Chmod(p, 0o700)
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		if d.IsDir() {
			_ = os.Chmod(p, 0o700)
		} else {
			_ = os.Chmod(p, 0o600)
		}
		return nil
	})
	return os.RemoveAll(root)
}
