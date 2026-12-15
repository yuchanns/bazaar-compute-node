package plugins

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
)

// extractAssets unpacks normalized declared assets from files into a temporary sibling of
// targetDir, hardens files and directories to read-only modes, and moves it into targetDir.
func extractAssets(files fs.FS, normalizedAssets []string, targetDir string) error {
	if len(normalizedAssets) == 0 {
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

	dirs := make([]string, 0, len(normalizedAssets)+1)
	seenDir := map[string]bool{tmpDir: true}
	dirs = append(dirs, tmpDir)
	recordParents := func(dir string) {
		for cur := dir; cur != tmpDir && !seenDir[cur]; cur = filepath.Dir(cur) {
			seenDir[cur] = true
			dirs = append(dirs, cur)
		}
	}

	for _, rel := range normalizedAssets {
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

// verifyCachedAssets verifies structure, symlinks, read-only permissions, and full SHA-256
// digests for a Store-managed asset cache in a single Lstat pass per unique directory and file.
// It returns modeDrift=true when structure and contents match but any cached directory or file
// lost its read-only mode.
func verifyCachedAssets(assetDir string, perms Permissions) (modeDrift bool, err error) {
	if len(perms.Assets) == 0 {
		return false, nil
	}
	if !filepath.IsAbs(assetDir) {
		return false, fmt.Errorf("asset directory %q must be absolute", assetDir)
	}
	cleanRoot := filepath.Clean(assetDir)
	rootInfo, err := os.Lstat(cleanRoot)
	if err != nil {
		return false, err
	}
	if !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 {
		return false, fmt.Errorf("asset directory %q must be a real directory", assetDir)
	}
	if runtime.GOOS != "windows" && rootInfo.Mode().Perm() != 0o500 {
		modeDrift = true
	}
	seenDirs := map[string]bool{cleanRoot: true}
	for _, rel := range perms.Assets {
		cur := cleanRoot
		rest := rel
		for {
			sep := strings.IndexByte(rest, '/')
			if sep < 0 {
				cur = filepath.Join(cur, rest)
				info, err := os.Lstat(cur)
				if err != nil {
					return false, fmt.Errorf("asset %q: %w", rel, err)
				}
				if info.Mode()&os.ModeSymlink != 0 {
					return false, fmt.Errorf("asset %q cannot traverse a symbolic link", rel)
				}
				if !info.Mode().IsRegular() {
					return false, fmt.Errorf("asset %q is not a regular file", rel)
				}
				if runtime.GOOS == "windows" {
					if info.Mode().Perm()&0o222 != 0 {
						modeDrift = true
					}
				} else if info.Mode().Perm() != 0o400 {
					modeDrift = true
				}
				want := perms.AssetDigests[rel]
				if want == "" {
					return false, fmt.Errorf("cached asset %q missing expected digest", rel)
				}
				got, err := hashFile(cur)
				if err != nil {
					return false, err
				}
				if got != want {
					return false, fmt.Errorf("cached asset %q digest mismatch", rel)
				}
				break
			}
			cur = filepath.Join(cur, rest[:sep])
			if !seenDirs[cur] {
				info, err := os.Lstat(cur)
				if err != nil {
					return false, fmt.Errorf("asset %q: %w", rel, err)
				}
				if info.Mode()&os.ModeSymlink != 0 {
					return false, fmt.Errorf("asset %q cannot traverse a symbolic link", rel)
				}
				if !info.IsDir() {
					return false, fmt.Errorf("asset %q parent is not a directory", rel)
				}
				if runtime.GOOS != "windows" && info.Mode().Perm() != 0o500 {
					modeDrift = true
				}
				seenDirs[cur] = true
			}
			rest = rest[sep+1:]
		}
	}
	return modeDrift, nil
}

// hardenAssets restores read-only permissions on a Store-managed asset cache whose
// normalized asset files and directories have already been verified.
func hardenAssets(assetDir string, normalizedAssets []string) error {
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
