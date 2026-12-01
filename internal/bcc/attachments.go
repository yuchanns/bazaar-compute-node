// Package bcc implements the node-side bcc CLI parser, 0.3 output formatters,
// pure-script workspace launcher shims, and outbound attachment resolver.
package bcc

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"mime"
	"os"
	"path/filepath"
	"strings"
	"uuid"
)

func invalidAttachment(format string, args ...any) error {
	return &CommandError{Code: "INVALID_COMMAND", Message: fmt.Sprintf(format, args...)}
}

// ResolveAttachments validates and fingerprints outbound attachment paths against
// workspace, mirroring 0.3's OutboundAttachmentResolver.
func ResolveAttachments(workspace string, paths []string) ([]map[string]any, error) {
	if len(paths) == 0 {
		return []map[string]any{}, nil
	}
	cleanWS, err := filepath.Abs(workspace)
	if err != nil {
		return nil, err
	}
	resolvedWS, err := filepath.EvalSymlinks(cleanWS)
	if err != nil {
		return nil, err
	}
	resolvedWS, err = filepath.Abs(resolvedWS)
	if err != nil {
		return nil, err
	}

	out := make([]map[string]any, 0, len(paths))
	seen := map[string]bool{}
	for _, raw := range paths {
		if !filepath.IsAbs(raw) {
			return nil, invalidAttachment("attachment paths must be absolute")
		}
		cleanRaw := filepath.Clean(raw)
		rel, inside := relativeWithin(resolvedWS, cleanRaw)
		if !inside {
			rel, inside = relativeWithin(cleanWS, cleanRaw)
		}
		if !inside {
			return nil, invalidAttachment("attachment path must stay within the workspace")
		}
		current := resolvedWS
		if rel != "." {
			for _, part := range strings.Split(rel, string(filepath.Separator)) {
				current = filepath.Join(current, part)
				info, lstatErr := os.Lstat(current)
				if lstatErr == nil && info.Mode()&os.ModeSymlink != 0 {
					return nil, invalidAttachment("attachment path cannot contain symbolic links")
				}
			}
		}
		resolved, err := filepath.EvalSymlinks(raw)
		if err != nil {
			return nil, invalidAttachment("attachment path is not readable: %s", raw)
		}
		resolved, err = filepath.Abs(resolved)
		if err != nil {
			return nil, invalidAttachment("attachment path is not readable: %s", raw)
		}
		finalRel, inside := relativeWithin(resolvedWS, resolved)
		if !inside {
			return nil, invalidAttachment("attachment path must stay within the workspace")
		}
		if seen[resolved] {
			return nil, invalidAttachment("attachment paths must not contain duplicates")
		}
		seen[resolved] = true

		lstatInfo, err := os.Lstat(resolved)
		if err != nil {
			return nil, invalidAttachment("attachment path is not readable: %s", raw)
		}
		if lstatInfo.Mode()&os.ModeSymlink != 0 {
			return nil, invalidAttachment("attachment path cannot contain symbolic links")
		}
		if !lstatInfo.Mode().IsRegular() {
			return nil, invalidAttachment("attachment path must identify a regular file")
		}

		f, err := openNoFollow(resolved)
		if err != nil {
			return nil, invalidAttachment("attachment path is not readable: %s", raw)
		}
		info, err := f.Stat()
		if err != nil {
			f.Close()
			return nil, invalidAttachment("attachment path is not readable: %s", raw)
		}
		if !info.Mode().IsRegular() {
			f.Close()
			return nil, invalidAttachment("attachment path must identify a regular file")
		}
		hash := sha256.New()
		if _, err := io.Copy(hash, f); err != nil {
			f.Close()
			return nil, invalidAttachment("attachment path is not readable: %s", raw)
		}
		f.Close()

		item := map[string]any{
			"name":          filepath.Base(resolved),
			"kind":          "file",
			"state":         "ready",
			"relative_path": filepath.ToSlash(finalRel),
			"size_bytes":    info.Size(),
			"sha256":        hex.EncodeToString(hash.Sum(nil)),
		}
		if media := guessMediaType(resolved); media != "" {
			item["media_type"] = media
		}
		out = append(out, item)
	}
	return out, nil
}

// ReconcileAttachments removes unreferenced managed files (UUID-stemmed files and
// abandoned .bcn-*.part staging files) from <workspace>/attachments while preserving
// referenced ready attachments, user-created files, directories, and symlinks,
// matching 0.3's AttachmentMaterializer.reconcile.
func ReconcileAttachments(workspace string, referenced []string) error {
	if workspace == "" {
		return nil
	}
	if err := os.MkdirAll(workspace, 0o700); err != nil {
		return err
	}
	rootPath := filepath.Join(workspace, "attachments")
	rootInfo, err := os.Lstat(rootPath)
	if errors.Is(err, fs.ErrNotExist) {
		if mkErr := os.Mkdir(rootPath, 0o700); mkErr != nil && !errors.Is(mkErr, fs.ErrExist) {
			return mkErr
		}
		rootInfo, err = os.Lstat(rootPath)
	}
	if err != nil {
		return err
	}
	if rootInfo.Mode()&os.ModeSymlink != 0 || !rootInfo.IsDir() {
		return invalidAttachment("attachments path must be a non-symlink directory")
	}
	root, err := os.OpenRoot(rootPath)
	if err != nil {
		return err
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	entries, err := dir.ReadDir(-1)
	_ = dir.Close()
	if err != nil {
		return err
	}
	keep := make(map[string]struct{}, len(referenced))
	for _, rel := range referenced {
		keep[rel] = struct{}{}
	}
	for _, entry := range entries {
		name := entry.Name()
		info, err := root.Lstat(name)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			continue
		}
		isPart := strings.HasPrefix(name, ".bcn-") && strings.HasSuffix(name, ".part")
		if !isPart {
			stem := strings.TrimSuffix(name, filepath.Ext(name))
			if _, err := uuid.Parse(stem); err != nil {
				continue
			}
		}
		if _, ok := keep["attachments/"+name]; ok {
			continue
		}
		if err := root.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return nil
}

func relativeWithin(base, target string) (string, bool) {
	rel, err := filepath.Rel(base, target)
	if err != nil {
		return "", false
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", false
	}
	return rel, true
}

func guessMediaType(name string) string {
	ext := strings.ToLower(filepath.Ext(name))
	if ext == "" {
		return ""
	}
	mt := mime.TypeByExtension(ext)
	if mt == "" {
		return ""
	}
	if i := strings.IndexByte(mt, ';'); i >= 0 {
		mt = strings.TrimSpace(mt[:i])
	}
	return mt
}
