package hostio

import (
	"context"
	"crypto/rand"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

const (
	defaultFileMode = 0o600
	defaultDirMode  = 0o700
)

// evalExistingPath resolves symbolic links in the deepest existing ancestor of path
// and returns the resolved path, the resolved existing ancestor, and any missing tail.
func evalExistingPath(path string) (resolved, existing, tailRel string, err error) {
	cur := filepath.Clean(path)
	var tail []string
	for {
		if _, statErr := os.Lstat(cur); statErr == nil {
			realCur, evalErr := filepath.EvalSymlinks(cur)
			if evalErr != nil {
				return "", "", "", evalErr
			}
			realCur, evalErr = filepath.Abs(realCur)
			if evalErr != nil {
				return "", "", "", evalErr
			}
			if len(tail) == 0 {
				return realCur, realCur, "", nil
			}
			parts := make([]string, len(tail))
			for i := range tail {
				parts[i] = tail[len(tail)-1-i]
			}
			rel := filepath.Join(parts...)
			return filepath.Join(realCur, rel), realCur, rel, nil
		} else if !errors.Is(statErr, fs.ErrNotExist) {
			return "", "", "", statErr
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return "", "", "", fs.ErrNotExist
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}

// openWriteRoot resolves rawPath, authorizes it against c.grant.Write, and opens an
// os.Root anchored at the authorized root directory so every descendant filesystem
// operation stays confined even under concurrent directory changes.
func openWriteRoot(c caller, rawPath string, createRoot bool) (*os.Root, string, error) {
	full, err := within(c.Workspace, rawPath)
	if err != nil {
		return nil, "", err
	}
	full, err = filepath.Abs(full)
	if err != nil {
		return nil, "", err
	}
	base, parent := filepath.Base(full), filepath.Dir(full)
	if base == "." || base == string(filepath.Separator) || parent == full {
		return nil, "", codef(CodeInvalidArgument, "io: invalid target path")
	}

	parentResolved, existingRoot, missingRoot, err := evalExistingPath(parent)
	if err != nil {
		return nil, "", err
	}
	target := filepath.Join(parentResolved, base)

	if c.grant != nil {
		authRoot, err := c.grant.Write(target)
		if err != nil {
			return nil, "", coded(CodeGrantDenied, err)
		}
		if authRoot == "" {
			return nil, "", codef(CodeGrantDenied, "io: write grant returned empty root")
		}
		rel, relErr := filepath.Rel(authRoot, target)
		if relErr != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			// Fall back to canonicalizing authRoot for custom Grants returning symlinked roots.
			authRoot, existingRoot, missingRoot, err = evalExistingPath(authRoot)
			if err != nil {
				return nil, "", err
			}
			rel, relErr = filepath.Rel(authRoot, target)
			if relErr != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				return nil, "", codef(CodeInvalidArgument, "io: target must stay strictly inside authorized root")
			}
		} else {
			root, openErr := os.OpenRoot(authRoot)
			if openErr == nil {
				return root, rel, nil
			}
			if !errors.Is(openErr, fs.ErrNotExist) {
				return nil, "", openErr
			}
			if !createRoot {
				return nil, "", fs.ErrNotExist
			}
			authRoot, existingRoot, missingRoot, err = evalExistingPath(authRoot)
			if err != nil {
				return nil, "", err
			}
		}
		return openOrCreateRoot(authRoot, existingRoot, missingRoot, rel, createRoot)
	}

	authRoot := parentResolved
	if c.Workspace != "" {
		wsRoot, wsExist, wsMiss, wsErr := evalExistingPath(c.Workspace)
		if wsErr != nil {
			return nil, "", wsErr
		}
		if rel, relErr := filepath.Rel(wsRoot, target); relErr == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			authRoot, existingRoot, missingRoot = wsRoot, wsExist, wsMiss
		}
	}

	rel, err := filepath.Rel(authRoot, target)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return nil, "", codef(CodeInvalidArgument, "io: target must stay strictly inside authorized root")
	}
	return openOrCreateRoot(authRoot, existingRoot, missingRoot, rel, createRoot)
}

func openOrCreateRoot(authRoot, existingRoot, missingRoot, rel string, createRoot bool) (*os.Root, string, error) {
	if missingRoot == "" {
		root, err := os.OpenRoot(authRoot)
		if err != nil {
			return nil, "", err
		}
		return root, rel, nil
	}
	if !createRoot {
		return nil, "", fs.ErrNotExist
	}
	anchor, err := os.OpenRoot(existingRoot)
	if err != nil {
		return nil, "", err
	}
	defer anchor.Close()
	if err := anchor.MkdirAll(missingRoot, defaultDirMode); err != nil {
		return nil, "", err
	}
	root, err := anchor.OpenRoot(missingRoot)
	if err != nil {
		return nil, "", err
	}
	return root, rel, nil
}

// writeFile(path, data) atomically writes data to path (mode 0600) inside the caller's
// workspace or approved fs_write root, creating missing parent directories inside that
// root and refusing to write through symbolic links. It answers the bytes written.
func (s *service) writeFile(c caller, session int32, args []any) {
	rawPath := arg[string](args, 0)
	if rawPath == "" {
		s.reply(c.source, session, nil, codef(CodeInvalidArgument, "io: path is required"))
		return
	}
	if strings.HasSuffix(rawPath, "/") || strings.HasSuffix(rawPath, `\`) {
		s.reply(c.source, session, nil, codef(CodeInvalidArgument, "fs.write: path cannot end with a path separator"))
		return
	}
	if len(args) < 2 {
		s.reply(c.source, session, nil, codef(CodeInvalidArgument, "fs.write: data is required"))
		return
	}
	data, ok := args[1].(string)
	if !ok {
		s.reply(c.source, session, nil, codef(CodeInvalidArgument, "fs.write: data must be a string"))
		return
	}

	s.async(c, session, 0, func(context.Context) ([]any, error) {
		root, rel, err := openWriteRoot(c, rawPath, true)
		if err != nil {
			return nil, err
		}
		defer root.Close()

		if dir := filepath.Dir(rel); dir != "." {
			if err := root.MkdirAll(dir, defaultDirMode); err != nil {
				return nil, err
			}
		}
		if fi, statErr := root.Lstat(rel); statErr == nil {
			if fi.Mode()&os.ModeSymlink != 0 {
				return nil, codef(CodeInvalidArgument, "fs.write: symbolic links are not allowed")
			}
			if fi.IsDir() {
				return nil, codef(CodeInvalidArgument, "fs.write: target is a directory")
			}
		} else if !errors.Is(statErr, fs.ErrNotExist) {
			return nil, statErr
		}

		tmpRel := filepath.Join(filepath.Dir(rel), ".bcn-"+rand.Text()+".tmp")
		f, err := root.OpenFile(tmpRel, os.O_CREATE|os.O_EXCL|os.O_WRONLY, defaultFileMode)
		if err != nil {
			return nil, err
		}
		cleanupTmp := true
		defer func() {
			if cleanupTmp {
				_ = root.Remove(tmpRel)
			}
		}()

		if _, err := f.WriteString(data); err != nil {
			_ = f.Close()
			return nil, err
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return nil, err
		}
		if err := f.Close(); err != nil {
			return nil, err
		}
		if err := root.Rename(tmpRel, rel); err != nil {
			return nil, err
		}
		cleanupTmp = false
		return []any{int64(len(data))}, nil
	})
}

// remove(path) removes a single file, symlink, or empty directory strictly inside the
// caller's workspace or approved fs_write root.
func (s *service) remove(c caller, session int32, args []any) {
	rawPath := arg[string](args, 0)
	if rawPath == "" {
		s.reply(c.source, session, nil, codef(CodeInvalidArgument, "io: path is required"))
		return
	}

	s.async(c, session, 0, func(context.Context) ([]any, error) {
		root, rel, err := openWriteRoot(c, rawPath, false)
		if err != nil {
			return nil, err
		}
		defer root.Close()
		return nil, root.Remove(rel)
	})
}
