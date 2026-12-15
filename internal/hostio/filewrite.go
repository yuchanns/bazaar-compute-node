package hostio

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

const (
	defaultFileMode = 0o600
	defaultDirMode  = 0o700
)

// evalExistingPath resolves symbolic links in the deepest existing ancestor of path
// and returns the resolved path, the resolved existing ancestor, and the relative
// path of missing trailing components (empty when path already exists).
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

func randomTempName() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return ".bcn-" + hex.EncodeToString(b[:]) + ".tmp", nil
}

// writeFile(path, data[, opts]) atomically writes data to path inside the caller's
// workspace or approved fs_write roots, creating missing parent directories as needed
// and refusing to write through symbolic links. It answers the number of bytes written.
func (s *service) writeFile(c caller, session int32, args []any) {
	if len(args) == 0 {
		s.reply(c.source, session, nil, codef(CodeInvalidArgument, "io: path is required"))
		return
	}
	rawPath, ok := args[0].(string)
	if !ok || rawPath == "" {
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
	perm := fs.FileMode(defaultFileMode)
	explicitMode := false
	if opts := arg[table](args, 2); opts != nil {
		if rawMode, hasMode := opts["mode"]; hasMode && rawMode != nil {
			var mode int64
			switch v := rawMode.(type) {
			case int64:
				mode = v
			case float64:
				if float64(int64(v)) != v {
					s.reply(c.source, session, nil, codef(CodeInvalidArgument, "fs.write: mode must be an integer"))
					return
				}
				mode = int64(v)
			default:
				s.reply(c.source, session, nil, codef(CodeInvalidArgument, "fs.write: mode must be an integer"))
				return
			}
			if mode < 0 || mode > 0o777 {
				s.reply(c.source, session, nil, codef(CodeInvalidArgument, "fs.write: mode out of range"))
				return
			}
			perm = fs.FileMode(mode)
			explicitMode = true
		}
	}

	s.async(c, session, 0, func(context.Context) ([]any, error) {
		full, err := within(c.Workspace, rawPath)
		if err != nil {
			return nil, err
		}
		full, err = filepath.Abs(full)
		if err != nil {
			return nil, err
		}
		full = filepath.Clean(full)
		base := filepath.Base(full)
		parent := filepath.Dir(full)
		if base == "." || base == string(filepath.Separator) || parent == full {
			return nil, codef(CodeInvalidArgument, "fs.write: invalid target path")
		}

		parentResolved, existingParent, missingParentRel, err := evalExistingPath(parent)
		if err != nil {
			return nil, err
		}
		target := filepath.Join(parentResolved, base)
		if c.grant != nil {
			if err := c.grant.Write(target); err != nil {
				return nil, coded(CodeGrantDenied, err)
			}
		}

		if missingParentRel != "" {
			if c.grant != nil {
				if err := c.grant.Write(parentResolved); err != nil {
					return nil, coded(CodeGrantDenied, err)
				}
			}
			anchor, err := os.OpenRoot(existingParent)
			if err != nil {
				return nil, err
			}
			mkErr := anchor.MkdirAll(missingParentRel, defaultDirMode)
			_ = anchor.Close()
			if mkErr != nil {
				return nil, mkErr
			}
			realParent, err := filepath.EvalSymlinks(parentResolved)
			if err != nil {
				return nil, err
			}
			realParent, err = filepath.Abs(realParent)
			if err != nil {
				return nil, err
			}
			parentResolved = realParent
			target = filepath.Join(parentResolved, base)
			if c.grant != nil {
				if err := c.grant.Write(target); err != nil {
					return nil, coded(CodeGrantDenied, err)
				}
			}
		}

		root, err := os.OpenRoot(parentResolved)
		if err != nil {
			return nil, err
		}
		defer root.Close()

		if fi, statErr := root.Lstat(base); statErr == nil {
			if fi.Mode()&os.ModeSymlink != 0 {
				return nil, codef(CodeInvalidArgument, "fs.write: symbolic links are not allowed")
			}
			if fi.IsDir() {
				return nil, codef(CodeInvalidArgument, "fs.write: target is a directory")
			}
		} else if !errors.Is(statErr, fs.ErrNotExist) {
			return nil, statErr
		}

		var (
			f       *os.File
			tmpName string
		)
		for range 8 {
			name, randErr := randomTempName()
			if randErr != nil {
				return nil, randErr
			}
			file, openErr := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, perm)
			if errors.Is(openErr, fs.ErrExist) {
				continue
			}
			if openErr != nil {
				return nil, openErr
			}
			f, tmpName = file, name
			break
		}
		if f == nil {
			return nil, codef(CodeIOFailed, "fs.write: could not allocate temporary file")
		}

		cleanupTmp := true
		defer func() {
			if cleanupTmp {
				_ = root.Remove(tmpName)
			}
		}()

		if _, err := f.WriteString(data); err != nil {
			_ = f.Close()
			return nil, err
		}
		if explicitMode && runtime.GOOS != "windows" {
			if err := f.Chmod(perm); err != nil {
				_ = f.Close()
				return nil, err
			}
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return nil, err
		}
		if err := f.Close(); err != nil {
			return nil, err
		}
		if fi, statErr := root.Lstat(base); statErr == nil {
			if fi.Mode()&os.ModeSymlink != 0 {
				return nil, codef(CodeInvalidArgument, "fs.write: symbolic links are not allowed")
			}
			if fi.IsDir() {
				return nil, codef(CodeInvalidArgument, "fs.write: target is a directory")
			}
		} else if !errors.Is(statErr, fs.ErrNotExist) {
			return nil, statErr
		}
		if err := root.Rename(tmpName, base); err != nil {
			return nil, err
		}
		cleanupTmp = false
		return []any{int64(len(data))}, nil
	})
}

// remove(path[, opts]) removes a file or directory inside the caller's workspace or
// approved fs_write roots. Pass { recursive = true } to remove a non-empty directory.
// Neither the workspace root nor an approved fs_write root itself may be removed.
func (s *service) remove(c caller, session int32, args []any) {
	if len(args) == 0 {
		s.reply(c.source, session, nil, codef(CodeInvalidArgument, "io: path is required"))
		return
	}
	rawPath, ok := args[0].(string)
	if !ok || rawPath == "" {
		s.reply(c.source, session, nil, codef(CodeInvalidArgument, "io: path is required"))
		return
	}
	recursive := field[bool](arg[table](args, 1), "recursive")

	s.async(c, session, 0, func(context.Context) ([]any, error) {
		full, err := within(c.Workspace, rawPath)
		if err != nil {
			return nil, err
		}
		full, err = filepath.Abs(full)
		if err != nil {
			return nil, err
		}
		full = filepath.Clean(full)
		base := filepath.Base(full)
		parent := filepath.Dir(full)
		if base == "." || base == string(filepath.Separator) || parent == full {
			return nil, codef(CodeInvalidArgument, "fs.remove: invalid target path")
		}

		parentResolved, _, missingParentRel, err := evalExistingPath(parent)
		if err != nil {
			return nil, err
		}
		target := filepath.Join(parentResolved, base)

		if c.Workspace != "" {
			if wsReal, _, _, wsErr := evalExistingPath(c.Workspace); wsErr == nil && target == wsReal {
				return nil, codef(CodeInvalidArgument, "fs.remove: cannot remove workspace root")
			}
		}
		if c.grant != nil {
			if err := c.grant.Write(target); err != nil {
				return nil, coded(CodeGrantDenied, err)
			}
			if err := c.grant.Write(parentResolved); err != nil {
				return nil, coded(CodeGrantDenied, err)
			}
		}
		if missingParentRel != "" {
			return nil, fs.ErrNotExist
		}

		root, err := os.OpenRoot(parentResolved)
		if err != nil {
			return nil, err
		}
		defer root.Close()

		if _, err := root.Lstat(base); err != nil {
			return nil, err
		}
		if recursive {
			if err := root.RemoveAll(base); err != nil {
				return nil, err
			}
			return nil, nil
		}
		if err := root.Remove(base); err != nil {
			return nil, err
		}
		return nil, nil
	})
}
