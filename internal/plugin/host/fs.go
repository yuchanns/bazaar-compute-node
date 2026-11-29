package host

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/yuchanns/moelua"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin/luatask"
)

const (
	defaultMaxReadFileBytes = 8 << 20 // 8 MiB
)

// PathGuard enforces read-only containment inside WorkspaceDir and approved FSRead roots
// (or via an injected AccessChecker) after symlink resolution (filepath.EvalSymlinks).
type PathGuard struct {
	workspaceReal string
	allowedRoots  []string
	pluginID      string
	pluginKind    string
	instanceID    string
	checker       AccessChecker
}

// NewPathGuardWithChecker resolves WorkspaceDir (if set) and delegates read path checks to checker.
func NewPathGuardWithChecker(workspaceDir, pluginID, pluginKind, instanceID string, checker AccessChecker) (*PathGuard, error) {
	var wsReal string
	if strings.TrimSpace(workspaceDir) != "" {
		r, err := resolveExistingOrParent(workspaceDir)
		if err != nil {
			return nil, fmt.Errorf("host.fs: resolve workspace %q: %w", workspaceDir, err)
		}
		wsReal = r
	}
	return &PathGuard{
		workspaceReal: wsReal,
		pluginID:      pluginID,
		pluginKind:    pluginKind,
		instanceID:    instanceID,
		checker:       checker,
	}, nil
}

// NewPathGuard resolves and validates allowed root directories.
func NewPathGuard(workspaceDir string, allowedFSRead []string) (*PathGuard, error) {
	homeDir, _ := os.UserHomeDir()
	var roots []string
	var wsReal string

	if strings.TrimSpace(workspaceDir) != "" {
		r, err := resolveExistingOrParent(workspaceDir)
		if err != nil {
			return nil, fmt.Errorf("host.fs: resolve workspace %q: %w", workspaceDir, err)
		}
		wsReal = r
		roots = append(roots, r)
	}
	for _, decl := range allowedFSRead {
		expanded := expandHome(decl, homeDir)
		if expanded == "" {
			continue
		}
		r, err := resolveExistingOrParent(expanded)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				abs, absErr := filepath.Abs(expanded)
				if absErr == nil {
					roots = append(roots, filepath.Clean(abs))
				}
				continue
			}
			return nil, fmt.Errorf("host.fs: resolve fsRead root %q: %w", decl, err)
		}
		roots = append(roots, r)
	}
	return &PathGuard{
		workspaceReal: wsReal,
		allowedRoots:  roots,
	}, nil
}

// WorkspaceReal returns the symlink-resolved workspace path.
func (g *PathGuard) WorkspaceReal() string { return g.workspaceReal }

// Resolve resolves targetPath and verifies it stays within approved roots or passes AccessChecker after symlink resolution.
func (g *PathGuard) Resolve(targetPath string) (string, error) {
	if g == nil || (g.checker == nil && len(g.allowedRoots) == 0) {
		return "", errors.New("host.fs: filesystem access is not permitted")
	}
	raw := strings.TrimSpace(targetPath)
	if raw == "" || strings.ContainsRune(raw, '\x00') {
		return "", errors.New("host.fs: invalid path")
	}
	homeDir, _ := os.UserHomeDir()
	raw = expandHome(raw, homeDir)

	var candidate string
	if filepath.IsAbs(raw) {
		candidate = filepath.Clean(raw)
	} else {
		if g.workspaceReal == "" {
			return "", errors.New("host.fs: relative path requires configured workspace")
		}
		candidate = filepath.Join(g.workspaceReal, raw)
	}

	resolved, err := resolveExistingOrParent(candidate)
	if err != nil {
		return "", err
	}

	if g.checker != nil {
		if err := g.checker(AccessRequest{
			PluginID:   g.pluginID,
			PluginKind: g.pluginKind,
			InstanceID: g.instanceID,
			Action:     AccessFSRead,
			Target:     resolved,
			Workspace:  g.workspaceReal,
		}); err != nil {
			return "", err
		}
		return resolved, nil
	}

	if g.matchesAnyRoot(resolved) {
		return resolved, nil
	}
	return "", fmt.Errorf("host.fs: path %q escapes approved read-only roots", targetPath)
}

// ResolveNoFollow validates the parent directory via symlink resolution and verifies the final
// path entry stays within approved roots or passes AccessChecker without dereferencing a final symlink component.
func (g *PathGuard) ResolveNoFollow(targetPath string) (string, error) {
	if g == nil || (g.checker == nil && len(g.allowedRoots) == 0) {
		return "", errors.New("host.fs: filesystem access is not permitted")
	}
	raw := strings.TrimSpace(targetPath)
	if raw == "" || strings.ContainsRune(raw, '\x00') {
		return "", errors.New("host.fs: invalid path")
	}
	homeDir, _ := os.UserHomeDir()
	raw = expandHome(raw, homeDir)

	var candidate string
	if filepath.IsAbs(raw) {
		candidate = filepath.Clean(raw)
	} else {
		if g.workspaceReal == "" {
			return "", errors.New("host.fs: relative path requires configured workspace")
		}
		candidate = filepath.Join(g.workspaceReal, raw)
	}

	parentReal, err := resolveExistingOrParent(filepath.Dir(candidate))
	if err != nil {
		return "", err
	}
	joined := filepath.Clean(filepath.Join(parentReal, filepath.Base(candidate)))
	if g.checker != nil {
		if err := g.checker(AccessRequest{
			PluginID:   g.pluginID,
			PluginKind: g.pluginKind,
			InstanceID: g.instanceID,
			Action:     AccessFSRead,
			Target:     joined,
			Workspace:  g.workspaceReal,
		}); err != nil {
			return "", err
		}
		return joined, nil
	}
	if g.matchesAnyRoot(joined) {
		return joined, nil
	}
	return "", fmt.Errorf("host.fs: path %q escapes approved read-only roots", targetPath)
}

// CheckAllowedRoot checks whether already-resolved targetPath lies within any configured root of g.
func (g *PathGuard) CheckAllowedRoot(resolvedPath string) error {
	if g == nil || len(g.allowedRoots) == 0 {
		return errors.New("host.fs: filesystem access is not permitted")
	}
	if g.matchesAnyRoot(resolvedPath) {
		return nil
	}
	return fmt.Errorf("host.fs: path %q escapes approved read-only roots", resolvedPath)
}

func (g *PathGuard) matchesAnyRoot(resolvedPath string) bool {
	for _, root := range g.allowedRoots {
		if isWithinRoot(resolvedPath, root) {
			return true
		}
		// Re-resolve roots that did not exist when PathGuard was initialized (for example
		// ~/.claude created later or macOS /tmp -> /private/tmp symlinked ancestors).
		if liveRoot, err := resolveExistingOrParent(root); err == nil && liveRoot != root && isWithinRoot(resolvedPath, liveRoot) {
			return true
		}
	}
	return false
}

func expandHome(p, homeDir string) string {
	if strings.HasPrefix(p, "~/") && homeDir != "" {
		return filepath.Join(homeDir, strings.TrimPrefix(p, "~/"))
	}
	return p
}

func resolveExistingOrParent(p string) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	if realPath, err := filepath.EvalSymlinks(abs); err == nil {
		return filepath.Clean(realPath), nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}

	cur := abs
	var tail []string
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return "", os.ErrNotExist
		}
		tail = append([]string{filepath.Base(cur)}, tail...)
		cur = parent
		realParent, err := filepath.EvalSymlinks(cur)
		if err == nil {
			parts := append([]string{realParent}, tail...)
			return filepath.Clean(filepath.Join(parts...)), nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
	}
}

func isWithinRoot(target, root string) bool {
	rel, err := filepath.Rel(root, target)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

// FSBridge exposes read-only bazaar.fs primitives to harness plugins.
type FSBridge struct {
	loop  *luatask.Loop
	ctx   context.Context
	guard *PathGuard
}

// NewFSBridge creates an FSBridge guarded by guard.
func NewFSBridge(loop *luatask.Loop, ctx context.Context, guard *PathGuard) *FSBridge {
	if ctx == nil {
		ctx = context.Background()
	}
	return &FSBridge{
		loop:  loop,
		ctx:   ctx,
		guard: guard,
	}
}

// RegisterFSModule registers the lazy "bazaar.fs" read-only filesystem module into package.preload.
func (b *FSBridge) RegisterFSModule() error {
	return luatask.WrapError(b.loop.State().Preload("bazaar.fs", func(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		tbl, err := s.TryNewTable(0, 6)
		if err != nil {
			return nil, luatask.WrapError(err)
		}
		pin := s.Pin(tbl.Value())
		defer pin.Release()

		if err := b.loop.SetSimpleAsyncMethod(tbl, "readFile", "bazaar.fs.readFile", b.luaReadFileStart); err != nil {
			return nil, err
		}
		if err := b.loop.SetSimpleAsyncMethod(tbl, "readFileTail", "bazaar.fs.readFileTail", b.luaReadFileTailStart); err != nil {
			return nil, err
		}
		if err := b.loop.SetSimpleAsyncMethod(tbl, "readRange", "bazaar.fs.readRange", b.luaReadRangeStart); err != nil {
			return nil, err
		}
		if err := b.loop.SetSimpleAsyncMethod(tbl, "readDir", "bazaar.fs.readDir", b.luaReadDirStart); err != nil {
			return nil, err
		}
		if err := b.loop.SetSimpleAsyncMethod(tbl, "stat", "bazaar.fs.stat", b.luaStatStart); err != nil {
			return nil, err
		}
		if err := b.loop.SetSimpleAsyncMethod(tbl, "lstat", "bazaar.fs.lstat", b.luaLstatStart); err != nil {
			return nil, err
		}
		return []moelua.Value{tbl.Value()}, nil
	}))
}

func (b *FSBridge) luaReadFileStart(s *moelua.State, args []moelua.Value) (int64, error) {
	rawPath, err := luatask.ArgString(s, args, 0)
	if err != nil || rawPath == "" {
		return 0, errors.New("host.fs.readFile: path is required")
	}
	resolved, err := b.guard.Resolve(rawPath)
	if err != nil {
		return 0, err
	}

	callCtx := b.loop.CurrentCallContext()
	opID, resolve := b.loop.NewAsyncOp()
	go func() {
		if err := callCtx.Err(); err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		f, err := openRegularFileReadOnly(resolved)
		if err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		defer f.Close()

		stopCancel := context.AfterFunc(callCtx, func() {
			_ = f.Close()
		})
		defer stopCancel()

		data, err := readLimited(f, defaultMaxReadFileBytes)
		if err != nil {
			if ctxErr := callCtx.Err(); ctxErr != nil {
				luatask.ResolveErr(resolve, ctxErr)
				return
			}
			luatask.ResolveErr(resolve, err)
			return
		}
		luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
			return s.TryString(string(data))
		})
	}()
	return opID, nil
}

func (b *FSBridge) luaReadDirStart(s *moelua.State, args []moelua.Value) (int64, error) {
	rawPath, err := luatask.ArgString(s, args, 0)
	if err != nil || rawPath == "" {
		return 0, errors.New("host.fs.readDir: path is required")
	}
	resolved, err := b.guard.Resolve(rawPath)
	if err != nil {
		return 0, err
	}

	opID, resolve := b.loop.NewAsyncOp()
	go func() {
		entries, err := os.ReadDir(resolved)
		if err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		out := make([]map[string]any, 0, len(entries))
		for _, entry := range entries {
			info, infoErr := entry.Info()
			item := map[string]any{
				"name":  entry.Name(),
				"isDir": entry.IsDir(),
			}
			if infoErr == nil {
				item["size"] = info.Size()
				item["modTimeMs"] = info.ModTime().UnixMilli()
			}
			out = append(out, item)
		}
		luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
			return luatask.FromGo(s, out)
		})
	}()
	return opID, nil
}

func (b *FSBridge) luaStatStart(s *moelua.State, args []moelua.Value) (int64, error) {
	rawPath, err := luatask.ArgString(s, args, 0)
	if err != nil || rawPath == "" {
		return 0, errors.New("host.fs.stat: path is required")
	}
	resolved, err := b.guard.Resolve(rawPath)
	if err != nil {
		return 0, err
	}

	opID, resolve := b.loop.NewAsyncOp()
	go func() {
		info, err := os.Stat(resolved)
		if errors.Is(err, os.ErrNotExist) {
			luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
				return luatask.FromGo(s, map[string]any{"exists": false})
			})
			return
		}
		if err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
			return luatask.FromGo(s, map[string]any{
				"exists":    true,
				"isDir":     info.IsDir(),
				"size":      info.Size(),
				"modTimeMs": info.ModTime().UnixMilli(),
			})
		})
	}()
	return opID, nil
}

func (b *FSBridge) luaLstatStart(s *moelua.State, args []moelua.Value) (int64, error) {
	rawPath, err := luatask.ArgString(s, args, 0)
	if err != nil || rawPath == "" {
		return 0, errors.New("host.fs.lstat: path is required")
	}
	resolved, err := b.guard.ResolveNoFollow(rawPath)
	if err != nil {
		return 0, err
	}

	opID, resolve := b.loop.NewAsyncOp()
	go func() {
		info, err := os.Lstat(resolved)
		if errors.Is(err, os.ErrNotExist) {
			luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
				return luatask.FromGo(s, map[string]any{"exists": false})
			})
			return
		}
		if err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
			return luatask.FromGo(s, map[string]any{
				"exists":    true,
				"isDir":     info.IsDir(),
				"isSymlink": info.Mode()&os.ModeSymlink != 0,
				"size":      info.Size(),
				"modTimeMs": info.ModTime().UnixMilli(),
			})
		})
	}()
	return opID, nil
}

func (b *FSBridge) luaReadFileTailStart(s *moelua.State, args []moelua.Value) (int64, error) {
	rawPath, err := luatask.ArgString(s, args, 0)
	if err != nil || rawPath == "" {
		return 0, errors.New("host.fs.readFileTail: path is required")
	}
	var maxBytes int64 = 64 << 10
	if opts := luatask.Arg(args, 1); opts.IsTable() {
		if n, err := luatask.TableInt64(s.TableOf(opts), "maxBytes"); err == nil && n > 0 {
			maxBytes = min(n, 1<<20)
		}
	}

	resolved, err := b.guard.Resolve(rawPath)
	if err != nil {
		return 0, err
	}

	callCtx := b.loop.CurrentCallContext()
	opID, resolve := b.loop.NewAsyncOp()
	go func() {
		if err := callCtx.Err(); err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		f, err := openRegularFileReadOnly(resolved)
		if err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		defer f.Close()

		stopCancel := context.AfterFunc(callCtx, func() {
			_ = f.Close()
		})
		defer stopCancel()

		info, err := f.Stat()
		if err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		size := info.Size()
		if size > maxBytes {
			if _, err := f.Seek(size-maxBytes, io.SeekStart); err != nil {
				luatask.ResolveErr(resolve, err)
				return
			}
		}
		data, err := io.ReadAll(io.LimitReader(f, maxBytes))
		if err != nil {
			if ctxErr := b.ctx.Err(); ctxErr != nil {
				luatask.ResolveErr(resolve, ctxErr)
				return
			}
			luatask.ResolveErr(resolve, err)
			return
		}
		luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
			return s.TryString(string(data))
		})
	}()
	return opID, nil
}

// luaReadRangeStart implements bazaar.fs.readRange(path, offset, length) so plugins can read
// arbitrary slices of large files (e.g. SQLite DB/WAL pages > 8 MiB, F113) without loading the
// entire file into memory. Single-call reads remain bounded to defaultMaxReadFileBytes.
func (b *FSBridge) luaReadRangeStart(s *moelua.State, args []moelua.Value) (int64, error) {
	rawPath, err := luatask.ArgString(s, args, 0)
	if err != nil || rawPath == "" {
		return 0, errors.New("host.fs.readRange: path is required")
	}
	offsetNum, err := luatask.ArgNumber(args, 1)
	if err != nil || offsetNum < 0 {
		return 0, errors.New("host.fs.readRange: offset must be a non-negative number")
	}
	lengthNum, err := luatask.ArgNumber(args, 2)
	if err != nil || lengthNum < 0 {
		return 0, errors.New("host.fs.readRange: length must be a non-negative number")
	}
	offset := int64(offsetNum)
	length := int64(lengthNum)
	if length > defaultMaxReadFileBytes {
		return 0, fmt.Errorf("host.fs.readRange: length %d exceeds single-read limit (%d bytes)", length, defaultMaxReadFileBytes)
	}
	resolved, err := b.guard.Resolve(rawPath)
	if err != nil {
		return 0, err
	}

	callCtx := b.loop.CurrentCallContext()
	opID, resolve := b.loop.NewAsyncOp()
	go func() {
		if err := callCtx.Err(); err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		f, err := openRegularFileReadOnly(resolved)
		if err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		defer f.Close()

		stopCancel := context.AfterFunc(callCtx, func() {
			_ = f.Close()
		})
		defer stopCancel()

		if length == 0 {
			luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
				return s.TryString("")
			})
			return
		}
		buf := make([]byte, length)
		n, rerr := f.ReadAt(buf, offset)
		if rerr != nil && !errors.Is(rerr, io.EOF) {
			if ctxErr := callCtx.Err(); ctxErr != nil {
				luatask.ResolveErr(resolve, ctxErr)
				return
			}
			luatask.ResolveErr(resolve, rerr)
			return
		}
		luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
			return s.TryString(string(buf[:n]))
		})
	}()
	return opID, nil
}
