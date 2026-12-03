package hostio

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"

	"github.com/fsnotify/fsnotify"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

const (
	maxWatchSymlinkHops = 40
	maxWatchSyncRetries = 3
)

type watchFingerprint struct {
	exists  bool
	isDir   bool
	size    int64
	modUnix int64
	mode    fs.FileMode
	link    string
	info    os.FileInfo
}

type watchTarget struct {
	orig      string
	rawAbs    string
	logical   string
	resolved  string
	baseRoot  string
	lastState watchFingerprint
}

type watchErr struct {
	orig string
	err  error
}

type fileWatcher struct {
	fsw           *fsnotify.Watcher
	grant         plugin.Grant
	workspace     string
	home          string
	targets       []*watchTarget
	watchedDirs   map[string]os.FileInfo
	targetIndex   map[string][]*watchTarget
	ancestorIndex map[string]struct{}

	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
}

func normWatchKey(path string) string {
	clean := filepath.Clean(path)
	if runtime.GOOS == "windows" {
		return strings.ToLower(clean)
	}
	return clean
}

func withinWatchRoot(root, path string) bool {
	if root == "" {
		return false
	}
	rel, err := filepath.Rel(normWatchKey(root), normWatchKey(path))
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// evalExistingSymlinks resolves symlinks for path even when path or trailing
// parent directories do not exist yet, and follows dangling symlinks so grant
// checks remain fail-closed.
func evalExistingSymlinks(path string) (string, error) {
	return evalExistingSymlinksDepth(filepath.Clean(path), 0)
}

func evalExistingSymlinksDepth(path string, depth int) (string, error) {
	if depth > maxWatchSymlinkHops {
		return "", codef(CodeInvalidArgument, "io: too many symbolic links in %q", path)
	}
	cur := filepath.Clean(path)
	var tail []string
	var linfo os.FileInfo
	for {
		info, err := os.Lstat(cur)
		if err == nil {
			linfo = info
			break
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return "", err
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return path, nil
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
	resolved, err := filepath.EvalSymlinks(cur)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) && linfo != nil && linfo.Mode()&os.ModeSymlink != 0 {
			link, rerr := os.Readlink(cur)
			if rerr != nil {
				return "", rerr
			}
			if !filepath.IsAbs(link) {
				link = filepath.Join(filepath.Dir(cur), link)
			}
			next := rejoinTail(link, tail)
			return evalExistingSymlinksDepth(next, depth+1)
		}
		return "", err
	}
	return filepath.Clean(rejoinTail(resolved, tail)), nil
}

func evalParentSymlinks(path string) (string, error) {
	clean := filepath.Clean(path)
	parent := filepath.Dir(clean)
	if parent == clean {
		return evalExistingSymlinks(clean)
	}
	resolvedParent, err := evalExistingSymlinks(parent)
	if err != nil {
		return "", err
	}
	return filepath.Join(resolvedParent, filepath.Base(clean)), nil
}

func rejoinTail(base string, reversedTail []string) string {
	out := base
	for i := len(reversedTail) - 1; i >= 0; i-- {
		out = filepath.Join(out, reversedTail[i])
	}
	return out
}

func watchBaseRoot(p, workspace, home string) string {
	if workspace != "" && withinWatchRoot(workspace, p) {
		return workspace
	}
	if home != "" && withinWatchRoot(home, p) {
		return home
	}
	parent := filepath.Dir(p)
	grand := filepath.Dir(parent)
	if grand != parent && grand != filepath.Dir(grand) {
		return grand
	}
	return parent
}

func statWatchTarget(logical string, grant plugin.Grant) watchFingerprint {
	linfo, err := os.Lstat(logical)
	if err != nil {
		return watchFingerprint{}
	}
	fp := watchFingerprint{
		exists:  true,
		isDir:   linfo.IsDir(),
		size:    linfo.Size(),
		modUnix: linfo.ModTime().UnixNano(),
		mode:    linfo.Mode(),
		info:    linfo,
	}
	if linfo.Mode()&os.ModeSymlink != 0 {
		link, _ := os.Readlink(logical)
		fp.link = link
		if eval, err := filepath.EvalSymlinks(logical); err == nil {
			if grant == nil || grant.Read(eval) == nil {
				if tinfo, err := os.Stat(eval); err == nil {
					fp.isDir = tinfo.IsDir()
					fp.size = tinfo.Size()
					fp.modUnix = tinfo.ModTime().UnixNano()
					fp.mode = tinfo.Mode()
					fp.info = tinfo
				}
			}
		}
	}
	return fp
}

func watchFingerprintChanged(prev, now watchFingerprint) bool {
	if prev.exists != now.exists ||
		prev.isDir != now.isDir ||
		prev.size != now.size ||
		prev.modUnix != now.modUnix ||
		prev.mode != now.mode ||
		prev.link != now.link {
		return true
	}
	if prev.info != nil && now.info != nil && !os.SameFile(prev.info, now.info) {
		return true
	}
	return false
}

// buildChain returns directories from the watch root down to filepath.Dir(p),
// plus whether the first entry is an optional upper parent (for parent-rename
// observation when filepath.Dir(p) == baseRoot).
func buildWatchChain(p, baseRoot string) (dirs []string, firstOptional bool) {
	parent := filepath.Dir(p)
	var rev []string
	cur := parent
	for {
		rev = append(rev, cur)
		if baseRoot != "" && normWatchKey(cur) == normWatchKey(baseRoot) {
			break
		}
		next := filepath.Dir(cur)
		if next == cur {
			break
		}
		if baseRoot != "" && !withinWatchRoot(baseRoot, next) {
			break
		}
		cur = next
	}
	// If the direct parent is itself the baseRoot, also include its parent when
	// it is not a filesystem root so renaming/removing baseRoot is observed on
	// Windows as well as Unix.
	if len(rev) == 1 {
		upper := filepath.Dir(rev[0])
		if upper != rev[0] && upper != filepath.Dir(upper) {
			rev = append(rev, upper)
			firstOptional = true
		}
	}
	dirs = make([]string, len(rev))
	for i := range rev {
		dirs[i] = rev[len(rev)-1-i]
	}
	return dirs, firstOptional
}

type desiredDir struct {
	info     os.FileInfo
	required bool
}

func (w *fileWatcher) syncWatches(emitDiff bool) ([]string, []watchErr) {
	var errs []watchErr
	for attempt := 0; attempt < maxWatchSyncRetries; attempt++ {
		wantDirs := map[string]desiredDir{}
		wantAncestors := map[string]struct{}{}
		wantTargets := map[string][]*watchTarget{}
		errs = nil

		for _, t := range w.targets {
			if logical, err := evalParentSymlinks(t.rawAbs); err == nil {
				t.logical = logical
			}
			t.resolved = ""
			if linfo, err := os.Lstat(t.logical); err == nil && linfo.Mode()&os.ModeSymlink != 0 {
				if eval, err := evalExistingSymlinks(t.logical); err == nil {
					if w.grant != nil {
						if gerr := w.grant.Read(eval); gerr != nil {
							errs = append(errs, watchErr{orig: t.orig, err: coded(CodeGrantDenied, gerr)})
						} else if normWatchKey(eval) != normWatchKey(t.logical) {
							t.resolved = eval
						}
					} else if normWatchKey(eval) != normWatchKey(t.logical) {
						t.resolved = eval
					}
				}
			}

			watchPaths := []string{t.logical}
			if t.resolved != "" {
				watchPaths = append(watchPaths, t.resolved)
			}
			for _, p := range watchPaths {
				tkey := normWatchKey(p)
				wantTargets[tkey] = append(wantTargets[tkey], t)

				baseRoot := t.baseRoot
				if p != t.logical {
					baseRoot = watchBaseRoot(p, w.workspace, w.home)
				}
				chain, _ := buildWatchChain(p, baseRoot)
				for _, d := range chain {
					wantAncestors[normWatchKey(d)] = struct{}{}
				}

				deepestIdx := -1
				infos := make([]os.FileInfo, len(chain))
				grantBlocked := false
				for i, d := range chain {
					linfo, lerr := os.Lstat(d)
					if lerr != nil {
						if errors.Is(lerr, fs.ErrNotExist) {
							break
						}
						break
					}
					if linfo.Mode()&os.ModeSymlink != 0 && withinWatchRoot(baseRoot, d) && normWatchKey(d) != normWatchKey(baseRoot) {
						eval, eerr := filepath.EvalSymlinks(d)
						if eerr != nil {
							break
						}
						if w.grant != nil {
							if gerr := w.grant.Read(eval); gerr != nil {
								errs = append(errs, watchErr{orig: t.orig, err: coded(CodeGrantDenied, gerr)})
								grantBlocked = true
								break
							}
						}
					}
					info, err := os.Stat(d)
					if err != nil || !info.IsDir() {
						break
					}
					infos[i] = info
					deepestIdx = i
				}
				if grantBlocked {
					continue
				}
				if deepestIdx >= 0 {
					for i := 0; i <= deepestIdx; i++ {
						if infos[i] == nil {
							continue
						}
						req := i == deepestIdx
						prev := wantDirs[chain[i]]
						wantDirs[chain[i]] = desiredDir{
							info:     infos[i],
							required: prev.required || req,
						}
					}
				} else {
					// Even the root of chain does not exist yet: walk upward until
					// finding the deepest existing ancestor directory.
					cur := chain[0]
					for {
						wantAncestors[normWatchKey(cur)] = struct{}{}
						parent := filepath.Dir(cur)
						if parent == cur {
							break
						}
						info, err := os.Stat(parent)
						if err == nil && info.IsDir() {
							wantDirs[parent] = desiredDir{info: info, required: true}
							break
						}
						cur = parent
					}
				}
			}
		}

		// Remove watches that are no longer needed.
		for dir := range w.watchedDirs {
			if _, keep := wantDirs[dir]; !keep {
				_ = w.fsw.Remove(dir)
				delete(w.watchedDirs, dir)
			}
		}

		// Add new watches and re-bind any directory whose inode changed.
		vanished := false
		for dir, want := range wantDirs {
			if oldInfo, ok := w.watchedDirs[dir]; ok {
				if os.SameFile(oldInfo, want.info) {
					continue
				}
				_ = w.fsw.Remove(dir)
				delete(w.watchedDirs, dir)
			}
			if err := w.fsw.Add(dir); err != nil {
				if errors.Is(err, fs.ErrNotExist) {
					vanished = true
					continue
				}
				if !want.required {
					continue
				}
				errs = append(errs, watchErr{err: err})
				continue
			}
			w.watchedDirs[dir] = want.info
		}

		w.targetIndex = wantTargets
		w.ancestorIndex = wantAncestors
		if !vanished {
			break
		}
	}

	var changed []string
	if emitDiff {
		for _, t := range w.targets {
			now := statWatchTarget(t.logical, w.grant)
			if watchFingerprintChanged(t.lastState, now) {
				t.lastState = now
				changed = append(changed, t.orig)
			}
		}
	} else {
		for _, t := range w.targets {
			t.lastState = statWatchTarget(t.logical, w.grant)
		}
	}
	return changed, errs
}

func (w *fileWatcher) close() {
	w.closeOnce.Do(func() {
		close(w.stop)
		_ = w.fsw.Close()
		<-w.done
	})
}

func (w *fileWatcher) loop(s *service, owner uint32, id int64) {
	defer close(w.done)
	defer func() {
		_ = w.fsw.Close()
	}()
	emitSync := func(changed []string, errs []watchErr, emitted map[string]struct{}) {
		for _, orig := range changed {
			if _, dup := emitted[orig]; !dup {
				emitted[orig] = struct{}{}
				s.event(owner, id, "event", orig, "change")
			}
		}
		for _, we := range errs {
			if we.err != nil {
				s.event(owner, id, "event", we.orig, "error", we.err.Error())
			}
		}
	}
	for {
		select {
		case <-w.stop:
			return
		case ev, ok := <-w.fsw.Events:
			if !ok {
				select {
				case <-w.stop:
				default:
					s.push(forget{owner, id})
					s.event(owner, id, "event")
				}
				return
			}
			key := normWatchKey(ev.Name)
			emitted := map[string]struct{}{}
			if targets := w.targetIndex[key]; len(targets) > 0 {
				needResync := false
				for _, t := range targets {
					now := statWatchTarget(t.logical, w.grant)
					if now.link != t.lastState.link || now.isDir != t.lastState.isDir {
						needResync = true
					}
					t.lastState = now
					if _, dup := emitted[t.orig]; !dup {
						emitted[t.orig] = struct{}{}
						s.event(owner, id, "event", t.orig, "change")
					}
				}
				if needResync {
					changed, errs := w.syncWatches(true)
					emitSync(changed, errs, emitted)
				}
			}
			if _, isAnc := w.ancestorIndex[key]; isAnc {
				changed, errs := w.syncWatches(true)
				emitSync(changed, errs, emitted)
			}
		case err, ok := <-w.fsw.Errors:
			if !ok {
				select {
				case <-w.stop:
				default:
					s.push(forget{owner, id})
					s.event(owner, id, "event")
				}
				return
			}
			if err == nil {
				continue
			}
			kind := "error"
			if errors.Is(err, fsnotify.ErrEventOverflow) {
				kind = "overflow"
			}
			s.event(owner, id, "event", "", kind, err.Error())
			if kind == "overflow" {
				changed, errs := w.syncWatches(true)
				emitSync(changed, errs, map[string]struct{}{})
			}
		}
	}
}

// watch(paths) registers a filesystem watcher for one or more file paths using
// parent-directory watches (so atomic rename-replace and initially missing files
// or parent directories are observed reliably). Relative paths resolve against
// the instance workspace and "~" expands to the user's home directory; every path
// is checked against the instance's read grant.
func (s *service) watch(c caller, session int32, args []any) {
	rawPaths := arg[table](args, 0)
	if len(rawPaths) == 0 {
		s.reply(c.source, session, nil, codef(CodeInvalidArgument, "io: fs.watch requires a non-empty list of paths"))
		return
	}
	var paths []string
	for i := int64(1); ; i++ {
		v, exists := rawPaths[i]
		if !exists {
			break
		}
		p, ok := v.(string)
		if !ok || p == "" {
			s.reply(c.source, session, nil, codef(CodeInvalidArgument, "io: fs.watch path #%d must be a non-empty string", i))
			return
		}
		paths = append(paths, p)
	}
	if len(paths) == 0 || len(paths) != len(rawPaths) {
		s.reply(c.source, session, nil, codef(CodeInvalidArgument, "io: fs.watch requires a list of non-empty path strings"))
		return
	}

	resolvedWorkspace := ""
	if c.Workspace != "" {
		if absWS, err := filepath.Abs(c.Workspace); err == nil {
			if evalWS, err := evalExistingSymlinks(absWS); err == nil {
				resolvedWorkspace = evalWS
			} else {
				resolvedWorkspace = absWS
			}
		}
	}
	resolvedHome := ""
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		if evalHome, err := evalExistingSymlinks(home); err == nil {
			resolvedHome = evalHome
		} else {
			resolvedHome = home
		}
	}

	targets := make([]*watchTarget, 0, len(paths))
	for _, orig := range paths {
		full, err := within(c.Workspace, orig)
		if err != nil {
			s.reply(c.source, session, nil, err)
			return
		}
		absPath, err := filepath.Abs(full)
		if err != nil {
			s.reply(c.source, session, nil, err)
			return
		}
		logical, err := evalParentSymlinks(absPath)
		if err != nil {
			s.reply(c.source, session, nil, err)
			return
		}
		resolved, err := evalExistingSymlinks(absPath)
		if err != nil {
			s.reply(c.source, session, nil, err)
			return
		}
		if c.grant != nil {
			if err := c.grant.Read(logical); err != nil {
				s.reply(c.source, session, nil, coded(CodeGrantDenied, err))
				return
			}
			if normWatchKey(resolved) != normWatchKey(logical) {
				if err := c.grant.Read(resolved); err != nil {
					s.reply(c.source, session, nil, coded(CodeGrantDenied, err))
					return
				}
			}
		}
		target := &watchTarget{
			orig:     orig,
			rawAbs:   absPath,
			logical:  logical,
			baseRoot: watchBaseRoot(logical, resolvedWorkspace, resolvedHome),
		}
		if normWatchKey(resolved) != normWatchKey(logical) {
			target.resolved = resolved
		}
		targets = append(targets, target)
	}

	fsw, err := fsnotify.NewWatcher()
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	w := &fileWatcher{
		fsw:         fsw,
		grant:       c.grant,
		workspace:   resolvedWorkspace,
		home:        resolvedHome,
		targets:     targets,
		watchedDirs: map[string]os.FileInfo{},
		stop:        make(chan struct{}),
		done:        make(chan struct{}),
	}
	_, errs := w.syncWatches(false)
	if len(errs) > 0 {
		_ = fsw.Close()
		s.reply(c.source, session, nil, errs[0].err)
		return
	}

	id := s.open(c, func() { s.runCleanup(w.close) })
	s.reply(c.source, session, []any{id}, nil)
	go w.loop(s, c.source, id)
}
