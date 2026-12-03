package hostio

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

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
	logical   string // target path with only baseRoot symlinks resolved (lexical beneath baseRoot)
	resolved  string // full canonical target when it differs from logical and is permitted
	baseRoot  string // canonical base root for logical
	denied    bool   // true while resolved path currently fails grant or symlink validation
	lastState watchFingerprint
}

type watchErr struct {
	orig string
	err  error
}

type fileWatcher struct {
	fsw            *fsnotify.Watcher
	grant          plugin.Grant
	workspace      string
	home           string
	targets        []*watchTarget
	watchedDirs    map[string]os.FileInfo
	targetIndex    map[string][]*watchTarget
	ancestorIndex  map[string]struct{}
	symlinkState   map[string]string // real symlink path -> Readlink target
	symlinkParents map[string]struct{}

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

// canonicalizeWatchTarget resolves symlinks only on the watch base root (for
// example macOS /var -> /private/var) while keeping all components beneath that
// base root lexical so symlink parents remain indexed in ancestorIndex.
func canonicalizeWatchTarget(rawAbs, rawWS, resolvedWS, rawHome, resolvedHome string) (logical, baseRoot string, err error) {
	rawBase := watchBaseRoot(rawAbs, rawWS, rawHome)
	var resolvedBase string
	switch {
	case rawWS != "" && normWatchKey(rawBase) == normWatchKey(rawWS) && resolvedWS != "":
		resolvedBase = resolvedWS
	case rawHome != "" && normWatchKey(rawBase) == normWatchKey(rawHome) && resolvedHome != "":
		resolvedBase = resolvedHome
	default:
		resolvedBase, err = evalExistingSymlinks(rawBase)
		if err != nil {
			return "", "", err
		}
	}
	rel, err := filepath.Rel(rawBase, rawAbs)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return filepath.Clean(rawAbs), resolvedBase, nil
	}
	return filepath.Clean(filepath.Join(resolvedBase, rel)), resolvedBase, nil
}

func statWatchTarget(t *watchTarget) watchFingerprint {
	if t.denied {
		return watchFingerprint{}
	}
	path := t.logical
	if t.resolved != "" {
		path = t.resolved
	}
	linfo, err := os.Lstat(path)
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
		fp.link, _ = os.Readlink(path)
	}
	if t.resolved != "" {
		fp.link = t.resolved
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

// buildWatchChain returns directories from the watch root down to filepath.Dir(p).
func buildWatchChain(p, baseRoot string) []string {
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
		}
	}
	dirs := make([]string, len(rev))
	for i := range rev {
		dirs[i] = rev[len(rev)-1-i]
	}
	return dirs
}

type desiredDir struct {
	info     os.FileInfo
	required bool
}

func addDesiredDir(wantDirs map[string]desiredDir, dir string, info os.FileInfo, required bool) {
	prev := wantDirs[dir]
	wantDirs[dir] = desiredDir{
		info:     info,
		required: prev.required || required,
	}
}

func addFallbackAncestor(wantDirs map[string]desiredDir, wantAncestors map[string]struct{}, start string) {
	cur := start
	for {
		wantAncestors[normWatchKey(cur)] = struct{}{}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		info, err := os.Stat(parent)
		if err == nil && info.IsDir() {
			addDesiredDir(wantDirs, parent, info, true)
			break
		}
		cur = parent
	}
}

// followOneSymlink resolves a symlink component inside cur and returns the next
// hop path with any trailing components preserved.
func followOneSymlink(symPath, fullPath string) (string, error) {
	link, err := os.Readlink(symPath)
	if err != nil {
		return "", err
	}
	if !filepath.IsAbs(link) {
		link = filepath.Join(filepath.Dir(symPath), link)
	}
	rel, err := filepath.Rel(symPath, fullPath)
	if err != nil || rel == "." {
		return filepath.Clean(link), nil
	}
	return filepath.Clean(filepath.Join(link, rel)), nil
}

// collectTargetWatches adds the safe watch directories, ancestor triggers, and
// target triggers for t across every symlink hop. If followAllowed is false
// (target currently fails grant), it registers only the symlink-free lexical
// prefix so recovery can be detected once the bad symlink is removed or fixed.
func (w *fileWatcher) collectTargetWatches(
	t *watchTarget,
	followAllowed bool,
	wantDirs map[string]desiredDir,
	wantAncestors map[string]struct{},
	wantTargets map[string][]*watchTarget,
	wantSymlinks map[string]string,
	wantSymParents map[string]struct{},
) {
	recordSymlink := func(sym string) {
		if link, err := os.Readlink(sym); err == nil {
			wantSymlinks[sym] = link
			wantSymParents[normWatchKey(filepath.Dir(sym))] = struct{}{}
		}
	}
	cur := t.logical
	seen := map[string]struct{}{}
	for hop := 0; hop <= maxWatchSymlinkHops; hop++ {
		ckey := normWatchKey(cur)
		if _, dup := seen[ckey]; dup {
			break
		}
		seen[ckey] = struct{}{}

		baseRoot := t.baseRoot
		if hop > 0 {
			baseRoot = watchBaseRoot(cur, w.workspace, w.home)
		}
		chain := buildWatchChain(cur, baseRoot)
		for _, d := range chain {
			wantAncestors[normWatchKey(d)] = struct{}{}
		}

		deepestIdx := -1
		infos := make([]os.FileInfo, len(chain))
		var symDir string
		for i, d := range chain {
			linfo, lerr := os.Lstat(d)
			if lerr != nil {
				break
			}
			// Stop before following any symlink beneath baseRoot so the symlink
			// itself stays indexed in wantAncestors and its destination is watched
			// explicitly on the next hop (only when grant-approved).
			if linfo.Mode()&os.ModeSymlink != 0 &&
				(hop > 0 || (withinWatchRoot(baseRoot, d) && normWatchKey(d) != normWatchKey(baseRoot))) {
				symDir = d
				recordSymlink(d)
				break
			}
			info, err := os.Stat(d)
			if err != nil || !info.IsDir() {
				break
			}
			infos[i] = info
			deepestIdx = i
		}
		if deepestIdx >= 0 {
			for i := 0; i <= deepestIdx; i++ {
				if infos[i] == nil {
					continue
				}
				addDesiredDir(wantDirs, chain[i], infos[i], i == deepestIdx)
			}
		} else {
			addFallbackAncestor(wantDirs, wantAncestors, chain[0])
		}

		if !followAllowed {
			// Keep t.logical in ancestorIndex so removing/fixing a denied leaf
			// symlink also triggers syncWatches.
			wantAncestors[normWatchKey(t.logical)] = struct{}{}
			if symDir == "" {
				if linfo, err := os.Lstat(t.logical); err == nil && linfo.Mode()&os.ModeSymlink != 0 {
					recordSymlink(t.logical)
				}
			}
			return
		}

		if symDir != "" {
			next, err := followOneSymlink(symDir, cur)
			if err != nil {
				return
			}
			// Canonicalize any OS-level prefix symlinks (e.g. /var -> /private/var)
			// on the hop destination's base root so fsnotify events match.
			nextBase := watchBaseRoot(next, w.workspace, w.home)
			if evalBase, err := evalExistingSymlinks(nextBase); err == nil {
				if rel, rerr := filepath.Rel(nextBase, next); rerr == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
					next = filepath.Clean(filepath.Join(evalBase, rel))
				}
			}
			cur = next
			continue
		}

		wantTargets[ckey] = append(wantTargets[ckey], t)
		if linfo, err := os.Lstat(cur); err == nil && linfo.Mode()&os.ModeSymlink != 0 {
			recordSymlink(cur)
			next, err := followOneSymlink(cur, cur)
			if err != nil {
				return
			}
			nextBase := watchBaseRoot(next, w.workspace, w.home)
			if evalBase, err := evalExistingSymlinks(nextBase); err == nil {
				if rel, rerr := filepath.Rel(nextBase, next); rerr == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
					next = filepath.Clean(filepath.Join(evalBase, rel))
				}
			}
			cur = next
			continue
		}
		return
	}
}

func (w *fileWatcher) symlinksChanged() bool {
	for sym, prevTarget := range w.symlinkState {
		linfo, err := os.Lstat(sym)
		if err != nil || linfo.Mode()&os.ModeSymlink == 0 {
			return true
		}
		curTarget, err := os.Readlink(sym)
		if err != nil || curTarget != prevTarget {
			return true
		}
	}
	return false
}

func (w *fileWatcher) syncWatches(emitDiff bool) ([]string, []watchErr) {
	var errs []watchErr
	for attempt := 0; attempt < maxWatchSyncRetries; attempt++ {
		wantDirs := map[string]desiredDir{}
		wantAncestors := map[string]struct{}{}
		wantTargets := map[string][]*watchTarget{}
		wantSymlinks := map[string]string{}
		wantSymParents := map[string]struct{}{}
		errs = nil

		for _, t := range w.targets {
			eval, evalErr := evalExistingSymlinks(t.logical)
			var denyErr error
			if evalErr != nil {
				denyErr = evalErr
			} else if w.grant != nil {
				if gerr := w.grant.Read(eval); gerr != nil {
					denyErr = coded(CodeGrantDenied, gerr)
				}
			}
			if denyErr != nil {
				wasDenied := t.denied
				t.denied = true
				t.resolved = ""
				t.lastState = watchFingerprint{}
				if !wasDenied || !emitDiff {
					errs = append(errs, watchErr{orig: t.orig, err: denyErr})
				}
				w.collectTargetWatches(t, false, wantDirs, wantAncestors, wantTargets, wantSymlinks, wantSymParents)
				continue
			}

			t.denied = false
			if normWatchKey(eval) != normWatchKey(t.logical) {
				t.resolved = eval
			} else {
				t.resolved = ""
			}
			w.collectTargetWatches(t, true, wantDirs, wantAncestors, wantTargets, wantSymlinks, wantSymParents)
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
		w.symlinkState = wantSymlinks
		w.symlinkParents = wantSymParents
		if !vanished {
			break
		}
	}

	var changed []string
	if emitDiff {
		for _, t := range w.targets {
			if t.denied {
				continue
			}
			now := statWatchTarget(t)
			if watchFingerprintChanged(t.lastState, now) {
				t.lastState = now
				changed = append(changed, t.orig)
			}
		}
	} else {
		for _, t := range w.targets {
			t.lastState = statWatchTarget(t)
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
	// On macOS kqueue, fsnotify opens watched directory entries without O_SYMLINK,
	// so unlinking or atomically overwriting a symlink inside a watched directory
	// may not emit an event for the symlink's name. Keep a lightweight check active
	// ONLY on darwin while at least one watched target traverses a symlink.
	var darwinTicker *time.Ticker
	var darwinTick <-chan time.Time
	updateDarwinTicker := func() {
		if runtime.GOOS != "darwin" {
			return
		}
		if len(w.symlinkState) > 0 {
			if darwinTicker == nil {
				darwinTicker = time.NewTicker(50 * time.Millisecond)
				darwinTick = darwinTicker.C
			}
		} else if darwinTicker != nil {
			darwinTicker.Stop()
			darwinTicker = nil
			darwinTick = nil
		}
	}
	updateDarwinTicker()
	defer func() {
		if darwinTicker != nil {
			darwinTicker.Stop()
		}
	}()

	for {
		select {
		case <-w.stop:
			return
		case <-darwinTick:
			if w.symlinksChanged() {
				changed, errs := w.syncWatches(true)
				emitSync(changed, errs, map[string]struct{}{})
				updateDarwinTicker()
			}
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
			resynced := false
			if targets := w.targetIndex[key]; len(targets) > 0 {
				needResync := false
				for _, t := range targets {
					if t.resolved != "" && key == normWatchKey(t.logical) {
						needResync = true
						break
					}
					if linfo, err := os.Lstat(t.logical); err == nil && linfo.Mode()&os.ModeSymlink != 0 {
						needResync = true
						break
					}
					if t.resolved != "" {
						if linfo, err := os.Lstat(t.resolved); err == nil && linfo.Mode()&os.ModeSymlink != 0 {
							needResync = true
							break
						}
					}
				}
				if needResync {
					changed, errs := w.syncWatches(true)
					emitSync(changed, errs, emitted)
					updateDarwinTicker()
					resynced = true
				} else {
					for _, t := range targets {
						if t.denied {
							continue
						}
						t.lastState = statWatchTarget(t)
						if _, dup := emitted[t.orig]; !dup {
							emitted[t.orig] = struct{}{}
							s.event(owner, id, "event", t.orig, "change")
						}
					}
				}
			}
			if !resynced {
				_, isAnc := w.ancestorIndex[key]
				_, inSymParent := w.symlinkParents[normWatchKey(filepath.Dir(ev.Name))]
				if isAnc || (inSymParent && w.symlinksChanged()) {
					changed, errs := w.syncWatches(true)
					emitSync(changed, errs, emitted)
					updateDarwinTicker()
				}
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
				updateDarwinTicker()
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

	rawWorkspace := ""
	resolvedWorkspace := ""
	if c.Workspace != "" {
		if absWS, err := filepath.Abs(c.Workspace); err == nil {
			rawWorkspace = filepath.Clean(absWS)
			if evalWS, err := evalExistingSymlinks(rawWorkspace); err == nil {
				resolvedWorkspace = evalWS
			} else {
				resolvedWorkspace = rawWorkspace
			}
		}
	}
	rawHome := ""
	resolvedHome := ""
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		rawHome = filepath.Clean(home)
		if evalHome, err := evalExistingSymlinks(rawHome); err == nil {
			resolvedHome = evalHome
		} else {
			resolvedHome = rawHome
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
		logical, baseRoot, err := canonicalizeWatchTarget(absPath, rawWorkspace, resolvedWorkspace, rawHome, resolvedHome)
		if err != nil {
			s.reply(c.source, session, nil, err)
			return
		}
		resolved, err := evalExistingSymlinks(logical)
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
			logical:  logical,
			baseRoot: baseRoot,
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
