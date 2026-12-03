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

type watchTarget struct {
	orig     string
	path     string // resolved target path
	watchDir string // parent dir or deepest existing ancestor currently watched
	nextPart string // immediate missing dir beneath watchDir (empty when parent exists)
	exists   bool
	denied   bool
}

type fileWatcher struct {
	fsw       *fsnotify.Watcher
	grant     plugin.Grant
	targets   []*watchTarget
	dirCounts map[string]int
	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
}

func sameWatchPath(a, b string) bool {
	ca, cb := filepath.Clean(a), filepath.Clean(b)
	if runtime.GOOS == "windows" {
		return strings.EqualFold(ca, cb)
	}
	return ca == cb
}

func evalExisting(path string) (string, error) {
	cur := filepath.Clean(path)
	var tail []string
	for {
		if _, err := os.Lstat(cur); err == nil {
			resolved, err := filepath.EvalSymlinks(cur)
			if err != nil {
				return "", err
			}
			for i := len(tail) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, tail[i])
			}
			return filepath.Clean(resolved), nil
		} else if !errors.Is(err, fs.ErrNotExist) {
			return "", err
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return cur, nil
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}

func deepestExistingDir(dir string) (watchDir, nextMissing string) {
	cur := filepath.Clean(dir)
	for {
		if info, err := os.Stat(cur); err == nil && info.IsDir() {
			return cur, nextMissing
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return cur, nextMissing
		}
		nextMissing = cur
		cur = parent
	}
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func (w *fileWatcher) syncWatches(emitDiff bool) (changed []string, errs []error) {
	wantDirs := map[string]int{}
	for _, t := range w.targets {
		resolved, err := evalExisting(t.path)
		if err == nil && w.grant != nil {
			if gerr := w.grant.Read(resolved); gerr != nil {
				err = coded(CodeGrantDenied, gerr)
			}
		}
		if err != nil {
			if !t.denied || !emitDiff {
				errs = append(errs, err)
			}
			t.denied = true
			t.exists = false
			t.watchDir, t.nextPart = "", ""
			continue
		}
		t.denied = false
		t.path = resolved
		t.watchDir, t.nextPart = deepestExistingDir(filepath.Dir(t.path))
		wantDirs[t.watchDir]++
	}

	for dir := range w.dirCounts {
		if wantDirs[dir] == 0 {
			_ = w.fsw.Remove(dir)
			delete(w.dirCounts, dir)
		}
	}
	for dir, count := range wantDirs {
		if w.dirCounts[dir] == 0 {
			if err := w.fsw.Add(dir); err != nil {
				errs = append(errs, err)
				continue
			}
		}
		w.dirCounts[dir] = count
	}

	for _, t := range w.targets {
		if t.denied {
			continue
		}
		now := fileExists(t.path)
		if emitDiff && now != t.exists {
			changed = append(changed, t.orig)
		}
		t.exists = now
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
	defer func() { _ = w.fsw.Close() }()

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
			resync := false
			for _, t := range w.targets {
				if t.denied {
					continue
				}
				if sameWatchPath(ev.Name, t.path) {
					t.exists = fileExists(t.path)
					s.event(owner, id, "event", t.orig, "change")
				} else if t.nextPart != "" && sameWatchPath(ev.Name, t.nextPart) {
					resync = true
				} else if sameWatchPath(ev.Name, t.watchDir) {
					_ = w.fsw.Remove(t.watchDir)
					delete(w.dirCounts, t.watchDir)
					resync = true
				}
			}
			if resync {
				changed, errs := w.syncWatches(true)
				for _, orig := range changed {
					s.event(owner, id, "event", orig, "change")
				}
				for _, err := range errs {
					s.event(owner, id, "event", "", "error", err.Error())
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
		}
	}
}

func (s *service) watch(c caller, session int32, args []any) {
	rawPaths := arg[table](args, 0)
	if len(rawPaths) == 0 {
		s.reply(c.source, session, nil, codef(CodeInvalidArgument, "io: fs.watch requires a non-empty list of paths"))
		return
	}
	var paths []string
	for i := int64(1); ; i++ {
		v, ok := rawPaths[i]
		if !ok {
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

	targets := make([]*watchTarget, 0, len(paths))
	for _, orig := range paths {
		full, err := within(c.Workspace, orig)
		if err != nil {
			s.reply(c.source, session, nil, err)
			return
		}
		abs, err := filepath.Abs(full)
		if err != nil {
			s.reply(c.source, session, nil, err)
			return
		}
		resolved, err := evalExisting(abs)
		if err != nil {
			s.reply(c.source, session, nil, err)
			return
		}
		if c.grant != nil {
			if err := c.grant.Read(resolved); err != nil {
				s.reply(c.source, session, nil, coded(CodeGrantDenied, err))
				return
			}
		}
		targets = append(targets, &watchTarget{orig: orig, path: resolved})
	}

	fsw, err := fsnotify.NewWatcher()
	if err != nil {
		s.reply(c.source, session, nil, err)
		return
	}
	w := &fileWatcher{
		fsw:       fsw,
		grant:     c.grant,
		targets:   targets,
		dirCounts: map[string]int{},
		stop:      make(chan struct{}),
		done:      make(chan struct{}),
	}
	if _, errs := w.syncWatches(false); len(errs) > 0 {
		_ = fsw.Close()
		s.reply(c.source, session, nil, errs[0])
		return
	}
	id := s.open(c, func() { s.runCleanup(w.close) })
	s.reply(c.source, session, []any{id}, nil)
	go w.loop(s, c.source, id)
}
