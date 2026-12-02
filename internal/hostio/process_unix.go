//go:build !windows

package hostio

import (
	"crypto/rand"
	"encoding/hex"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"syscall"

	"github.com/shirou/gopsutil/v4/process"
)

const processTreeEnvKey = "BCN_PROCESS_TREE"

// tree owns the child's process group and any descendants that moved into
// separate process groups or sessions (for example, background commands started
// with setsid/setpgid).
type tree struct {
	pgid   int
	rootCT int64
	marker string

	mu       sync.Mutex
	captured map[int32]int64 // pid -> createTime (ms)
	order    []int32         // insertion order (parent before child)
	done     bool
}

func group(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	var raw [16]byte
	_, _ = rand.Read(raw[:])
	entry := processTreeEnvKey + "=" + hex.EncodeToString(raw[:])
	prefix := processTreeEnvKey + "="
	env := make([]string, 0, len(cmd.Env)+1)
	for _, kv := range cmd.Env {
		if !strings.HasPrefix(kv, prefix) {
			env = append(env, kv)
		}
	}
	cmd.Env = append(env, entry)
}

func adopt(cmd *exec.Cmd) (*tree, error) {
	marker := ""
	prefix := processTreeEnvKey + "="
	for _, kv := range cmd.Env {
		if strings.HasPrefix(kv, prefix) {
			marker = kv
			break
		}
	}
	var rootCT int64
	if p, err := process.NewProcess(int32(cmd.Process.Pid)); err == nil {
		if ct, err := p.CreateTime(); err == nil {
			rootCT = ct
		}
	}
	return &tree{
		pgid:     cmd.Process.Pid,
		rootCT:   rootCT,
		marker:   marker,
		captured: make(map[int32]int64),
	}, nil
}

// snapshot captures live descendants before closing stdin can let the root
// exit and reparent detached children to PID 1.
func (t *tree) snapshot() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.done {
		return
	}
	t.collectLocked(false)
}

func (t *tree) terminate(final bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.done {
		return
	}
	rootReused := t.collectLocked(true)

	ownPGID, _ := syscall.Getpgid(0)
	if t.pgid > 0 && t.pgid != ownPGID && !rootReused {
		_ = syscall.Kill(-t.pgid, syscall.SIGKILL)
	}

	// Kill descendants leaves-first after verifying CreateTime so a recycled PID
	// is never signaled.
	for i := len(t.order) - 1; i >= 0; i-- {
		pid := t.order[i]
		savedCT, ok := t.captured[pid]
		if !ok {
			continue
		}
		p, err := process.NewProcess(pid)
		if err != nil {
			continue
		}
		ct, err := p.CreateTime()
		if err != nil || ct != savedCT {
			continue
		}
		if pgid, err := syscall.Getpgid(int(pid)); err == nil && pgid == int(pid) && pgid != t.pgid && pgid != ownPGID {
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
		}
		_ = p.Kill()
	}

	if final {
		t.done = true
	}
}

func (t *tree) collectLocked(includeMarker bool) (rootReused bool) {
	procs, err := process.Processes()
	if err != nil {
		return false
	}
	selfPID := int32(os.Getpid())
	byPID := make(map[int32]*process.Process, len(procs))
	children := make(map[int32][]*process.Process, len(procs))
	for _, p := range procs {
		if p.Pid <= 1 || p.Pid == selfPID {
			continue
		}
		byPID[p.Pid] = p
		if ppid, err := p.Ppid(); err == nil && ppid > 0 {
			children[ppid] = append(children[ppid], p)
		}
	}

	// Verify the live process at t.pgid against rootCT on every path so a
	// recycled PID is never walked or signaled even if Wait already reaped root.
	rootMatched := false
	if t.pgid > 0 {
		if p, ok := byPID[int32(t.pgid)]; ok {
			if t.rootCT != 0 {
				if ct, err := p.CreateTime(); err == nil && ct == t.rootCT {
					rootMatched = true
				} else {
					rootReused = true
				}
			} else {
				rootReused = true
			}
		}
	}

	var queue []int32
	queued := make(map[int32]bool)
	enqueue := func(pid int32) {
		if pid <= 1 || pid == selfPID || queued[pid] {
			return
		}
		queued[pid] = true
		queue = append(queue, pid)
	}

	// Seed from the verified root process and any previously snapshotted
	// descendants whose CreateTime still matches.
	if rootMatched {
		enqueue(int32(t.pgid))
	}
	for pid, ct := range t.captured {
		p, ok := byPID[pid]
		if !ok {
			continue
		}
		if currentCT, err := p.CreateTime(); err == nil && currentCT == ct {
			enqueue(pid)
		}
	}

	// Also seed detached/reparented descendants carrying this tree's env marker
	// (covering the case where the root exited on its own before snapshot/kill).
	if includeMarker && t.marker != "" {
		for _, p := range procs {
			if p.Pid <= 1 || p.Pid == selfPID || queued[p.Pid] {
				continue
			}
			env, err := p.Environ()
			if err != nil {
				continue
			}
			if slices.Contains(env, t.marker) {
				enqueue(p.Pid)
			}
		}
	}

	for head := 0; head < len(queue); head++ {
		pid := queue[head]
		if p, ok := byPID[pid]; ok && pid != int32(t.pgid) {
			if _, seen := t.captured[pid]; !seen {
				if ct, err := p.CreateTime(); err == nil {
					t.captured[pid] = ct
					t.order = append(t.order, pid)
				}
			}
		}
		for _, child := range children[pid] {
			enqueue(child.Pid)
		}
	}
	return rootReused
}
