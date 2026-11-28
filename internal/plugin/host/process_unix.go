//go:build unix

package host

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type processTreeHandle struct {
	pgid int
}

func (h *processTreeHandle) Close() {}

func configureProcessTree(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Setpgid: true,
	}
}

func afterProcessStart(cmd *exec.Cmd) (*processTreeHandle, error) {
	if cmd.Process == nil {
		return nil, errors.New("process not started")
	}
	return &processTreeHandle{pgid: cmd.Process.Pid}, nil
}

func signalProcessTree(cmd *exec.Cmd, h *processTreeHandle, sigName string) error {
	var sig syscall.Signal
	switch strings.ToUpper(strings.TrimSpace(sigName)) {
	case "SIGINT", "INT":
		sig = syscall.SIGINT
	case "SIGTERM", "TERM", "":
		sig = syscall.SIGTERM
	case "SIGKILL", "KILL":
		sig = syscall.SIGKILL
	case "SIGHUP", "HUP":
		sig = syscall.SIGHUP
	default:
		return fmt.Errorf("host.process: unsupported signal %q", sigName)
	}

	pgid := 0
	if h != nil && h.pgid > 0 {
		pgid = h.pgid
	} else if cmd != nil && cmd.Process != nil {
		pgid = cmd.Process.Pid
	}
	if pgid <= 0 {
		return nil
	}
	// Snapshot recursive descendants BEFORE signalling the process group so descendants
	// that created their own process group/session (setpgid/setsid) are also cleaned up,
	// matching 0.3 psutil.children(recursive=True) teardown semantics.
	var detachedPIDs []int
	if sig == syscall.SIGKILL || sig == syscall.SIGTERM {
		detachedPIDs = snapshotDetachedDescendants(pgid)
	}
	err := syscall.Kill(-pgid, sig)
	for _, pid := range detachedPIDs {
		_ = syscall.Kill(pid, sig)
	}
	if errors.Is(err, syscall.ESRCH) || errors.Is(err, syscall.EPERM) {
		return nil
	}
	return err
}

func snapshotDetachedDescendants(rootPID int) []int {
	if rootPID <= 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	rows := listUnixProcessChildren(ctx)
	if len(rows) == 0 {
		return nil
	}
	queue := []int{rootPID}
	visited := map[int]bool{rootPID: true}
	var detached []int
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, ch := range rows[cur] {
			if visited[ch.pid] {
				continue
			}
			visited[ch.pid] = true
			if !strings.ContainsRune(ch.stat, 'Z') && ch.pgid != rootPID {
				detached = append(detached, ch.pid)
			}
			queue = append(queue, ch.pid)
		}
	}
	return detached
}

type unixProcRow struct {
	pid  int
	pgid int
	stat string
}

func listUnixProcessChildren(ctx context.Context) map[int][]unixProcRow {
	out, err := exec.CommandContext(ctx, "ps", "-eo", "pid=,ppid=,pgid=,stat=").Output()
	if err != nil {
		return nil
	}
	childrenByPPID := make(map[int][]unixProcRow)
	for line := range strings.SplitSeq(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 4 {
			continue
		}
		pid, err1 := strconv.Atoi(fields[0])
		ppid, err2 := strconv.Atoi(fields[1])
		pgid, err3 := strconv.Atoi(fields[2])
		if err1 != nil || err2 != nil || err3 != nil || pid <= 0 {
			continue
		}
		childrenByPPID[ppid] = append(childrenByPPID[ppid], unixProcRow{
			pid:  pid,
			pgid: pgid,
			stat: fields[3],
		})
	}
	return childrenByPPID
}

// hasDetachedChildren reports whether any live non-zombie descendant of rootPID is running
// in a separate process group (pgid != rootPID), such as background shell commands spawned
// by a harness worker.
func hasDetachedChildren(ctx context.Context, rootPID int) bool {
	if rootPID <= 0 {
		return false
	}
	qctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	childrenByPPID := listUnixProcessChildren(qctx)
	if len(childrenByPPID) == 0 {
		return false
	}
	queue := []int{rootPID}
	visited := map[int]bool{rootPID: true}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, ch := range childrenByPPID[cur] {
			if visited[ch.pid] {
				continue
			}
			visited[ch.pid] = true
			if !strings.ContainsRune(ch.stat, 'Z') && ch.pgid != rootPID {
				return true
			}
			queue = append(queue, ch.pid)
		}
	}
	return false
}

func exitSignalName(exitErr *exec.ExitError) string {
	if ws, ok := exitErr.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return ws.Signal().String()
	}
	return ""
}
