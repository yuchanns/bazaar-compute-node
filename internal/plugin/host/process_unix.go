//go:build unix

package host

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const procTreeEnvKey = "BCN_PROC_TREE"

type processTreeHandle struct {
	pgid int
	tag  string

	mu          sync.Mutex
	snappedPIDs map[int]struct{}
}

func (h *processTreeHandle) Close() {}

// SnapshotDescendants captures all live non-zombie recursive descendants of the root process
// plus environment-tagged processes before shutdown/closeStdin so children that detach or get
// reparented after parent exit remain tracked for cleanup (0.3 parity F105).
func (h *processTreeHandle) SnapshotDescendants() int {
	if h == nil || (h.pgid <= 0 && h.tag == "") {
		return 0
	}
	selfPID := os.Getpid()
	found := make(map[int]struct{})
	if h.pgid > 0 {
		for _, pid := range snapshotAllDescendants(h.pgid) {
			if pid > 0 && pid != selfPID {
				found[pid] = struct{}{}
			}
		}
	}
	if h.tag != "" {
		for _, pid := range findTaggedProcesses(h.tag) {
			if pid > 0 && pid != selfPID {
				found[pid] = struct{}{}
			}
		}
	}
	h.mu.Lock()
	if h.snappedPIDs == nil {
		h.snappedPIDs = make(map[int]struct{}, len(found))
	}
	for pid := range found {
		h.snappedPIDs[pid] = struct{}{}
	}
	total := len(h.snappedPIDs)
	h.mu.Unlock()
	return total
}

func (h *processTreeHandle) snappedList() []int {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.snappedPIDs) == 0 {
		return nil
	}
	out := make([]int, 0, len(h.snappedPIDs))
	for pid := range h.snappedPIDs {
		out = append(out, pid)
	}
	return out
}

func newProcTreeTag() string {
	var b [12]byte
	if _, err := rand.Read(b[:]); err == nil {
		return hex.EncodeToString(b[:])
	}
	return strconv.FormatInt(time.Now().UnixNano(), 16)
}

func buildExecCommand(binaryPath string, args []string) *exec.Cmd {
	return exec.Command(binaryPath, args...)
}

func configureProcessTree(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Setpgid: true,
	}
	env := cmd.Env
	if env == nil {
		env = os.Environ()
	}
	prefix := procTreeEnvKey + "="
	filtered := make([]string, 0, len(env)+1)
	for _, kv := range env {
		if !strings.HasPrefix(kv, prefix) {
			filtered = append(filtered, kv)
		}
	}
	filtered = append(filtered, prefix+newProcTreeTag())
	cmd.Env = filtered
}

func extractProcTreeTag(env []string) string {
	prefix := procTreeEnvKey + "="
	for _, kv := range env {
		if strings.HasPrefix(kv, prefix) {
			return strings.TrimPrefix(kv, prefix)
		}
	}
	return ""
}

func afterProcessStart(cmd *exec.Cmd) (*processTreeHandle, error) {
	if cmd.Process == nil {
		return nil, errors.New("process not started")
	}
	return &processTreeHandle{
		pgid: cmd.Process.Pid,
		tag:  extractProcTreeTag(cmd.Env),
	}, nil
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
	tag := ""
	if h != nil {
		pgid = h.pgid
		tag = h.tag
	}
	if pgid <= 0 && cmd != nil && cmd.Process != nil {
		pgid = cmd.Process.Pid
	}
	if tag == "" && cmd != nil {
		tag = extractProcTreeTag(cmd.Env)
	}
	if pgid <= 0 && tag == "" {
		return nil
	}

	// Collect previously snapshotted descendants (F105), live recursive descendants
	// (catches children that cleared their env while parent is alive), and environment-tagged
	// processes (catches setpgid/setsid children even after the parent has exited and the
	// child was reparented to PID 1).
	var extraPIDs []int
	if sig == syscall.SIGKILL || sig == syscall.SIGTERM {
		seen := make(map[int]struct{})
		selfPID := os.Getpid()
		for _, pid := range h.snappedList() {
			if pid > 0 && pid != selfPID {
				seen[pid] = struct{}{}
			}
		}
		for _, pid := range snapshotAllDescendants(pgid) {
			if pid > 0 && pid != selfPID {
				seen[pid] = struct{}{}
			}
		}
		for _, pid := range findTaggedProcesses(tag) {
			if pid > 0 && pid != selfPID {
				seen[pid] = struct{}{}
			}
		}
		extraPIDs = make([]int, 0, len(seen))
		for pid := range seen {
			extraPIDs = append(extraPIDs, pid)
		}
		slices.Sort(extraPIDs)
	}

	var err error
	if pgid > 0 {
		err = syscall.Kill(-pgid, sig)
	}
	selfPgrp := syscall.Getpgrp()
	for _, pid := range extraPIDs {
		if targetPgrp, pErr := syscall.Getpgid(pid); pErr == nil && targetPgrp == pid && targetPgrp != selfPgrp {
			_ = syscall.Kill(-targetPgrp, sig)
		}
		_ = syscall.Kill(pid, sig)
	}
	if errors.Is(err, syscall.ESRCH) || errors.Is(err, syscall.EPERM) {
		return nil
	}
	return err
}

func findTaggedProcesses(tag string) []int {
	if tag == "" {
		return nil
	}
	if runtime.GOOS == "linux" {
		return findTaggedProcessesProcFS(tag)
	}
	return findTaggedProcessesPS(tag)
}

func findTaggedProcessesProcFS(tag string) []int {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil
	}
	needle := []byte(procTreeEnvKey + "=" + tag)
	selfPID := os.Getpid()
	var pids []int
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		pid, err := strconv.Atoi(entry.Name())
		if err != nil || pid <= 0 || pid == selfPID {
			continue
		}
		data, err := os.ReadFile(filepath.Join("/proc", entry.Name(), "environ"))
		if err != nil || len(data) == 0 {
			continue
		}
		for item := range bytes.SplitSeq(data, []byte{0}) {
			if bytes.Equal(item, needle) {
				pids = append(pids, pid)
				break
			}
		}
	}
	return pids
}

func findTaggedProcessesPS(tag string) []int {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "ps", "-axww", "-E", "-o", "pid=,command=").Output()
	if err != nil {
		return nil
	}
	needle := procTreeEnvKey + "=" + tag
	selfPID := os.Getpid()
	var pids []int
	for line := range strings.SplitSeq(string(out), "\n") {
		if !strings.Contains(line, needle) {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		pid, err := strconv.Atoi(fields[0])
		if err != nil || pid <= 0 || pid == selfPID {
			continue
		}
		// Match exact whitespace-delimited env assignment (avoids matching our own ps command).
		if slices.Contains(fields[1:], needle) {
			pids = append(pids, pid)
		}
	}
	return pids
}

func snapshotAllDescendants(rootPID int) []int {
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
	var descendants []int
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, ch := range rows[cur] {
			if visited[ch.pid] {
				continue
			}
			visited[ch.pid] = true
			if !strings.ContainsRune(ch.stat, 'Z') {
				descendants = append(descendants, ch.pid)
			}
			queue = append(queue, ch.pid)
		}
	}
	return descendants
}

type unixProcRow struct {
	pid  int
	pgid int
	stat string
	args string
}

func listUnixProcessChildren(ctx context.Context) map[int][]unixProcRow {
	out, err := exec.CommandContext(ctx, "ps", "-eo", "pid=,ppid=,pgid=,stat=,args=").Output()
	if err != nil {
		return nil
	}
	childrenByPPID := make(map[int][]unixProcRow)
	for line := range strings.SplitSeq(string(out), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		fields := strings.Fields(trimmed)
		if len(fields) < 4 {
			continue
		}
		pid, err1 := strconv.Atoi(fields[0])
		ppid, err2 := strconv.Atoi(fields[1])
		pgid, err3 := strconv.Atoi(fields[2])
		if err1 != nil || err2 != nil || err3 != nil || pid <= 0 {
			continue
		}
		cmdArgs := ""
		if len(fields) > 4 {
			cmdArgs = strings.Join(fields[4:], " ")
		}
		childrenByPPID[ppid] = append(childrenByPPID[ppid], unixProcRow{
			pid:  pid,
			pgid: pgid,
			stat: fields[3],
			args: cmdArgs,
		})
	}
	return childrenByPPID
}

func isUnixACPWorker(args string) bool {
	fields := strings.Fields(args)
	return len(fields) >= 3 && fields[1] == "acp" && fields[2] == "--worker"
}

// hasDetachedChildren reports whether any live non-zombie direct child of rootPID (or direct
// child of an `acp --worker` child, matching 0.3 contrib-antigravity/transport.py:39-58) is
// running in a separate process group (pgid != rootPID). Limiting traversal to direct worker
// children prevents detached grandchildren spawned by stdio MCP servers from blocking idle_timeout.
func hasDetachedChildren(ctx context.Context, rootPID int, _ []string) bool {
	if rootPID <= 0 {
		return false
	}
	qctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	childrenByPPID := listUnixProcessChildren(qctx)
	if len(childrenByPPID) == 0 {
		return false
	}
	direct := childrenByPPID[rootPID]
	var workers []unixProcRow
	for _, ch := range direct {
		if !strings.ContainsRune(ch.stat, 'Z') && isUnixACPWorker(ch.args) {
			workers = append(workers, ch)
		}
	}
	if len(workers) > 0 {
		for _, w := range workers {
			for _, child := range childrenByPPID[w.pid] {
				if !strings.ContainsRune(child.stat, 'Z') && child.pgid != rootPID {
					return true
				}
			}
		}
		return false
	}
	for _, ch := range direct {
		if !strings.ContainsRune(ch.stat, 'Z') && ch.pgid != rootPID {
			return true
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

func beginPipeWriteInterrupt(ctx context.Context, f *os.File) func() {
	if f == nil {
		return func() {}
	}
	_ = f.SetWriteDeadline(time.Time{})
	if ctx == nil {
		return func() {}
	}
	var mu sync.Mutex
	done := false
	stop := context.AfterFunc(ctx, func() {
		mu.Lock()
		if !done {
			_ = f.SetWriteDeadline(time.Now())
		}
		mu.Unlock()
	})
	return func() {
		stop()
		mu.Lock()
		done = true
		_ = f.SetWriteDeadline(time.Time{})
		mu.Unlock()
	}
}
