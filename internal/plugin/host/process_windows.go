//go:build windows

package host

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

type processTreeHandle struct {
	mu          sync.Mutex
	job         windows.Handle
	rootPID     uint32
	snappedPIDs map[uint32]struct{}
}

func (h *processTreeHandle) Close() {
	if h == nil {
		return
	}
	h.mu.Lock()
	job := h.job
	h.job = 0
	h.mu.Unlock()
	if job != 0 {
		_ = windows.CloseHandle(job)
	}
}

// SnapshotDescendants records live recursive descendants on Windows in addition to the
// Job Object so any process that broke away from the job remains tracked for cleanup (F105).
func (h *processTreeHandle) SnapshotDescendants() int {
	if h == nil || h.rootPID == 0 {
		return 0
	}
	snap, err := windows.CreateToolhelp32Snapshot(windows.TH32CS_SNAPPROCESS, 0)
	if err != nil {
		return 0
	}
	defer windows.CloseHandle(snap)

	var entry windows.ProcessEntry32
	entry.Size = uint32(unsafe.Sizeof(entry))
	if err := windows.Process32First(snap, &entry); err != nil {
		return 0
	}
	children := make(map[uint32][]uint32)
	for {
		if entry.ProcessID != 0 && entry.ProcessID != entry.ParentProcessID {
			children[entry.ParentProcessID] = append(children[entry.ParentProcessID], entry.ProcessID)
		}
		if err := windows.Process32Next(snap, &entry); err != nil {
			break
		}
	}
	selfPID := uint32(os.Getpid())
	queue := []uint32{h.rootPID}
	visited := map[uint32]bool{h.rootPID: true}
	var found []uint32
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, ch := range children[cur] {
			if visited[ch] {
				continue
			}
			visited[ch] = true
			if ch != selfPID {
				found = append(found, ch)
			}
			queue = append(queue, ch)
		}
	}
	h.mu.Lock()
	if h.snappedPIDs == nil {
		h.snappedPIDs = make(map[uint32]struct{}, len(found))
	}
	for _, pid := range found {
		h.snappedPIDs[pid] = struct{}{}
	}
	total := len(h.snappedPIDs)
	h.mu.Unlock()
	return total
}

func buildExecCommand(binaryPath string, args []string) *exec.Cmd {
	lower := strings.ToLower(strings.TrimSpace(binaryPath))
	switch {
	case strings.HasSuffix(lower, ".ps1"):
		psArgs := make([]string, 0, len(args)+6)
		psArgs = append(psArgs, "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-File", binaryPath)
		psArgs = append(psArgs, args...)
		return exec.Command("powershell.exe", psArgs...)
	case strings.HasSuffix(lower, ".cmd"), strings.HasSuffix(lower, ".bat"):
		comspec := strings.TrimSpace(os.Getenv("ComSpec"))
		if comspec == "" {
			comspec = "cmd.exe"
		}
		cmdArgs := make([]string, 0, len(args)+3)
		cmdArgs = append(cmdArgs, "/d", "/c", binaryPath)
		cmdArgs = append(cmdArgs, args...)
		return exec.Command(comspec, cmdArgs...)
	default:
		return exec.Command(binaryPath, args...)
	}
}

func configureProcessTree(cmd *exec.Cmd) {
	// Start the process suspended so we can assign it to the Job Object BEFORE any
	// user code runs or spawns child processes that could otherwise escape job membership.
	cmd.SysProcAttr = &windows.SysProcAttr{
		CreationFlags: windows.CREATE_NEW_PROCESS_GROUP | windows.CREATE_SUSPENDED,
	}
}

func afterProcessStart(cmd *exec.Cmd) (*processTreeHandle, error) {
	if cmd.Process == nil {
		return nil, errors.New("process not started")
	}
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return nil, err
	}
	info := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{
		BasicLimitInformation: windows.JOBOBJECT_BASIC_LIMIT_INFORMATION{
			LimitFlags: windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
		},
	}
	if _, err := windows.SetInformationJobObject(
		job,
		windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&info)),
		uint32(unsafe.Sizeof(info)),
	); err != nil {
		_ = windows.CloseHandle(job)
		return nil, err
	}
	pid := uint32(cmd.Process.Pid)
	procHandle, err := windows.OpenProcess(windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE, false, pid)
	if err != nil {
		_ = windows.CloseHandle(job)
		return nil, err
	}
	assignErr := windows.AssignProcessToJobObject(job, procHandle)
	_ = windows.CloseHandle(procHandle)
	if assignErr != nil {
		_ = windows.CloseHandle(job)
		return nil, assignErr
	}
	if err := resumeProcessThreads(pid); err != nil {
		_ = windows.TerminateJobObject(job, 1)
		_ = windows.CloseHandle(job)
		return nil, err
	}
	return &processTreeHandle{job: job, rootPID: pid}, nil
}

func resumeProcessThreads(pid uint32) error {
	snap, err := windows.CreateToolhelp32Snapshot(windows.TH32CS_SNAPTHREAD, 0)
	if err != nil {
		return err
	}
	defer windows.CloseHandle(snap)

	var entry windows.ThreadEntry32
	entry.Size = uint32(unsafe.Sizeof(entry))
	if err := windows.Thread32First(snap, &entry); err != nil {
		return err
	}
	resumed := 0
	for {
		if entry.OwnerProcessID == pid {
			th, err := windows.OpenThread(windows.THREAD_SUSPEND_RESUME, false, entry.ThreadID)
			if err != nil {
				return err
			}
			_, resumeErr := windows.ResumeThread(th)
			_ = windows.CloseHandle(th)
			if resumeErr != nil {
				return resumeErr
			}
			resumed++
		}
		if err := windows.Thread32Next(snap, &entry); err != nil {
			break
		}
	}
	if resumed == 0 {
		return errors.New("windows: failed to locate suspended primary thread")
	}
	return nil
}

func signalProcessTree(cmd *exec.Cmd, h *processTreeHandle, sigName string) error {
	exitCode := uint32(1)
	if strings.EqualFold(sigName, "SIGKILL") || strings.EqualFold(sigName, "KILL") {
		exitCode = 137
	}
	var snapped []uint32
	if h != nil {
		h.mu.Lock()
		job := h.job
		for pid := range h.snappedPIDs {
			snapped = append(snapped, pid)
		}
		h.mu.Unlock()
		var jobErr error
		if job != 0 {
			err := windows.TerminateJobObject(job, exitCode)
			if err != nil && !errors.Is(err, windows.ERROR_ACCESS_DENIED) {
				jobErr = err
			}
		}
		for _, pid := range snapped {
			if ph, err := windows.OpenProcess(windows.PROCESS_TERMINATE, false, pid); err == nil {
				_ = windows.TerminateProcess(ph, exitCode)
				_ = windows.CloseHandle(ph)
			}
		}
		if job != 0 {
			return jobErr
		}
	}
	if cmd != nil && cmd.Process != nil {
		return cmd.Process.Kill()
	}
	return nil
}

func exitSignalName(_ *exec.ExitError) string {
	return ""
}

const windowsACPCommandPrefix = "try { $OutputEncoding = [System.Text.UTF8Encoding]::new($false); [Console]::OutputEncoding = $OutputEncoding } catch {}; "

func readWindowsProcessArgs(pid uint32) ([]string, bool) {
	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, pid)
	if err != nil {
		return nil, false
	}
	defer windows.CloseHandle(h)

	buf := make([]byte, 4096)
	var retLen uint32
	err = windows.NtQueryInformationProcess(
		h,
		windows.ProcessCommandLineInformation,
		unsafe.Pointer(&buf[0]),
		uint32(len(buf)),
		&retLen,
	)
	if err != nil && retLen > uint32(len(buf)) && retLen <= 1<<20 {
		buf = make([]byte, retLen)
		err = windows.NtQueryInformationProcess(
			h,
			windows.ProcessCommandLineInformation,
			unsafe.Pointer(&buf[0]),
			uint32(len(buf)),
			&retLen,
		)
	}
	if err != nil || len(buf) < int(unsafe.Sizeof(windows.NTUnicodeString{})) {
		return nil, false
	}
	ustr := (*windows.NTUnicodeString)(unsafe.Pointer(&buf[0]))
	raw := strings.TrimSpace(ustr.String())
	if raw == "" {
		return nil, false
	}
	cmdPtr, err := windows.UTF16PtrFromString(raw)
	if err != nil {
		return nil, false
	}
	var argc int32
	argv, err := windows.CommandLineToArgv(cmdPtr, &argc)
	if err != nil || argv == nil || argc <= 0 {
		return nil, false
	}
	defer windows.LocalFree(windows.Handle(unsafe.Pointer(argv)))
	out := make([]string, 0, argc)
	for i := range int(argc) {
		out = append(out, windows.UTF16ToString(argv[i][:]))
	}
	return out, true
}

func isACPWorkerProcess(pid uint32) bool {
	args, ok := readWindowsProcessArgs(pid)
	return ok && len(args) >= 3 && args[1] == "acp" && args[2] == "--worker"
}

// hasDetachedChildren checks whether rootPID has live background command grandchildren on
// Windows while excluding stdio MCP servers launched under an `acp --worker` child
// (matching 0.3 contrib-antigravity/transport.py:39-92).
func hasDetachedChildren(_ context.Context, rootPID int, commands []string) bool {
	if rootPID <= 0 {
		return false
	}
	snap, err := windows.CreateToolhelp32Snapshot(windows.TH32CS_SNAPPROCESS, 0)
	if err != nil {
		return false
	}
	defer windows.CloseHandle(snap)

	var entry windows.ProcessEntry32
	entry.Size = uint32(unsafe.Sizeof(entry))
	if err := windows.Process32First(snap, &entry); err != nil {
		return false
	}
	children := make(map[uint32][]uint32)
	for {
		if entry.ProcessID != 0 && entry.ProcessID != entry.ParentProcessID {
			children[entry.ParentProcessID] = append(children[entry.ParentProcessID], entry.ProcessID)
		}
		if err := windows.Process32Next(snap, &entry); err != nil {
			break
		}
	}

	if len(commands) > 0 {
		want := make(map[string]struct{}, len(commands)*2)
		for _, c := range commands {
			want[c] = struct{}{}
			want[windowsACPCommandPrefix+c] = struct{}{}
		}
		for _, directChild := range children[uint32(rootPID)] {
			for _, grandchild := range children[directChild] {
				args, ok := readWindowsProcessArgs(grandchild)
				if !ok || len(args) != 3 || !strings.EqualFold(args[1], "-Command") {
					continue
				}
				if _, matched := want[args[2]]; matched {
					return true
				}
			}
		}
		return false
	}

	for _, directChild := range children[uint32(rootPID)] {
		grandchildren := children[directChild]
		if len(grandchildren) == 0 {
			continue
		}
		if isACPWorkerProcess(directChild) {
			// Under an ACP worker, stdio MCP servers are direct children of the worker.
			// Only count PowerShell command grandchildren carrying the ACP UTF-8 wrapper
			// (or explicit -Command shells) when no tracked command list was supplied.
			for _, grandchild := range grandchildren {
				args, ok := readWindowsProcessArgs(grandchild)
				if ok && len(args) == 3 && strings.EqualFold(args[1], "-Command") && strings.HasPrefix(args[2], windowsACPCommandPrefix) {
					return true
				}
			}
			continue
		}
		return true
	}
	return false
}

func beginPipeWriteInterrupt(ctx context.Context, f *os.File) func() {
	if ctx == nil || f == nil {
		return func() {}
	}
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		select {
		case <-ctx.Done():
		case <-done:
			return
		}
		cancelFileIO(f)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				cancelFileIO(f)
			}
		}
	})
	return func() {
		close(done)
		wg.Wait()
	}
}

func cancelFileIO(f *os.File) {
	rc, err := f.SyscallConn()
	if err != nil {
		return
	}
	_ = rc.Control(func(fd uintptr) {
		_ = windows.CancelIoEx(windows.Handle(fd), nil)
	})
}
