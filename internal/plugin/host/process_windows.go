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
	mu  sync.Mutex
	job windows.Handle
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
	return &processTreeHandle{job: job}, nil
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
	if h != nil {
		h.mu.Lock()
		job := h.job
		h.mu.Unlock()
		if job != 0 {
			exitCode := uint32(1)
			if strings.EqualFold(sigName, "SIGKILL") || strings.EqualFold(sigName, "KILL") {
				exitCode = 137
			}
			err := windows.TerminateJobObject(job, exitCode)
			if err != nil && !errors.Is(err, windows.ERROR_ACCESS_DENIED) {
				return err
			}
			return nil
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

// hasDetachedChildren checks whether any child worker of rootPID has spawned live
// grandchild processes (depth >= 2) via Toolhelp32, avoiding false positives on direct
// worker processes (e.g. a per-session supervisor spawning its worker child).
func hasDetachedChildren(_ context.Context, rootPID int) bool {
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
	for _, directChild := range children[uint32(rootPID)] {
		if len(children[directChild]) > 0 {
			return true
		}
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
