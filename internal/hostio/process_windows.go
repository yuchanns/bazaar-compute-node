package hostio

import (
	"os/exec"
	"sync"
	"unsafe"

	"golang.org/x/sys/windows"
)

// tree is a job object that kills every process in it once closed; the child starts
// suspended and joins the job before it runs, as 0.3's harnesses do.
type tree struct {
	job  windows.Handle
	once sync.Once
}

var resume = windows.NewLazySystemDLL("ntdll.dll").NewProc("NtResumeProcess")

func group(cmd *exec.Cmd) {
	cmd.SysProcAttr = &windows.SysProcAttr{CreationFlags: windows.CREATE_NEW_PROCESS_GROUP | windows.CREATE_SUSPENDED}
}

func adopt(cmd *exec.Cmd) (*tree, error) {
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return nil, err
	}
	info := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{
		BasicLimitInformation: windows.JOBOBJECT_BASIC_LIMIT_INFORMATION{LimitFlags: windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE},
	}
	if _, err := windows.SetInformationJobObject(job, windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&info)), uint32(unsafe.Sizeof(info))); err != nil {
		windows.CloseHandle(job)
		return nil, err
	}
	process, err := windows.OpenProcess(windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE|windows.PROCESS_SUSPEND_RESUME, false, uint32(cmd.Process.Pid))
	if err != nil {
		windows.CloseHandle(job)
		return nil, err
	}
	defer windows.CloseHandle(process)
	if err := windows.AssignProcessToJobObject(job, process); err != nil {
		windows.CloseHandle(job)
		return nil, err
	}
	if status, _, _ := resume.Call(uintptr(process)); status != 0 {
		windows.CloseHandle(job)
		return nil, windows.NTStatus(status)
	}
	return &tree{job: job}, nil
}

func (t *tree) snapshot() {}

func (t *tree) terminate(_ bool) {
	t.once.Do(func() {
		windows.CloseHandle(t.job)
	})
}
