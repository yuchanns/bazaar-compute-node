//go:build !windows

package hostio

import (
	"os/exec"
	"syscall"
)

// tree is the process group a child leads, as 0.3's start_new_session.
type tree struct{ pgid int }

func group(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

func adopt(cmd *exec.Cmd) (*tree, error) {
	return &tree{pgid: cmd.Process.Pid}, nil
}

func (t *tree) end() {
	_ = syscall.Kill(-t.pgid, syscall.SIGKILL)
}
