//go:build !windows

package systemservice

import "os/exec"

func configureCommand(_ *exec.Cmd) {}
