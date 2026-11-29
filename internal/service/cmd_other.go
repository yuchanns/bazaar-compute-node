//go:build !windows

package service

import "os/exec"

func configureNativeCmd(_ *exec.Cmd) {}
