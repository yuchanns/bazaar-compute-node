package systemservice

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
)

type cmdResult struct {
	Stdout   string
	Stderr   string
	ExitCode int
}

func runNativeCommand(ctx context.Context, check bool, name string, args ...string) (cmdResult, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	configureCommand(cmd)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	res := cmdResult{
		Stdout: stdout.String(),
		Stderr: stderr.String(),
	}
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			res.ExitCode = exitErr.ExitCode()
		} else {
			return res, fmt.Errorf("native service command failed: %s %s: %w", name, strings.Join(args, " "), err)
		}
		if check {
			detail := strings.TrimSpace(res.Stderr)
			if detail == "" {
				detail = strings.TrimSpace(res.Stdout)
			}
			suffix := ""
			if detail != "" {
				suffix = ": " + detail
			}
			full := name
			if len(args) > 0 {
				full += " " + strings.Join(args, " ")
			}
			return res, fmt.Errorf("native service command failed (%d): %s%s", res.ExitCode, full, suffix)
		}
	}
	return res, nil
}
