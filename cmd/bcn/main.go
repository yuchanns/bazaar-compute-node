package main

import (
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

func isCLIUsageError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.HasPrefix(msg, "unknown command ") ||
		strings.HasPrefix(msg, "unknown flag: ") ||
		strings.HasPrefix(msg, "unknown shorthand flag: ") ||
		strings.HasPrefix(msg, "flag needs an argument: ") ||
		strings.HasPrefix(msg, "required flag(s) ") ||
		strings.HasPrefix(msg, "accepts ") ||
		strings.HasPrefix(msg, "requires at least ") ||
		strings.HasPrefix(msg, "requires at most ") ||
		strings.HasPrefix(msg, "invalid argument ")
}

type exitCodeError struct {
	code int
	err  error
}

func (e *exitCodeError) Error() string {
	if e.err != nil {
		return e.err.Error()
	}
	return ""
}

func (e *exitCodeError) Unwrap() error { return e.err }

func main() {
	cmd := NewRootCmd(DefaultCLIEnv())
	if err := cmd.Execute(); err != nil {
		if ec, ok := errors.AsType[*exitCodeError](err); ok {
			if ec.err != nil {
				fmt.Fprintln(os.Stderr, "Error:", ec.err)
			}
			os.Exit(ec.code)
		}
		fmt.Fprintln(os.Stderr, "Error:", err)
		if isCLIUsageError(err) ||
			errors.Is(err, plugin.ErrApprovalRequired) ||
			errors.Is(err, plugin.ErrApprovalDenied) ||
			errors.Is(err, plugin.ErrApprovalHashMismatch) {
			os.Exit(2)
		}
		os.Exit(1)
	}
}
