package main

import (
	"errors"
	"fmt"
	"os"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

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
		if errors.Is(err, plugin.ErrApprovalRequired) ||
			errors.Is(err, plugin.ErrApprovalDenied) ||
			errors.Is(err, plugin.ErrApprovalHashMismatch) {
			os.Exit(2)
		}
		os.Exit(1)
	}
}
