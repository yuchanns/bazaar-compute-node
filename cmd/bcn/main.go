package main

import (
	"errors"
	"fmt"
	"os"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

func main() {
	cmd := NewRootCmd(DefaultCLIEnv())
	if err := cmd.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		if errors.Is(err, plugin.ErrApprovalRequired) ||
			errors.Is(err, plugin.ErrApprovalDenied) ||
			errors.Is(err, plugin.ErrApprovalHashMismatch) {
			os.Exit(2)
		}
		os.Exit(1)
	}
}
