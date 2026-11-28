package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bcc"
	"github.com/yuchanns/bazaar-compute-node/internal/node/orchestrator"
	"github.com/yuchanns/bazaar-compute-node/internal/node/reminder"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

func runEmbeddedBCC(args []string) int {
	client := &bcc.Client{
		Endpoint: strings.TrimSpace(os.Getenv("BCN_IPC_ENDPOINT")),
		Token:    strings.TrimSpace(os.Getenv("BCN_SESSION_TOKEN")),
	}
	return bcc.RunCLI(context.Background(), client, args, os.Stdin, os.Stdout, os.Stderr, bcc.CLIOptions{
		Extra: map[string]bcc.SubcommandHandler{
			"reminder": reminder.CLISubcommand(),
			"node":     orchestrator.NodeBCCSubcommand(),
		},
	})
}

func main() {
	// Multi-call binary support: invoking via a symlink/copy named "bcc", or `bcn bcc` / `bcn __bcc`,
	// executes the embedded bcc CLI directly over the local node IPC socket.
	base := strings.ToLower(strings.TrimSuffix(filepath.Base(os.Args[0]), ".exe"))
	if base == "bcc" {
		os.Exit(runEmbeddedBCC(os.Args[1:]))
	}
	if len(os.Args) >= 2 && (os.Args[1] == "bcc" || os.Args[1] == "__bcc") {
		os.Exit(runEmbeddedBCC(os.Args[2:]))
	}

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
