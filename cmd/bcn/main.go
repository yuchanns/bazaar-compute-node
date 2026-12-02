package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/logging"
)

var version = "dev"

func main() {
	root := &cobra.Command{
		Use:           "bcn",
		Short:         "Bazaar Compute Node",
		Version:       version,
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.AddCommand(&cobra.Command{
		Use:   "run",
		Short: "Run the node in the foreground",
		RunE: func(cmd *cobra.Command, _ []string) error {
			logger, closeLog, err := logging.New(logging.Config{})
			if err != nil {
				return err
			}
			defer closeLog()
			node, err := bcn.New(bcn.WithLogger(logger))
			if err != nil {
				return err
			}
			defer node.Close()
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return node.Run(ctx)
		},
	})
	if err := root.ExecuteContext(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}
}
