package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/spf13/cobra"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/logging"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/sqlite"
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
	home := os.Getenv("BCN_HOME")
	if home == "" {
		if dir, err := os.UserHomeDir(); err == nil {
			home = filepath.Join(dir, ".bcn")
		}
	}
	root.PersistentFlags().StringVar(&home, "home", home, "node home directory ($BCN_HOME, default ~/.bcn)")
	root.AddCommand(&cobra.Command{
		Use:   "run",
		Short: "Run the node in the foreground",
		RunE: func(cmd *cobra.Command, _ []string) error {
			logger, closeLog, err := logging.New(logging.Config{})
			if err != nil {
				return err
			}
			defer closeLog()
			if err := os.MkdirAll(home, 0o700); err != nil {
				return err
			}
			store, err := sqlite.Open(cmd.Context(), filepath.Join(home, "node.sqlite3"))
			if err != nil {
				return err
			}
			defer store.Close()
			database := sqlite.Database{DB: store}
			node, err := bcn.New(bcn.WithLogger(logger), bcn.WithDatabase(database, database))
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
