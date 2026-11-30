package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/BurntSushi/toml"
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
	n := &node{home: os.Getenv("BCN_HOME")}
	if n.home == "" {
		if dir, err := os.UserHomeDir(); err == nil {
			n.home = filepath.Join(dir, ".bcn")
		}
	}
	root.PersistentFlags().StringVar(&n.home, "home", n.home, "node home directory ($BCN_HOME, default ~/.bcn)")
	root.AddCommand(&cobra.Command{
		Use:   "run",
		Short: "Run the node in the foreground",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return run(cmd.Context(), n)
		},
	})
	root.AddCommand(agentCommand(n))
	if err := root.ExecuteContext(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, n *node) error {
	if err := os.MkdirAll(n.home, 0o700); err != nil {
		return err
	}
	source := n.source()
	data, _, err := source.Load(ctx)
	if err != nil {
		return err
	}
	var doc struct {
		Logging logging.Config `toml:"logging"`
	}
	if _, err := toml.Decode(string(data), &doc); err != nil {
		return fmt.Errorf("config: %w", err)
	}
	logger, closeLog, err := logging.New(doc.Logging)
	if err != nil {
		return err
	}
	defer closeLog()
	store, err := sqlite.Open(ctx, filepath.Join(n.home, "node.sqlite3"))
	if err != nil {
		return err
	}
	defer store.Close()
	database := sqlite.Database{DB: store}
	node, err := bcn.New(bcn.WithLogger(logger), bcn.WithHome(n.home), bcn.WithConfigSource(source), bcn.WithDatabase(database, database))
	if err != nil {
		return err
	}
	defer node.Close()
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	return node.Run(ctx)
}
