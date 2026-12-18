package main

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"
	"github.com/yuchanns/bazaar-compute-node/cmd/internal/configwrite"
	cmdver "github.com/yuchanns/bazaar-compute-node/cmd/internal/version"
)

var version = ""

func init() {
	version = cmdver.Resolve(version)
}

func main() {
	if err := command().ExecuteContext(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}
}

func command() *cobra.Command {
	var home string
	cmd := &cobra.Command{
		Use: "bcn-migrate", Short: "Upgrade legacy BCN configuration and SQLite data (stop the node first)",
		Version: version, Args: cobra.NoArgs, SilenceUsage: true, SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			dataDir, err := resolveDataDir(home)
			if err != nil {
				return err
			}
			return migrate(cmd.Context(), dataDir, cmd.OutOrStdout())
		},
	}
	cmd.Flags().StringVar(&home, "home", "", "BCN home directory; node data lives in <home>/.bcn ($BCN_HOME, default ~)")
	return cmd
}

func resolveDataDir(home string) (string, error) {
	home = strings.TrimSpace(home)
	if home == "" {
		home = strings.TrimSpace(os.Getenv("BCN_HOME"))
	}
	if home == "" {
		userHome, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("cannot resolve user home directory: %w", err)
		}
		home = userHome
	}
	if home == "~" || strings.HasPrefix(home, "~/") || strings.HasPrefix(home, `~\`) {
		userHome, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("cannot resolve user home directory: %w", err)
		}
		if home == "~" {
			home = userHome
		} else {
			home = filepath.Join(userHome, home[2:])
		}
	}
	abs, err := filepath.Abs(home)
	if err != nil {
		return "", err
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		abs = resolved
	}
	return filepath.Join(abs, ".bcn"), nil
}

func migrate(ctx context.Context, home string, out io.Writer) error {
	path := filepath.Join(home, "config.toml")
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	data, name, err := convertConfig(ctx, raw, home)
	if err != nil {
		return fmt.Errorf("config: %w", err)
	}
	source := filepath.Join(home, name)
	dest := filepath.Join(home, "node.sqlite3")
	if _, err := os.Stat(source); errors.Is(err, os.ErrNotExist) {
		// Resume after the database was renamed, or locate the legacy default file.
		source = dest
		if name == "node.sqlite3" {
			source = filepath.Join(home, "bcn.sqlite3")
		}
	}
	_, err = os.Stat(source)
	hasDB := err == nil
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if hasDB && filepath.Clean(source) != filepath.Clean(dest) {
		if err := renameDatabase(ctx, source, dest); err != nil {
			return err
		}
	}
	// Persist the v1 workspace identity before the SQL chain drops node_state.
	// A failed SQL transaction can then be retried against the same node.sqlite3.
	if !bytes.Equal(raw, data) {
		if err := configwrite.Write(path, data); err != nil {
			return err
		}
	}
	if hasDB {
		if err := migrateDatabase(ctx, dest); err != nil {
			return err
		}
	}
	if hasDB {
		_, err = fmt.Fprintln(out, "Configuration is v6; SQLite data is up to date.")
	} else {
		_, err = fmt.Fprintln(out, "Configuration is v6; no SQLite database found.")
	}
	return err
}

func renameDatabase(ctx context.Context, source, dest string) error {
	if _, err := os.Stat(dest); err == nil {
		return fmt.Errorf("database %s already exists", dest)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	db, err := sql.Open("sqlite", sqliteURI(source, "rw"))
	if err != nil {
		return err
	}
	var busy, log, checkpointed int
	err = db.QueryRowContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &log, &checkpointed)
	closeErr := db.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if busy != 0 {
		return fmt.Errorf("database is busy; stop the node before migrating")
	}
	if err := os.Rename(source, dest); err != nil {
		return err
	}
	for _, suffix := range []string{"-wal", "-shm"} {
		if err := os.Rename(source+suffix, dest+suffix); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}
