package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"uuid"

	"github.com/spf13/cobra"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcn-migrate/internal/cfgmigrate"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcn-migrate/internal/sqlmigrate"
)

var version = "dev"

type migrateOptions struct {
	home           string
	homeExplicit   bool
	configPath     string
	configExplicit bool
	dbPath         string
	dbExplicit     bool
	dryRun         bool
}

func main() {
	if err := newRootCommand().ExecuteContext(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}
}

func defaultHome() string {
	if h := strings.TrimSpace(os.Getenv("BCN_HOME")); h != "" {
		return h
	}
	if dir, err := os.UserHomeDir(); err == nil {
		return filepath.Join(dir, ".bcn")
	}
	return ""
}

func newRootCommand() *cobra.Command {
	opts := migrateOptions{home: defaultHome()}
	root := &cobra.Command{
		Use:   "bcn-migrate",
		Short: "Migrate BCN configuration (v1–v5 -> v6) and SQLite schema (v1 -> latest) for 0.4",
		Long: "Upgrade any legacy Bazaar Compute Node configuration (v1 through v5) to 0.4 (v6), " +
			"run all pending historical SQLite schema migrations (v1 through v32 and 0.3 module schemas), " +
			"and rename the legacy SQLite database (with -wal/-shm sidecars) to node.sqlite3.",
		Args:          cobra.NoArgs,
		Version:       version,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			opts.homeExplicit = cmd.Flags().Changed("home")
			opts.configExplicit = cmd.Flags().Changed("config")
			opts.dbExplicit = cmd.Flags().Changed("db")
			return runMigrate(cmd.Context(), cmd.OutOrStdout(), opts)
		},
	}
	root.Flags().StringVar(&opts.home, "home", opts.home, "node home directory ($BCN_HOME, default ~/.bcn)")
	root.Flags().StringVar(&opts.configPath, "config", "", "explicit path to config.toml (default <home>/config.toml)")
	root.Flags().StringVar(&opts.dbPath, "db", "", "explicit path to SQLite database to migrate in place")
	root.Flags().BoolVar(&opts.dryRun, "dry-run", false, "plan and validate migrations without modifying files on disk")
	return root
}

func runMigrate(ctx context.Context, out io.Writer, opts migrateOptions) error {
	home := strings.TrimSpace(opts.home)
	configPath := strings.TrimSpace(opts.configPath)
	dbPath := strings.TrimSpace(opts.dbPath)
	configExplicit := opts.configExplicit || configPath != ""
	dbExplicit := opts.dbExplicit || dbPath != ""

	// Avoid touching ~/.bcn when the caller explicitly targeted a standalone --config or --db.
	if !opts.homeExplicit {
		if configExplicit {
			home = filepath.Dir(configPath)
		} else if dbExplicit {
			home = ""
		}
	}

	if configPath == "" && home != "" {
		configPath = filepath.Join(home, "config.toml")
	}

	var hasConfig bool
	var cfgRes cfgmigrate.Result
	if configPath != "" {
		raw, err := os.ReadFile(configPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) && !configExplicit {
				hasConfig = false
			} else {
				return fmt.Errorf("read %s: %w", configPath, err)
			}
		} else {
			hasConfig = true
			// Run config migration in memory BEFORE SQL migrations so v1 configs can
			// still read legacy node_state.workspace_id before v13 drops node_state.
			cfgRes, err = cfgmigrate.Migrate(ctx, raw, cfgmigrate.Options{
				HomeDir: home,
				DBPath:  dbPath,
			})
			if err != nil {
				return err
			}
		}
	}

	srcDB, dstDB, err := resolveDatabasePaths(home, dbPath, dbExplicit, hasConfig, cfgRes)
	if err != nil {
		return err
	}

	if !hasConfig && srcDB == "" {
		target := home
		if target == "" {
			target = "."
		}
		return fmt.Errorf("nothing to migrate in %s: no config.toml or SQLite database found", target)
	}

	needRename := false
	if srcDB != "" && dstDB != "" {
		same, err := samePathOrFile(srcDB, dstDB)
		if err != nil {
			return err
		}
		if !same {
			if _, err := os.Stat(dstDB); err == nil {
				return fmt.Errorf("target database %s already exists; refusing to overwrite", dstDB)
			} else if !errors.Is(err, os.ErrNotExist) {
				return err
			}
			needRename = true
		}
	}

	var planRes sqlmigrate.Result
	if srcDB != "" {
		// Validate the SQLite migration plan before any disk mutation.
		planRes, err = sqlmigrate.Migrate(ctx, srcDB, sqlmigrate.Options{DryRun: true})
		if err != nil {
			return err
		}
	}

	if opts.dryRun {
		return writeSummary(out, true, configPath, hasConfig, cfgRes, srcDB, dstDB, needRename, planRes)
	}

	if srcDB != "" {
		// Verify write access before renaming or updating config.toml.
		f, err := os.OpenFile(srcDB, os.O_RDWR, 0)
		if err != nil {
			return fmt.Errorf("database %s is not writable: %w", srcDB, err)
		}
		_ = f.Close()
	}

	// Order mutations so a failure or interruption never loses v1's node_state.workspace_id:
	//   1. Rename the legacy database to node.sqlite3 while its schema (and node_state) is untouched.
	//   2. Atomically persist the converted config.toml (locking in the migrated agent id).
	//      If this fails, roll back the rename; node_state was never dropped, so retry is safe.
	//   3. Run transactional SQLite migrations (which may drop node_state in v13).
	//      If this fails, config.toml already preserves the agent id at node.sqlite3 for retry.
	activeDB := srcDB
	renamed := false
	if srcDB != "" && needRename {
		renamed, err = sqlmigrate.RenameDatabase(ctx, srcDB, dstDB)
		if err != nil {
			return err
		}
		if renamed {
			activeDB = dstDB
		}
	}

	if hasConfig && cfgRes.Changed {
		if err := writeFileAtomic(configPath, cfgRes.Data); err != nil {
			if renamed {
				_, _ = sqlmigrate.RenameDatabase(ctx, dstDB, srcDB)
			}
			return err
		}
	}

	var sqlRes sqlmigrate.Result
	if activeDB != "" {
		sqlRes, err = sqlmigrate.Migrate(ctx, activeDB, sqlmigrate.Options{DryRun: false})
		if err != nil {
			return err
		}
	}

	return writeSummary(out, false, configPath, hasConfig, cfgRes, srcDB, dstDB, renamed, sqlRes)
}

func resolveDatabasePaths(home, explicitDB string, dbExplicit, hasConfig bool, cfgRes cfgmigrate.Result) (srcDB, dstDB string, err error) {
	if dbExplicit {
		if _, err := os.Stat(explicitDB); err != nil {
			return "", "", fmt.Errorf("database %s: %w", explicitDB, err)
		}
		return explicitDB, explicitDB, nil
	}
	if home == "" {
		return "", "", nil
	}
	nodeDB := filepath.Join(home, "node.sqlite3")
	if hasConfig && cfgRes.SourceDBName != "" {
		candidate := filepath.Join(home, cfgRes.SourceDBName)
		if _, err := os.Stat(candidate); err == nil {
			return candidate, nodeDB, nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", "", err
		}
		// If the user already renamed the file to node.sqlite3 earlier, pick it up.
		if _, err := os.Stat(nodeDB); err == nil {
			return nodeDB, nodeDB, nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", "", err
		}
		return "", "", nil
	}
	// Config already v6 or absent: check node.sqlite3 first, then legacy bcn.sqlite3.
	if _, err := os.Stat(nodeDB); err == nil {
		return nodeDB, nodeDB, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", "", err
	}
	legacyDB := filepath.Join(home, cfgmigrate.DefaultDatabaseName)
	if _, err := os.Stat(legacyDB); err == nil {
		return legacyDB, nodeDB, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", "", err
	}
	return "", "", nil
}

func samePathOrFile(a, b string) (bool, error) {
	if filepath.Clean(a) == filepath.Clean(b) {
		return true, nil
	}
	ia, err := os.Stat(a)
	if err != nil {
		return false, err
	}
	ib, err := os.Stat(b)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return os.SameFile(ia, ib), nil
}

func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("cannot write %s: %w", path, err)
	}
	tmp := filepath.Join(dir, "."+filepath.Base(path)+"."+uuid.NewV7().String()+".tmp")
	defer os.Remove(tmp)

	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("cannot write %s: %w", path, err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return fmt.Errorf("cannot write %s: %w", path, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("cannot write %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("cannot write %s: %w", path, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("cannot write %s: %w", path, err)
	}
	if runtime.GOOS != "windows" {
		if d, err := os.Open(dir); err == nil {
			_ = d.Sync()
			_ = d.Close()
		}
	}
	return nil
}

func writeSummary(
	out io.Writer,
	dryRun bool,
	configPath string,
	hasConfig bool,
	cfgRes cfgmigrate.Result,
	srcDB, dstDB string,
	renamed bool,
	sqlRes sqlmigrate.Result,
) error {
	prefix := ""
	if dryRun {
		prefix = "[dry-run] "
	}
	if hasConfig {
		if cfgRes.Changed {
			if _, err := fmt.Fprintf(out, "%sConfig %s: v%s -> v%s (%s)\n",
				prefix, configPath, cfgRes.FromVersion, cfgRes.ToVersion, strings.Join(cfgRes.Steps, ", ")); err != nil {
				return err
			}
		} else {
			if _, err := fmt.Fprintf(out, "%sConfig %s: already v%s (up to date)\n",
				prefix, configPath, cfgRes.ToVersion); err != nil {
				return err
			}
		}
	}
	if srcDB != "" {
		if sqlRes.Changed {
			if _, err := fmt.Fprintf(out, "%sDatabase %s: %d migration(s) applied (%s)\n",
				prefix, srcDB, len(sqlRes.Applied), strings.Join(sqlRes.Applied, ", ")); err != nil {
				return err
			}
		} else {
			if _, err := fmt.Fprintf(out, "%sDatabase %s: schema already up to date\n", prefix, srcDB); err != nil {
				return err
			}
		}
		if renamed {
			if _, err := fmt.Fprintf(out, "%sDatabase renamed: %s -> %s\n", prefix, srcDB, dstDB); err != nil {
				return err
			}
		}
	} else {
		if _, err := fmt.Fprintf(out, "%sDatabase: none found\n", prefix); err != nil {
			return err
		}
	}
	if len(cfgRes.Plugins) > 0 {
		if _, err := fmt.Fprintf(out, "Configured plugins (install with `bcn plugin install`): %s\n", strings.Join(cfgRes.Plugins, ", ")); err != nil {
			return err
		}
	}
	return nil
}
