package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/service"
	cmdsqlite "github.com/yuchanns/bazaar-compute-node/cmd/internal/sqlite"
)

func newRunCmd(env CLIEnv, resolveHome func() (string, error), configPath *string) *cobra.Command {
	var envFilePath string

	cmd := &cobra.Command{
		Use:   "run",
		Short: "Run Bazaar Compute Node in the foreground",
		RunE: func(cmd *cobra.Command, _ []string) error {
			home, err := resolveHome()
			if err != nil {
				return err
			}
			effectiveEnvFile := strings.TrimSpace(envFilePath)
			if effectiveEnvFile == "" {
				effectiveEnvFile = strings.TrimSpace(os.Getenv("BCN_ENV_FILE"))
			}
			if err := applyRuntimeEnvFile(effectiveEnvFile); err != nil {
				return err
			}

			var cfgOverride string
			if configPath != nil {
				cfgOverride = *configPath
			}
			cfgPath := resolveConfigPath(home, cfgOverride)
			logCfg, err := loadCLILoggingConfig(home, cfgPath)
			if err != nil {
				return err
			}
			nodeLogger, logCloser, err := openNodeLogger(logCfg)
			if err != nil {
				return fmt.Errorf("open node log: %w", err)
			}
			defer func() { _ = logCloser.Close() }()
			prevDefaultLogger := slog.Default()
			slog.SetDefault(nodeLogger)
			defer slog.SetDefault(prevDefaultLogger)

			ctx, cancelRun := context.WithCancel(cmd.Context())
			defer cancelRun()

			sigCh := make(chan os.Signal, 2)
			signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
			defer signal.Stop(sigCh)

			// 0.3 parity (app/cli.py:24-40, F62): during startup, SIGINT/SIGTERM aborts startup;
			// once running, signals trigger graceful RequestShutdown() WITHOUT prematurely cancelling
			// runCtx/IPC so node.Stop() can drain in-flight bcc and reminder commands for up to 30s.
			var gotSig atomic.Value
			var started atomic.Bool
			var nodeRef atomic.Pointer[bcn.Node]
			sigWatchDone := make(chan struct{})
			defer close(sigWatchDone)
			go func() {
				select {
				case sig := <-sigCh:
					gotSig.Store(sig)
					if started.Load() {
						if n := nodeRef.Load(); n != nil {
							n.RequestShutdown()
							return
						}
					}
					cancelRun()
				case <-sigWatchDone:
				case <-ctx.Done():
				}
			}()

			db, err := cmdsqlite.OpenBCN(ctx, filepath.Join(home, "node.sqlite3"))
			if err != nil {
				return err
			}

			diskPlugins := newDiskPluginSource(home, HostVersion)
			if issues, recErr := diskPlugins.store.Reconcile(ctx); recErr != nil {
				nodeLogger.Warn("plugin store reconcile failed",
					slog.String("source", "cli"),
					slog.String("error", recErr.Error()),
				)
			} else {
				for _, issue := range issues {
					nodeLogger.Warn("plugin integrity issue detected at startup",
						slog.String("source", "cli"),
						slog.String("plugin_id", issue.PluginID),
						slog.String("reason", issue.Reason),
					)
				}
			}

			node, err := bcn.New(
				bcn.WithHomeDir(home),
				bcn.WithLogger(nodeLogger),
				bcn.WithConfigSource(newCLIConfigSource(cfgPath)),
				bcn.WithDBSource(db),
				bcn.WithPluginSource(diskPlugins),
			)
			if err != nil {
				_ = db.Close()
				return err
			}
			defer func() { _ = node.Close() }()

			nodeRef.Store(node)
			if err := node.Start(ctx); err != nil {
				if sig, _ := gotSig.Load().(os.Signal); sig == os.Interrupt {
					return &exitCodeError{code: 130}
				} else if sig == syscall.SIGTERM {
					return nil
				}
				return err
			}
			started.Store(true)

			stopVersionWatcher := startUpgradeNoticeWatcher(ctx, node, HostVersion, time.Hour)
			defer stopVersionWatcher()

			ui := newCLIUI(env, cmd.OutOrStdout())
			printRunSummary(ui, home, logCfg.Dir, node)

			select {
			case <-node.ShutdownChan():
			case <-ctx.Done():
			}

			// 0.3 parity (F62): let node.Stop() run its full 30s command drain + 15s plugin teardown
			// BEFORE cancelling runCtx.
			_ = node.Stop(context.Background())
			cancelRun()
			// 0.3 parity (run_cases.py:57): SIGTERM and graceful RPC shutdown exit 0; SIGINT exits non-zero.
			if sig, _ := gotSig.Load().(os.Signal); sig == os.Interrupt {
				return &exitCodeError{code: 130}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&envFilePath, "env-file", "", "Optional .env / runtime.env file to load before starting (defaults to $BCN_ENV_FILE)")
	return cmd
}

func applyRuntimeEnvFile(path string) error {
	path = strings.TrimSpace(path)
	if path == "" {
		return nil
	}
	loadedEnv, err := service.ParseEnvFile(path)
	if err != nil {
		return fmt.Errorf("load env file %s: %w", path, err)
	}
	for k, v := range loadedEnv {
		if strings.EqualFold(k, "BCN_HOME") || strings.EqualFold(k, "BCN_BINARY_PATH") {
			continue
		}
		if err := os.Setenv(k, v); err != nil {
			return fmt.Errorf("set env %s from %s: %w", k, path, err)
		}
	}
	return nil
}

func printRunSummary(ui *cliUI, home, logDir string, node *bcn.Node) {
	acts := node.Agents(context.Background())
	bridges := node.Bridges()

	kv := []kvRow{
		{Key: "Version", Value: "bcn " + HostVersion, Tone: toneBrand},
		{Key: "Home", Value: home},
		{Key: "Logs", Value: logDir, Tone: toneMuted},
		{Key: "IPC", Value: node.IPCEndpoint(), Tone: toneMuted},
		{Key: "Agents", Value: fmt.Sprintf("%d", len(acts))},
		{Key: "Bridges", Value: fmt.Sprintf("%d", len(bridges))},
	}

	var extra []string
	if len(acts) > 0 {
		rows := make([][]string, 0, len(acts))
		for _, a := range acts {
			rows = append(rows, []string{
				a.Name,
				strings.Join(a.Channels, ", "),
				strings.Join(a.Harnesses, ", "),
				a.State,
			})
		}
		extra = append(extra, ui.renderTable(
			[]string{"AGENT", "CHANNELS", "HARNESSES", "STATE"},
			rows,
			func(_ int, col int, val string) uiTone {
				if col == 3 {
					return ui.toneForStatus(val)
				}
				return toneDefault
			},
		))
	}
	if len(bridges) > 0 {
		rows := make([][]string, 0, len(bridges))
		for _, br := range bridges {
			rows = append(rows, []string{br.ID, br.PluginID, br.State})
		}
		extra = append(extra, ui.renderTable(
			[]string{"BRIDGE", "PLUGIN", "STATE"},
			rows,
			func(_ int, col int, val string) uiTone {
				if col == 2 {
					return ui.toneForStatus(val)
				}
				return toneDefault
			},
		))
	}

	ui.println(ui.renderCard("Bazaar Compute Node", "ready", toneOK, kv, extra...))
	ui.println("bcn ready")
}
