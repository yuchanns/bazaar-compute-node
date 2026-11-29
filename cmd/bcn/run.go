package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/service"
	cmdsqlite "github.com/yuchanns/bazaar-compute-node/cmd/internal/sqlite"
)

func newRunCmd(env CLIEnv, resolveHome func() (string, error)) *cobra.Command {
	var configPath string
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

			cfgPath := resolveConfigPath(home, configPath)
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

			ctx, stopSig := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stopSig()

			db, err := cmdsqlite.OpenBCN(ctx, filepath.Join(home, "node.sqlite3"))
			if err != nil {
				return err
			}

			diskPlugins := newDiskPluginSource(home, HostVersion)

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

			if err := node.Start(ctx); err != nil {
				return err
			}

			stopVersionWatcher := startUpgradeNoticeWatcher(ctx, node, HostVersion, time.Hour)
			defer stopVersionWatcher()

			ui := newCLIUI(env, cmd.OutOrStdout())
			printRunSummary(ui, home, logCfg.Dir, node)
			<-ctx.Done()

			shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = node.Stop(shutdownCtx)
			return nil
		},
	}
	cmd.Flags().StringVar(&configPath, "config", "", "Path to optional config.toml (default $BCN_CONFIG or <home>/config.toml)")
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
