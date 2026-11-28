package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bootstrap"
	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/node/orchestrator"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/service"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
	"github.com/yuchanns/bazaar-compute-node/internal/upgrade"
)

func newRunCmd(env CLIEnv, resolveHome func() (string, error)) *cobra.Command {
	var bootstrapPath string
	var envFilePath string
	var webhookAddr string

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
			if effectiveEnvFile != "" {
				loadedEnv, err := service.ParseEnvFile(effectiveEnvFile)
				if err != nil {
					return fmt.Errorf("load env file %s: %w", effectiveEnvFile, err)
				}
				for k, v := range loadedEnv {
					if strings.EqualFold(k, "BCN_HOME") {
						continue
					}
					if _, exists := os.LookupEnv(k); !exists {
						_ = os.Setenv(k, v)
					}
				}
			}
			boot, err := bootstrap.Load(home, bootstrapPath)
			if err != nil {
				return err
			}
			nodeLogger, logCloser, err := openNodeLogger(boot.Logging)
			if err != nil {
				return fmt.Errorf("open node log: %w", err)
			}
			defer func() { _ = logCloser.Close() }()

			store := plugin.NewPackageStore(home, plugin.HostNode, HostVersion)
			cache, err := bootstrap.NewEncryptedCache(home)
			if err != nil {
				return err
			}

			sigCtx, stopSig := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stopSig()
			ctx, cancelRun := context.WithCancel(sigCtx)
			defer cancelRun()

			wheel := timerwheel.StartNew()
			defer wheel.Close()

			// 1. Assemble ConfigSource (built-in file or config-source plugin).
			var cfgSrc bootstrap.ConfigSource
			if boot.ConfigSource.Type == "plugin" && boot.ConfigSource.Plugin != "" {
				cfgSrc, err = bootstrap.NewPluginConfigSourceWithWheel(ctx, store, boot.ConfigSource.Plugin, boot.ConfigSource.Options, cache, wheel)
				if err != nil {
					return err
				}
			} else {
				cfgSrc = &bootstrap.FileConfigSource{Store: &config.FileStore{Path: boot.ConfigSource.Path}, Wheel: wheel}
			}

			// 2. Assemble DBResolver + PoolManager (built-in sqlite/pg/mysql or db-resolver plugin).
			var pm *storage.PoolManager
			var pluginResolver *bootstrap.PluginDBResolver
			if boot.DBResolver.Type == "plugin" && boot.DBResolver.Plugin != "" {
				pluginResolver, err = bootstrap.NewPluginDBResolverWithWheel(ctx, store, boot.DBResolver.Plugin, boot.DBResolver.Options, wheel, func(keys []string) {
					if pm != nil {
						pm.Invalidate(keys...)
					}
				})
				if err != nil {
					_ = cfgSrc.Close()
					return err
				}
				pm = storage.NewPoolManager(pluginResolver, 16)
			} else {
				staticRes, err := bootstrap.BuildStaticResolver(boot.DBResolver)
				if err != nil {
					_ = cfgSrc.Close()
					return err
				}
				pm = storage.NewPoolManager(staticRes, 8)
			}
			pm.SetTimerWheel(wheel)

			realBinPath := strings.TrimSpace(os.Getenv("BCN_BINARY_PATH"))
			if realBinPath == "" {
				if exe, exeErr := os.Executable(); exeErr == nil {
					realBinPath = exe
				}
			}

			// Only trigger exit-based restart when running under `bcn service supervise` so a foreground
			// `bcn run` process is never shut down without a supervisor to relaunch the upgraded binary.
			var upgradeRestartFn func(context.Context, string) error
			if strings.TrimSpace(os.Getenv("BCN_SUPERVISED")) == "1" {
				upgradeRestartFn = func(uctx context.Context, targetVersion string) error {
					res, err := upgrade.Apply(uctx, upgrade.Options{
						CurrentVersion: HostVersion,
						TargetTag:      targetVersion,
						TargetPath:     realBinPath,
					})
					if err != nil {
						return err
					}
					if res.Applied {
						time.AfterFunc(250*time.Millisecond, cancelRun)
					}
					return nil
				}
			}

			dbSrc := pm.Bind(storage.ResolveRequest{Scope: "node", Role: "primary"})
			orch, err := orchestrator.New(orchestrator.Options{
				HomeDir:              home,
				HostVersion:          HostVersion,
				BCCBinaryPath:        realBinPath,
				Store:                store,
				PoolManager:          pm,
				DBSource:             dbSrc,
				ConfigSource:         cfgSrc,
				Wheel:                wheel,
				WebhookAddr:          strings.TrimSpace(webhookAddr),
				Logger:               nodeLogger,
				VersionCheckInterval: time.Hour,
				QuotaPollInterval:    15 * time.Minute,
				UpgradeRestartFn:     upgradeRestartFn,
			})
			if err != nil {
				if pluginResolver != nil {
					_ = pluginResolver.Close()
				}
				_ = pm.Close()
				_ = cfgSrc.Close()
				return err
			}

			if err := orch.Start(ctx); err != nil {
				if pluginResolver != nil {
					_ = pluginResolver.Close()
				}
				_ = pm.Close()
				_ = cfgSrc.Close()
				return err
			}

			ui := newCLIUI(env, cmd.OutOrStdout())
			printRunSummary(ui, home, boot.Logging.Dir, orch)
			<-ctx.Done()

			shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			orch.Stop(shutdownCtx)
			if pluginResolver != nil {
				_ = pluginResolver.Close()
			}
			_ = pm.Close()
			_ = cfgSrc.Close()
			return nil
		},
	}
	cmd.Flags().StringVar(&bootstrapPath, "bootstrap", "", "Path to optional bootstrap.toml")
	cmd.Flags().StringVar(&envFilePath, "env-file", "", "Optional .env / runtime.env file to load before starting (defaults to $BCN_ENV_FILE)")
	cmd.Flags().StringVar(&webhookAddr, "webhook-addr", "", "Optional HTTP listen address for channel webhooks (e.g. 127.0.0.1:8787)")
	return cmd
}

func printRunSummary(ui *cliUI, home, logDir string, orch *orchestrator.Orchestrator) {
	acts := orch.SnapshotActivity(context.Background(), false)
	bridges := orch.SnapshotBridges()

	kv := []kvRow{
		{Key: "Version", Value: "bcn " + HostVersion, Tone: toneBrand},
		{Key: "Home", Value: home},
		{Key: "Logs", Value: logDir, Tone: toneMuted},
		{Key: "IPC", Value: orch.IPCEndpoint(), Tone: toneMuted},
		{Key: "Agents", Value: fmt.Sprintf("%d", len(acts))},
		{Key: "Bridges", Value: fmt.Sprintf("%d", len(bridges))},
	}

	var extra []string
	if len(acts) > 0 {
		rows := make([][]string, 0, len(acts))
		for _, a := range acts {
			chNames := make([]string, 0, len(a.Channels))
			for _, c := range a.Channels {
				chNames = append(chNames, c.PluginID)
			}
			hNames := make([]string, 0, len(a.Runtimes))
			for _, r := range a.Runtimes {
				hNames = append(hNames, r.PluginID)
			}
			rows = append(rows, []string{
				a.Name,
				strings.Join(chNames, ", "),
				strings.Join(hNames, ", "),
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
