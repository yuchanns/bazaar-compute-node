package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/internal/node/bootstrap"
	"github.com/yuchanns/bazaar-compute-node/internal/service"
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

			sigCtx, stopSig := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stopSig()
			ctx, cancelRun := context.WithCancel(sigCtx)
			defer cancelRun()

			db, err := openBCNSQLite(ctx, filepath.Join(home, "node.sqlite3"))
			if err != nil {
				return err
			}

			realBinPath := strings.TrimSpace(os.Getenv("BCN_BINARY_PATH"))
			if realBinPath == "" {
				if exe, exeErr := os.Executable(); exeErr == nil {
					realBinPath = exe
				}
			}

			supervised := strings.TrimSpace(os.Getenv("BCN_SUPERVISED")) == "1"
			upgradeRestartFn := func(uctx context.Context, targetVersion string) error {
				res, err := upgrade.Apply(uctx, upgrade.Options{
					CurrentVersion: HostVersion,
					TargetTag:      targetVersion,
					TargetPath:     realBinPath,
				})
				if err != nil {
					return err
				}
				// Only trigger exit-based restart when running under a supervisor so a foreground
				// `bcn run` process is never shut down without a supervisor to relaunch the upgraded binary.
				if res.Applied && supervised {
					time.AfterFunc(250*time.Millisecond, cancelRun)
				}
				return nil
			}

			diskPlugins := newDiskPluginSource(home, HostVersion)

			node, err := bcn.New(
				bcn.WithHomeDir(home),
				bcn.WithHostVersion(HostVersion),
				bcn.WithLogger(nodeLogger),
				bcn.WithConfigSource(bcn.NewFileConfigSource(boot.ConfigSource.Path)),
				bcn.WithDBSource(db),
				bcn.WithPluginSource(diskPlugins),
				bcn.WithAccessChecker(diskPlugins.AccessChecker()),
				bcn.WithWebhookAddr(strings.TrimSpace(webhookAddr)),
				bcn.WithBCCBinaryPath(realBinPath),
				bcn.WithVersionCheckInterval(time.Hour),
				bcn.WithQuotaPollInterval(15*time.Minute),
				bcn.WithUpgradeRestartFunc(upgradeRestartFn),
			)
			if err != nil {
				_ = db.Close()
				return err
			}
			defer func() { _ = node.Close() }()

			if err := node.Start(ctx); err != nil {
				return err
			}

			ui := newCLIUI(env, cmd.OutOrStdout())
			printRunSummary(ui, home, boot.Logging.Dir, node)
			<-ctx.Done()

			shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = node.Stop(shutdownCtx)
			return nil
		},
	}
	cmd.Flags().StringVar(&bootstrapPath, "bootstrap", "", "Path to optional bootstrap.toml")
	cmd.Flags().StringVar(&envFilePath, "env-file", "", "Optional .env / runtime.env file to load before starting (defaults to $BCN_ENV_FILE)")
	cmd.Flags().StringVar(&webhookAddr, "webhook-addr", "", "Optional HTTP listen address for channel webhooks (e.g. 127.0.0.1:8787)")
	return cmd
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
