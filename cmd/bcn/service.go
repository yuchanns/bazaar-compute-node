package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bootstrap"
	"github.com/yuchanns/bazaar-compute-node/internal/node/ipc"
	"github.com/yuchanns/bazaar-compute-node/internal/node/orchestrator"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/service"
)

type nodeInfoResp struct {
	Version          string                      `json:"version"`
	RunID            string                      `json:"runId"`
	Ready            bool                        `json:"ready"`
	StartedAtMs      int64                       `json:"startedAtMs"`
	HomeDir          string                      `json:"homeDir"`
	Endpoint         string                      `json:"endpoint"`
	Agents           int                         `json:"agents"`
	AvailableVersion string                      `json:"availableVersion"`
	Bridges          []orchestrator.BridgeStatus `json:"bridges"`
}

type daemonProbe struct {
	Health   string // ready | not-ready | unhealthy | unreachable
	Error    string
	Info     *nodeInfoResp
	Activity []orchestrator.AgentActivity
	Plugins  []plugin.Receipt
}

type serviceBackend struct {
	install          func(service.Spec) (string, error)
	uninstall        func(force bool) error
	start            func() error
	stop             func() error
	restart          func() error
	queryStatus      func() (service.Status, error)
	requireInstalled func() (service.Status, error)
	probeDaemon      func(ctx context.Context, home string) daemonProbe
	pollInterval     time.Duration
}

func defaultServiceBackend() serviceBackend {
	return serviceBackend{
		install:          service.Install,
		uninstall:        service.UninstallWithForce,
		start:            service.Start,
		stop:             service.Stop,
		restart:          service.Restart,
		queryStatus:      service.QueryStatus,
		requireInstalled: service.RequireInstalled,
		probeDaemon:      probeLocalDaemon,
		pollInterval:     100 * time.Millisecond,
	}
}

func probeLocalDaemon(ctx context.Context, home string) daemonProbe {
	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	var info nodeInfoResp
	online, err := ipc.CallAdmin(probeCtx, home, "node.info", nil, &info)
	if !online {
		return daemonProbe{Health: "unreachable"}
	}
	if err != nil {
		return daemonProbe{Health: "unhealthy", Error: err.Error()}
	}
	health := "not-ready"
	if info.Ready {
		health = "ready"
	}
	res := daemonProbe{
		Health: health,
		Info:   &info,
	}

	var actResp struct {
		Agents []orchestrator.AgentActivity `json:"agents"`
	}
	if ok, actErr := ipc.CallAdmin(probeCtx, home, "agents.activity", map[string]any{"refreshQuota": false}, &actResp); ok && actErr == nil {
		res.Activity = actResp.Agents
	}
	var plugResp struct {
		Plugins []plugin.Receipt `json:"plugins"`
	}
	if ok, plugErr := ipc.CallAdmin(probeCtx, home, "plugins.list", nil, &plugResp); ok && plugErr == nil {
		res.Plugins = plugResp.Plugins
	}
	return res
}

func newServiceCommands(
	env CLIEnv,
	resolveHome func() (string, error),
	homeExplicit func() bool,
) (*cobra.Command, []*cobra.Command) {
	return newServiceCommandsWithBackend(env, resolveHome, homeExplicit, defaultServiceBackend())
}

func newServiceCommandsWithBackend(
	env CLIEnv,
	resolveHome func() (string, error),
	homeExplicit func() bool,
	ops serviceBackend,
) (*cobra.Command, []*cobra.Command) {
	if ops.pollInterval <= 0 {
		ops.pollInterval = 100 * time.Millisecond
	}

	resolveServiceHome := func(st service.Status) (string, error) {
		if homeExplicit != nil && homeExplicit() {
			return resolveHome()
		}
		if strings.TrimSpace(st.HomeDir) != "" {
			return st.HomeDir, nil
		}
		return resolveHome()
	}

	svcCmd := &cobra.Command{
		Use:     "service",
		Aliases: []string{"system-service"},
		Short:   "Install and control the native cross-platform bcn supervisor service",
	}

	var installEnvFile, installBootstrap string
	var installForce bool
	installCmd := &cobra.Command{
		Use:   "install",
		Short: "Register bcn supervisor as a user-level service (launchd / systemd / Windows Task)",
		RunE: func(cmd *cobra.Command, _ []string) error {
			home, err := resolveHome()
			if err != nil {
				return err
			}
			exe, err := os.Executable()
			if err != nil {
				return err
			}
			envFile := strings.TrimSpace(installEnvFile)
			if envFile == "" {
				if uHome, err := os.UserHomeDir(); err == nil {
					envFile = service.DefaultEnvFilePath(runtime.GOOS, uHome)
				}
			} else if absEnv, err := filepath.Abs(envFile); err == nil {
				envFile = absEnv
			}
			bootFile := strings.TrimSpace(installBootstrap)
			if bootFile != "" {
				if absBoot, err := filepath.Abs(bootFile); err == nil {
					bootFile = absBoot
				}
			}
			boot, err := bootstrap.Load(home, bootFile)
			if err != nil {
				return err
			}
			cfgPath, err := ops.install(service.Spec{
				BinaryPath: exe,
				HomeDir:    home,
				LogDir:     boot.Logging.Dir,
				EnvFile:    envFile,
				Bootstrap:  bootFile,
				Force:      installForce,
			})
			if err != nil {
				return err
			}
			ui := newCLIUI(env, cmd.OutOrStdout())
			kv := []kvRow{
				{Key: "Platform", Value: runtime.GOOS},
				{Key: "Config", Value: cfgPath},
				{Key: "Home", Value: home},
				{Key: "Logs", Value: boot.Logging.Dir, Tone: toneMuted},
				{Key: "Env File", Value: envFile, Tone: toneMuted},
				{Key: "Next", Value: "bcn service start", Tone: toneBrand},
			}
			ui.println(ui.renderCard("System Service Installed", "installed", toneOK, kv))
			return nil
		},
	}
	installCmd.Flags().StringVar(&installEnvFile, "env-file", "", "Optional runtime environment file loaded by supervisor")
	installCmd.Flags().StringVar(&installBootstrap, "bootstrap", "", "Optional bootstrap.toml path passed to bcn run")
	installCmd.Flags().BoolVar(&installForce, "force", false, "Overwrite existing unmanaged service files")

	var supEnvFile, supBootstrap string
	superviseCmd := &cobra.Command{
		Use:    "supervise",
		Short:  "Run resident copy-and-respawn supervisor loop",
		Hidden: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			home, err := resolveHome()
			if err != nil {
				return err
			}
			boot, err := bootstrap.Load(home, supBootstrap)
			if err != nil {
				fmt.Fprintf(cmd.ErrOrStderr(), "warning: failed to load bootstrap config for supervisor logging, using defaults: %v\n", err)
				boot = bootstrap.Default(home)
			}
			var supOut io.Writer = cmd.OutOrStdout()
			var supErr io.Writer = cmd.ErrOrStderr()
			if rotLog, rotErr := openServiceLogWriter(boot.Logging); rotErr == nil {
				defer func() { _ = rotLog.Close() }()
				supOut = rotLog
				supErr = rotLog
			} else {
				fmt.Fprintf(cmd.ErrOrStderr(), "warning: failed to open rotating supervisor log, falling back to stdio: %v\n", rotErr)
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return service.RunSupervisor(ctx, service.SupervisorOptions{
				HomeDir:   home,
				EnvFile:   supEnvFile,
				Bootstrap: supBootstrap,
				Stdout:    supOut,
				Stderr:    supErr,
			})
		},
	}
	superviseCmd.Flags().StringVar(&supEnvFile, "env-file", "", "Optional environment file")
	superviseCmd.Flags().StringVar(&supBootstrap, "bootstrap", "", "Optional bootstrap.toml path")

	runStartOrRestart := func(cmd *cobra.Command, action string, waitTimeout time.Duration) error {
		st, err := ops.requireInstalled()
		if err != nil {
			return err
		}
		targetHome, err := resolveServiceHome(st)
		if err != nil {
			return err
		}

		// Endpoint conflict guard (0.3 parity): refuse to launch if another process owns the IPC socket while service is inactive.
		pre := ops.probeDaemon(cmd.Context(), targetHome)
		if !st.Active && pre.Health == "ready" {
			return fmt.Errorf("system service did not %s: endpoint is healthy while the native service is inactive", action)
		}

		prevRunID := ""
		if action == "restart" && pre.Info != nil {
			prevRunID = pre.Info.RunID
		}

		if action == "start" {
			if err := ops.start(); err != nil {
				return err
			}
		} else {
			if err := ops.restart(); err != nil {
				return err
			}
		}

		probe, err := waitForManagedServiceReady(cmd.Context(), ops, targetHome, prevRunID, waitTimeout)
		if err != nil {
			return fmt.Errorf("system service did not become ready: %w", err)
		}

		done := "started"
		if action == "restart" {
			done = "restarted"
		}
		ui := newCLIUI(env, cmd.OutOrStdout())
		ver := ""
		if probe.Info != nil && probe.Info.Version != "" {
			ver = " version=" + probe.Info.Version
		}
		ui.printf("system service %s platform=%s health=%s%s\n", done, st.Platform, ui.paint("ready", toneOK), ver)
		return nil
	}

	var startWait time.Duration
	startCmd := &cobra.Command{
		Use:   "start",
		Short: "Start the registered user-level service and wait until ready",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runStartOrRestart(cmd, "start", startWait)
		},
	}
	startCmd.Flags().DurationVar(&startWait, "wait-timeout", 30*time.Second, "Maximum time to wait for node IPC readiness")

	var restartWait time.Duration
	restartCmd := &cobra.Command{
		Use:   "restart",
		Short: "Restart the registered user-level service and wait until ready",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runStartOrRestart(cmd, "restart", restartWait)
		},
	}
	restartCmd.Flags().DurationVar(&restartWait, "wait-timeout", 30*time.Second, "Maximum time to wait for node IPC readiness")

	runStop := func(cmd *cobra.Command) error {
		st, err := ops.requireInstalled()
		if err != nil {
			return err
		}
		if err := ops.stop(); err != nil {
			return err
		}
		ui := newCLIUI(env, cmd.OutOrStdout())
		ui.printf("system service stopped platform=%s\n", st.Platform)
		return nil
	}

	stopCmd := &cobra.Command{
		Use:   "stop",
		Short: "Stop the registered user-level service",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runStop(cmd)
		},
	}

	var uninstallForce bool
	uninstallCmd := &cobra.Command{
		Use:   "uninstall",
		Short: "Stop and remove the user-level service registration",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := ops.uninstall(uninstallForce); err != nil {
				return err
			}
			ui := newCLIUI(env, cmd.OutOrStdout())
			ui.printf("system service uninstalled platform=%s\n", runtime.GOOS)
			return nil
		},
	}
	uninstallCmd.Flags().BoolVar(&uninstallForce, "force", false, "Remove existing unmanaged service files as well")

	statusCmd := &cobra.Command{
		Use:   "status",
		Short: "Report host service registration, daemon health, and live runtime state",
		RunE: func(cmd *cobra.Command, _ []string) error {
			st, err := ops.queryStatus()
			if err != nil {
				return err
			}
			targetHome, err := resolveServiceHome(st)
			if err != nil {
				return err
			}
			probe := ops.probeDaemon(cmd.Context(), targetHome)
			ui := newCLIUI(env, cmd.OutOrStdout())
			renderServiceStatus(ui, st, targetHome, probe)
			return nil
		},
	}

	svcCmd.AddCommand(installCmd, superviseCmd, uninstallCmd, startCmd, stopCmd, restartCmd, statusCmd)

	// Top-level deprecated shortcuts forwarding to `bcn service <action>` (0.3 parity).
	deprecated := make([]*cobra.Command, 0, 3)
	for _, op := range []string{"start", "stop", "restart"} {
		action := op
		var depWait time.Duration
		depCmd := &cobra.Command{
			Use:    action,
			Short:  fmt.Sprintf("Deprecated; forwards to `bcn service %s`", action),
			Hidden: true,
			RunE: func(cmd *cobra.Command, _ []string) error {
				fmt.Fprintf(cmd.ErrOrStderr(), "DeprecationWarning: `bcn %s` is deprecated; use `bcn service %s` (or `bcn system-service %s`) instead.\n", action, action, action)
				if action == "stop" {
					return runStop(cmd)
				}
				return runStartOrRestart(cmd, action, depWait)
			},
		}
		if action != "stop" {
			depCmd.Flags().DurationVar(&depWait, "wait-timeout", 30*time.Second, "Maximum time to wait for node IPC readiness")
		}
		deprecated = append(deprecated, depCmd)
	}

	return svcCmd, deprecated
}

func waitForManagedServiceReady(
	ctx context.Context,
	ops serviceBackend,
	home, prevRunID string,
	timeout time.Duration,
) (daemonProbe, error) {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	deadline := time.Now().Add(timeout)

	var last daemonProbe
	for {
		last = ops.probeDaemon(ctx, home)
		if last.Health == "ready" {
			rotated := prevRunID == "" || (last.Info != nil && last.Info.RunID != "" && last.Info.RunID != prevRunID)
			if rotated {
				finalSt, stErr := ops.queryStatus()
				if stErr == nil && !finalSt.Active {
					return last, fmt.Errorf("native service is not active (%s)", finalSt.Detail)
				}
				return last, nil
			}
		}
		if time.Now().After(deadline) {
			if prevRunID != "" && last.Health == "ready" && last.Info != nil && last.Info.RunID == prevRunID {
				return last, errors.New("timed out waiting for restarted node instance (previous runId still active)")
			}
			if last.Error != "" {
				return last, fmt.Errorf("%s (%s)", last.Health, last.Error)
			}
			return last, errors.New(last.Health)
		}
		select {
		case <-ctx.Done():
			return last, ctx.Err()
		case <-time.After(ops.pollInterval):
		}
	}
}

func renderServiceStatus(ui *cliUI, st service.Status, home string, probe daemonProbe) {
	yesNo := func(b bool) string {
		if b {
			return "yes"
		}
		return "no"
	}

	kv := []kvRow{
		{Key: "Platform", Value: st.Platform},
		{Key: "Installed", Value: yesNo(st.Registered), Tone: ui.toneForStatus(yesNo(st.Registered))},
		{Key: "Enabled", Value: yesNo(st.Enabled), Tone: ui.toneForStatus(yesNo(st.Enabled))},
		{Key: "Active", Value: yesNo(st.Active), Tone: ui.toneForStatus(yesNo(st.Active))},
		{Key: "Health", Value: probe.Health, Tone: ui.toneForStatus(probe.Health)},
	}
	if st.Detail != "" {
		kv = append(kv, kvRow{Key: "Detail", Value: st.Detail, Tone: toneMuted})
	}
	kv = append(kv,
		kvRow{Key: "Config", Value: st.ConfigPath, Tone: toneMuted},
		kvRow{Key: "Home", Value: home},
	)

	if probe.Error != "" {
		kv = append(kv, kvRow{Key: "IPC Error", Value: probe.Error, Tone: toneDanger})
	}

	if probe.Info != nil {
		verText := "bcn " + probe.Info.Version
		verTone := toneBrand
		if probe.Info.Version != "" && probe.Info.Version != HostVersion {
			verText += fmt.Sprintf(" (CLI is %s)", HostVersion)
			verTone = toneWarn
		}
		kv = append(kv, kvRow{Key: "Version", Value: verText, Tone: verTone})
		if probe.Info.AvailableVersion != "" {
			kv = append(kv, kvRow{
				Key:   "Upgrade",
				Value: fmt.Sprintf("%s -> %s available (run `bcn upgrade`)", probe.Info.Version, probe.Info.AvailableVersion),
				Tone:  toneActive,
			})
		}
		if probe.Info.StartedAtMs > 0 {
			uptime := time.Since(time.UnixMilli(probe.Info.StartedAtMs))
			kv = append(kv, kvRow{Key: "Uptime", Value: formatDurationHuman(uptime)})
		}
		if probe.Info.Endpoint != "" {
			kv = append(kv, kvRow{Key: "IPC", Value: probe.Info.Endpoint, Tone: toneMuted})
		}
		if len(probe.Plugins) > 0 {
			var enabled, pending, disabled int
			for _, p := range probe.Plugins {
				switch {
				case p.Status == plugin.StatusPendingApproval:
					pending++
				case !p.Enabled:
					disabled++
				default:
					enabled++
				}
			}
			summary := fmt.Sprintf("%d enabled", enabled)
			tone := toneOK
			if pending > 0 {
				summary += fmt.Sprintf(", %d pending approval", pending)
				tone = toneWarn
			}
			if disabled > 0 {
				summary += fmt.Sprintf(", %d disabled", disabled)
			}
			kv = append(kv, kvRow{Key: "Plugins", Value: summary, Tone: tone})
		}
	}

	var extra []string
	if len(probe.Activity) > 0 {
		rows := make([][]string, 0, len(probe.Activity))
		for _, a := range probe.Activity {
			chParts := make([]string, 0, len(a.Channels))
			for _, c := range a.Channels {
				if c.State != "" && c.State != "running" {
					chParts = append(chParts, fmt.Sprintf("%s (%s)", c.PluginID, c.State))
				} else {
					chParts = append(chParts, c.PluginID)
				}
			}
			hParts := make([]string, 0, len(a.Runtimes))
			for _, r := range a.Runtimes {
				if r.State != "" && r.State != "running" {
					hParts = append(hParts, fmt.Sprintf("%s (%s)", r.PluginID, r.State))
				} else {
					hParts = append(hParts, r.PluginID)
				}
			}
			lastEv := "-"
			if a.Event != "" && a.EventAtMs != nil {
				lastEv = fmt.Sprintf("%s %s", a.Event, formatClock(*a.EventAtMs))
			}
			rows = append(rows, []string{
				a.Name,
				strings.Join(chParts, ", "),
				strings.Join(hParts, ", "),
				a.State,
				formatUsageToday(a.Usage),
				lastEv,
			})
		}
		extra = append(extra, ui.renderTable(
			[]string{"AGENT", "CHANNELS", "HARNESSES", "STATE", "TODAY", "LAST EVENT"},
			rows,
			func(_ int, col int, val string) uiTone {
				switch col {
				case 3:
					return ui.toneForStatus(val)
				case 5:
					if val == "-" {
						return toneMuted
					}
				}
				return toneDefault
			},
		))
	}

	if probe.Info != nil && len(probe.Info.Bridges) > 0 {
		rows := make([][]string, 0, len(probe.Info.Bridges))
		for _, br := range probe.Info.Bridges {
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

	if !st.Registered && probe.Health == "unreachable" {
		extra = append(extra, ui.paint("Run `bcn service install` to register the host service.", toneMuted))
	}

	ui.println(ui.renderCard("Bazaar Compute Node Service", probe.Health, ui.toneForStatus(probe.Health), kv, extra...))
}
