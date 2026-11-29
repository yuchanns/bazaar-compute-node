package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/spf13/cobra"

	cmdsqlite "github.com/yuchanns/bazaar-compute-node/cmd/internal/sqlite"
	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/node/harness"
	"github.com/yuchanns/bazaar-compute-node/internal/node/ipc"
	"github.com/yuchanns/bazaar-compute-node/internal/node/orchestrator"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

func newAgentCmd(env CLIEnv, resolveHome func() (string, error), configPath *string) *cobra.Command {
	if configPath == nil {
		var empty string
		configPath = &empty
	}

	agentCmd := &cobra.Command{
		Use:   "agent",
		Short: "Configure agents, inspect runtimes/quotas, and review incoming conversations",
	}

	agentCmd.AddCommand(
		newAgentListCmd(env, resolveHome, configPath),
		newAgentQuotaCmd(env, resolveHome, configPath),
		newAgentInspectCmd(env, resolveHome, configPath),
		newAgentAddCmd(env, resolveHome, configPath),
		newAgentEditCmd(env, resolveHome, configPath),
		newAgentRemoveCmd(env, resolveHome, configPath),
		newAgentReviewCmd(env, resolveHome, configPath),
	)
	return agentCmd
}

var (
	errConfigSourceMismatch = errors.New("the sidecar belongs to another configuration; select its configuration or endpoint")
	// 0.3 parity (agent/command/cli.py:24, F57): exact path segment constraint for --set/--unset.
	cliOptionPathRe = regexp.MustCompile(`^(?:[0-9]+\.)?[A-Za-z_][A-Za-z0-9_-]*(?:\.[A-Za-z_][A-Za-z0-9_-]*)*$`)
)

func canonicalFilePath(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	p = expandHomeDir(p)
	if abs, err := filepath.Abs(p); err == nil {
		p = abs
	}
	if eval, err := filepath.EvalSymlinks(p); err == nil {
		p = eval
	}
	return filepath.Clean(p)
}

// resolveOnlineAdmin checks whether an online node for home manages configPath (0.3 parity F55/F56).
// When an explicit --config points to the same file as the running daemon, online=true so operations
// route through live IPC coordination instead of bypassing the daemon.
func resolveOnlineAdmin(ctx context.Context, home, configPath string) (bool, error) {
	var info nodeInfoResp
	online, err := ipc.CallAdmin(ctx, home, "node.info", nil, &info)
	if !online {
		return false, nil
	}
	if err != nil {
		return true, err
	}
	if strings.TrimSpace(configPath) == "" {
		return true, nil
	}
	selected := canonicalFilePath(resolveConfigPath(home, configPath))
	running := strings.TrimSpace(info.ConfigPath)
	if running == "" {
		running = filepath.Join(home, "config.toml")
	}
	running = canonicalFilePath(running)
	if selected != running {
		return false, errConfigSourceMismatch
	}
	return true, nil
}

func loadConfiguredConfig(ctx context.Context, home, configPath string) (config.Config, error) {
	online, checkErr := resolveOnlineAdmin(ctx, home, configPath)
	if online {
		if checkErr != nil {
			return config.Config{}, checkErr
		}
		var resp struct {
			Config   config.Config `json:"config"`
			Revision int64         `json:"revision"`
		}
		ok, err := ipc.CallAdmin(ctx, home, "config.get", nil, &resp)
		if ok {
			if err != nil {
				return config.Config{}, err
			}
			if resp.Config.Revision == 0 && resp.Revision > 0 {
				resp.Config.Revision = resp.Revision
			}
			return resp.Config, nil
		}
	} else if checkErr != nil && !errors.Is(checkErr, errConfigSourceMismatch) {
		return config.Config{}, checkErr
	}
	return (&config.FileStore{
		Path:                resolveConfigPath(home, configPath),
		AllowedTopLevelKeys: []string{"logging"},
	}).Load()
}

func saveConfiguredConfig(ctx context.Context, home, configPath string, cfg config.Config, expectedRevision int64) (config.Config, error) {
	online, checkErr := resolveOnlineAdmin(ctx, home, configPath)
	if checkErr != nil {
		return config.Config{}, checkErr
	}
	if online {
		var resp struct {
			Config   config.Config `json:"config"`
			Revision int64         `json:"revision"`
		}
		ok, err := ipc.CallAdmin(ctx, home, "config.save", map[string]any{
			"config":           cfg,
			"expectedRevision": expectedRevision,
		}, &resp)
		if ok {
			if err != nil {
				if rpcErr, isRPC := errors.AsType[*ipc.RPCError](err); isRPC && rpcErr.Code == "CONFIG_APPLY_FAILED" {
					return config.Config{}, fmt.Errorf("configuration saved but not applied: %s", rpcErr.Message)
				}
				return config.Config{}, err
			}
			if resp.Config.Revision == 0 && resp.Revision > 0 {
				resp.Config.Revision = resp.Revision
			}
			return resp.Config, nil
		}
	}
	saved, err := (&config.FileStore{
		Path:                resolveConfigPath(home, configPath),
		AllowedTopLevelKeys: []string{"logging"},
	}).SaveWith(cfg, expectedRevision, encodeCLIConfigDoc)
	if err != nil {
		return config.Config{}, err
	}
	// If a node came online for this config source right as we wrote it, reload and propagate any apply error (0.3 F55).
	if onlineNow, rerr := resolveOnlineAdmin(ctx, home, configPath); onlineNow && rerr == nil {
		if ok, reloadErr := ipc.CallAdmin(ctx, home, "config.reload", nil, nil); ok && reloadErr != nil {
			return saved, fmt.Errorf("configuration saved but not applied: %w", reloadErr)
		}
	}
	return saved, nil
}

func newAgentListCmd(env CLIEnv, resolveHome func() (string, error), configPath *string) *cobra.Command {
	var showQuota bool
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List configured agents and live runtime activity when online",
		RunE: func(cmd *cobra.Command, _ []string) error {
			home, err := resolveHome()
			if err != nil {
				return err
			}
			cfg, err := loadConfiguredConfig(cmd.Context(), home, *configPath)
			if err != nil {
				return err
			}
			ui := newCLIUI(env, cmd.OutOrStdout())
			if len(cfg.Agents) == 0 {
				ui.println("No agents configured.")
				return nil
			}
			actByID := make(map[string]orchestrator.AgentActivity)
			online := false
			if isOnline, checkErr := resolveOnlineAdmin(cmd.Context(), home, *configPath); isOnline && checkErr == nil {
				var resp struct {
					Agents []orchestrator.AgentActivity `json:"agents"`
				}
				if ok, rpcErr := ipc.CallAdmin(cmd.Context(), home, "agents.activity", map[string]any{
					"refreshQuota": true,
				}, &resp); ok && rpcErr == nil {
					online = true
					for _, a := range resp.Agents {
						actByID[a.ID] = a
					}
				}
			}

			var headers []string
			stateCol := 4
			if showQuota {
				headers = []string{"NAME", "MODE", "CHANNELS", "HARNESSES", "STATE", "TODAY", "QUOTA", "LAST EVENT"}
			} else {
				headers = []string{"NAME", "MODE", "CHANNELS", "HARNESSES", "STATE", "TODAY", "LAST EVENT"}
			}

			rows := make([][]string, 0, len(cfg.Agents))
			var failures []string
			for _, a := range cfg.Agents {
				chNames := joinPluginIDs(a.Channels)
				hNames := joinPluginIDs(a.Harnesses)
				state := "offline"
				todayStr := "-"
				lastEv := "-"
				quotaStr := "-"
				if online {
					if act, ok := actByID[a.ID]; ok {
						state = act.State
						todayStr = formatUsageToday(act.Usage)
						if act.Event != "" && act.EventAtMs != nil {
							lastEv = fmt.Sprintf("%s %s", act.Event, formatClock(*act.EventAtMs))
						}
						if showQuota {
							quotaStr = summarizeRuntimesQuota(act.Runtimes)
						}
						if reason := summarizeAgentIssues(act); reason != "" {
							failures = append(failures, fmt.Sprintf("%s: %s", a.Name, reason))
						}
					} else {
						state = "stopped"
					}
				}
				if showQuota {
					rows = append(rows, []string{a.Name, a.Mode, chNames, hNames, state, todayStr, quotaStr, lastEv})
				} else {
					rows = append(rows, []string{a.Name, a.Mode, chNames, hNames, state, todayStr, lastEv})
				}
			}

			ui.println(ui.renderTable(headers, rows, func(_ int, col int, val string) uiTone {
				switch {
				case col == 1:
					if val == config.ModeDangerousIndividual {
						return toneWarn
					}
					return toneMuted
				case col == stateCol:
					return ui.toneForStatus(val)
				case col == len(headers)-1 && val == "-":
					return toneMuted
				case col == 5 && val == "-":
					return toneMuted
				}
				return toneDefault
			}))
			for _, f := range failures {
				ui.println("  " + ui.paint("! "+f, toneWarn))
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&showQuota, "quota", false, "Include live harness account quota summary")
	return cmd
}

func joinPluginIDs(items []config.PluginConfig) string {
	if len(items) == 0 {
		return "-"
	}
	names := make([]string, 0, len(items))
	for _, item := range items {
		label := item.PluginID
		if !item.IsEnabled() {
			label += " (disabled)"
		}
		names = append(names, label)
	}
	return strings.Join(names, ", ")
}

func summarizeAgentIssues(act orchestrator.AgentActivity) string {
	var parts []string
	for _, ch := range act.Channels {
		if ch.Error != "" {
			parts = append(parts, fmt.Sprintf("channel %s: %s", ch.ID, ch.Error))
		}
	}
	for _, rt := range act.Runtimes {
		switch rt.State {
		case "banned":
			parts = append(parts, fmt.Sprintf("harness %s banned", rt.ID))
		case "failed":
			if rt.Error != "" {
				parts = append(parts, fmt.Sprintf("harness %s: %s", rt.ID, rt.Error))
			} else {
				parts = append(parts, fmt.Sprintf("harness %s failed", rt.ID))
			}
		}
	}
	return strings.Join(parts, "; ")
}

func newAgentQuotaCmd(env CLIEnv, resolveHome func() (string, error), configPath *string) *cobra.Command {
	var refresh bool
	cmd := &cobra.Command{
		Use:   "quota [agent]",
		Short: "Show account quota windows for configured agent harnesses",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			home, err := resolveHome()
			if err != nil {
				return err
			}
			filter := ""
			if len(args) == 1 {
				filter = strings.TrimSpace(args[0])
			}
			var reports []orchestrator.AgentQuotaReport
			usedOnline := false
			if isOnline, checkErr := resolveOnlineAdmin(cmd.Context(), home, *configPath); isOnline {
				if checkErr != nil {
					return checkErr
				}
				var resp struct {
					Quotas []orchestrator.AgentQuotaReport `json:"quotas"`
				}
				ok, rpcErr := ipc.CallAdmin(cmd.Context(), home, "agents.quota", map[string]any{
					"agent":   filter,
					"refresh": refresh,
				}, &resp)
				if ok {
					if rpcErr != nil {
						return rpcErr
					}
					reports = resp.Quotas
					usedOnline = true
				}
			}
			if !usedOnline {
				cfg, err := loadConfiguredConfig(cmd.Context(), home, *configPath)
				if err != nil {
					return err
				}
				store := plugin.NewPackageStore(home, plugin.HostNode, HostVersion)
				for _, a := range cfg.Agents {
					// 0.3 parity (F54): exact case-sensitive selector match.
					if filter != "" && a.ID != filter && a.Name != filter {
						continue
					}
					wsDir := filepath.Join(home, "workspaces", a.ID)
					if mkErr := os.MkdirAll(wsDir, 0o700); mkErr != nil {
						return fmt.Errorf("create agent workspace %s: %w", wsDir, mkErr)
					}
					rep := orchestrator.AgentQuotaReport{AgentID: a.ID, AgentName: a.Name}
					for _, hcfg := range a.Harnesses {
						if !hcfg.IsEnabled() {
							continue
						}
						rt := orchestrator.RuntimeStatus{ID: hcfg.ID, PluginID: hcfg.PluginID, State: "offline"}
						inst, startErr := plugin.StartInstance(cmd.Context(), store, hcfg.PluginID, plugin.InstanceConfig{
							InstanceID:   "cli-quota:" + a.ID + ":" + hcfg.ID,
							WorkspaceDir: wsDir,
							Secrets:      plugin.ExtractWriteOnlySecrets(store, hcfg.PluginID, hcfg.Options),
						})
						if startErr != nil {
							rt.QuotaError = startErr.Error()
							rep.Runtimes = append(rep.Runtimes, rt)
							continue
						}
						ad, adErr := harness.NewAdapter(hcfg.ID, inst, hcfg.Options)
						if adErr != nil {
							_ = inst.Stop()
							rt.QuotaError = adErr.Error()
							rep.Runtimes = append(rep.Runtimes, rt)
							continue
						}
						qctx, cancel := context.WithTimeout(cmd.Context(), 30*time.Second)
						snap, qErr := ad.ReadQuota(qctx, wsDir)
						cancel()
						_ = ad.Stop()
						rt.Quota = snap
						if qErr != nil {
							rt.QuotaError = qErr.Error()
						}
						rep.Runtimes = append(rep.Runtimes, rt)
					}
					reports = append(reports, rep)
				}
			}
			ui := newCLIUI(env, cmd.OutOrStdout())
			if len(reports) == 0 {
				ui.println("No matching agents found.")
				return nil
			}
			return renderQuotaReportsUI(ui, reports)
		},
	}
	cmd.Flags().BoolVar(&refresh, "refresh", true, "Force a live quota refresh instead of using cached snapshots")
	return cmd
}

func renderQuotaReports(out io.Writer, reports []orchestrator.AgentQuotaReport) error {
	ui := newCLIUI(CLIEnv{Out: out, IsTTY: func() bool { return false }}, out)
	return renderQuotaReportsUI(ui, reports)
}

func renderQuotaReportsUI(ui *cliUI, reports []orchestrator.AgentQuotaReport) error {
	rows := make([][]string, 0)
	pctByRow := make(map[int]float64)

	for _, rep := range reports {
		for _, rt := range rep.Runtimes {
			harnessCol := fmt.Sprintf("%s (%s)", rt.ID, rt.PluginID)
			if rt.Quota == nil || len(rt.Quota.Windows) == 0 {
				status := "unavailable"
				if rt.QuotaError != "" {
					status = "error: " + rt.QuotaError
				}
				rows = append(rows, []string{rep.AgentName, harnessCol, rt.State, "-", status, "-"})
				continue
			}
			stateLabel := rt.State
			if rt.QuotaError != "" {
				stateLabel = rt.State + " (stale)"
				observed := "cached"
				if rt.Quota.ObservedAtMs > 0 {
					observed = "cached " + formatClock(rt.Quota.ObservedAtMs)
				}
				rows = append(rows, []string{rep.AgentName, harnessCol, stateLabel, "[" + observed + "]", "error: " + rt.QuotaError, "-"})
			}
			for _, w := range rt.Quota.Windows {
				label := formatQuotaWindowLabel(w)
				resets := "-"
				if w.ResetsAtMs != nil && *w.ResetsAtMs > 0 {
					resets = time.UnixMilli(*w.ResetsAtMs).Local().Format("2006-01-02 15:04")
				}
				rowIdx := len(rows)
				pctByRow[rowIdx] = w.RemainingPercent
				rows = append(rows, []string{
					rep.AgentName,
					harnessCol,
					stateLabel,
					label,
					fmt.Sprintf("%.0f%%", math.Round(w.RemainingPercent)),
					resets,
				})
			}
		}
	}

	ui.println(ui.renderTable(
		[]string{"AGENT", "HARNESS", "STATE", "WINDOW", "REMAINING", "RESETS"},
		rows,
		func(row, col int, val string) uiTone {
			switch col {
			case 2:
				return ui.toneForStatus(val)
			case 4:
				if pct, ok := pctByRow[row]; ok {
					return toneForRemainingPercent(pct)
				}
				return ui.toneForStatus(val)
			case 5:
				if val == "-" {
					return toneMuted
				}
			}
			return toneDefault
		},
	))
	return nil
}

func newAgentInspectCmd(env CLIEnv, resolveHome func() (string, error), configPath *string) *cobra.Command {
	var refresh bool
	cmd := &cobra.Command{
		Use:   "inspect [agent]",
		Short: "Inspect configured agent harnesses (availability, version, models, skills, MCP)",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			home, err := resolveHome()
			if err != nil {
				return err
			}
			filter := ""
			if len(args) == 1 {
				filter = strings.TrimSpace(args[0])
			}
			var reports []orchestrator.HarnessInspectReport
			usedOnline := false
			if isOnline, checkErr := resolveOnlineAdmin(cmd.Context(), home, *configPath); isOnline {
				if checkErr != nil {
					return checkErr
				}
				var resp struct {
					Inspections []orchestrator.HarnessInspectReport `json:"inspections"`
				}
				ok, rpcErr := ipc.CallAdmin(cmd.Context(), home, "agents.inspect", map[string]any{
					"agent":   filter,
					"refresh": refresh,
				}, &resp)
				if ok {
					if rpcErr != nil {
						return rpcErr
					}
					reports = resp.Inspections
					usedOnline = true
				}
			}
			if !usedOnline {
				cfg, err := loadConfiguredConfig(cmd.Context(), home, *configPath)
				if err != nil {
					return err
				}
				store := plugin.NewPackageStore(home, plugin.HostNode, HostVersion)
				for _, a := range cfg.Agents {
					// 0.3 parity (F54): exact case-sensitive selector match.
					if filter != "" && a.ID != filter && a.Name != filter {
						continue
					}
					wsDir := filepath.Join(home, "workspaces", a.ID)
					if mkErr := os.MkdirAll(wsDir, 0o700); mkErr != nil {
						return fmt.Errorf("create agent workspace %s: %w", wsDir, mkErr)
					}
					for _, hcfg := range a.Harnesses {
						if !hcfg.IsEnabled() {
							continue
						}
						rep := orchestrator.HarnessInspectReport{
							AgentID:   a.ID,
							AgentName: a.Name,
							HarnessID: hcfg.ID,
							PluginID:  hcfg.PluginID,
						}
						inst, startErr := plugin.StartInstance(cmd.Context(), store, hcfg.PluginID, plugin.InstanceConfig{
							InstanceID:   "cli-inspect:" + a.ID + ":" + hcfg.ID,
							WorkspaceDir: wsDir,
							Secrets:      plugin.ExtractWriteOnlySecrets(store, hcfg.PluginID, hcfg.Options),
						})
						if startErr != nil {
							rep.Result = harness.InspectResult{Available: false, Error: startErr.Error()}
							reports = append(reports, rep)
							continue
						}
						ad, adErr := harness.NewAdapter(hcfg.ID, inst, hcfg.Options)
						if adErr != nil {
							_ = inst.Stop()
							rep.Result = harness.InspectResult{Available: false, Error: adErr.Error()}
							reports = append(reports, rep)
							continue
						}
						// 0.3 parity (management.py:352-373, F53): 10s inspect timeout.
						ictx, cancel := context.WithTimeout(cmd.Context(), 10*time.Second)
						res, inspectErr := ad.Inspect(ictx, wsDir)
						cancel()
						_ = ad.Stop()
						if inspectErr != nil && res.Error == "" {
							res.Available = false
							res.Error = inspectErr.Error()
						}
						rep.Result = res
						reports = append(reports, rep)
					}
				}
			}
			ui := newCLIUI(env, cmd.OutOrStdout())
			if len(reports) == 0 {
				ui.println("No matching agent harnesses found.")
				return nil
			}
			rows := make([][]string, 0, len(reports))
			for _, r := range reports {
				ver := r.Result.Version
				if ver == "" {
					ver = "-"
				}
				errText := r.Result.Error
				if errText == "" {
					errText = "-"
				}
				rows = append(rows, []string{
					r.AgentName,
					fmt.Sprintf("%s (%s)", r.HarnessID, r.PluginID),
					fmt.Sprintf("%v", r.Result.Available),
					ver,
					strconv.Itoa(len(r.Result.Models)),
					strconv.Itoa(len(r.Result.Skills)),
					formatInspectMCPColumn(r.Result.MCPServers),
					errText,
				})
			}
			ui.println(ui.renderTable(
				[]string{"AGENT", "HARNESS", "AVAILABLE", "VERSION", "MODELS", "SKILLS", "MCP", "ERROR"},
				rows,
				func(_ int, col int, val string) uiTone {
					switch col {
					case 2:
						return ui.toneForStatus(val)
					case 7:
						if val != "-" {
							return toneDanger
						}
						return toneMuted
					}
					return toneDefault
				},
			))
			return nil
		},
	}
	cmd.Flags().BoolVar(&refresh, "refresh", true, "Bypass cached inspection results when node is online")
	return cmd
}

// formatInspectMCPColumn preserves both Connection and Auth dimensions for MCP servers (0.3 parity F95).
func formatInspectMCPColumn(servers []harness.InspectMCPServer) string {
	if len(servers) == 0 {
		return "0"
	}
	parts := make([]string, 0, len(servers))
	for _, s := range servers {
		var dims []string
		if s.Connection != "" {
			dims = append(dims, "conn="+s.Connection)
		}
		if s.Auth != "" {
			dims = append(dims, "auth="+s.Auth)
		}
		if len(dims) == 0 && s.Status != "" {
			dims = append(dims, s.Status)
		}
		if len(dims) > 0 {
			parts = append(parts, fmt.Sprintf("%s(%s)", s.Name, strings.Join(dims, ",")))
		} else {
			parts = append(parts, s.Name)
		}
	}
	return fmt.Sprintf("%d [%s]", len(servers), strings.Join(parts, "; "))
}

func formatCompactTokens(n int64) string {
	switch {
	case n >= 1_000_000_000_000:
		return fmt.Sprintf("%.1fT", float64(n)/1e12)
	case n >= 1_000_000_000:
		return fmt.Sprintf("%.1fB", float64(n)/1e9)
	case n >= 1_000_000:
		return fmt.Sprintf("%.1fM", float64(n)/1e6)
	case n >= 1_000:
		return fmt.Sprintf("%.0fK", float64(n)/1e3)
	default:
		return fmt.Sprintf("%d", n)
	}
}

func formatUsageToday(u orchestrator.UsageSummary) string {
	parts := []string{formatCompactTokens(u.Input), formatCompactTokens(u.Output), formatCompactTokens(u.Cached)}
	if u.CostUSD != nil {
		parts = append(parts, fmt.Sprintf("$%.2f", *u.CostUSD))
	}
	return strings.Join(parts, "/")
}

func formatClock(ms int64) string {
	t := time.UnixMilli(ms).Local()
	now := time.Now().Local()
	midnight := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	if !t.Before(midnight) {
		return t.Format("15:04:05")
	}
	return t.Format("2006-01-02 15:04:05")
}

func formatQuotaWindowLabel(w harness.QuotaWindow) string {
	parts := make([]string, 0, 2)
	name := strings.TrimSpace(w.Label)
	if name == "" {
		name = strings.TrimSpace(w.Group)
	}
	if name != "" {
		parts = append(parts, name)
	}
	if w.DurationMinutes != nil && *w.DurationMinutes > 0 {
		m := *w.DurationMinutes
		switch {
		case m%(7*24*60) == 0:
			parts = append(parts, fmt.Sprintf("%dw", m/(7*24*60)))
		case m%(24*60) == 0:
			parts = append(parts, fmt.Sprintf("%dd", m/(24*60)))
		case m%60 == 0:
			parts = append(parts, fmt.Sprintf("%dh", m/60))
		default:
			parts = append(parts, fmt.Sprintf("%dm", m))
		}
	}
	if len(parts) == 0 {
		return "default"
	}
	return strings.Join(parts, " ")
}

func summarizeRuntimesQuota(runtimes []orchestrator.RuntimeStatus) string {
	var parts []string
	for _, rt := range runtimes {
		if rt.Quota == nil || len(rt.Quota.Windows) == 0 {
			if rt.QuotaError != "" {
				parts = append(parts, rt.ID+"[error]")
			}
			continue
		}
		var winParts []string
		for _, w := range rt.Quota.Windows {
			winParts = append(winParts, fmt.Sprintf("%s:%.0f%%", formatQuotaWindowLabel(w), math.Round(w.RemainingPercent)))
		}
		suffix := ""
		if rt.QuotaError != "" {
			suffix = " stale"
		}
		parts = append(parts, rt.ID+"["+strings.Join(winParts, ",")+suffix+"]")
	}
	if len(parts) == 0 {
		return "-"
	}
	return strings.Join(parts, " ")
}

func resolveInstalledPluginID(store *plugin.PackageStore, kind plugin.Kind, raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || store == nil {
		return trimmed
	}
	receipts, err := store.List()
	if err != nil {
		return trimmed
	}
	for _, r := range receipts {
		if r.Kind == kind && r.ID == trimmed {
			return r.ID
		}
	}
	prefixed := string(kind) + "-" + trimmed
	for _, r := range receipts {
		if r.Kind == kind && r.ID == prefixed {
			return r.ID
		}
	}
	return trimmed
}

// replaceProviderList builds a new ordered provider list preserving existing options and secrets
// for matching plugin IDs in FIFO order (0.3 parity).
func replaceProviderList(existing []config.PluginConfig, selected []string) []config.PluginConfig {
	pool := make([]config.PluginConfig, len(existing))
	copy(pool, existing)
	used := make([]bool, len(pool))
	out := make([]config.PluginConfig, 0, len(selected))

	for _, pid := range selected {
		matchIdx := -1
		for i, item := range pool {
			if !used[i] && item.PluginID == pid {
				matchIdx = i
				break
			}
		}
		if matchIdx >= 0 {
			used[matchIdx] = true
			cloned := pool[matchIdx]
			if cloned.Options != nil {
				optCopy := make(map[string]any, len(cloned.Options))
				maps.Copy(optCopy, cloned.Options)
				cloned.Options = optCopy
			} else {
				cloned.Options = map[string]any{}
			}
			out = append(out, cloned)
		} else {
			out = append(out, config.PluginConfig{
				PluginID: pid,
				Options:  map[string]any{},
			})
		}
	}

	// Ensure every entry has a unique non-empty instance ID.
	seenIDs := make(map[string]struct{}, len(out))
	counters := make(map[string]int, len(out))
	for i := range out {
		if out[i].ID != "" {
			if _, dup := seenIDs[out[i].ID]; !dup {
				seenIDs[out[i].ID] = struct{}{}
				continue
			}
		}
		for {
			counters[out[i].PluginID]++
			cand := fmt.Sprintf("%s-%d", out[i].PluginID, counters[out[i].PluginID])
			if _, dup := seenIDs[cand]; !dup {
				out[i].ID = cand
				seenIDs[cand] = struct{}{}
				break
			}
		}
	}
	return out
}

func newAgentAddCmd(env CLIEnv, resolveHome func() (string, error), configPath *string) *cobra.Command {
	var name, mode, sandbox, reviewReply string
	var idleTimeout float64
	var channels, harnesses, sets []string

	cmd := &cobra.Command{
		Use:   "add",
		Short: "Create a new agent configuration",
		RunE: func(cmd *cobra.Command, _ []string) error {
			home, err := resolveHome()
			if err != nil {
				return err
			}
			cfg, err := loadConfiguredConfig(cmd.Context(), home, *configPath)
			if err != nil {
				return err
			}
			store := plugin.NewPackageStore(home, plugin.HostNode, HostVersion)

			resolvedChannels := make([]string, 0, len(channels))
			for _, ch := range channels {
				resolvedChannels = append(resolvedChannels, resolveInstalledPluginID(store, plugin.KindChannel, ch))
			}
			resolvedHarnesses := make([]string, 0, len(harnesses))
			for _, h := range harnesses {
				resolvedHarnesses = append(resolvedHarnesses, resolveInstalledPluginID(store, plugin.KindHarness, h))
			}

			agent := config.AgentConfig{
				ID:                 config.NewAgentID(),
				Name:               name,
				Mode:               mode,
				Sandbox:            sandbox,
				IdleTimeoutSeconds: idleTimeout,
				ReviewReply:        reviewReply,
				Channels:           replaceProviderList(nil, resolvedChannels),
				Harnesses:          replaceProviderList(nil, resolvedHarnesses),
			}
			sandboxExplicit := cmd.Flags().Changed("sandbox")
			if err := applySetFlags(&agent, sets, &sandboxExplicit); err != nil {
				return err
			}
			if agent.Mode == config.ModeDangerousIndividual && !sandboxExplicit {
				agent.Sandbox = config.SandboxDangerFullAccess
			}

			cfg.Agents = append(cfg.Agents, agent)
			saved, err := saveConfiguredConfig(cmd.Context(), home, *configPath, cfg, cfg.Revision)
			if err != nil {
				return err
			}
			ui := newCLIUI(env, cmd.OutOrStdout())
			ui.printf("Created agent %s (%s) [revision=%d].\n", ui.paint(agent.Name, toneBrand), agent.ID, saved.Revision)
			return nil
		},
	}
	cmd.Flags().StringVar(&name, "name", "", "Unique agent name")
	cmd.Flags().StringVar(&mode, "mode", config.ModeSession, "Actor isolation mode: session or dangerous_individual")
	cmd.Flags().StringVar(&sandbox, "sandbox", config.SandboxWorkspaceWrite, "Sandbox policy: workspace-write or danger-full-access")
	cmd.Flags().Float64Var(&idleTimeout, "idle-timeout", 0, "Idle teardown seconds (0 disables; 0.3 default)")
	cmd.Flags().StringVar(&reviewReply, "review-reply", "", "Optional auto-reply sent to unreviewed conversations")
	cmd.Flags().StringArrayVar(&channels, "channel", nil, "Channel plugin ID or short name (repeatable)")
	cmd.Flags().StringArrayVar(&harnesses, "harness", nil, "Harness plugin ID or short name in priority order (repeatable)")
	cmd.Flags().StringArrayVar(&sets, "set", nil, "Set agent/channel/harness option as SCOPE[.POS].KEY=VALUE or ID.KEY=VALUE (repeatable)")
	_ = cmd.MarkFlagRequired("name")
	return cmd
}

func newAgentEditCmd(env CLIEnv, resolveHome func() (string, error), configPath *string) *cobra.Command {
	var newName, mode, sandbox, reviewReply string
	var idleTimeout float64
	var channels, harnesses, sets, unsets []string

	cmd := &cobra.Command{
		Use:   "edit <name-or-id>",
		Short: "Update an existing agent configuration (including channels, harnesses, and options)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			home, err := resolveHome()
			if err != nil {
				return err
			}
			cfg, err := loadConfiguredConfig(cmd.Context(), home, *configPath)
			if err != nil {
				return err
			}
			_, agent, err := cfg.FindAgent(args[0])
			if err != nil {
				return err
			}
			store := plugin.NewPackageStore(home, plugin.HostNode, HostVersion)

			if cmd.Flags().Changed("name") {
				agent.Name = newName
			}
			if cmd.Flags().Changed("mode") {
				agent.Mode = mode
			}
			sandboxExplicit := cmd.Flags().Changed("sandbox")
			if sandboxExplicit {
				agent.Sandbox = sandbox
			}
			if cmd.Flags().Changed("idle-timeout") {
				agent.IdleTimeoutSeconds = idleTimeout
			}
			if cmd.Flags().Changed("review-reply") {
				agent.ReviewReply = reviewReply
			}
			if len(channels) > 0 {
				resolved := make([]string, 0, len(channels))
				for _, ch := range channels {
					resolved = append(resolved, resolveInstalledPluginID(store, plugin.KindChannel, ch))
				}
				agent.Channels = replaceProviderList(agent.Channels, resolved)
			}
			if len(harnesses) > 0 {
				resolved := make([]string, 0, len(harnesses))
				for _, h := range harnesses {
					resolved = append(resolved, resolveInstalledPluginID(store, plugin.KindHarness, h))
				}
				agent.Harnesses = replaceProviderList(agent.Harnesses, resolved)
			}
			if err := applyUnsetFlags(agent, unsets); err != nil {
				return err
			}
			if err := applySetFlags(agent, sets, &sandboxExplicit); err != nil {
				return err
			}
			if agent.Mode == config.ModeDangerousIndividual && !sandboxExplicit {
				agent.Sandbox = config.SandboxDangerFullAccess
			}
			saved, err := saveConfiguredConfig(cmd.Context(), home, *configPath, cfg, cfg.Revision)
			if err != nil {
				return err
			}
			ui := newCLIUI(env, cmd.OutOrStdout())
			ui.printf("Updated agent %s (%s) [revision=%d].\n", ui.paint(agent.Name, toneBrand), agent.ID, saved.Revision)
			return nil
		},
	}
	cmd.Flags().StringVar(&newName, "name", "", "New agent name")
	cmd.Flags().StringVar(&mode, "mode", "", "New mode: session or dangerous_individual")
	cmd.Flags().StringVar(&sandbox, "sandbox", "", "New sandbox policy: workspace-write or danger-full-access")
	cmd.Flags().Float64Var(&idleTimeout, "idle-timeout", 0, "New idle timeout seconds")
	cmd.Flags().StringVar(&reviewReply, "review-reply", "", "New auto-reply text")
	cmd.Flags().StringArrayVar(&channels, "channel", nil, "Replace channel list in order (preserves matching options/secrets)")
	cmd.Flags().StringArrayVar(&harnesses, "harness", nil, "Replace harness list in priority order (preserves matching options/secrets)")
	cmd.Flags().StringArrayVar(&sets, "set", nil, "Set option as SCOPE[.POS].KEY=VALUE or ID.KEY=VALUE (repeatable)")
	cmd.Flags().StringArrayVar(&unsets, "unset", nil, "Remove option as SCOPE[.POS].KEY or ID.KEY (repeatable)")
	return cmd
}

func newAgentRemoveCmd(env CLIEnv, resolveHome func() (string, error), configPath *string) *cobra.Command {
	return &cobra.Command{
		Use:   "remove <name-or-id>",
		Short: "Remove an agent from configuration (workspace files are preserved)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			home, err := resolveHome()
			if err != nil {
				return err
			}
			cfg, err := loadConfiguredConfig(cmd.Context(), home, *configPath)
			if err != nil {
				return err
			}
			idx, agent, err := cfg.FindAgent(args[0])
			if err != nil {
				return err
			}
			removedName, removedID := agent.Name, agent.ID
			cfg.Agents = append(cfg.Agents[:idx], cfg.Agents[idx+1:]...)
			if _, err := saveConfiguredConfig(cmd.Context(), home, *configPath, cfg, cfg.Revision); err != nil {
				return err
			}
			ui := newCLIUI(env, cmd.OutOrStdout())
			ui.printf("Removed agent %s (%s).\n", ui.paint(removedName, toneWarn), removedID)
			ui.println(ui.paint("Workspace and data preserved.", toneMuted))
			return nil
		},
	}
}

func newAgentReviewCmd(env CLIEnv, resolveHome func() (string, error), configPath *string) *cobra.Command {
	reviewCmd := &cobra.Command{
		Use:   "review",
		Short: "List, approve, or deny pending conversations for an agent",
	}

	openDB := func(ctx context.Context) (*storage.DB, error) {
		home, err := resolveHome()
		if err != nil {
			return nil, err
		}
		return cmdsqlite.OpenStorage(ctx, filepath.Join(home, "node.sqlite3"), "")
	}

	resolveAgentID := func(ctx context.Context, selector string) (string, error) {
		home, err := resolveHome()
		if err != nil {
			return "", err
		}
		cfg, err := loadConfiguredConfig(ctx, home, *configPath)
		if err != nil {
			return "", err
		}
		_, a, err := cfg.FindAgent(selector)
		if err != nil {
			return "", err
		}
		return a.ID, nil
	}

	reviewCmd.AddCommand(
		&cobra.Command{
			Use:   "list <agent>",
			Short: "List pending conversation reviews",
			Args:  cobra.ExactArgs(1),
			RunE: func(cmd *cobra.Command, args []string) error {
				home, err := resolveHome()
				if err != nil {
					return err
				}
				agentID, err := resolveAgentID(cmd.Context(), args[0])
				if err != nil {
					return err
				}
				var list []conversation.Conversation
				var onlineResp struct {
					Reviews []conversation.Conversation `json:"reviews"`
				}
				var online bool
				var rpcErr error
				isOnline, checkErr := resolveOnlineAdmin(cmd.Context(), home, *configPath)
				if checkErr != nil && !errors.Is(checkErr, errConfigSourceMismatch) {
					return checkErr
				}
				if isOnline {
					online, rpcErr = ipc.CallAdmin(cmd.Context(), home, "reviews.list", map[string]any{
						"agent":  agentID,
						"status": conversation.ReviewPending,
					}, &onlineResp)
				}
				if online {
					if rpcErr != nil {
						return rpcErr
					}
					list = onlineResp.Reviews
				} else {
					db, err := openDB(cmd.Context())
					if err != nil {
						return err
					}
					defer db.Close()
					list, err = conversation.NewStore(db).ListConversations(cmd.Context(), agentID, conversation.ReviewPending)
					if err != nil {
						return err
					}
				}
				ui := newCLIUI(env, cmd.OutOrStdout())
				if len(list) == 0 {
					ui.println("No pending conversation reviews.")
					return nil
				}
				rows := make([][]string, 0, len(list))
				for _, c := range list {
					rows = append(rows, []string{c.ID, c.ChannelID, c.Kind, c.Target, c.DisplayName})
				}
				ui.println(ui.renderTable(
					[]string{"CONVERSATION_ID", "CHANNEL", "KIND", "TARGET", "DISPLAY_NAME"},
					rows,
					nil,
				))
				return nil
			},
		},
		newReviewDecisionCmd(env, "approve", conversation.ReviewApproved, resolveHome, configPath, resolveAgentID, openDB),
		newReviewDecisionCmd(env, "deny", conversation.ReviewDenied, resolveHome, configPath, resolveAgentID, openDB),
	)
	return reviewCmd
}

func newReviewDecisionCmd(
	env CLIEnv,
	use, decision string,
	resolveHome func() (string, error),
	configPath *string,
	resolveAgentID func(context.Context, string) (string, error),
	openDB func(context.Context) (*storage.DB, error),
) *cobra.Command {
	return &cobra.Command{
		Use:   use + " [agent] <conversation-id>",
		Short: fmt.Sprintf("Mark a conversation as %s (accepts <conversation-id> or <agent> <conversation-id>)", decision),
		Args:  cobra.RangeArgs(1, 2),
		RunE: func(cmd *cobra.Command, args []string) error {
			home, err := resolveHome()
			if err != nil {
				return err
			}
			var agentID, convID string
			if len(args) == 2 {
				agentID, err = resolveAgentID(cmd.Context(), args[0])
				if err != nil {
					return err
				}
				convID = args[1]
			} else {
				convID = args[0]
			}

			ui := newCLIUI(env, cmd.OutOrStdout())
			var onlineResp struct {
				Conversation *conversation.Conversation `json:"conversation"`
			}
			var online bool
			var rpcErr error
			cfgPath := ""
			if configPath != nil {
				cfgPath = *configPath
			}
			// 0.3 parity (F56): ALWAYS coordinate review decisions through the online node when
			// running for this config; refuse to bypass a mismatched running daemon.
			isOnline, checkErr := resolveOnlineAdmin(cmd.Context(), home, cfgPath)
			if checkErr != nil {
				return checkErr
			}
			if isOnline {
				online, rpcErr = ipc.CallAdmin(cmd.Context(), home, "reviews.decide", map[string]any{
					"agentId":        agentID,
					"conversationId": convID,
					"decision":       decision,
				}, &onlineResp)
			}
			if online {
				if rpcErr != nil {
					return rpcErr
				}
				if onlineResp.Conversation != nil {
					c := onlineResp.Conversation
					ui.printf("Conversation %s (%s) marked %s.\n", c.ID, c.Target, ui.paint(c.ReviewStatus, ui.toneForStatus(c.ReviewStatus)))
					return nil
				}
				ui.printf("Conversation %s marked %s.\n", convID, ui.paint(decision, ui.toneForStatus(decision)))
				return nil
			}
			db, err := openDB(cmd.Context())
			if err != nil {
				return err
			}
			defer db.Close()
			conv, _, _, err := conversation.NewStore(db).SetReviewStatus(cmd.Context(), agentID, convID, decision)
			if err != nil {
				return err
			}
			ui.printf("Conversation %s (%s) marked %s.\n", conv.ID, conv.Target, ui.paint(conv.ReviewStatus, ui.toneForStatus(conv.ReviewStatus)))
			return nil
		},
	}
}

func parseTOMLOptionValue(raw string) any {
	// 0.3 parity (agent/command/cli.py:45-48, F57): decode `value = <raw>` with TOML rules,
	// falling back to the literal raw string on decode error or multi-key injection.
	var holder struct {
		Value any `toml:"value"`
	}
	md, err := toml.Decode("value = "+raw, &holder)
	if err != nil || holder.Value == nil {
		return raw
	}
	keys := md.Keys()
	if len(keys) == 0 {
		return raw
	}
	for _, k := range keys {
		if len(k) == 0 || k[0] != "value" {
			return raw
		}
	}
	return holder.Value
}

func applySetFlags(agent *config.AgentConfig, sets []string, sandboxExplicit *bool) error {
	seen := make(map[string]struct{}, len(sets))
	for _, expr := range sets {
		lhs, rawVal, ok := strings.Cut(expr, "=")
		if !ok {
			return fmt.Errorf("invalid --set expression %q (expected SCOPE.KEY=VALUE)", expr)
		}
		scope, rest, ok := strings.Cut(lhs, ".")
		if !ok || scope == "" || rest == "" {
			return fmt.Errorf("invalid --set key %q (expected SCOPE.KEY=VALUE)", lhs)
		}
		if !cliOptionPathRe.MatchString(rest) {
			return fmt.Errorf("invalid --set path %q", lhs)
		}

		// 1. 0.3 agent.<field>=<value>
		if scope == "agent" {
			idKey := "agent." + rest
			if _, dup := seen[idKey]; dup {
				return fmt.Errorf("duplicate --set option: %s", idKey)
			}
			seen[idKey] = struct{}{}
			if err := applyAgentFieldSet(agent, rest, parseTOMLOptionValue(rawVal), sandboxExplicit); err != nil {
				return err
			}
			continue
		}

		// 2. 0.3 positional channel[.pos].<path>=<value> or harness[.pos].<path>=<value>
		if scope == "channel" || scope == "harness" {
			var list []config.PluginConfig
			if scope == "channel" {
				list = agent.Channels
			} else {
				list = agent.Harnesses
			}
			pos, keyPath, err := parsePositionalPath(scope, rest, len(list))
			if err != nil {
				return err
			}
			lastSeg := keyPath[len(keyPath)-1]
			if lastSeg == "kind" || lastSeg == "plugin" {
				return fmt.Errorf("use --%s to select a provider", scope)
			}
			isHarnessEnv := scope == "harness" && len(keyPath) == 1 && lastSeg == "env"
			canonID := fmt.Sprintf("%s.%d.%s", scope, pos, strings.Join(keyPath, "."))
			if !isHarnessEnv {
				if _, dup := seen[canonID]; dup {
					return fmt.Errorf("duplicate --set option: %s.%s", scope, rest)
				}
				seen[canonID] = struct{}{}
			}
			if err := applyPluginOptionSet(&list[pos], scope, keyPath, rawVal); err != nil {
				return err
			}
			continue
		}

		// 3. 0.4 scope by instance ID, full plugin ID, or short plugin name (<id>.<path>=<value>)
		keyPath := strings.Split(rest, ".")
		lastSeg := keyPath[len(keyPath)-1]
		if lastSeg == "kind" || lastSeg == "plugin" {
			return fmt.Errorf("use --channel or --harness to select a provider")
		}
		matched := false
		for i := range agent.Channels {
			if matchesPluginScope(agent.Channels[i], plugin.KindChannel, scope) {
				canonID := fmt.Sprintf("channel.%d.%s", i, strings.Join(keyPath, "."))
				if _, dup := seen[canonID]; dup {
					return fmt.Errorf("duplicate --set option: %s.%s", scope, rest)
				}
				seen[canonID] = struct{}{}
				if err := applyPluginOptionSet(&agent.Channels[i], "channel", keyPath, rawVal); err != nil {
					return err
				}
				matched = true
			}
		}
		for i := range agent.Harnesses {
			if matchesPluginScope(agent.Harnesses[i], plugin.KindHarness, scope) {
				isHarnessEnv := len(keyPath) == 1 && lastSeg == "env"
				canonID := fmt.Sprintf("harness.%d.%s", i, strings.Join(keyPath, "."))
				if !isHarnessEnv {
					if _, dup := seen[canonID]; dup {
						return fmt.Errorf("duplicate --set option: %s.%s", scope, rest)
					}
					seen[canonID] = struct{}{}
				}
				if err := applyPluginOptionSet(&agent.Harnesses[i], "harness", keyPath, rawVal); err != nil {
					return err
				}
				matched = true
			}
		}
		if !matched {
			return fmt.Errorf("--set scope %q did not match agent, channel, harness, or any configured plugin", scope)
		}
	}
	return nil
}

func applyUnsetFlags(agent *config.AgentConfig, unsets []string) error {
	for _, expr := range unsets {
		scope, rest, ok := strings.Cut(strings.TrimSpace(expr), ".")
		if !ok || scope == "" || rest == "" {
			return fmt.Errorf("invalid --unset key %q (expected SCOPE.KEY)", expr)
		}
		if !cliOptionPathRe.MatchString(rest) {
			return fmt.Errorf("invalid --unset path %q", expr)
		}
		if scope == "agent" {
			switch rest {
			case "review_reply", "reviewReply":
				agent.ReviewReply = ""
				continue
			default:
				return fmt.Errorf("cannot unset agent.%s", rest)
			}
		}
		if scope == "channel" || scope == "harness" {
			var list []config.PluginConfig
			if scope == "channel" {
				list = agent.Channels
			} else {
				list = agent.Harnesses
			}
			pos, keyPath, err := parsePositionalPath(scope, rest, len(list))
			if err != nil {
				return err
			}
			unsetPluginOption(&list[pos], keyPath)
			continue
		}
		keyPath := strings.Split(rest, ".")
		matched := false
		for i := range agent.Channels {
			if matchesPluginScope(agent.Channels[i], plugin.KindChannel, scope) {
				unsetPluginOption(&agent.Channels[i], keyPath)
				matched = true
			}
		}
		for i := range agent.Harnesses {
			if matchesPluginScope(agent.Harnesses[i], plugin.KindHarness, scope) {
				unsetPluginOption(&agent.Harnesses[i], keyPath)
				matched = true
			}
		}
		if !matched {
			return fmt.Errorf("--unset scope %q did not match any configured channel or harness", scope)
		}
	}
	return nil
}

func applyAgentFieldSet(agent *config.AgentConfig, field string, val any, sandboxExplicit *bool) error {
	switch field {
	case "id":
		return fmt.Errorf("agent IDs are generated and remain stable")
	case "name":
		s, ok := val.(string)
		if !ok {
			return fmt.Errorf("agent.name must be a string")
		}
		agent.Name = s
	case "mode":
		s, ok := val.(string)
		if !ok {
			return fmt.Errorf("agent.mode must be a string")
		}
		agent.Mode = s
	case "sandbox", "session.config.sandbox.policy", "session.sandbox.policy", "sandbox.policy":
		s, ok := val.(string)
		if !ok {
			return fmt.Errorf("agent.%s must be a string", field)
		}
		agent.Sandbox = s
		if sandboxExplicit != nil {
			*sandboxExplicit = true
		}
	case "session":
		m, ok := val.(map[string]any)
		if !ok {
			return fmt.Errorf("agent.session must be a table")
		}
		if cfgMap, ok := m["config"].(map[string]any); ok {
			if sbMap, ok := cfgMap["sandbox"].(map[string]any); ok {
				if pol, ok := sbMap["policy"].(string); ok {
					agent.Sandbox = pol
					if sandboxExplicit != nil {
						*sandboxExplicit = true
					}
					return nil
				}
			}
		}
		return fmt.Errorf("agent.session must specify config.sandbox.policy")
	case "session.config":
		m, ok := val.(map[string]any)
		if !ok {
			return fmt.Errorf("agent.session.config must be a table")
		}
		if sbMap, ok := m["sandbox"].(map[string]any); ok {
			if pol, ok := sbMap["policy"].(string); ok {
				agent.Sandbox = pol
				if sandboxExplicit != nil {
					*sandboxExplicit = true
				}
				return nil
			}
		}
		return fmt.Errorf("agent.session.config must specify sandbox.policy")
	case "session.config.sandbox":
		m, ok := val.(map[string]any)
		if !ok {
			return fmt.Errorf("agent.session.config.sandbox must be a table")
		}
		pol, ok := m["policy"].(string)
		if !ok {
			return fmt.Errorf("agent.session.config.sandbox.policy must be a string")
		}
		agent.Sandbox = pol
		if sandboxExplicit != nil {
			*sandboxExplicit = true
		}
	case "idle_timeout", "idleTimeout":
		switch n := val.(type) {
		case int64:
			agent.IdleTimeoutSeconds = float64(n)
		case float64:
			agent.IdleTimeoutSeconds = n
		default:
			return fmt.Errorf("agent.%s must be a number", field)
		}
	case "review_reply", "reviewReply":
		s, ok := val.(string)
		if !ok {
			return fmt.Errorf("agent.%s must be a string", field)
		}
		agent.ReviewReply = s
	default:
		return fmt.Errorf("unknown agent setting %q (supported: name, mode, sandbox, idle_timeout, review_reply)", field)
	}
	return nil
}

func parsePositionalPath(scope, rest string, listLen int) (int, []string, error) {
	parts := strings.Split(rest, ".")
	if len(parts) == 0 {
		return 0, nil, fmt.Errorf("invalid %s option path %q", scope, rest)
	}
	pos := 0
	if n, err := strconv.Atoi(parts[0]); err == nil && n >= 0 {
		if len(parts) < 2 {
			return 0, nil, fmt.Errorf("missing key name after %s.%d", scope, n)
		}
		pos = n
		parts = parts[1:]
	}
	for _, p := range parts {
		if strings.TrimSpace(p) == "" {
			return 0, nil, fmt.Errorf("invalid %s option path %q", scope, rest)
		}
	}
	if pos >= listLen {
		return 0, nil, fmt.Errorf("%s provider position %d is not configured", scope, pos)
	}
	return pos, parts, nil
}

func matchesPluginScope(pc config.PluginConfig, kind plugin.Kind, scope string) bool {
	if pc.ID == scope || pc.PluginID == scope {
		return true
	}
	short := strings.TrimPrefix(pc.PluginID, string(kind)+"-")
	return short != pc.PluginID && short == scope
}

func applyPluginOptionSet(pc *config.PluginConfig, scope string, keyPath []string, rawVal string) error {
	if len(keyPath) == 1 && keyPath[0] == "enabled" {
		v := parseTOMLOptionValue(rawVal)
		b, ok := v.(bool)
		if !ok {
			return fmt.Errorf("%s.enabled must be a boolean (true or false)", scope)
		}
		pc.Enabled = new(b)
		return nil
	}
	if pc.Options == nil {
		pc.Options = map[string]any{}
	}
	if scope == "harness" && len(keyPath) == 1 && keyPath[0] == "env" {
		envName, envVal, ok := strings.Cut(rawVal, "=")
		if !ok || envName == "" || envVal == "" {
			return fmt.Errorf("use harness.env=NAME=VALUE")
		}
		envMap, ok := pc.Options["env"].(map[string]any)
		if !ok {
			envMap = map[string]any{}
			pc.Options["env"] = envMap
		}
		envMap[envName] = envVal
		return nil
	}
	setNestedKey(pc.Options, keyPath, parseTOMLOptionValue(rawVal))
	return nil
}

func setNestedKey(root map[string]any, path []string, val any) {
	cur := root
	for _, seg := range path[:len(path)-1] {
		next, ok := cur[seg].(map[string]any)
		if !ok {
			next = map[string]any{}
			cur[seg] = next
		}
		cur = next
	}
	cur[path[len(path)-1]] = val
}

func unsetPluginOption(pc *config.PluginConfig, keyPath []string) {
	if len(keyPath) == 1 && keyPath[0] == "enabled" {
		pc.Enabled = nil
		return
	}
	// Mark unset keys with explicit nil so online config.save clears writeOnly secrets
	// cleanly while Migrate() strips nil values before TOML encoding (0.3 F58 parity).
	if pc.Options == nil {
		pc.Options = map[string]any{}
	}
	setNestedKey(pc.Options, keyPath, nil)
}

func deleteNestedKey(root map[string]any, path []string) {
	if root == nil || len(path) == 0 {
		return
	}
	cur := root
	for _, seg := range path[:len(path)-1] {
		next, ok := cur[seg].(map[string]any)
		if !ok {
			return
		}
		cur = next
	}
	delete(cur, path[len(path)-1])
}
