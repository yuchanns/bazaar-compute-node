package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/yuchanns/bazaar-compute-node/internal/node/ipc"
	"github.com/yuchanns/bazaar-compute-node/internal/node/orchestrator"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

func newPluginCmd(env CLIEnv, resolveHome func() (string, error), configPath *string) *cobra.Command {
	var discoveryTopic string
	if configPath == nil {
		var empty string
		configPath = &empty
	}

	pluginCmd := &cobra.Command{
		Use:   "plugin",
		Short: "Manage Bazaar Compute Node plugins and permissions",
	}
	pluginCmd.PersistentFlags().StringVar(&discoveryTopic, "topic", "", "GitHub discovery topic override (default "+plugin.DiscoveryTopic+")")

	getStoreOnly := func() (*plugin.PackageStore, error) {
		home, err := resolveHome()
		if err != nil {
			return nil, err
		}
		return plugin.NewPackageStore(home, plugin.HostNode, HostVersion), nil
	}

	getStore := func(ctx context.Context) (*plugin.PackageStore, *plugin.CatalogClient, error) {
		home, err := resolveHome()
		if err != nil {
			return nil, nil, err
		}
		store := plugin.NewPackageStore(home, plugin.HostNode, HostVersion)
		cat := plugin.NewCatalogClient(store.StagingDir())
		cat.HostVersion = HostVersion
		if base := strings.TrimSpace(env.GitHubAPIBase); base != "" {
			cat.GitHubAPIBase = base
		}
		topic := strings.TrimSpace(discoveryTopic)
		if topic == "" {
			topic = strings.TrimSpace(env.DiscoveryTopic)
		}
		if topic == "" {
			if cfg, err := loadConfiguredConfig(ctx, home, *configPath); err == nil && strings.TrimSpace(cfg.DiscoveryTopic) != "" {
				topic = strings.TrimSpace(cfg.DiscoveryTopic)
			}
		}
		if topic != "" {
			cat.DiscoveryTopic = topic
		}
		return store, cat, nil
	}

	pluginCmd.AddCommand(
		newPluginListCmd(env, getStoreOnly),
		newPluginSearchCmd(env, getStore),
		newPluginOutdatedCmd(env, getStore),
		newPluginInspectCmd(env, getStore),
		newPluginInstallCmd(env, getStore),
		newPluginUpdateCmd(env, getStore),
		newPluginApproveCmd(env, getStoreOnly),
		newPluginEnableCmd(env, resolveHome, configPath, getStoreOnly, true),
		newPluginEnableCmd(env, resolveHome, configPath, getStoreOnly, false),
		newPluginRemoveCmd(env, resolveHome, configPath, getStoreOnly),
	)
	return pluginCmd
}

func newPluginListCmd(env CLIEnv, getStore func() (*plugin.PackageStore, error)) *cobra.Command {
	return &cobra.Command{
		Use:   "list",
		Short: "List installed plugins and permission summaries",
		RunE: func(cmd *cobra.Command, _ []string) error {
			store, err := getStore()
			if err != nil {
				return err
			}
			receipts, err := store.List()
			if err != nil {
				return err
			}
			ui := newCLIUI(env, cmd.OutOrStdout())
			if len(receipts) == 0 {
				ui.println("No plugins installed.")
				return nil
			}
			rows := make([][]string, 0, len(receipts))
			for _, r := range receipts {
				state := formatReceiptState(r)
				perms := r.ApprovedPermissions.Summary()
				if r.Status == plugin.StatusPendingApproval && r.Pending != nil {
					perms = r.Pending.RequestedPermissions.Summary() + " (unapproved)"
				} else if r.Pending != nil {
					perms += " (upgrade pending)"
				}
				rows = append(rows, []string{r.ID, string(r.Kind), r.Version, state, perms})
			}
			ui.println(ui.renderTable(
				[]string{"ID", "KIND", "VERSION", "STATE", "PERMISSIONS"},
				rows,
				func(_ int, col int, val string) uiTone {
					switch col {
					case 1:
						return toneBrand
					case 3:
						return ui.toneForStatus(val)
					case 4:
						if strings.Contains(val, "unapproved") || strings.Contains(val, "pending") {
							return toneWarn
						}
						return toneMuted
					}
					return toneDefault
				},
			))
			return nil
		},
	}
}

func newPluginSearchCmd(env CLIEnv, getStore func(context.Context) (*plugin.PackageStore, *plugin.CatalogClient, error)) *cobra.Command {
	var kindFilter string
	cmd := &cobra.Command{
		Use:   "search [query]",
		Short: "Discover plugins via GitHub topic search (topic:" + plugin.DiscoveryTopic + ")",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			_, cat, err := getStore(cmd.Context())
			if err != nil {
				return err
			}
			query := ""
			if len(args) == 1 {
				query = args[0]
			}
			entries, err := cat.Search(cmd.Context(), query, plugin.Kind(kindFilter))
			if err != nil {
				return err
			}
			ui := newCLIUI(env, cmd.OutOrStdout())
			if len(entries) == 0 {
				ui.println("No matching plugins found.")
				return nil
			}
			rows := make([][]string, 0, len(entries))
			for _, e := range entries {
				rows = append(rows, []string{e.ID, string(e.Kind), e.LatestVersion, e.Repo, e.Description})
			}
			ui.println(ui.renderTable(
				[]string{"ID", "KIND", "VERSION", "REPO", "DESCRIPTION"},
				rows,
				func(_ int, col int, _ string) uiTone {
					switch col {
					case 1:
						return toneBrand
					case 2:
						return toneOK
					case 3:
						return toneMuted
					}
					return toneDefault
				},
			))
			return nil
		},
	}
	cmd.Flags().StringVar(&kindFilter, "kind", "", "Filter by plugin kind")
	return cmd
}

func newPluginOutdatedCmd(env CLIEnv, getStore func(context.Context) (*plugin.PackageStore, *plugin.CatalogClient, error)) *cobra.Command {
	var showAll bool
	cmd := &cobra.Command{
		Use:   "outdated",
		Short: "Check installed GitHub plugins for newer Releases",
		RunE: func(cmd *cobra.Command, _ []string) error {
			store, cat, err := getStore(cmd.Context())
			if err != nil {
				return err
			}
			statuses, err := cat.CheckUpdates(cmd.Context(), store)
			if err != nil {
				return err
			}
			ui := newCLIUI(env, cmd.OutOrStdout())
			if len(statuses) == 0 {
				ui.println("No plugins installed.")
				return nil
			}
			var filtered []plugin.PluginUpdateStatus
			var updates, approvals, upToDate, unknown int
			for _, st := range statuses {
				if st.UpdateAvailable {
					updates++
				}
				if st.PendingApproval {
					approvals++
				}
				switch st.Status {
				case "up_to_date":
					upToDate++
				case "unknown":
					unknown++
				}
				if showAll || st.UpdateAvailable || st.PendingApproval || st.Status == "incompatible" {
					filtered = append(filtered, st)
				}
			}
			if len(filtered) == 0 {
				switch {
				case unknown == 0:
					ui.printf("All %d installed plugins are up to date.\n", upToDate)
				case upToDate == 0:
					ui.printf("Could not determine update status for %d installed plugin(s) (installed from local/URL source or no matching GitHub release). Run `bcn plugin outdated --all` for details.\n", unknown)
				default:
					ui.printf("%d installed plugin(s) are up to date; %d could not be checked against GitHub releases. Run `bcn plugin outdated --all` for details.\n", upToDate, unknown)
				}
				return nil
			}
			rows := make([][]string, 0, len(filtered))
			for _, st := range filtered {
				latest := st.LatestVersion
				if latest == "" {
					latest = "-"
				}
				statusLabel := st.Status
				if st.PendingApproval && st.PendingVersion != "" {
					statusLabel = fmt.Sprintf("pending_approval (%s)", st.PendingVersion)
				}
				rows = append(rows, []string{st.ID, string(st.Kind), st.InstalledVersion, latest, statusLabel})
			}
			ui.println(ui.renderTable(
				[]string{"ID", "KIND", "INSTALLED", "LATEST", "STATUS"},
				rows,
				func(_ int, col int, val string) uiTone {
					switch col {
					case 1:
						return toneBrand
					case 4:
						return ui.toneForStatus(val)
					}
					return toneDefault
				},
			))
			if updates > 0 {
				ui.println("\nRun `bcn plugin update <id>` to install an update (permission expansions require human approval).")
			}
			if approvals > 0 {
				ui.println("Run `bcn plugin approve <id>` to review and approve pending permissions.")
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&showAll, "all", false, "Show up-to-date and local plugins as well")
	return cmd
}

func newPluginInspectCmd(env CLIEnv, getStore func(context.Context) (*plugin.PackageStore, *plugin.CatalogClient, error)) *cobra.Command {
	var dryRun bool
	cmd := &cobra.Command{
		Use:   "inspect <id|source>",
		Short: "Inspect an installed plugin or pre-check a plugin archive without installing",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			store, cat, err := getStore(cmd.Context())
			if err != nil {
				return err
			}
			target := args[0]
			ui := newCLIUI(env, cmd.OutOrStdout())

			// If not --dry-run, check installed receipt first unless target is an existing local file.
			if !dryRun {
				if _, statErr := os.Stat(target); statErr != nil {
					if rec, ok, err := store.Get(target); err == nil && ok {
						printReceiptDetails(ui, rec)
						return nil
					}
				}
			}

			resolved, err := cat.Resolve(cmd.Context(), target)
			if err != nil {
				return err
			}
			defer resolved.Cleanup()

			insp, err := store.InspectArchive(cmd.Context(), resolved.ArchivePath, resolved.ExpectedSHA256)
			if err != nil {
				return err
			}
			printPermissionCard(ui, insp.Archive.Manifest, resolved.Source, insp.Archive.SHA256, insp.ApprovalHash, insp.Exports)
			return nil
		},
	}
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Inspect archive/source without touching installed state")
	return cmd
}

func newPluginInstallCmd(env CLIEnv, getStore func(context.Context) (*plugin.PackageStore, *plugin.CatalogClient, error)) *cobra.Command {
	var approveHash string
	var pendingOnly bool
	cmd := &cobra.Command{
		Use:   "install <source>",
		Short: "Install a plugin from a local .zip, GitHub owner/repo[@tag], URL, or discovered plugin ID",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			store, cat, err := getStore(cmd.Context())
			if err != nil {
				return err
			}
			resolved, err := cat.Resolve(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			defer resolved.Cleanup()

			ui := newCLIUI(env, cmd.OutOrStdout())
			res, err := store.Install(cmd.Context(), plugin.InstallOptions{
				ArchivePath:    resolved.ArchivePath,
				Source:         resolved.Source,
				DownloadURL:    resolved.DownloadURL,
				AssetName:      resolved.AssetName,
				ExpectedSHA256: resolved.ExpectedSHA256,
				ApproveHash:    approveHash,
				PendingOnly:    pendingOnly,
				Approver:       makeCLIApprover(env, ui, cmd.ErrOrStderr()),
			})
			if err != nil {
				return err
			}
			if res.Pending {
				ui.printf("Staged %s@%s as pending_approval (approval_hash=%s).\nRun `bcn plugin approve %s` to review and enable.\n",
					res.Receipt.ID, res.Receipt.Pending.Version, res.ApprovalHash, res.Receipt.ID)
				return nil
			}
			verb := "Installed"
			if res.Updated {
				verb = "Updated"
			}
			ui.printf("%s %s@%s (%s, approval_hash=%s).\n",
				verb, res.Receipt.ID, res.Receipt.Version, res.Receipt.ApprovedPermissions.Summary(), res.ApprovalHash)
			return nil
		},
	}
	cmd.Flags().StringVar(&approveHash, "approve-hash", "", "Explicit SHA-256 approval hash for non-interactive permission approval")
	cmd.Flags().BoolVar(&pendingOnly, "pending", false, "Stage plugin in pending_approval state without approving permissions")
	return cmd
}

func newPluginUpdateCmd(env CLIEnv, getStore func(context.Context) (*plugin.PackageStore, *plugin.CatalogClient, error)) *cobra.Command {
	var approveHash string
	var pendingOnly bool
	cmd := &cobra.Command{
		Use:   "update <id> [source]",
		Short: "Update an installed plugin, prompting if permissions expand",
		Args:  cobra.RangeArgs(1, 2),
		RunE: func(cmd *cobra.Command, args []string) error {
			store, cat, err := getStore(cmd.Context())
			if err != nil {
				return err
			}
			id := args[0]
			rec, ok, err := store.Get(id)
			if err != nil {
				return err
			}
			if !ok {
				return fmt.Errorf("%w: %s", plugin.ErrNotInstalled, id)
			}

			srcRef := rec.Source
			assetHint := rec.AssetName
			if len(args) == 2 {
				srcRef = args[1]
				assetHint = ""
			} else if rec.DownloadURL != "" {
				srcRef = rec.DownloadURL
			} else if after, ok0 := strings.CutPrefix(srcRef, "local:"); ok0 {
				srcRef = after
			} else if after, ok0 := strings.CutPrefix(srcRef, "url:"); ok0 {
				srcRef = after
			}

			var resolved *plugin.ResolvedSource
			if len(args) == 2 {
				resolved, err = cat.ResolveWithAsset(cmd.Context(), srcRef, assetHint)
			} else {
				resolved, err = cat.ResolveForUpdate(cmd.Context(), srcRef, assetHint, rec.Version)
			}
			if err != nil {
				return err
			}
			defer resolved.Cleanup()

			ui := newCLIUI(env, cmd.OutOrStdout())
			res, err := store.Install(cmd.Context(), plugin.InstallOptions{
				ArchivePath:        resolved.ArchivePath,
				Source:             resolved.Source,
				DownloadURL:        resolved.DownloadURL,
				AssetName:          resolved.AssetName,
				ExpectedID:         id,
				ExpectedSHA256:     resolved.ExpectedSHA256,
				ExpectedReleaseTag: resolved.TagName,
				RequireUpgrade:     len(args) == 1,
				ApproveHash:        approveHash,
				PendingOnly:        pendingOnly,
				Approver:           makeCLIApprover(env, ui, cmd.ErrOrStderr()),
			})
			if err != nil {
				return err
			}
			if res.Pending {
				ui.printf("Staged upgrade %s@%s as pending_approval (approval_hash=%s).\n",
					id, res.Receipt.Pending.Version, res.ApprovalHash)
				return nil
			}
			note := "permissions unchanged"
			if res.PermissionsChanged {
				note = "expanded permissions approved"
			}
			ui.printf("Updated %s -> %s (%s).\n", res.Receipt.ID, res.Receipt.Version, note)
			return nil
		},
	}
	cmd.Flags().StringVar(&approveHash, "approve-hash", "", "Explicit SHA-256 approval hash for non-interactive permission expansion approval")
	cmd.Flags().BoolVar(&pendingOnly, "pending", false, "Stage update without approving expanded permissions")
	return cmd
}

func newPluginApproveCmd(env CLIEnv, getStore func() (*plugin.PackageStore, error)) *cobra.Command {
	var approveHash string
	cmd := &cobra.Command{
		Use:   "approve <id>",
		Short: "Review and approve a pending_approval plugin or staged permission expansion",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			store, err := getStore()
			if err != nil {
				return err
			}
			ui := newCLIUI(env, cmd.OutOrStdout())
			rec, err := store.Approve(cmd.Context(), args[0], approveHash, makeCLIApprover(env, ui, cmd.ErrOrStderr()))
			if err != nil {
				return err
			}
			ui.printf("Approved and enabled %s@%s (approval_hash=%s).\n", rec.ID, rec.Version, rec.ApprovedHash)
			return nil
		},
	}
	cmd.Flags().StringVar(&approveHash, "approve-hash", "", "Explicit SHA-256 approval hash for non-interactive approval")
	return cmd
}

// pluginReferencesInConfig inspects configured agents and bridges for active references to pluginID.
// 0.3 parity (manager/service.py:423-480, F77): config read/parse errors MUST propagate so callers
// never mistake a broken config for "no references".
func pluginReferencesInConfig(ctx context.Context, home, configPath, pluginID string) ([]string, error) {
	cfg, err := loadConfiguredConfig(ctx, home, configPath)
	if err != nil {
		return nil, fmt.Errorf("check plugin references in configuration: %w", err)
	}
	var refs []string
	for _, a := range cfg.Agents {
		for _, c := range a.Channels {
			if c.IsEnabled() && c.PluginID == pluginID {
				refs = append(refs, fmt.Sprintf("agent %q channel %q", a.Name, c.ID))
			}
		}
		for _, h := range a.Harnesses {
			if h.IsEnabled() && h.PluginID == pluginID {
				refs = append(refs, fmt.Sprintf("agent %q harness %q", a.Name, h.ID))
			}
		}
	}
	for _, b := range cfg.Bridges {
		if b.IsEnabled() && b.PluginID == pluginID {
			refs = append(refs, fmt.Sprintf("bridge %q", b.ID))
		}
	}
	return refs, nil
}

// notifyPluginStateChange triggers an online config.reload when a node is running for home,
// returning whether the change still requires a node restart to take full effect (0.3 parity F78).
func notifyPluginStateChange(ctx context.Context, home, pluginID string) (pendingRestart bool, detail string) {
	if strings.TrimSpace(home) == "" {
		return false, ""
	}
	var info nodeInfoResp
	online, err := ipc.CallAdmin(ctx, home, "node.info", nil, &info)
	if !online {
		return false, ""
	}
	if err != nil {
		return true, err.Error()
	}
	if ok, reloadErr := ipc.CallAdmin(ctx, home, "config.reload", nil, nil); ok && reloadErr != nil {
		return true, reloadErr.Error()
	}
	// Check whether any live agent channel/harness or bridge is still running this plugin.
	for _, b := range info.Bridges {
		if b.PluginID == pluginID {
			return true, fmt.Sprintf("bridge %q is still running %s", b.ID, pluginID)
		}
	}
	var actResp struct {
		Agents []orchestrator.AgentActivity `json:"agents"`
	}
	if ok, actErr := ipc.CallAdmin(ctx, home, "agents.activity", map[string]any{"refreshQuota": false}, &actResp); ok && actErr == nil {
		for _, a := range actResp.Agents {
			for _, ch := range a.Channels {
				if ch.PluginID == pluginID {
					return true, fmt.Sprintf("agent %q channel %q is still running %s", a.Name, ch.ID, pluginID)
				}
			}
			for _, rt := range a.Runtimes {
				if rt.PluginID == pluginID {
					return true, fmt.Sprintf("agent %q harness %q is still running %s", a.Name, rt.ID, pluginID)
				}
			}
		}
	}
	return false, ""
}

func newPluginEnableCmd(env CLIEnv, resolveHome func() (string, error), configPath *string, getStore func() (*plugin.PackageStore, error), enable bool) *cobra.Command {
	use := "enable <id>"
	short := "Enable an installed plugin"
	if !enable {
		use = "disable <id>"
		short = "Disable an installed plugin"
	}
	var force bool
	cmd := &cobra.Command{
		Use:   use,
		Short: short,
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			home, err := resolveHome()
			if err != nil {
				return err
			}
			if !enable && !force {
				refs, err := pluginReferencesInConfig(cmd.Context(), home, *configPath, args[0])
				if err != nil {
					return err
				}
				if len(refs) > 0 {
					return fmt.Errorf("plugin %q is still referenced by %s (reconfigure first or pass --force)", args[0], strings.Join(refs, ", "))
				}
			}
			store, err := getStore()
			if err != nil {
				return err
			}
			if err := store.SetEnabled(args[0], enable); err != nil {
				return err
			}
			action := "Enabled"
			if !enable {
				action = "Disabled"
			}
			ui := newCLIUI(env, cmd.OutOrStdout())
			pendingRestart, detail := notifyPluginStateChange(cmd.Context(), home, args[0])
			if pendingRestart {
				if detail != "" {
					ui.printf("%s %s (pending_restart: %s; changes will take effect on next restart).\n", action, args[0], detail)
				} else {
					ui.printf("%s %s (pending_restart: changes will take effect on next restart).\n", action, args[0])
				}
				return nil
			}
			ui.printf("%s %s.\n", action, args[0])
			return nil
		},
	}
	if !enable {
		cmd.Flags().BoolVar(&force, "force", false, "Disable even if referenced in config.toml")
	}
	return cmd
}

func newPluginRemoveCmd(env CLIEnv, resolveHome func() (string, error), configPath *string, getStore func() (*plugin.PackageStore, error)) *cobra.Command {
	var force bool
	cmd := &cobra.Command{
		Use:   "remove <id>",
		Short: "Remove an installed plugin",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			home, err := resolveHome()
			if err != nil {
				return err
			}
			if !force {
				refs, err := pluginReferencesInConfig(cmd.Context(), home, *configPath, args[0])
				if err != nil {
					return err
				}
				if len(refs) > 0 {
					return fmt.Errorf("plugin %q is still referenced by %s (reconfigure first or pass --force)", args[0], strings.Join(refs, ", "))
				}
			}
			store, err := getStore()
			if err != nil {
				return err
			}
			if err := store.Remove(args[0]); err != nil {
				return err
			}
			ui := newCLIUI(env, cmd.OutOrStdout())
			pendingRestart, detail := notifyPluginStateChange(cmd.Context(), home, args[0])
			if pendingRestart {
				if detail != "" {
					ui.printf("Removed %s (pending_restart: %s; changes will take effect on next restart).\n", args[0], detail)
				} else {
					ui.printf("Removed %s (pending_restart: changes will take effect on next restart).\n", args[0])
				}
				return nil
			}
			ui.printf("Removed %s.\n", args[0])
			return nil
		},
	}
	cmd.Flags().BoolVar(&force, "force", false, "Remove even if referenced in config.toml")
	return cmd
}

func makeCLIApprover(env CLIEnv, ui *cliUI, errOut io.Writer) plugin.ApproverFunc {
	return func(prompt plugin.ApprovalPrompt) (bool, error) {
		if prompt.IsUpdate && !prompt.Diff.IsEmpty() {
			kv := []kvRow{
				{Key: "Source", Value: prompt.Source},
				{Key: "SHA-256", Value: prompt.SHA256, Tone: toneMuted},
				{Key: "Approval Hash", Value: prompt.ApprovalHash, Tone: toneBrand},
			}
			var diffLines strings.Builder
			diffLines.WriteString("  Added permissions:")
			for _, line := range prompt.Diff.Lines() {
				diffLines.WriteByte('\n')
				diffLines.WriteString("    " + ui.paint(line, toneWarn))
			}
			title := fmt.Sprintf("Permission Expansion for %s (%s -> %s)", prompt.Manifest.ID, prompt.Existing.Version, prompt.Manifest.Version)
			ui.println(ui.renderCard(title, "review required", toneWarn, kv, diffLines.String()))
		} else {
			printPermissionCard(ui, prompt.Manifest, prompt.Source, prompt.SHA256, prompt.ApprovalHash, nil)
		}

		isTTY := env.IsTTY != nil && env.IsTTY()
		if !isTTY {
			fmt.Fprintf(errOut, "Refusing to silently grant permissions in non-interactive mode.\nRe-run on a TTY or pass --approve-hash=%s after reviewing the permissions above.\n", prompt.ApprovalHash)
			return false, fmt.Errorf("%w: non-interactive terminal requires --approve-hash=%s", plugin.ErrApprovalRequired, prompt.ApprovalHash)
		}

		ui.printf("\nApprove these permissions? [y/N]: ")
		reader := bufio.NewReader(env.In)
		line, err := reader.ReadString('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return false, err
		}
		answer := strings.ToLower(strings.TrimSpace(line))
		return answer == "y" || answer == "yes", nil
	}
}

func printPermissionCard(ui *cliUI, m *plugin.Manifest, source, sha256Hex, approvalHash string, exports []string) {
	kv := []kvRow{
		{Key: "Kind", Value: string(m.Kind), Tone: toneBrand},
		{Key: "Version", Value: fmt.Sprintf("%s (api v%d, minHost >= %s)", m.Version, m.APIVersion, m.MinHostVersion)},
	}
	if source != "" {
		kv = append(kv, kvRow{Key: "Source", Value: source})
	}
	if sha256Hex != "" {
		kv = append(kv, kvRow{Key: "SHA-256", Value: sha256Hex, Tone: toneMuted})
	}
	if len(m.Capabilities) > 0 {
		kv = append(kv, kvRow{Key: "Capabilities", Value: strings.Join(m.Capabilities, ", ")})
	}
	if len(exports) > 0 {
		kv = append(kv, kvRow{Key: "Exports", Value: strings.Join(exports, ", ")})
	}
	if secrets := m.WriteOnlyFields(); len(secrets) > 0 {
		kv = append(kv, kvRow{Key: "Secret Fields", Value: strings.Join(secrets, ", ") + " (write_only)", Tone: toneWarn})
	}
	kv = append(kv, kvRow{Key: "Approval Hash", Value: approvalHash, Tone: toneBrand})

	permBlock := "  Permissions:\n" + formatPermissionsBlock(ui, m.Permissions)
	title := fmt.Sprintf("Plugin: %s (%s)", m.Name, m.ID)
	ui.println(ui.renderCard(title, string(m.Kind), toneBrand, kv, permBlock))
}

func formatPermissionsBlock(ui *cliUI, p plugin.Permissions) string {
	p = p.Normalize()
	if p.IsEmpty() && !p.Crypto && !p.Env {
		return "    " + ui.paint("(none)", toneMuted)
	}
	var lines []string
	if len(p.Exec) > 0 {
		lines = append(lines, "    exec:          "+ui.paint(strings.Join(p.Exec, ", "), toneWarn))
	}
	if len(p.FSRead) > 0 {
		lines = append(lines, "    fs_read:       "+strings.Join(p.FSRead, ", "))
	}
	if len(p.Network) > 0 {
		lines = append(lines, "    network:       "+strings.Join(p.Network, ", "))
	}
	if len(p.PrivateHosts) > 0 {
		lines = append(lines, "    private_hosts: "+ui.paint(strings.Join(p.PrivateHosts, ", "), toneWarn))
	}
	if p.Webhook {
		lines = append(lines, "    webhook:       true")
	}
	if p.Attachments {
		lines = append(lines, "    attachments:   true")
	}
	if len(p.HostAPI) > 0 {
		lines = append(lines, "    host_api:      "+strings.Join(p.HostAPI, ", "))
	}
	if p.Cache {
		lines = append(lines, "    cache:         true")
	}
	if p.Crypto {
		lines = append(lines, "    crypto:        true")
	}
	if p.Env {
		lines = append(lines, "    env:           "+ui.paint("true (configured write_only *_env only)", toneWarn))
	}
	return strings.Join(lines, "\n")
}

func printReceiptDetails(ui *cliUI, r plugin.Receipt) {
	state := formatReceiptState(r)
	kv := []kvRow{
		{Key: "Kind", Value: string(r.Kind), Tone: toneBrand},
		{Key: "Version", Value: r.Version},
		{Key: "State", Value: state, Tone: ui.toneForStatus(state)},
		{Key: "Source", Value: r.Source},
		{Key: "SHA-256", Value: r.SHA256, Tone: toneMuted},
	}
	if r.ApprovedHash != "" {
		kv = append(kv, kvRow{Key: "Approved Hash", Value: r.ApprovedHash, Tone: toneBrand})
	}
	if len(r.WriteOnlyFields) > 0 {
		kv = append(kv, kvRow{Key: "Secret Fields", Value: strings.Join(r.WriteOnlyFields, ", ") + " (write_only)", Tone: toneWarn})
	}

	extra := []string{"  Approved Permissions:\n" + formatPermissionsBlock(ui, r.ApprovedPermissions)}
	if len(r.Overrides.ExecOverrides) > 0 || len(r.Overrides.PrivateHosts) > 0 {
		var ov strings.Builder
		ov.WriteString("  Local Overrides:")
		for k, v := range r.Overrides.ExecOverrides {
			fmt.Fprintf(&ov, "\n    exec[%s]: %s", k, v)
		}
		if len(r.Overrides.PrivateHosts) > 0 {
			fmt.Fprintf(&ov, "\n    private_hosts: %s", strings.Join(r.Overrides.PrivateHosts, ", "))
		}
		extra = append(extra, ov.String())
	}
	if r.Pending != nil {
		var pend strings.Builder
		fmt.Fprintf(&pend, "  Pending Release: %s (approval_hash=%s)", r.Pending.Version, r.Pending.RequestedHash)
		for _, line := range r.Pending.AddedPermissions.Lines() {
			pend.WriteString("\n    " + ui.paint(line, toneWarn))
		}
		extra = append(extra, pend.String())
	}

	title := fmt.Sprintf("Plugin: %s (%s)", r.Name, r.ID)
	ui.println(ui.renderCard(title, state, ui.toneForStatus(state), kv, extra...))
}

func formatReceiptState(r plugin.Receipt) string {
	if r.Status == plugin.StatusPendingApproval {
		return "pending approval"
	}
	if !r.Enabled {
		return "disabled"
	}
	return "enabled"
}
