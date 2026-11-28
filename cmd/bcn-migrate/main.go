package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"

	"github.com/spf13/cobra"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcn-migrate/internal/v03"
	"github.com/yuchanns/bazaar-compute-node/internal/node/bootstrap"
	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
	"github.com/yuchanns/bazaar-compute-node/internal/upgrade"
)

const defaultHostVersion = "0.4.0"

// HostVersion is the target 0.4 semver version reported when loading destination
// config-source or db-resolver plugins during migration.
var HostVersion = defaultHostVersion

func init() {
	if HostVersion != defaultHostVersion {
		return
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		v := strings.TrimSpace(info.Main.Version)
		if strings.HasPrefix(v, "v") && !strings.Contains(v, "+dirty") && upgrade.IsReleaseTag(v) {
			HostVersion = strings.TrimPrefix(v, "v")
		}
	}
}

func main() {
	cmd := NewRootCmd(os.Stdin, os.Stdout, os.Stderr)
	if err := cmd.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}
}

// NewRootCmd constructs the standalone bcn-migrate CLI for offline, read-only import
// of 0.2/0.3 BCN conversations, messages, reminders, runtime attempts, settings, and config into 0.4.
func NewRootCmd(in io.Reader, out, errOut io.Writer) *cobra.Command {
	var homeDir, fromDir, sourceDB, envFile, bootstrapPath, agentID string
	var dryRun, dbOnly, forceConfig, copyWorkspaces bool
	var pluginMaps, channelMaps []string

	resolveHome := func() (string, error) {
		if strings.TrimSpace(homeDir) != "" {
			return filepath.Abs(homeDir)
		}
		if envHome := strings.TrimSpace(os.Getenv("BCN_HOME")); envHome != "" {
			return filepath.Abs(envHome)
		}
		uHome, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("resolve home directory: %w", err)
		}
		return filepath.Join(uHome, ".bcn"), nil
	}

	cmd := &cobra.Command{
		Use:           "bcn-migrate",
		Short:         "Offline, read-only import of 0.2/0.3 conversations, messages, reminders, and config into Bazaar Compute 0.4",
		Version:       HostVersion,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			toDir, err := resolveHome()
			if err != nil {
				return err
			}
			srcDir := strings.TrimSpace(fromDir)
			if srcDir == "" {
				srcDir = toDir
			}
			pmap := make(map[string]string, len(pluginMaps))
			for _, expr := range pluginMaps {
				k, v, ok := strings.Cut(expr, "=")
				if !ok || strings.TrimSpace(k) == "" || strings.TrimSpace(v) == "" {
					return fmt.Errorf("invalid --plugin-map %q (expected OLD=NEW)", expr)
				}
				pmap[strings.TrimSpace(k)] = strings.TrimSpace(v)
			}
			cmap := make(map[string]string, len(channelMaps))
			for _, expr := range channelMaps {
				k, v, ok := strings.Cut(expr, "=")
				if !ok || strings.TrimSpace(k) == "" || strings.TrimSpace(v) == "" {
					return fmt.Errorf("invalid --channel-map %q (expected LEGACY_CHANNEL=INSTANCE_ID)", expr)
				}
				cmap[strings.TrimSpace(k)] = strings.TrimSpace(v)
			}

			boot, err := bootstrap.Load(toDir, bootstrapPath)
			if err != nil {
				return err
			}
			var targetConfigPath string
			var targetConfig *config.Config
			if boot.ConfigSource.Type == "plugin" {
				if !dbOnly {
					return fmt.Errorf("bcn-migrate: destination bootstrap uses config_source plugin %q; local config.toml migration is unsupported because the node reads configuration from the plugin — re-run with --db-only and manage agents through the configured config-source plugin", boot.ConfigSource.Plugin)
				}
				loadedCfg, err := loadPluginTargetConfig(cmd.Context(), toDir, boot)
				if err != nil {
					return fmt.Errorf("bcn-migrate: load destination config from plugin %q: %w", boot.ConfigSource.Plugin, err)
				}
				targetConfig = &loadedCfg
			} else {
				targetConfigPath = boot.ConfigSource.Path
			}

			var targetDB *storage.Target
			if !dryRun {
				resolved, err := resolveMigrateTargetDB(cmd.Context(), toDir, boot)
				if err != nil {
					return err
				}
				targetDB = &resolved
			}

			installed := loadInstalledPlugins(toDir)

			rep, err := v03.Run(cmd.Context(), v03.Options{
				FromDir:          srcDir,
				ToDir:            toDir,
				SourceDBPath:     sourceDB,
				EnvFile:          envFile,
				TargetDB:         targetDB,
				TargetConfigPath: targetConfigPath,
				BootstrapPath:    bootstrapPath,
				TargetConfig:     targetConfig,
				AgentID:          agentID,
				DryRun:           dryRun,
				DBOnly:           dbOnly,
				ForceConfig:      forceConfig,
				CopyWorkspaces:   copyWorkspaces,
				PluginMap:        pmap,
				ChannelMap:       cmap,
				InstalledPlugins: installed,
			})
			if err != nil {
				return err
			}

			w := cmd.OutOrStdout()
			mode := "Migration complete"
			if rep.DryRun {
				mode = "Dry-run migration preview"
			}
			fmt.Fprintf(w, "%s (source schema: %s)\n", mode, rep.SourceSchema)
			if rep.SourceDBPath != "" {
				fmt.Fprintf(w, "  Source DB:     %s\n", rep.SourceDBPath)
			}
			if rep.ConfigPath != "" {
				fmt.Fprintf(w, "  Config:        %s\n", rep.ConfigPath)
			}
			if rep.BootstrapCreated != "" {
				fmt.Fprintf(w, "  Bootstrap:     %s\n", rep.BootstrapCreated)
			}
			fmt.Fprintf(w, "  Conversations: %s\n", formatImportCounts(rep.ConversationsCreated, rep.ConversationsUpdated, rep.ConversationsSkipped, ""))
			fmt.Fprintf(w, "  Messages:      %s\n", formatImportCounts(rep.MessagesCreated, rep.MessagesUpdated, rep.MessagesSkipped, fmt.Sprintf("%d legacy handoffs dropped", rep.HandoffsDropped)))
			fmt.Fprintf(w, "  Attachments:   %s\n", formatImportCounts(rep.AttachmentsCreated, rep.AttachmentsUpdated, rep.AttachmentsSkipped, ""))
			fmt.Fprintf(w, "  Reminders:     %s\n", formatImportCounts(rep.RemindersCreated, rep.RemindersUpdated, rep.RemindersSkipped, ""))
			if rep.AttemptsCreated > 0 || rep.AttemptsSkipped > 0 {
				fmt.Fprintf(w, "  Attempts:      %d imported (%d skipped)\n", rep.AttemptsCreated, rep.AttemptsSkipped)
			}
			if rep.SettingsCreated > 0 || rep.SettingsUpdated > 0 || rep.SettingsSkipped > 0 {
				fmt.Fprintf(w, "  Settings:      %s\n", formatImportCounts(rep.SettingsCreated, rep.SettingsUpdated, rep.SettingsSkipped, ""))
			}
			fmt.Fprintf(w, "  Agents:        %d migrated (%d skipped)\n", rep.AgentsMigrated, rep.AgentsSkipped)
			if rep.BridgesMigrated > 0 || rep.BridgesSkipped > 0 {
				fmt.Fprintf(w, "  Bridges:       %d migrated (%d skipped)\n", rep.BridgesMigrated, rep.BridgesSkipped)
			}
			if rep.WorkspaceFilesCopied > 0 {
				fmt.Fprintf(w, "  Workspaces:    %d files copied\n", rep.WorkspaceFilesCopied)
			}
			for _, warn := range rep.Warnings {
				fmt.Fprintf(w, "  Warning: %s\n", warn)
			}
			return nil
		},
	}

	cmd.SetVersionTemplate("bcn-migrate {{.Version}}\n")
	cmd.SetIn(in)
	cmd.SetOut(out)
	cmd.SetErr(errOut)

	cmd.Flags().StringVar(&homeDir, "home", "", "Destination 0.4 BCN home directory (default $BCN_HOME or ~/.bcn)")
	cmd.Flags().StringVar(&fromDir, "from", "", "Source 0.2/0.3 BCN directory (defaults to --home / ~/.bcn)")
	cmd.Flags().StringVar(&sourceDB, "source-db", "", "Optional explicit source SQLite database file (defaults to sqlite.name from 0.3 config.toml or <from>/bcn.sqlite3)")
	cmd.Flags().StringVar(&envFile, "env-file", "", "Optional 0.3 .env / runtime.env file to expand *_env credentials into 0.4 config.toml (when omitted, *_env options are preserved as-is)")
	cmd.Flags().StringVar(&bootstrapPath, "bootstrap", "", "Optional path to 0.4 bootstrap.toml selecting the destination database")
	cmd.Flags().StringVar(&agentID, "agent-id", "", "Optional owning destination agent ID for v0.2 databases when multiple agents are configured")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Inspect source data and print migration summary without writing anything")
	cmd.Flags().BoolVar(&dbOnly, "db-only", false, "Import SQLite history/reminders only; skip config.toml migration")
	cmd.Flags().BoolVar(&forceConfig, "force-config", false, "Overwrite agents with matching IDs in destination config.toml")
	cmd.Flags().BoolVar(&copyWorkspaces, "copy-workspaces", false, "Opt-in: copy workspaces and attachment payloads into destination directory when --from differs from --home")
	cmd.Flags().StringArrayVar(&pluginMaps, "plugin-map", nil, "Optional legacy plugin name remap OLD=NEW (repeatable)")
	cmd.Flags().StringArrayVar(&channelMaps, "channel-map", nil, "Optional legacy DB channel name -> 0.4 channel instance ID remap OLD=INSTANCE_ID (repeatable)")
	return cmd
}

func formatImportCounts(created, updated, skipped int, extra string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%d imported", created)
	if updated > 0 {
		fmt.Fprintf(&b, ", %d updated", updated)
	}
	if extra != "" {
		fmt.Fprintf(&b, " (%d skipped, %s)", skipped, extra)
	} else {
		fmt.Fprintf(&b, " (%d skipped)", skipped)
	}
	return b.String()
}

func loadInstalledPlugins(toDir string) []v03.InstalledPlugin {
	store := plugin.NewPackageStore(toDir, plugin.HostNode, HostVersion)
	recs, err := store.List()
	if err != nil || len(recs) == 0 {
		return nil
	}
	out := make([]v03.InstalledPlugin, 0, len(recs))
	for _, r := range recs {
		ip := v03.InstalledPlugin{
			ID:   r.ID,
			Kind: string(r.Kind),
		}
		if arch, err := plugin.InspectArchiveFile(store.PackagePath(r.ID), plugin.HostNode, HostVersion, plugin.DefaultArchiveLimits()); err == nil && arch.Manifest.ConfigSchema != nil {
			schema := arch.Manifest.ConfigSchema
			if schema.AdditionalProperties != nil && !*schema.AdditionalProperties {
				ip.StrictOptions = true
				ip.AllowedOptions = make(map[string]bool, len(schema.Properties))
				for k := range schema.Properties {
					ip.AllowedOptions[k] = true
				}
			}
		}
		out = append(out, ip)
	}
	return out
}

func loadPluginTargetConfig(ctx context.Context, toDir string, boot bootstrap.Bootstrap) (config.Config, error) {
	if boot.ConfigSource.Plugin == "" {
		return config.Config{}, fmt.Errorf("config_source.plugin is required when config_source.type = \"plugin\"")
	}
	store := plugin.NewPackageStore(toDir, plugin.HostNode, HostVersion)
	cache, err := bootstrap.NewEncryptedCache(toDir)
	if err != nil {
		return config.Config{}, err
	}
	src, err := bootstrap.NewPluginConfigSource(ctx, store, boot.ConfigSource.Plugin, boot.ConfigSource.Options, cache)
	if err != nil {
		return config.Config{}, err
	}
	defer src.Close()
	return src.Load(ctx)
}

func resolveMigrateTargetDB(ctx context.Context, toDir string, boot bootstrap.Bootstrap) (storage.Target, error) {
	if boot.DBResolver.Type == "plugin" && boot.DBResolver.Plugin != "" {
		store := plugin.NewPackageStore(toDir, plugin.HostNode, HostVersion)
		pr, err := bootstrap.NewPluginDBResolver(ctx, store, boot.DBResolver.Plugin, boot.DBResolver.Options, nil)
		if err != nil {
			return storage.Target{}, err
		}
		defer pr.Close()
		return pr.Resolve(ctx, storage.ResolveRequest{Scope: "node", Role: "primary"})
	}
	res, err := bootstrap.BuildStaticResolver(boot.DBResolver)
	if err != nil {
		return storage.Target{}, err
	}
	return res.Resolve(ctx, storage.ResolveRequest{Scope: "node", Role: "primary"})
}
