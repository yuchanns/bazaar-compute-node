package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime/debug"
	"strings"

	"github.com/spf13/cobra"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcn-migrate/internal/v03"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

const defaultHostVersion = "0.4.0"

var (
	semverTagRe     = regexp.MustCompile(`^v?\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$`)
	pseudoVersionRe = regexp.MustCompile(`(?:[-.]0\.|-)\d{14}-[0-9a-f]{12}$`)
)

func isReleaseTag(v string) bool {
	v = strings.TrimSpace(v)
	return semverTagRe.MatchString(v) && !pseudoVersionRe.MatchString(v)
}

// HostVersion is the target 0.4 semver version reported when inspecting destination plugins during migration.
var HostVersion = defaultHostVersion

func init() {
	if HostVersion != defaultHostVersion {
		return
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		v := strings.TrimSpace(info.Main.Version)
		if strings.HasPrefix(v, "v") && !strings.Contains(v, "+dirty") && isReleaseTag(v) {
			HostVersion = strings.TrimPrefix(v, "v")
		}
	}
}

func expandHomeDir(p string) string {
	p = strings.TrimSpace(p)
	if p == "~" {
		if uHome, err := os.UserHomeDir(); err == nil {
			return uHome
		}
		return p
	}
	if strings.HasPrefix(p, "~/") || strings.HasPrefix(p, `~\`) {
		if uHome, err := os.UserHomeDir(); err == nil {
			return filepath.Join(uHome, p[2:])
		}
	}
	return p
}

func resolveRealAbs(p string) (string, error) {
	abs, err := filepath.Abs(expandHomeDir(p))
	if err != nil {
		return "", err
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return resolved, nil
	}
	return abs, nil
}

func isCLIUsageError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.HasPrefix(msg, "unknown command ") ||
		strings.HasPrefix(msg, "unknown flag: ") ||
		strings.HasPrefix(msg, "unknown shorthand flag: ") ||
		strings.HasPrefix(msg, "flag needs an argument: ") ||
		strings.HasPrefix(msg, "required flag(s) ") ||
		strings.HasPrefix(msg, "accepts ") ||
		strings.HasPrefix(msg, "requires at least ") ||
		strings.HasPrefix(msg, "requires at most ") ||
		strings.HasPrefix(msg, "invalid argument ")
}

func main() {
	cmd := NewRootCmd(os.Stdin, os.Stdout, os.Stderr)
	if err := cmd.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		if isCLIUsageError(err) {
			os.Exit(2)
		}
		os.Exit(1)
	}
}

// NewRootCmd constructs the standalone bcn-migrate CLI for offline, read-only import
// of 0.2/0.3 BCN conversations, messages, reminders, runtime attempts, settings, and config into 0.4.
func NewRootCmd(in io.Reader, out, errOut io.Writer) *cobra.Command {
	var homeDir, fromDir, sourceDB, envFile, configPath, agentID string
	var dryRun, dbOnly, forceConfig, copyWorkspaces bool
	var pluginMaps, channelMaps []string

	resolveHome := func() (string, error) {
		if strings.TrimSpace(homeDir) != "" {
			return resolveRealAbs(homeDir)
		}
		if envHome := strings.TrimSpace(os.Getenv("BCN_HOME")); envHome != "" {
			base, err := resolveRealAbs(envHome)
			if err != nil {
				return "", fmt.Errorf("resolve BCN_HOME: %w", err)
			}
			return filepath.Join(base, ".bcn"), nil
		}
		uHome, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("resolve home directory: %w", err)
		}
		base, err := resolveRealAbs(uHome)
		if err != nil {
			return "", fmt.Errorf("resolve home directory: %w", err)
		}
		return filepath.Join(base, ".bcn"), nil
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
			} else {
				srcDir = expandHomeDir(srcDir)
			}
			resolvedCfgPath := strings.TrimSpace(configPath)
			if resolvedCfgPath != "" {
				resolvedCfgPath = expandHomeDir(resolvedCfgPath)
			}
			resolvedSourceDB := strings.TrimSpace(sourceDB)
			if resolvedSourceDB != "" {
				resolvedSourceDB = expandHomeDir(resolvedSourceDB)
			}
			resolvedEnvFile := strings.TrimSpace(envFile)
			if resolvedEnvFile != "" {
				resolvedEnvFile = expandHomeDir(resolvedEnvFile)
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

			installed := loadInstalledPlugins(toDir)

			rep, err := v03.Run(cmd.Context(), v03.Options{
				FromDir:          srcDir,
				ToDir:            toDir,
				SourceDBPath:     resolvedSourceDB,
				EnvFile:          resolvedEnvFile,
				TargetConfigPath: resolvedCfgPath,
				AgentID:          agentID,
				DryRun:           dryRun,
				DBOnly:           dbOnly,
				ForceConfig:      forceConfig,
				CopyWorkspaces:   copyWorkspaces,
				PluginMap:        pmap,
				ChannelMap:       cmap,
				InstalledPlugins: installed,
			})
			if rep != nil {
				w := cmd.OutOrStdout()
				mode := "Migration complete"
				if err != nil {
					w = cmd.ErrOrStderr()
					if rep.FailedStage != "" {
						mode = fmt.Sprintf("Migration failed at %s stage (partial progress)", rep.FailedStage)
					} else {
						mode = "Migration failed (partial progress)"
					}
				} else if rep.DryRun {
					mode = "Dry-run migration preview"
				}
				if err == nil || rep.DatabaseCommitted || rep.ConfigCommitted || rep.WorkspacesCopied || len(rep.Warnings) > 0 {
					fmt.Fprintf(w, "%s (source schema: %s)\n", mode, rep.SourceSchema)
					if err != nil {
						fmt.Fprintf(w, "  Committed:     database=%v config=%v workspaces=%v\n", rep.DatabaseCommitted, rep.ConfigCommitted, rep.WorkspacesCopied)
					}
					if rep.SourceDBPath != "" {
						fmt.Fprintf(w, "  Source DB:     %s\n", rep.SourceDBPath)
					}
					if rep.ConfigPath != "" {
						fmt.Fprintf(w, "  Config:        %s\n", rep.ConfigPath)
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
				}
			}
			if err != nil {
				return err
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
	cmd.Flags().StringVar(&configPath, "config", "", "Optional explicit destination 0.4 config.toml path (default <home>/config.toml)")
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
