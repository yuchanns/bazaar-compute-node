package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/systemservice"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/upgrade"
	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
)

const upgradeNoticeKey = "upgrade"

func formatUpgradeNotice(latest, current string) string {
	return fmt.Sprintf(
		"Upgrade available: bazaar-compute %s (installed %s). Mention it in passing when you reply and offer to upgrade. If the user agrees, run `bcn upgrade --message-id <message-id>` (using the user's full inbound message UUID so a 60s follow-up reminder wakes this thread after restart). If they do not want it, just carry on.",
		latest, current,
	)
}

type upgradeOptions struct {
	checkOnly     bool
	noRestart     bool
	targetVersion string
	messageID     string
}

func upgradeCommand(n *node) *cobra.Command {
	var opts upgradeOptions
	var includePrerelease bool
	var repo string

	cmd := &cobra.Command{
		Use:   "upgrade",
		Short: "Check for or install a newer bcn release",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			mgr := &upgrade.Manager{
				Running:           version,
				Repo:              repo,
				IncludePrerelease: includePrerelease,
			}
			var endpoint string
			if !opts.checkOnly {
				var err error
				endpoint, err = resolveUpgradeEndpoint(cmd, n.home)
				if err != nil {
					return err
				}
			}
			return executeUpgrade(cmd.Context(), cmd.OutOrStdout(), endpoint, mgr, opts)
		},
	}
	cmd.Flags().BoolVar(&opts.checkOnly, "check", false, "Check for a newer release without downloading or replacing the binary")
	cmd.Flags().BoolVar(&includePrerelease, "prerelease", false, "Include pre-releases during version discovery")
	cmd.Flags().BoolVar(&opts.noRestart, "no-restart", false, "Do not restart a running system-service node after upgrading")
	cmd.Flags().StringVar(&opts.targetVersion, "version", "", "Target release version or tag (e.g. 0.5.0-alpha.1 or cmd/bcn/v0.5.0-alpha.1)")
	cmd.Flags().StringVar(&opts.messageID, "message-id", "", "Inbound message UUID to anchor a 60s post-upgrade follow-up reminder")
	cmd.Flags().StringVar(&repo, "repo", upgrade.DefaultRepo, "GitHub owner/repo hosting bcn releases")
	return cmd
}

func resolveUpgradeEndpoint(cmd *cobra.Command, home string) (string, error) {
	if cmd == nil || !cmd.Flags().Changed("home") {
		if ep := strings.TrimSpace(os.Getenv("BCN_ENDPOINT")); ep != "" &&
			!strings.HasPrefix(ep, "http://") && !strings.HasPrefix(ep, "https://") {
			return ep, nil
		}
	}
	dataDir, err := systemservice.ResolveDataDir(home)
	if err != nil {
		return "", err
	}
	return ipc.Endpoint(dataDir), nil
}

func executeUpgrade(ctx context.Context, out io.Writer, endpoint string, mgr *upgrade.Manager, opts upgradeOptions) error {
	if opts.checkOnly {
		res, err := mgr.Check(ctx)
		if err != nil {
			return err
		}
		if res.UpToDate {
			_, err = fmt.Fprintf(out, "bcn %s is already up to date.\n", res.Current)
			return err
		}
		_, err = fmt.Fprintf(out, "Upgrade available: %s -> %s (%s)\n", res.Current, res.Latest, res.AssetName)
		return err
	}

	messageID := strings.TrimSpace(opts.messageID)
	inAgentSession := messageID != "" || os.Getenv("BCN_RUNTIME_SESSION_ID") != ""
	hasManagedNode := false

	if !opts.noRestart {
		managed, err := probeSystemService(ctx, endpoint)
		if err != nil {
			if errors.Is(err, ipc.ErrUnavailable) && !inAgentSession {
				hasManagedNode = false
			} else {
				return err
			}
		} else {
			hasManagedNode = managed
		}
	}

	res, err := mgr.Install(ctx, opts.targetVersion)
	if err != nil {
		return err
	}
	if res.UpToDate {
		_, err = fmt.Fprintf(out, "bcn %s is already up to date.\n", res.Current)
		return err
	}

	if opts.noRestart {
		_, err = fmt.Fprintf(out, "Upgraded bcn (%s -> %s) at %s.\nRestart bcn to run the new version.\n",
			res.Current, res.Installed, res.TargetPath)
		return err
	}
	if !hasManagedNode {
		_, err = fmt.Fprintf(out, "Upgraded bcn (%s -> %s) at %s (no running node found).\n",
			res.Current, res.Installed, res.TargetPath)
		return err
	}

	// Binary replacement succeeded: schedule a best-effort 60s follow-up reminder
	// before requesting restart.
	reminderID := ""
	if messageID != "" {
		reminderID = scheduleUpgradeReminder(ctx, endpoint, res.Installed, messageID)
	}

	if err := requestSystemServiceRestart(ctx, endpoint); err != nil {
		var re *ipc.RemoteError
		if errors.As(err, &re) && re.Type == "LookupError" {
			return fmt.Errorf("UPGRADE_RESTART_UNAVAILABLE: bcn %s is installed at %s, but this node is not managed by the system service and cannot restart itself; restart bcn manually or run it as a system service",
				res.Installed, res.TargetPath)
		}
		return fmt.Errorf("UPGRADE_RESTART_UNAVAILABLE: bcn %s is installed at %s, but restarting the system service failed: %w",
			res.Installed, res.TargetPath, err)
	}

	if messageID != "" {
		followUp := "No follow-up reminder could be scheduled, so nothing will wake you."
		if reminderID != "" {
			followUp = fmt.Sprintf("Reminder #%s wakes you afterwards.", reminderID)
		}
		_, err = fmt.Fprintf(out, "Upgraded bcn (%s -> %s) at %s. Restarting system service.\n%s Confirm with `bcc version`, then tell the user.\n",
			res.Current, res.Installed, res.TargetPath, followUp)
		return err
	}
	_, err = fmt.Fprintf(out, "Upgraded bcn (%s -> %s) at %s. Restarting system service.\n",
		res.Current, res.Installed, res.TargetPath)
	return err
}

func probeSystemService(ctx context.Context, endpoint string) (bool, error) {
	if endpoint == "" {
		return false, ipc.ErrUnavailable
	}
	callCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	val, err := ipc.Call(callCtx, endpoint, ipc.Request{
		Service: "system-service",
		Method:  "status",
	})
	if err == nil {
		if ready, ok := val.(bool); ok && ready {
			return true, nil
		}
		return false, errors.New("UPGRADE_UNSUPPORTED: this node is running in the foreground and cannot upgrade automatically (stop bcn and run `bcn upgrade`, pass `--no-restart`, or run it as a system service)")
	}
	var re *ipc.RemoteError
	if errors.As(err, &re) && re.Type == "LookupError" {
		return false, errors.New("UPGRADE_UNSUPPORTED: this node is running in the foreground and cannot upgrade automatically (stop bcn and run `bcn upgrade`, pass `--no-restart`, or run it as a system service)")
	}
	return false, err
}

func scheduleUpgradeReminder(ctx context.Context, endpoint, installedVersion, messageID string) string {
	messageID = strings.TrimSpace(messageID)
	if messageID == "" || endpoint == "" {
		return ""
	}
	agentID := os.Getenv("BCN_AGENT_ID")
	actorID := os.Getenv("BCN_ACTOR_ID")
	sessionID := os.Getenv("BCN_RUNTIME_SESSION_ID")
	capability := os.Getenv("BCN_COMMAND_CAPABILITY")
	if agentID == "" || actorID == "" || sessionID == "" || capability == "" {
		return ""
	}
	callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	raw, err := ipc.Call(callCtx, endpoint, ipc.Request{
		Service: "reminder",
		Method:  "request",
		Args: []any{map[string]any{
			"kind":               "command",
			"resource":           "reminder",
			"command":            "schedule",
			"agent_id":           agentID,
			"actor_id":           actorID,
			"runtime_session_id": sessionID,
			"session_capability": capability,
			"title":              fmt.Sprintf("Report the outcome of upgrading to %s", installedVersion),
			"delay_seconds":      int64(60),
			"message_id":         messageID,
		}},
	})
	if err != nil {
		return ""
	}
	resp, ok := raw.(map[string]any)
	if !ok {
		return ""
	}
	if okFlag, _ := resp["ok"].(bool); !okFlag {
		return ""
	}
	result, _ := resp["result"].(map[string]any)
	reminder, _ := result["reminder"].(map[string]any)
	id, _ := reminder["reminder_id"].(string)
	return id
}

func requestSystemServiceRestart(ctx context.Context, endpoint string) error {
	if endpoint == "" {
		return ipc.ErrUnavailable
	}
	callCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	_, err := ipc.Call(callCtx, endpoint, ipc.Request{
		Service: "system-service",
		Method:  "restart",
	})
	return err
}
