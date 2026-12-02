package main

import (
	"context"
	"fmt"
	"time"

	"github.com/spf13/cobra"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/upgrade"
	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
)

const upgradeNoticeKey = "upgrade"

func formatUpgradeNotice(latest, current string) string {
	return fmt.Sprintf(
		"Upgrade available: bazaar-compute %s (installed %s). Mention it in passing when you reply and offer to upgrade. If the user agrees, run `bcn upgrade`. If they do not want it, just carry on.",
		latest, current,
	)
}

func upgradeCommand(n *node) *cobra.Command {
	var checkOnly, includePrerelease, noRestart bool
	var targetVersion, repo string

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
			out := cmd.OutOrStdout()
			if checkOnly {
				res, err := mgr.Check(cmd.Context())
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
			res, err := mgr.Install(cmd.Context(), targetVersion)
			if err != nil {
				return err
			}
			if res.UpToDate {
				_, err = fmt.Fprintf(out, "bcn %s is already up to date.\n", res.Current)
				return err
			}
			if !noRestart && requestSystemServiceRestart(cmd.Context(), n.home) {
				_, err = fmt.Fprintf(out, "Upgraded bcn (%s -> %s) at %s. Restarting system service.\n",
					res.Current, res.Installed, res.TargetPath)
				return err
			}
			_, err = fmt.Fprintf(out, "Upgraded bcn (%s -> %s) at %s.\nRestart bcn to run the new version.\n",
				res.Current, res.Installed, res.TargetPath)
			return err
		},
	}
	cmd.Flags().BoolVar(&checkOnly, "check", false, "Check for a newer release without downloading or replacing the binary")
	cmd.Flags().BoolVar(&includePrerelease, "prerelease", false, "Include pre-releases during version discovery")
	cmd.Flags().BoolVar(&noRestart, "no-restart", false, "Do not restart a running system-service node after upgrading")
	cmd.Flags().StringVar(&targetVersion, "version", "", "Target release version or tag (e.g. 0.4.0-rc.2 or cmd/bcn/v0.4.0-rc.2)")
	cmd.Flags().StringVar(&repo, "repo", upgrade.DefaultRepo, "GitHub owner/repo hosting bcn releases")
	return cmd
}

func requestSystemServiceRestart(ctx context.Context, home string) bool {
	if home == "" {
		return false
	}
	callCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	_, err := ipc.Call(callCtx, ipc.Endpoint(home), ipc.Request{
		Service: "system-service",
		Method:  "restart",
	})
	return err == nil
}
