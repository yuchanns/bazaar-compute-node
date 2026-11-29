package main

import (
	"fmt"

	"github.com/spf13/cobra"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/upgrade"
)

func newUpgradeCmd() *cobra.Command {
	var checkOnly, includePrerelease bool
	var targetVersion, repo, modulePath, goProxy, localFile, expectedSHA, targetPath string

	cmd := &cobra.Command{
		Use:   "upgrade",
		Short: "Check for or apply an atomic single-binary bcn self-upgrade",
		RunE: func(cmd *cobra.Command, _ []string) error {
			opts := upgrade.Options{
				CurrentVersion:    HostVersion,
				Repo:              repo,
				ModulePath:        modulePath,
				GoProxy:           goProxy,
				IncludePrerelease: includePrerelease,
				TargetTag:         targetVersion,
				LocalFile:         localFile,
				ExpectedSHA256:    expectedSHA,
				TargetPath:        targetPath,
			}
			out := cmd.OutOrStdout()
			if checkOnly {
				res, err := upgrade.Check(cmd.Context(), opts)
				if err != nil {
					return err
				}
				if res.UpToDate {
					fmt.Fprintf(out, "bcn %s is already up to date.\n", res.CurrentVersion)
				} else {
					fmt.Fprintf(out, "Upgrade available: %s -> %s (%s)\n", res.CurrentVersion, res.LatestVersion, res.Release.AssetName)
				}
				return nil
			}
			res, err := upgrade.Apply(cmd.Context(), opts)
			if err != nil {
				return err
			}
			if res.UpToDate {
				fmt.Fprintf(out, "bcn %s is already up to date.\n", res.CurrentVersion)
				return nil
			}
			fmt.Fprintf(out, "Upgraded bcn (%s -> %s) at %s.\nRestart the bcn service (`bcn service restart`) to launch the new version.\n",
				res.CurrentVersion, res.LatestVersion, res.TargetPath)
			return nil
		},
	}

	cmd.Flags().BoolVar(&checkOnly, "check", false, "Check for a newer release without downloading or replacing the binary")
	cmd.Flags().BoolVar(&includePrerelease, "prerelease", false, "Include prerelease versions during GOPROXY version discovery")
	cmd.Flags().StringVar(&targetVersion, "version", "", "Target release version or tag (e.g. 0.4.1 or cmd/bcn/v0.4.1); defaults to latest release")
	cmd.Flags().StringVar(&repo, "repo", upgrade.DefaultRepo, "GitHub owner/repo hosting bcn releases")
	cmd.Flags().StringVar(&modulePath, "module", "", "Go module path for GOPROXY version discovery (defaults to github.com/<repo>/cmd/bcn for the official repo, else github.com/<repo>)")
	cmd.Flags().StringVar(&goProxy, "proxy", "", "GOPROXY URL list for version discovery (defaults to $GOPROXY or https://proxy.golang.org)")
	cmd.Flags().StringVar(&localFile, "file", "", "Optional local archive (.tar.gz/.zip) or bcn binary to install")
	cmd.Flags().StringVar(&expectedSHA, "sha256", "", "Expected SHA-256 hex digest when installing from --file")
	cmd.Flags().StringVar(&targetPath, "target", "", "Executable path to replace (defaults to current bcn binary)")
	return cmd
}
