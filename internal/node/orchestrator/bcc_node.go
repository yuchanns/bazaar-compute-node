package orchestrator

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bcc"
	"github.com/yuchanns/bazaar-compute-node/internal/node/ipc"
)

// NodeBCCSubcommand returns the `bcc node` handler pluggable into bcc.CLIOptions.Extra["node"].
func NodeBCCSubcommand() bcc.SubcommandHandler {
	return func(ctx context.Context, client *bcc.Client, args []string, _ io.Reader, stdout, stderr io.Writer) int {
		if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
			fmt.Fprintln(stdout, "Usage: bcc node <version|upgrade> [options]")
			return 0
		}
		switch args[0] {
		case "version":
			var res struct {
				Version string `json:"version"`
			}
			if err := client.Call(ctx, "node.version", map[string]any{}, &res); err != nil {
				fmt.Fprintln(stderr, bcc.FormatError(err))
				return 1
			}
			fmt.Fprintln(stdout, res.Version)
			return 0

		case "upgrade":
			fs := flag.NewFlagSet("bcc node upgrade", flag.ContinueOnError)
			fs.SetOutput(stderr)
			version := fs.String("version", "", "Optional target host release version.")
			if err := fs.Parse(args[1:]); err != nil {
				if errors.Is(err, flag.ErrHelp) {
					return 0
				}
				return 2
			}
			var res struct {
				CurrentVersion string `json:"currentVersion"`
				LatestVersion  string `json:"latestVersion"`
				TargetVersion  string `json:"targetVersion"`
				Applied        bool   `json:"applied"`
				UpToDate       bool   `json:"upToDate"`
			}
			callCtx := ctx
			if _, hasDeadline := ctx.Deadline(); !hasDeadline {
				var cancel context.CancelFunc
				callCtx, cancel = context.WithTimeout(ctx, ipc.UpgradeCallTimeout)
				defer cancel()
			}
			if err := client.Call(callCtx, "node.upgrade", map[string]any{
				"version": strings.TrimSpace(*version),
			}, &res); err != nil {
				fmt.Fprintln(stderr, bcc.FormatError(err))
				return 1
			}
			if res.UpToDate && !res.Applied {
				fmt.Fprintf(stdout, "bcn is already up to date (%s).\n", res.CurrentVersion)
				return 0
			}
			target := res.LatestVersion
			if target == "" {
				target = res.TargetVersion
			}
			fmt.Fprintf(stdout, "Upgraded bcn from %s to %s.\n", res.CurrentVersion, target)
			return 0

		default:
			fmt.Fprintf(stderr, "Error: unsupported node command: %s\nCode: UNKNOWN_COMMAND\n", args[0])
			return 2
		}
	}
}
