package orchestrator

import (
	"context"
	"fmt"
	"io"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bcc"
)

// NodeBCCSubcommand returns the `bcc node` handler pluggable into bcc.CLIOptions.Extra["node"].
func NodeBCCSubcommand() bcc.SubcommandHandler {
	return func(ctx context.Context, client *bcc.Client, args []string, _ io.Reader, stdout, stderr io.Writer) int {
		if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
			fmt.Fprintln(stdout, "Usage: bcc node version")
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

		default:
			fmt.Fprintf(stderr, "Error: unsupported node command: %s\nCode: UNKNOWN_COMMAND\n", args[0])
			return 2
		}
	}
}
