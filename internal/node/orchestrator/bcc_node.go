package orchestrator

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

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
			fs := flag.NewFlagSet("bcc node version", flag.ContinueOnError)
			fs.SetOutput(stdout)
			if err := fs.Parse(args[1:]); err != nil {
				if errors.Is(err, flag.ErrHelp) {
					return 0
				}
				return 2
			}
			if fs.NArg() > 0 {
				fmt.Fprintf(stderr, "Error: unexpected arguments: %s\nCode: INVALID_COMMAND\n", strings.Join(fs.Args(), " "))
				return 2
			}
			var res struct {
				Version string `json:"version"`
			}
			if err := client.Call(ctx, "node.version", map[string]any{}, &res); err != nil {
				fmt.Fprintln(stderr, bcc.FormatError(err))
				return 1
			}
			fmt.Fprintf(stdout, "This node is running bazaar-compute %s.\n", res.Version)
			return 0

		default:
			fmt.Fprintf(stderr, "Error: unsupported node command: %s\nCode: UNKNOWN_COMMAND\n", args[0])
			return 2
		}
	}
}
