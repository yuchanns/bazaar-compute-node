package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"

	"github.com/spf13/cobra"
	"golang.org/x/term"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/upgrade"
)

const defaultHostVersion = "0.4.0"

// HostVersion is the semver version reported by this bcn binary for plugin compatibility checks
// (injectable at release build time via -ldflags "-X main.HostVersion=...").
var HostVersion = defaultHostVersion

func init() {
	// Support `go install github.com/yuchanns/bazaar-compute-node/cmd/bcn@v0.4.x` where ldflags are not set,
	// while ignoring pseudo-versions (e.g. @main) and dirty builds.
	if HostVersion == defaultHostVersion {
		if info, ok := debug.ReadBuildInfo(); ok {
			v := strings.TrimSpace(info.Main.Version)
			if strings.HasPrefix(v, "v") && !strings.Contains(v, "+dirty") && upgrade.IsReleaseTag(v) {
				HostVersion = strings.TrimPrefix(v, "v")
			}
		}
		if HostVersion == defaultHostVersion && strings.TrimSpace(bcn.Version) != "" {
			HostVersion = bcn.Version
		}
	}
	bcn.Version = HostVersion
}

func resolveConfigPath(homeDir, overridePath string) string {
	if p := strings.TrimSpace(overridePath); p != "" {
		return p
	}
	if envPath := strings.TrimSpace(os.Getenv("BCN_CONFIG")); envPath != "" {
		return envPath
	}
	return filepath.Join(homeDir, "config.toml")
}

// CLIEnv injects IO streams and terminal detection for clean CLI unit testing.
type CLIEnv struct {
	In             io.Reader
	Out            io.Writer
	ErrOut         io.Writer
	IsTTY          func() bool
	GitHubAPIBase  string
	DiscoveryTopic string
}

// DefaultCLIEnv wires standard OS streams and real terminal detection.
func DefaultCLIEnv() CLIEnv {
	return CLIEnv{
		In:     os.Stdin,
		Out:    os.Stdout,
		ErrOut: os.Stderr,
		IsTTY: func() bool {
			return term.IsTerminal(int(os.Stdin.Fd()))
		},
	}
}

// NewRootCmd constructs the top-level bcn command tree.
func NewRootCmd(env CLIEnv) *cobra.Command {
	var homeDir string

	root := &cobra.Command{
		Use:           "bcn",
		Short:         "Bazaar Compute Node (0.4)",
		Version:       HostVersion,
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.SetVersionTemplate("bcn {{.Version}}\n")
	root.SetIn(env.In)
	root.SetOut(env.Out)
	root.SetErr(env.ErrOut)

	root.PersistentFlags().StringVar(&homeDir, "home", "", "BCN home directory (default $BCN_HOME or ~/.bcn)")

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
	homeExplicit := func() bool {
		return strings.TrimSpace(homeDir) != "" || strings.TrimSpace(os.Getenv("BCN_HOME")) != ""
	}

	root.AddCommand(&cobra.Command{
		Use:   "version",
		Short: "Print bcn version",
		Run: func(cmd *cobra.Command, _ []string) {
			fmt.Fprintf(cmd.OutOrStdout(), "bcn %s\n", HostVersion)
		},
	})

	svcCmd, deprecatedSvcCmds := newServiceCommands(env, resolveHome, homeExplicit)
	root.AddCommand(
		newRunCmd(env, resolveHome),
		newAgentCmd(env, resolveHome),
		newPluginCmd(env, resolveHome),
		svcCmd,
		newUpgradeCmd(),
	)
	root.AddCommand(deprecatedSvcCmds...)
	return root
}
