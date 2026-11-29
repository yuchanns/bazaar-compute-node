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

func resolveRealAbs(p string) (string, error) {
	abs, err := filepath.Abs(expandHomeDir(strings.TrimSpace(p)))
	if err != nil {
		return "", err
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return resolved, nil
	}
	return abs, nil
}

func resolveConfigPath(homeDir, overridePath string) string {
	if p := strings.TrimSpace(overridePath); p != "" {
		return expandHomeDir(p)
	}
	if envPath := strings.TrimSpace(os.Getenv("BCN_CONFIG")); envPath != "" {
		return expandHomeDir(envPath)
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
	var configPath string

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
	root.SetFlagErrorFunc(func(_ *cobra.Command, err error) error {
		return &exitCodeError{code: 2, err: err}
	})

	root.PersistentFlags().StringVar(&homeDir, "home", "", "BCN data directory (default $BCN_HOME/.bcn or ~/.bcn)")
	root.PersistentFlags().StringVar(&configPath, "config", "", "Path to optional config.toml (default $BCN_CONFIG or <home>/config.toml)")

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

	svcCmd, deprecatedSvcCmds := newServiceCommands(env, resolveHome, homeExplicit, &configPath)
	root.AddCommand(
		newRunCmd(env, resolveHome, &configPath),
		newAgentCmd(env, resolveHome, &configPath),
		newPluginCmd(env, resolveHome, &configPath),
		svcCmd,
		newUpgradeCmd(),
	)
	root.AddCommand(deprecatedSvcCmds...)
	return root
}
