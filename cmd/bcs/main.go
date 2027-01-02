package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/auth"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/config"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/server"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/store"
)

var version = "dev"

func resolveVersion() string {
	if version != "" && version != "dev" {
		return version
	}
	if info, ok := debug.ReadBuildInfo(); ok && info != nil {
		if v := strings.TrimSpace(info.Main.Version); v != "" && v != "(devel)" {
			return v
		}
	}
	return version
}

func main() {
	if err := newRootCmd().Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func newRootCmd() *cobra.Command {
	var homeFlag string

	root := &cobra.Command{
		Use:     "bcs",
		Short:   "Bazaar Compute Server",
		Version: resolveVersion(),
	}
	root.PersistentFlags().StringVar(&homeFlag, "home", "", "Home directory (BCS stores data in <home>/.bcs; overrides $BCS_HOME)")

	root.AddCommand(newRunCmd(&homeFlag))
	root.AddCommand(newAdminCmd(&homeFlag))
	root.AddCommand(newComputerCmd(&homeFlag))
	return root
}

func newRunCmd(homeFlag *string) *cobra.Command {
	var listenFlag string
	var publicURLFlag string

	cmd := &cobra.Command{
		Use:   "run",
		Short: "Start the Bazaar Compute Server",
		RunE: func(cmd *cobra.Command, _ []string) error {
			dataDir, err := config.ResolveDataDir(*homeFlag)
			if err != nil {
				return err
			}
			cfg, err := config.Load(dataDir)
			if err != nil {
				return err
			}
			if strings.TrimSpace(listenFlag) != "" {
				cfg.Server.Listen = strings.TrimSpace(listenFlag)
			}
			if strings.TrimSpace(publicURLFlag) != "" {
				cfg.Server.PublicURL = strings.TrimRight(strings.TrimSpace(publicURLFlag), "/")
			}

			logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: parseLogLevel(cfg.Logging.Level)}))
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()

			// Acquire the listening socket BEFORE server.Open resets persistent connection state
			// so a duplicate `bcs run` fails fast without marking an active server's nodes offline.
			ln, err := net.Listen("tcp", cfg.Server.Listen)
			if err != nil {
				return fmt.Errorf("listen %s: %w", cfg.Server.Listen, err)
			}

			srv, adminPass, err := server.Open(ctx, server.Options{
				DataDir: dataDir,
				Config:  &cfg,
				Logger:  logger,
			})
			if err != nil {
				_ = ln.Close()
				return err
			}
			defer srv.Close(context.Background())

			if adminPass != "" {
				printInitialAdmin(cmd.ErrOrStderr(), adminPass)
			}

			logger.Info("bcs listening", "addr", ln.Addr().String(), "data_dir", dataDir, "version", resolveVersion())
			return srv.Serve(ctx, ln)
		},
	}
	cmd.Flags().StringVar(&listenFlag, "listen", "", "Listen address (overrides server.listen)")
	cmd.Flags().StringVar(&publicURLFlag, "public-url", "", "Public base URL (overrides server.public_url)")
	return cmd
}

func newAdminCmd(homeFlag *string) *cobra.Command {
	adminCmd := &cobra.Command{
		Use:   "admin",
		Short: "Manage BCS administrator accounts",
	}
	var passwordFlag string
	resetCmd := &cobra.Command{
		Use:   "reset-password",
		Short: "Reset the admin account password and revoke existing sessions",
		RunE: func(cmd *cobra.Command, _ []string) error {
			dataDir, err := config.ResolveDataDir(*homeFlag)
			if err != nil {
				return err
			}
			cfg, err := config.Load(dataDir)
			if err != nil {
				return err
			}
			box, err := config.OpenSecretBox(dataDir)
			if err != nil {
				return err
			}
			st, err := store.Open(cmd.Context(), cfg.Database.Driver, cfg.Database.DSN, box)
			if err != nil {
				return err
			}
			defer st.Close()

			mgr := auth.NewManager(st, box, cfg.Server)
			if _, _, _, err := mgr.EnsureAdmin(cmd.Context()); err != nil {
				return err
			}
			plain, err := mgr.ResetPassword(cmd.Context(), store.AdminAccountName, passwordFlag)
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "admin password updated: %s\n", plain)
			return nil
		},
	}
	resetCmd.Flags().StringVar(&passwordFlag, "password", "", "Explicit new password (random if omitted)")
	adminCmd.AddCommand(resetCmd)
	return adminCmd
}

func newComputerCmd(homeFlag *string) *cobra.Command {
	compCmd := &cobra.Command{
		Use:   "computer",
		Short: "Manage enrolled BCN computers",
	}
	enrolCmd := &cobra.Command{
		Use:   "enrol <name>",
		Short: "Enrol a new computer owned by admin and print its one-time token",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			dataDir, err := config.ResolveDataDir(*homeFlag)
			if err != nil {
				return err
			}
			cfg, err := config.Load(dataDir)
			if err != nil {
				return err
			}
			box, err := config.OpenSecretBox(dataDir)
			if err != nil {
				return err
			}
			st, err := store.Open(cmd.Context(), cfg.Database.Driver, cfg.Database.DSN, box)
			if err != nil {
				return err
			}
			defer st.Close()

			mgr := auth.NewManager(st, box, cfg.Server)
			admin, adminPass, created, err := mgr.EnsureAdmin(cmd.Context())
			if err != nil {
				return err
			}
			if created && adminPass != "" {
				printInitialAdmin(cmd.ErrOrStderr(), adminPass)
			}
			comp, token, err := st.EnrolComputer(cmd.Context(), args[0], admin.ID)
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "id=%s name=%s\ntoken=%s\n", comp.ID, comp.Name, token)
			return nil
		},
	}
	listCmd := &cobra.Command{
		Use:   "list",
		Short: "List enrolled computers",
		RunE: func(cmd *cobra.Command, _ []string) error {
			dataDir, err := config.ResolveDataDir(*homeFlag)
			if err != nil {
				return err
			}
			cfg, err := config.Load(dataDir)
			if err != nil {
				return err
			}
			box, err := config.OpenSecretBox(dataDir)
			if err != nil {
				return err
			}
			st, err := store.Open(cmd.Context(), cfg.Database.Driver, cfg.Database.DSN, box)
			if err != nil {
				return err
			}
			defer st.Close()

			admin, err := st.GetAccountByName(cmd.Context(), store.AdminAccountName)
			if err != nil {
				if err == store.ErrNotFound {
					return nil
				}
				return err
			}
			list, err := st.ListAccessibleComputers(cmd.Context(), admin)
			if err != nil {
				return err
			}
			for _, c := range list {
				fmt.Fprintf(cmd.OutOrStdout(), "%s\t%s\t%s\tagents=%d\n", c.ID, c.Name, c.Status, c.AgentCount)
			}
			return nil
		},
	}
	compCmd.AddCommand(enrolCmd, listCmd)
	return compCmd
}

func printInitialAdmin(w interface{ Write([]byte) (int, error) }, pass string) {
	fmt.Fprintf(w, "BCS initialized default admin account:\n  username: admin\n  password: %s\n(Save this password now — run `bcs admin reset-password` to rotate it.)\n", pass)
}

func parseLogLevel(raw string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
