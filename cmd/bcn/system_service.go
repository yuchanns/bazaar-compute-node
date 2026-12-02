package main

import (
	"github.com/spf13/cobra"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/systemservice"
)

func systemServiceCommand(n *node) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "system-service",
		Short: "Manage the user-level host service for bcn.",
	}
	out := func(c *cobra.Command) ui { return newUI(c.OutOrStdout()) }
	printLines := func(c *cobra.Command, lines []string) {
		u := out(c)
		for _, line := range lines {
			u.println(line)
		}
	}

	var envFile string
	var force bool
	installCmd := &cobra.Command{
		Use:   "install",
		Short: "Register bcn to start on the next user login.",
		Args:  cobra.NoArgs,
		RunE: func(c *cobra.Command, _ []string) error {
			lines, err := systemservice.Install(c.Context(), systemservice.Options{
				Home:    n.home,
				EnvFile: envFile,
				Force:   force,
			})
			if err != nil {
				return err
			}
			printLines(c, lines)
			return nil
		},
	}
	installCmd.Flags().StringVar(&envFile, "env-file", "", "Platform-compatible environment file; on Windows this is a PowerShell environment script.")
	installCmd.Flags().BoolVar(&force, "force", false, "Overwrite service files, and on Windows the scheduled task, that bcn did not create.")
	cmd.AddCommand(installCmd)

	for _, sub := range []struct {
		use   string
		short string
		run   func(c *cobra.Command) ([]string, error)
	}{
		{
			use:   "start",
			short: "Start the registered host service through the native service manager.",
			run: func(c *cobra.Command) ([]string, error) {
				return systemservice.Start(c.Context(), systemservice.Options{Home: n.home})
			},
		},
		{
			use:   "stop",
			short: "Stop the registered host service.",
			run: func(c *cobra.Command) ([]string, error) {
				return systemservice.Stop(c.Context(), systemservice.Options{Home: n.home})
			},
		},
		{
			use:   "restart",
			short: "Restart the registered host service.",
			run: func(c *cobra.Command) ([]string, error) {
				return systemservice.Restart(c.Context(), systemservice.Options{Home: n.home})
			},
		},
		{
			use:   "uninstall",
			short: "Remove the registered host service and its managed files.",
			run: func(c *cobra.Command) ([]string, error) {
				return systemservice.Uninstall(c.Context(), systemservice.Options{Home: n.home})
			},
		},
		{
			use:   "status",
			short: "Report host service registration and bcn health.",
			run: func(c *cobra.Command) ([]string, error) {
				return systemservice.Status(c.Context(), systemservice.Options{Home: n.home})
			},
		},
	} {
		cmd.AddCommand(&cobra.Command{
			Use:   sub.use,
			Short: sub.short,
			Args:  cobra.NoArgs,
			RunE: func(c *cobra.Command, _ []string) error {
				lines, err := sub.run(c)
				if err != nil {
					return err
				}
				printLines(c, lines)
				return nil
			},
		})
	}
	return cmd
}
