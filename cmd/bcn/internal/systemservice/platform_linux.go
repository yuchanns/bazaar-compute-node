//go:build linux

package systemservice

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

func systemdUnitPath() (string, error) {
	configHome := os.Getenv("XDG_CONFIG_HOME")
	if configHome == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("cannot resolve user home directory: %w", err)
		}
		configHome = filepath.Join(home, ".config")
	}
	return filepath.Join(configHome, "systemd", "user", SystemdUnitName), nil
}

func registeredDataDir(_ context.Context) (string, bool) {
	unitPath, err := systemdUnitPath()
	if err != nil || !isManaged(unitPath) {
		return "", false
	}
	data, err := os.ReadFile(unitPath)
	if err != nil {
		return "", false
	}
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimRight(line, "\r")
		if val, ok := strings.CutPrefix(line, "WorkingDirectory="); ok {
			val = strings.ReplaceAll(val, "%%", "%")
			if val != "" {
				return val, true
			}
		}
	}
	return "", false
}

func platformInstall(ctx context.Context, sctx Context, force bool) ([]string, error) {
	if err := installSupervisorScript(sctx, force); err != nil {
		return nil, err
	}
	unitPath, err := systemdUnitPath()
	if err != nil {
		return nil, err
	}
	unit, err := RenderSystemdUnit(sctx)
	if err != nil {
		return nil, err
	}
	if err := WriteManagedFile(unitPath, []byte(unit), 0o600, force); err != nil {
		return nil, err
	}
	if _, err := runNativeCommand(ctx, true, "systemctl", "--user", "daemon-reload"); err != nil {
		return nil, err
	}
	if _, err := runNativeCommand(ctx, true, "systemctl", "--user", "enable", SystemdUnitName); err != nil {
		return nil, err
	}
	return []string{
		fmt.Sprintf("system service installed platform=linux path=%s", unitPath),
		fmt.Sprintf("Start with: systemctl --user start %s", SystemdUnitName),
	}, nil
}

func platformRestart(ctx context.Context, _ Context) error {
	_, err := runNativeCommand(ctx, true, "systemctl", "--user", "restart", SystemdUnitName)
	return err
}

func platformStop(ctx context.Context, _ Context) error {
	_, err := runNativeCommand(ctx, true, "systemctl", "--user", "stop", SystemdUnitName)
	return err
}

func platformUninstall(ctx context.Context, _ Context) ([]string, error) {
	unitPath, err := systemdUnitPath()
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(unitPath); os.IsNotExist(err) {
		return []string{"system service is not installed"}, nil
	}
	if err := requireManaged(unitPath); err != nil {
		return nil, err
	}
	if _, err := runNativeCommand(ctx, true, "systemctl", "--user", "disable", "--now", SystemdUnitName); err != nil {
		return nil, err
	}
	if err := RemoveManagedFile(unitPath); err != nil {
		return nil, err
	}
	if _, err := runNativeCommand(ctx, true, "systemctl", "--user", "daemon-reload"); err != nil {
		return nil, err
	}
	return []string{fmt.Sprintf("system service uninstalled platform=linux path=%s", unitPath)}, nil
}

// NativeStatusQuery inspects the systemd user unit state.
func NativeStatusQuery(ctx context.Context) (NativeStatus, error) {
	unitPath, err := systemdUnitPath()
	if err != nil {
		return NativeStatus{}, err
	}
	if _, err := os.Stat(unitPath); os.IsNotExist(err) {
		return NativeStatus{
			Installed: false,
			Enabled:   boolPtr(false),
			Active:    boolPtr(false),
			Detail:    "unit file is absent",
		}, nil
	}
	enabledRes, err := runNativeCommand(ctx, false, "systemctl", "--user", "is-enabled", SystemdUnitName)
	if err != nil {
		return NativeStatus{}, err
	}
	activeRes, err := runNativeCommand(ctx, false, "systemctl", "--user", "is-active", SystemdUnitName)
	if err != nil {
		return NativeStatus{}, err
	}
	enabledText := strings.TrimSpace(enabledRes.Stdout)
	if enabledText == "" {
		enabledText = "unknown"
	}
	activeText := strings.TrimSpace(activeRes.Stdout)
	if activeText == "" {
		activeText = "unknown"
	}
	return NativeStatus{
		Installed: true,
		Enabled:   boolPtr(enabledRes.ExitCode == 0),
		Active:    boolPtr(activeRes.ExitCode == 0),
		Detail:    fmt.Sprintf("enabled=%s active=%s", enabledText, activeText),
	}, nil
}
