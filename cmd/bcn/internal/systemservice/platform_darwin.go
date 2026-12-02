//go:build darwin

package systemservice

import (
	"bytes"
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

func launchdPaths() (string, string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", "", fmt.Errorf("cannot resolve user home directory: %w", err)
	}
	dir := filepath.Join(home, "Library", "LaunchAgents")
	return filepath.Join(dir, LaunchdLabel+".plist"), filepath.Join(dir, "bcn-run.sh"), nil
}

func launchdDomain() string {
	return fmt.Sprintf("gui/%d", os.Getuid())
}

func launchdTarget() string {
	return fmt.Sprintf("%s/%s", launchdDomain(), LaunchdLabel)
}

func parsePlistWorkingDirectory(data []byte) (string, bool) {
	dec := xml.NewDecoder(bytes.NewReader(data))
	dictDepth := 0
	expectValue := false
	for {
		tok, err := dec.Token()
		if err != nil {
			if err == io.EOF {
				return "", false
			}
			return "", false
		}
		switch t := tok.(type) {
		case xml.StartElement:
			switch t.Name.Local {
			case "dict":
				dictDepth++
			case "key":
				if dictDepth == 1 {
					var key string
					if err := dec.DecodeElement(&key, &t); err != nil {
						return "", false
					}
					expectValue = key == "WorkingDirectory"
				}
			case "string":
				if dictDepth == 1 && expectValue {
					var val string
					if err := dec.DecodeElement(&val, &t); err != nil {
						return "", false
					}
					return val, val != ""
				}
			default:
				if dictDepth == 1 && expectValue {
					expectValue = false
				}
			}
		case xml.EndElement:
			if t.Name.Local == "dict" && dictDepth > 0 {
				dictDepth--
			}
		}
	}
}

func registeredDataDir(_ context.Context) (string, bool) {
	plistPath, _, err := launchdPaths()
	if err != nil || !isManaged(plistPath) {
		return "", false
	}
	data, err := os.ReadFile(plistPath)
	if err != nil {
		return "", false
	}
	return parsePlistWorkingDirectory(data)
}

func platformInstall(_ context.Context, sctx Context, force bool) ([]string, error) {
	if err := installSupervisorScript(sctx, force); err != nil {
		return nil, err
	}
	plistPath, wrapperPath, err := launchdPaths()
	if err != nil {
		return nil, err
	}
	wrapper, err := RenderLaunchdWrapper()
	if err != nil {
		return nil, err
	}
	if err := WriteManagedFile(wrapperPath, []byte(wrapper), 0o700, force); err != nil {
		return nil, err
	}
	plist, err := RenderLaunchdPlist(sctx, wrapperPath)
	if err != nil {
		return nil, err
	}
	if err := WriteManagedFile(plistPath, plist, 0o600, force); err != nil {
		return nil, err
	}
	return []string{
		fmt.Sprintf("system service installed platform=macos path=%s", plistPath),
		fmt.Sprintf("Start with: launchctl bootstrap gui/$(id -u) %s", plistPath),
	}, nil
}

func platformRestart(ctx context.Context, sctx Context) error {
	plistPath, _, err := launchdPaths()
	if err != nil {
		return err
	}
	if _, err := os.Stat(plistPath); os.IsNotExist(err) {
		return fmt.Errorf("system service is not installed: %s", plistPath)
	}
	target := launchdTarget()
	loaded, err := runNativeCommand(ctx, false, "launchctl", "print", target)
	if err != nil {
		return err
	}
	if loaded.ExitCode == 0 {
		// Always boot out and re-bootstrap so reinstalled plist changes
		// (--env-file, --home, executable) take effect instead of reusing
		// the previously loaded launchd definition.
		if _, err := runNativeCommand(ctx, false, "launchctl", "bootout", target); err != nil {
			return err
		}
		waitForLaunchdUnload(ctx, target, sctx.DataDir)
	}
	var lastErr error
	for attempt := range 5 {
		if _, err := runNativeCommand(ctx, true, "launchctl", "bootstrap", launchdDomain(), plistPath); err == nil {
			return nil
		} else {
			lastErr = err
		}
		// If bootstrap raced with teardown finishing, wait briefly and retry while unloaded.
		check, checkErr := runNativeCommand(ctx, false, "launchctl", "print", target)
		if checkErr == nil && check.ExitCode == 0 {
			return nil
		}
		if attempt < 4 {
			timer := time.NewTimer(200 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	return lastErr
}

func waitForLaunchdUnload(ctx context.Context, target, dataDir string) {
	deadline := time.Now().Add(stopWaitTimeout)
	for time.Now().Before(deadline) {
		res, err := runNativeCommand(ctx, false, "launchctl", "print", target)
		if err == nil && res.ExitCode != 0 && Health(ctx, dataDir) == "unreachable" {
			return
		}
		timer := time.NewTimer(readyPollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func platformStop(ctx context.Context, _ Context) error {
	_, err := runNativeCommand(ctx, false, "launchctl", "bootout", launchdTarget())
	return err
}

func platformUninstall(ctx context.Context, sctx Context) ([]string, error) {
	plistPath, wrapperPath, err := launchdPaths()
	if err != nil {
		return nil, err
	}
	_, plistErr := os.Stat(plistPath)
	_, wrapperErr := os.Stat(wrapperPath)
	if os.IsNotExist(plistErr) && os.IsNotExist(wrapperErr) {
		return []string{"system service is not installed"}, nil
	}
	if err := requireManaged(plistPath, wrapperPath); err != nil {
		return nil, err
	}
	if _, err := runNativeCommand(ctx, false, "launchctl", "bootout", launchdTarget()); err != nil {
		return nil, err
	}
	waitForStop(ctx, sctx.DataDir)
	if err := RemoveManagedFile(plistPath); err != nil {
		return nil, err
	}
	if err := RemoveManagedFile(wrapperPath); err != nil {
		return nil, err
	}
	return []string{fmt.Sprintf("system service uninstalled platform=macos path=%s", plistPath)}, nil
}

func parseLaunchdState(output string) (string, bool) {
	for _, line := range strings.Split(output, "\n") {
		key, val, ok := strings.Cut(line, "=")
		if ok && strings.TrimSpace(key) == "state" {
			return strings.ToLower(strings.TrimSpace(val)), true
		}
	}
	return "", false
}

// NativeStatusQuery inspects the launchd user agent state.
func NativeStatusQuery(ctx context.Context) (NativeStatus, error) {
	plistPath, _, err := launchdPaths()
	if err != nil {
		return NativeStatus{}, err
	}
	if _, err := os.Stat(plistPath); os.IsNotExist(err) {
		return NativeStatus{
			Installed: false,
			Enabled:   boolPtr(false),
			Active:    boolPtr(false),
			Detail:    "plist is absent",
		}, nil
	}
	loaded, err := runNativeCommand(ctx, false, "launchctl", "print", launchdTarget())
	if err != nil {
		return NativeStatus{}, err
	}
	if loaded.ExitCode != 0 {
		return NativeStatus{
			Installed: true,
			Enabled:   boolPtr(true),
			Active:    boolPtr(false),
			Detail:    "launchd job is not loaded",
		}, nil
	}
	state, ok := parseLaunchdState(loaded.Stdout)
	if !ok {
		return NativeStatus{
			Installed: true,
			Enabled:   boolPtr(true),
			Active:    nil,
			Detail:    "launchd job",
		}, nil
	}
	return NativeStatus{
		Installed: true,
		Enabled:   boolPtr(true),
		Active:    boolPtr(state == "running"),
		Detail:    "launchd state=" + state,
	}, nil
}
