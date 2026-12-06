//go:build windows

package systemservice

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	windowsStopAttempts = 100
	windowsStopInterval = 50 * time.Millisecond
)

func windowsPaths(dataDir string) (xmlPath, wrapperPath, launcherPath string) {
	return filepath.Join(dataDir, "bcn-system-service.xml"),
		filepath.Join(dataDir, "bcn-system-service.ps1"),
		filepath.Join(dataDir, "bcn-system-service.vbs")
}

func runPowerShell(ctx context.Context, check bool, script string) (cmdResult, error) {
	full := "[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false)\n" + script
	return runNativeCommand(
		ctx,
		check,
		"powershell.exe",
		"-NoProfile",
		"-NonInteractive",
		"-Command",
		full,
	)
}

func windowsTaskUnmanaged(ctx context.Context) (bool, error) {
	taskPath := powershellLiteral(`\`)
	taskName := powershellLiteral(strings.TrimLeft(WindowsTaskName, `\`))
	marker := powershellLiteral(ManagedMarker)
	script := strings.Join([]string{
		"$ErrorActionPreference = 'Stop'",
		fmt.Sprintf("$task = Get-ScheduledTask -TaskPath %s -TaskName %s -ErrorAction SilentlyContinue", taskPath, taskName),
		fmt.Sprintf("[bool]$task -and $task.Description -ne %s", marker),
	}, "\n")
	res, err := runPowerShell(ctx, true, script)
	if err != nil {
		return false, err
	}
	return strings.TrimSpace(res.Stdout) == "True", nil
}

func registeredDataDir(ctx context.Context) (string, bool) {
	taskPath := powershellLiteral(`\`)
	taskName := powershellLiteral(strings.TrimLeft(WindowsTaskName, `\`))
	marker := powershellLiteral(ManagedMarker)
	script := strings.Join([]string{
		"$ErrorActionPreference = 'Stop'",
		fmt.Sprintf("$task = Get-ScheduledTask -TaskPath %s -TaskName %s", taskPath, taskName),
		fmt.Sprintf("if ($task.Description -eq %s) {", marker),
		"    $task.Actions.WorkingDirectory",
		"}",
	}, "\n")
	res, err := runPowerShell(ctx, false, script)
	if err != nil || res.ExitCode != 0 {
		return "", false
	}
	dir := strings.TrimSpace(res.Stdout)
	return dir, dir != ""
}

func platformInstall(ctx context.Context, sctx Context, force bool) ([]string, error) {
	if !force {
		unmanaged, err := windowsTaskUnmanaged(ctx)
		if err != nil {
			return nil, err
		}
		if unmanaged {
			return nil, fmt.Errorf("refusing to overwrite unmanaged scheduled task: %s; use --force to replace it", WindowsTaskName)
		}
	}
	xmlPath, wrapperPath, launcherPath := windowsPaths(sctx.DataDir)
	if err := os.MkdirAll(sctx.DataDir, 0o700); err != nil {
		return nil, err
	}
	wrapper, err := RenderWindowsWrapper(sctx)
	if err != nil {
		return nil, err
	}
	if err := WriteManagedFile(wrapperPath, wrapper, 0o600, force); err != nil {
		return nil, err
	}
	launcher, err := RenderWindowsLauncher(wrapperPath)
	if err != nil {
		return nil, err
	}
	if err := WriteManagedFile(launcherPath, launcher, 0o600, force); err != nil {
		return nil, err
	}
	taskXML, err := RenderWindowsTask(sctx, launcherPath)
	if err != nil {
		return nil, err
	}
	if err := WriteManagedFile(xmlPath, taskXML, 0o600, force); err != nil {
		return nil, err
	}
	if _, err := runNativeCommand(ctx, true, "schtasks", "/Create", "/TN", WindowsTaskName, "/XML", xmlPath, "/F"); err != nil {
		return nil, err
	}
	return []string{
		fmt.Sprintf("system service installed platform=windows task=%s", WindowsTaskName),
		fmt.Sprintf("Start with: schtasks /Run /TN %s", WindowsTaskName),
	}, nil
}

func startWindows(ctx context.Context) error {
	_, err := runNativeCommand(ctx, true, "schtasks", "/Run", "/TN", WindowsTaskName)
	return err
}

func managedWindowsProcessIDs(ctx context.Context, sctx Context) ([]int, error) {
	_, wrapperPath, launcherPath := windowsPaths(sctx.DataDir)
	exactNodeArgs := windowsCommandLine([]string{"run", "--home", windowsParentDir(sctx.DataDir)})
	script := strings.Join([]string{
		"$ErrorActionPreference = 'Stop'",
		"$queryProcessId = $PID",
		fmt.Sprintf("$selfProcessId = %d", os.Getpid()),
		fmt.Sprintf("$wrapperSuffix = ('\"' + [IO.Path]::GetFullPath(%s) + '\"').ToLowerInvariant()", powershellLiteral(wrapperPath)),
		fmt.Sprintf("$launcherSuffix = ('\"' + [IO.Path]::GetFullPath(%s) + '\"').ToLowerInvariant()", powershellLiteral(launcherPath)),
		fmt.Sprintf("$nodeArgsSuffix = (' ' + %s).ToLowerInvariant()", powershellLiteral(exactNodeArgs)),
		"$procs = @(Get-CimInstance -ClassName Win32_Process | Where-Object { $_.ProcessId -ne $queryProcessId -and $_.ProcessId -ne $selfProcessId })",
		"$matched = New-Object 'System.Collections.Generic.HashSet[int]'",
		"foreach ($p in $procs) {",
		"    if (-not $p.CommandLine) { continue }",
		"    $cmd = $p.CommandLine.TrimEnd().ToLowerInvariant()",
		"    if ($cmd.EndsWith($wrapperSuffix) -or $cmd.EndsWith($launcherSuffix) -or $cmd.EndsWith($nodeArgsSuffix)) {",
		"        [void]$matched.Add([int]$p.ProcessId)",
		"    }",
		"}",
		"$changed = $true",
		"while ($changed) {",
		"    $changed = $false",
		"    foreach ($p in $procs) {",
		"        $pidInt = [int]$p.ProcessId",
		"        $ppidInt = [int]$p.ParentProcessId",
		"        if ($matched.Contains($ppidInt) -and -not $matched.Contains($pidInt)) {",
		"            [void]$matched.Add($pidInt)",
		"            $changed = $true",
		"        }",
		"    }",
		"}",
		"$matched | Sort-Object",
	}, "\n")
	res, err := runPowerShell(ctx, true, script)
	if err != nil {
		return nil, err
	}
	seen := map[int]struct{}{}
	var pids []int
	for _, line := range strings.Split(res.Stdout, "\n") {
		value := strings.TrimSpace(line)
		if value == "" {
			continue
		}
		pid, err := strconv.Atoi(value)
		if err != nil {
			continue
		}
		if _, ok := seen[pid]; !ok {
			seen[pid] = struct{}{}
			pids = append(pids, pid)
		}
	}
	slices.Sort(pids)
	return pids, nil
}

func platformStop(ctx context.Context, sctx Context) error {
	tracked := map[int]struct{}{}
	initial, err := managedWindowsProcessIDs(ctx, sctx)
	if err != nil {
		return err
	}
	for _, pid := range initial {
		tracked[pid] = struct{}{}
	}
	_, _ = runNativeCommand(ctx, false, "schtasks", "/End", "/TN", WindowsTaskName)

	var lastPIDs []int
	var lastStatus NativeStatus
	for range windowsStopAttempts {
		pids, err := managedWindowsProcessIDs(ctx, sctx)
		if err != nil {
			return err
		}
		lastPIDs = pids
		for _, pid := range pids {
			tracked[pid] = struct{}{}
		}
		allPIDs := make([]int, 0, len(tracked))
		for pid := range tracked {
			allPIDs = append(allPIDs, pid)
		}
		slices.Sort(allPIDs)
		for _, pid := range allPIDs {
			_, _ = runNativeCommand(ctx, false, "taskkill", "/PID", strconv.Itoa(pid), "/T", "/F")
		}
		status, err := NativeStatusQuery(ctx)
		if err != nil {
			return err
		}
		lastStatus = status
		if len(pids) == 0 && (status.Active != nil && !*status.Active) {
			return nil
		}
		timer := time.NewTimer(windowsStopInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	parts := make([]string, len(lastPIDs))
	for i, pid := range lastPIDs {
		parts[i] = strconv.Itoa(pid)
	}
	return fmt.Errorf("Windows native service did not stop: remaining_pids=%s detail=%s", strings.Join(parts, ","), lastStatus.Detail)
}

func platformRestart(ctx context.Context, sctx Context) error {
	if err := platformStop(ctx, sctx); err != nil {
		return err
	}
	return startWindows(ctx)
}

func platformUninstall(ctx context.Context, sctx Context) ([]string, error) {
	xmlPath, wrapperPath, launcherPath := windowsPaths(sctx.DataDir)
	if err := requireManaged(xmlPath, launcherPath, wrapperPath); err != nil {
		return nil, err
	}
	unmanaged, err := windowsTaskUnmanaged(ctx)
	if err != nil {
		return nil, err
	}
	if unmanaged {
		return nil, fmt.Errorf("refusing to remove unmanaged scheduled task: %s", WindowsTaskName)
	}
	status, err := NativeStatusQuery(ctx)
	if err != nil {
		return nil, err
	}
	_, xmlErr := os.Stat(xmlPath)
	_, launcherErr := os.Stat(launcherPath)
	_, wrapperErr := os.Stat(wrapperPath)
	if !status.Installed && os.IsNotExist(xmlErr) && os.IsNotExist(launcherErr) && os.IsNotExist(wrapperErr) {
		return []string{"system service is not installed"}, nil
	}
	if err := platformStop(ctx, sctx); err != nil {
		return nil, err
	}
	_, _ = runNativeCommand(ctx, false, "schtasks", "/Delete", "/TN", WindowsTaskName, "/F")
	if err := RemoveManagedFile(xmlPath); err != nil {
		return nil, err
	}
	if err := RemoveManagedFile(launcherPath); err != nil {
		return nil, err
	}
	if err := RemoveManagedFile(wrapperPath); err != nil {
		return nil, err
	}
	return []string{"system service uninstalled platform=windows"}, nil
}

func parseWindowsTaskActiveState(output string) *bool {
	for _, line := range strings.Split(output, "\n") {
		state := strings.ToLower(strings.TrimSpace(line))
		if b := classifyWindowsState(state); b != nil {
			return b
		}
		key, val, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		k := strings.ToLower(strings.TrimSpace(key))
		if !slices.Contains([]string{"status", "task state"}, k) {
			continue
		}
		if b := classifyWindowsState(strings.ToLower(strings.TrimSpace(val))); b != nil {
			return b
		}
	}
	return nil
}

func classifyWindowsState(state string) *bool {
	switch state {
	case "running", "运行中", "正在运行":
		return boolPtr(true)
	case "disabled", "queued", "ready", "已禁用", "就绪", "排队":
		return boolPtr(false)
	default:
		return nil
	}
}

// NativeStatusQuery inspects the Windows Scheduled Task state.
func NativeStatusQuery(ctx context.Context) (NativeStatus, error) {
	taskPath := powershellLiteral(`\`)
	taskName := powershellLiteral(strings.TrimLeft(WindowsTaskName, `\`))
	script := strings.Join([]string{
		"$ErrorActionPreference = 'Stop'",
		fmt.Sprintf("$task = Get-ScheduledTask -TaskPath %s -TaskName %s", taskPath, taskName),
		"$task.State.ToString().ToLowerInvariant()",
	}, "\n")
	res, err := runPowerShell(ctx, false, script)
	if err != nil {
		return NativeStatus{}, err
	}
	installed := res.ExitCode == 0
	if !installed {
		return NativeStatus{
			Installed: false,
			Enabled:   boolPtr(false),
			Active:    boolPtr(false),
			Detail:    "task is absent",
		}, nil
	}
	active := parseWindowsTaskActiveState(res.Stdout)
	detail := "registered"
	if active != nil {
		if *active {
			detail = "state=running"
		} else {
			detail = "state=ready"
		}
	}
	return NativeStatus{
		Installed: true,
		Enabled:   boolPtr(true),
		Active:    active,
		Detail:    detail,
	}, nil
}
