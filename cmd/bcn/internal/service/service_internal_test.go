package service

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestWindowsCmdLineQuoting(t *testing.T) {
	cases := []struct {
		args []string
		want string
	}{
		{
			args: []string{"run", "--home", `C:\Users\Alice\.bcn`},
			want: `run --home C:\Users\Alice\.bcn`,
		},
		{
			args: []string{"run", "--home", `C:\Users\Alice Smith\.bcn\`},
			want: `run --home "C:\Users\Alice Smith\.bcn\\"`,
		},
		{
			args: []string{"run", "--config", `C:\My "Quoted"\cfg.toml`, ""},
			want: `run --config "C:\My \"Quoted\"\cfg.toml" ""`,
		},
	}
	for _, tc := range cases {
		if got := windowsCmdLine(tc.args); got != tc.want {
			t.Fatalf("windowsCmdLine(%q) = %q, want %q", tc.args, got, tc.want)
		}
	}
}

func TestWindowsTaskOwnershipAndHomeDiscovery(t *testing.T) {
	// Absent task is not unmanaged.
	if isWindowsTaskUnmanaged(windowsTaskInfo{Exists: false}, nil) {
		t.Fatal("absent task must not be flagged as unmanaged")
	}

	// Canonical task with ManagedMarker description is managed.
	canonical := windowsTaskInfo{
		Exists:           true,
		State:            "running",
		Description:      ManagedMarker,
		WorkingDirectory: `D:\custom\bcn-home`,
	}
	if isWindowsTaskUnmanaged(canonical, nil) {
		t.Fatal("canonical task with ManagedMarker must be recognized as managed")
	}
	if got := resolveWindowsServiceHomeDir(`C:\Users\alice`, canonical); got != `D:\custom\bcn-home` {
		t.Fatalf("resolveWindowsServiceHomeDir(canonical) = %q, want D:\\custom\\bcn-home", got)
	}

	// Unrelated existing task without ManagedMarker must be flagged as unmanaged.
	unmanaged := windowsTaskInfo{
		Exists:      true,
		State:       "ready",
		Description: "Some other scheduled job",
		Arguments:   `-File "C:\other\script.ps1"`,
	}
	if !isWindowsTaskUnmanaged(unmanaged, nil) {
		t.Fatal("unrelated existing task must be flagged as unmanaged")
	}

	// Legacy 0.4 task pointing to a managed run-bcn.ps1 must be recognized as managed.
	legacyDir := t.TempDir()
	legacyHome := filepath.Join(legacyDir, "custom-home")
	legacyScript := filepath.Join(legacyHome, "service", "run-bcn.ps1")
	if err := os.MkdirAll(filepath.Dir(legacyScript), 0o700); err != nil {
		t.Fatal(err)
	}
	legacyBody := "# " + ManagedMarker + "\n$env:BCN_HOME = '" + legacyHome + "'\n& 'C:\\bin\\bcn.exe' service supervise --home '" + legacyHome + "'\n"
	if err := os.WriteFile(legacyScript, []byte(legacyBody), 0o600); err != nil {
		t.Fatal(err)
	}
	legacyTask := windowsTaskInfo{
		Exists:    true,
		State:     "ready",
		Arguments: `-NoProfile -ExecutionPolicy Bypass -File "` + legacyScript + `"`,
	}
	if isWindowsTaskUnmanaged(legacyTask, os.ReadFile) {
		t.Fatal("legacy 0.4 task referencing managed run-bcn.ps1 must be recognized as managed")
	}
	if got := resolveWindowsServiceHomeDir(legacyDir, legacyTask); got != legacyHome {
		t.Fatalf("resolveWindowsServiceHomeDir(legacy) = %q, want %q", got, legacyHome)
	}

	// Legacy 0.4 task pointing to an unmanaged run-bcn.ps1 must be rejected.
	if err := os.WriteFile(legacyScript, []byte("Write-Host 'user custom script'\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if !isWindowsTaskUnmanaged(legacyTask, os.ReadFile) {
		t.Fatal("task pointing to unmanaged run-bcn.ps1 must be flagged as unmanaged")
	}

	// Structured process targets segregate bcn.running.exe, VBS launcher, and PS1 wrappers.
	targets := managedWindowsTargets(legacyHome, canonical)
	if !strings.HasSuffix(filepath.ToSlash(targets.RunningExe), "/runtime/bcn.running.exe") {
		t.Fatalf("unexpected RunningExe target: %q", targets.RunningExe)
	}
	if len(targets.VBSScripts) != 1 || filepath.Base(targets.VBSScripts[0]) != "bcn-system-service.vbs" {
		t.Fatalf("unexpected VBSScripts targets: %+v", targets.VBSScripts)
	}
	ps1Joined := strings.Join(targets.PS1Scripts, "\n")
	if !strings.Contains(ps1Joined, "bcn-system-service.ps1") || !strings.Contains(ps1Joined, "run-bcn.ps1") {
		t.Fatalf("unexpected PS1Scripts targets: %+v", targets.PS1Scripts)
	}

	queryScript := buildManagedWindowsProcessQueryScript(targets)
	for _, want := range []string{
		"$exe -eq $runningTarget",
		"$name -eq 'wscript.exe' -or $name -eq 'cscript.exe'",
		"$name -eq 'powershell.exe' -or $name -eq 'pwsh.exe'",
		"(?:-f|-file)",
	} {
		if !strings.Contains(queryScript, want) {
			t.Fatalf("expected %q in Windows process query script:\n%s", want, queryScript)
		}
	}

	if runtime.GOOS == "windows" {
		// Verify on real Windows PowerShell that unrelated editors (notepad.exe) and non--File shells are excluded.
		harness := strings.Replace(queryScript, "Get-CimInstance -ClassName Win32_Process |", `$fakeProcs = @(
    [pscustomobject]@{ ProcessId = 101; Name = 'notepad.exe'; ExecutablePath = 'C:\Windows\notepad.exe'; CommandLine = 'notepad.exe "' + $ps1Targets[0] + '"' },
    [pscustomobject]@{ ProcessId = 102; Name = 'powershell.exe'; ExecutablePath = 'C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe'; CommandLine = 'powershell.exe -Command "Get-Content ' + $ps1Targets[0] + '"' },
    [pscustomobject]@{ ProcessId = 103; Name = 'powershell.exe'; ExecutablePath = 'C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe'; CommandLine = 'powershell.exe -File "C:\other.ps1" "' + $ps1Targets[0] + '"' },
    [pscustomobject]@{ ProcessId = 201; Name = 'powershell.exe'; ExecutablePath = 'C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe'; CommandLine = 'powershell.exe -NoProfile -ExecutionPolicy Bypass -File "' + $ps1Targets[0] + '"' },
    [pscustomobject]@{ ProcessId = 202; Name = 'wscript.exe'; ExecutablePath = 'C:\Windows\System32\wscript.exe'; CommandLine = 'wscript.exe //B //Nologo "' + $vbsTargets[0] + '"' },
    [pscustomobject]@{ ProcessId = 203; Name = 'bcn.running.exe'; ExecutablePath = $runningTarget; CommandLine = '"' + $runningTarget + '" run --home "' + $runningTarget + '"' }
)
$fakeProcs |`, 1)
		out, err := exec.Command("powershell.exe", "-NoProfile", "-NonInteractive", "-Command", harness).CombinedOutput()
		if err != nil {
			t.Fatalf("Windows process filter verification failed: %v\n%s", err, string(out))
		}
		got := strings.Join(strings.Fields(string(out)), ",")
		if got != "201,202,203" {
			t.Fatalf("Windows process filter matched PIDs %q, want 201,202,203", got)
		}
	}
}
