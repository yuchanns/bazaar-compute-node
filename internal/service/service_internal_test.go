package service

import (
	"os"
	"path/filepath"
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

	// Match paths cover PS1 wrapper, VBS launcher, legacy run-bcn.ps1, and bcn.running.exe.
	paths := managedWindowsMatchPaths(legacyHome, canonical)
	joined := strings.Join(paths, "\n")
	for _, want := range []string{
		"bcn-system-service.ps1",
		"bcn-system-service.vbs",
		"run-bcn.ps1",
		"bcn.running.exe",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("expected %q in managedWindowsMatchPaths:\n%s", want, joined)
		}
	}
}
