package service_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/service"
)

func TestServiceTemplatesAndEnvFile(t *testing.T) {
	spec := service.Spec{
		BinaryPath: "/usr/local/bin/bcn",
		HomeDir:    "/home/alice/.bcn",
		LogDir:     "/home/alice/.bcn/logs",
		EnvFile:    "/home/alice/.config/bcn/runtime.env",
		Config:     "/home/alice/.bcn/config.04.toml",
	}

	plist, err := service.RenderLaunchdPlist(spec)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plist, "<string>supervise</string>") || !strings.Contains(plist, "runtime.env") || !strings.Contains(plist, "config.04.toml") || !service.IsManagedContent([]byte(plist)) {
		t.Fatalf("unexpected launchd plist:\n%s", plist)
	}
	if got := service.ParseRegisteredHomeDir("darwin", plist); got != spec.HomeDir {
		t.Fatalf("ParseRegisteredHomeDir(darwin) = %q, want %q", got, spec.HomeDir)
	}

	unit, err := service.RenderSystemdUnit(spec)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(unit, "service supervise --home") || !strings.Contains(unit, "runtime.env") || !strings.Contains(unit, "config.04.toml") || !service.IsManagedContent([]byte(unit)) {
		t.Fatalf("unexpected systemd unit:\n%s", unit)
	}
	if got := service.ParseRegisteredHomeDir("linux", unit); got != spec.HomeDir {
		t.Fatalf("ParseRegisteredHomeDir(linux) = %q, want %q", got, spec.HomeDir)
	}

	ps1, err := service.RenderWindowsScript(spec)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(ps1, "service supervise --home") || !strings.Contains(ps1, "config.04.toml") || !service.IsManagedContent([]byte(ps1)) {
		t.Fatalf("unexpected windows script:\n%s", ps1)
	}
	if got := service.ParseRegisteredHomeDir("windows", ps1); got != spec.HomeDir {
		t.Fatalf("ParseRegisteredHomeDir(windows) = %q, want %q", got, spec.HomeDir)
	}

	// Test ParseEnvFile.
	envPath := filepath.Join(t.TempDir(), "runtime.env")
	if err := os.WriteFile(envPath, []byte("# comment\nexport FOO=\"bar\"\nBAZ=qux\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	envMap, err := service.ParseEnvFile(envPath)
	if err != nil {
		t.Fatal(err)
	}
	if envMap["FOO"] != "bar" || envMap["BAZ"] != "qux" {
		t.Fatalf("unexpected parsed env: %+v", envMap)
	}

	// Test Windows PowerShell runtime.ps1 assignments & $env:PATH extension.
	ps1Path := filepath.Join(t.TempDir(), "runtime.ps1")
	ps1Body := strings.Join([]string{
		"# Windows runtime env",
		"<# block comment",
		"$env:IGNORED = 'nope'",
		"#>",
		`$env:API_KEY = 'secret-val' # inline comment`,
		`${env:LITERAL} = '$env:API_KEY'`,
		`$env:DERIVED = "prefix-$env:API_KEY"`,
		`$env:PATH = "$env:PATH;C:\bcn\bin"`,
		`$env:JOINED = 'a-' + $env:API_KEY + '-b'`,
	}, "\n") + "\n"
	if err := os.WriteFile(ps1Path, []byte(ps1Body), 0o600); err != nil {
		t.Fatal(err)
	}
	baseEnv := map[string]string{"PATH": `C:\Windows\System32`}
	psEnv, err := service.LoadEnvFile(context.Background(), ps1Path, baseEnv)
	if err != nil {
		t.Fatalf("LoadEnvFile(.ps1) failed: %v", err)
	}
	if psEnv["API_KEY"] != "secret-val" {
		t.Fatalf("expected API_KEY=secret-val, got %+v", psEnv)
	}
	if psEnv["LITERAL"] != "$env:API_KEY" {
		t.Fatalf("expected single-quoted LITERAL without expansion, got %q", psEnv["LITERAL"])
	}
	if psEnv["DERIVED"] != "prefix-secret-val" {
		t.Fatalf("expected DERIVED=prefix-secret-val, got %q", psEnv["DERIVED"])
	}
	if !strings.Contains(psEnv["PATH"], `C:\Windows\System32`) || !strings.HasSuffix(psEnv["PATH"], `;C:\bcn\bin`) {
		t.Fatalf("expected PATH extended with C:\\bcn\\bin, got %q", psEnv["PATH"])
	}
	if psEnv["JOINED"] != "a-secret-val-b" {
		t.Fatalf("expected JOINED=a-secret-val-b, got %q", psEnv["JOINED"])
	}
	if _, leaked := psEnv["IGNORED"]; leaked {
		t.Fatalf("block-commented assignment should not be loaded: %+v", psEnv)
	}
}

func TestRunSupervisorCopiesToRunningBinaryAndRespawns(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix shell stub executable test")
	}
	home := t.TempDir()
	binPath := filepath.Join(t.TempDir(), "fake-bcn")
	// Script echoes its argv[0], custom env var, BCN_HOME, BCN_BINARY_PATH, and BCN_SUPERVISED, then exits immediately.
	script := "#!/bin/sh\necho \"exec=$0 env=$SUP_TEST_VAR home=$BCN_HOME bin=$BCN_BINARY_PATH sup=$BCN_SUPERVISED\"\nexit 0\n"
	if err := os.WriteFile(binPath, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}

	envPath := filepath.Join(t.TempDir(), "runtime.env")
	if err := os.WriteFile(envPath, []byte("SUP_TEST_VAR=loaded\nBCN_HOME=/should/be/overridden\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := service.RunSupervisor(ctx, service.SupervisorOptions{
		BinaryPath:  binPath,
		HomeDir:     home,
		EnvFile:     envPath,
		Stdout:      &out,
		Stderr:      &out,
		MinBackoff:  20 * time.Millisecond,
		MaxBackoff:  50 * time.Millisecond,
		MaxRestarts: 2,
	})
	if err != nil {
		t.Fatalf("RunSupervisor returned error: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 supervised runs, got %d:\n%s", len(lines), out.String())
	}
	for _, line := range lines {
		if !strings.Contains(line, "bcn.running") || !strings.Contains(line, "env=loaded") || !strings.Contains(line, "home="+home) || !strings.Contains(line, "bin="+binPath) || !strings.Contains(line, "sup=1") {
			t.Fatalf("unexpected supervisor line: %q", line)
		}
	}
}

func TestWriteManagedFileAndStatusParsers(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bcn.service")

	// Unmanaged file must not be overwritten unless force=true.
	if err := os.WriteFile(path, []byte("# user custom unit\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	managed := []byte("# " + service.ManagedMarker + "\n[Unit]\n")
	if err := service.WriteManagedFile(path, managed, 0o600, false); err == nil || !strings.Contains(err.Error(), "unmanaged") {
		t.Fatalf("expected unmanaged overwrite refusal, got %v", err)
	}
	if err := service.WriteManagedFile(path, managed, 0o600, true); err != nil {
		t.Fatalf("expected force overwrite to succeed, got %v", err)
	}
	// Subsequent write without force succeeds once ManagedMarker is present.
	if err := service.WriteManagedFile(path, managed, 0o600, false); err != nil {
		t.Fatalf("expected managed overwrite to succeed, got %v", err)
	}

	if got := service.ParseLaunchdState("  pid = 1234\n  state = running\n"); got != "running" {
		t.Fatalf("ParseLaunchdState = %q, want running", got)
	}
	if active, known := service.ParseWindowsTaskActive("TaskName: \\BazaarComputeNode\nStatus: Running\n"); !known || !active {
		t.Fatalf("expected English Running active=true, got active=%v known=%v", active, known)
	}
	if active, known := service.ParseWindowsTaskActive("状态: 就绪\n"); !known || active {
		t.Fatalf("expected Chinese Ready active=false, got active=%v known=%v", active, known)
	}

	// Windows home path containing apostrophes (escaped as '' in PowerShell single-quoted literals).
	winSpec := service.Spec{
		BinaryPath: `C:\Users\O'Neil\bin\bcn.exe`,
		HomeDir:    `C:\Users\O'Neil\.bcn`,
	}
	winScript, err := service.RenderWindowsScript(winSpec)
	if err != nil {
		t.Fatal(err)
	}
	if got := service.ParseRegisteredHomeDir("windows", winScript); got != winSpec.HomeDir {
		t.Fatalf("ParseRegisteredHomeDir(windows apostrophe) = %q, want %q", got, winSpec.HomeDir)
	}

	// Legacy pre-marker BCN 0.4 service files are recognized as managed while unrelated files remain rejected.
	legacyFiles := []string{
		`<plist><dict><key>Label</key><string>` + service.LaunchdLabel + `</string><array><string>supervise</string></array></dict></plist>`,
		`<plist><dict><key>Label</key><string>` + service.LegacyLaunchdLabel + `</string><array><string>supervise</string></array></dict></plist>`,
		"[Unit]\nDescription=Bazaar Compute Node Supervisor\n[Service]\nExecStart=\"/usr/local/bin/bcn\" service supervise --home \"/home/u/.bcn\"\n",
		"$env:BCN_HOME = 'C:\\Users\\u\\.bcn'\n& 'C:\\bin\\bcn.exe' service supervise --home 'C:\\Users\\u\\.bcn'\n",
	}
	for i, legacy := range legacyFiles {
		if !service.IsManagedContent([]byte(legacy)) {
			t.Fatalf("legacy BCN service definition #%d should be recognized as managed", i)
		}
	}
	if service.IsManagedContent([]byte("# unrelated user service\nExecStart=/usr/bin/other\n")) {
		t.Fatal("unrelated service definition must not be classified as managed")
	}
}

func TestLegacyDarwinLaunchdResolutionAndMigration(t *testing.T) {
	home := t.TempDir()
	agentsDir := filepath.Join(home, "Library", "LaunchAgents")
	if err := os.MkdirAll(agentsDir, 0o700); err != nil {
		t.Fatal(err)
	}

	legacyPath := filepath.Join(agentsDir, service.LegacyLaunchdLabel+".plist")
	canonicalPath := filepath.Join(agentsDir, service.LaunchdLabel+".plist")

	// Unmanaged legacy plist must be ignored by ResolveDarwinService and untouched by migration.
	if err := os.WriteFile(legacyPath, []byte("<plist><dict><key>Label</key><string>other</string></dict></plist>"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, _, ok := service.ResolveDarwinService(home); ok {
		t.Fatal("unmanaged legacy plist must not be reported as registered")
	}
	if migrated, err := service.MigrateLegacyDarwinService(home, func(string, ...string) (string, error) {
		t.Fatal("runner must not be called for unmanaged legacy plist")
		return "", nil
	}); err != nil || migrated {
		t.Fatalf("MigrateLegacyDarwinService(unmanaged) = (%v, %v), want (false, nil)", migrated, err)
	}

	// Managed pre-rename plist is recognized as registered until replaced by the canonical label.
	managedLegacy := `<!-- ` + service.ManagedMarker + ` --><plist><dict><key>Label</key><string>` + service.LegacyLaunchdLabel + `</string><key>ProgramArguments</key><array><string>/usr/local/bin/bcn</string><string>service</string><string>supervise</string><string>--home</string><string>/tmp/bcn</string></array><key>EnvironmentVariables</key><dict><key>BCN_HOME</key><string>/tmp/bcn</string></dict></dict></plist>`
	if err := os.WriteFile(legacyPath, []byte(managedLegacy), 0o600); err != nil {
		t.Fatal(err)
	}
	label, cfgPath, raw, ok := service.ResolveDarwinService(home)
	if !ok || label != service.LegacyLaunchdLabel || cfgPath != legacyPath || service.ParseRegisteredHomeDir("darwin", string(raw)) != "/tmp/bcn" {
		t.Fatalf("ResolveDarwinService(legacy) = (%q, %q, ok=%v), want legacy", label, cfgPath, ok)
	}

	// If launchctl print fails with an unexpected error (not "service not found"), preserve legacy plist and fail.
	if migrated, err := service.MigrateLegacyDarwinService(home, func(name string, args ...string) (string, error) {
		return "Operation not permitted", os.ErrPermission
	}); err == nil || migrated {
		t.Fatalf("MigrateLegacyDarwinService(permission error) = (%v, %v), want (false, error)", migrated, err)
	}
	if _, err := os.Stat(legacyPath); err != nil {
		t.Fatalf("expected legacy plist to be preserved after unexpected print error, stat err=%v", err)
	}

	// If unloading fails and launchctl print continues succeeding until deadline, preserve legacy plist and fail.
	if migrated, err := service.MigrateLegacyDarwinService(home, func(name string, args ...string) (string, error) {
		if len(args) > 0 && args[0] == "bootout" {
			return "Boot-out failed: 1", os.ErrPermission
		}
		return "state = running", nil
	}); err == nil || migrated {
		t.Fatalf("MigrateLegacyDarwinService(still loaded) = (%v, %v), want (false, error)", migrated, err)
	}
	if _, err := os.Stat(legacyPath); err != nil {
		t.Fatalf("expected legacy plist to be preserved when unload is not confirmed, stat err=%v", err)
	}

	// Migration boots out the legacy label and removes the legacy plist file once launchctl print confirms it is unloaded.
	var calls [][]string
	migrated, err := service.MigrateLegacyDarwinService(home, func(name string, args ...string) (string, error) {
		calls = append(calls, append([]string{name}, args...))
		if len(args) > 0 && args[0] == "print" {
			return `Could not find service "` + service.LegacyLaunchdLabel + `" in domain for user gui: 501`, os.ErrNotExist
		}
		return "", nil
	})
	if err != nil || !migrated {
		t.Fatalf("MigrateLegacyDarwinService(confirmed unload) = (%v, %v), want (true, nil)", migrated, err)
	}
	if _, err := os.Stat(legacyPath); !os.IsNotExist(err) {
		t.Fatalf("expected legacy plist to be removed after migration, stat err=%v", err)
	}
	if len(calls) < 2 || calls[0][0] != "launchctl" || calls[0][1] != "bootout" || !strings.HasSuffix(calls[0][2], "/"+service.LegacyLaunchdLabel) {
		t.Fatalf("unexpected launchctl migration calls: %+v", calls)
	}

	// Canonical plist takes precedence when present.
	if err := os.WriteFile(canonicalPath, []byte(`<!-- `+service.ManagedMarker+` --><plist/>`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(legacyPath, []byte(managedLegacy), 0o600); err != nil {
		t.Fatal(err)
	}
	label, cfgPath, _, ok = service.ResolveDarwinService(home)
	if !ok || label != service.LaunchdLabel || cfgPath != canonicalPath {
		t.Fatalf("ResolveDarwinService(canonical+legacy) = (%q, %q, ok=%v), want canonical", label, cfgPath, ok)
	}
}
