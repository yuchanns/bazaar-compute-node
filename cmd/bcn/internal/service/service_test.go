package service_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/xml"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
	"unicode/utf16"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/service"
)

func decodeUTF16LE(t *testing.T, raw []byte) string {
	t.Helper()
	if len(raw) < 2 || raw[0] != 0xFF || raw[1] != 0xFE {
		t.Fatalf("expected UTF-16 LE BOM (FF FE), got prefix %x", raw[:min(len(raw), 4)])
	}
	body := raw[2:]
	if len(body)%2 != 0 {
		t.Fatalf("expected even UTF-16 byte length, got %d", len(body))
	}
	units := make([]uint16, len(body)/2)
	for i := range units {
		units[i] = binary.LittleEndian.Uint16(body[i*2:])
	}
	return string(utf16.Decode(units))
}

func assertValidXML(t *testing.T, doc string) {
	t.Helper()
	dec := xml.NewDecoder(strings.NewReader(doc))
	dec.CharsetReader = func(_ string, input io.Reader) (io.Reader, error) {
		return input, nil
	}
	for {
		_, err := dec.Token()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return
			}
			t.Fatalf("invalid XML: %v\n%s", err, doc)
		}
	}
}

func TestServiceTemplatesAndEnvFile(t *testing.T) {
	spec := service.Spec{
		BinaryPath:       "/usr/local/bin/bcn",
		HomeDir:          "/home/alice/.bcn",
		LogDir:           "/home/alice/.bcn/logs",
		LogMaxBytes:      10 * 1024 * 1024,
		LogRetentionDays: 14,
		EnvFile:          "/home/alice/.config/bcn/runtime.env",
		Config:           "/home/alice/.bcn/config.04.toml",
	}

	// 1. macOS launchd wrapper + plist (0.3 parity: LF line endings, no `supervise` subcommand).
	wrapper, err := service.RenderLaunchdWrapper()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(wrapper, "\r") ||
		!strings.HasPrefix(wrapper, "#!/bin/sh\n") ||
		!strings.Contains(wrapper, `. "$env_file"`) ||
		!strings.Contains(wrapper, `running_path="$runtime_dir/bcn.running"`) ||
		!strings.Contains(wrapper, `export BCN_BINARY_PATH="$executable"`) ||
		!strings.Contains(wrapper, `exec "$running_path" run --home "$directory" "$@"`) ||
		strings.Contains(wrapper, `export BCN_HOME="$directory"`) ||
		strings.Contains(wrapper, "supervise") ||
		!service.IsManagedContent([]byte(wrapper)) {
		t.Fatalf("unexpected launchd wrapper:\n%q", wrapper)
	}

	wrapperPath := service.LaunchdWrapperPath("/Users/alice")
	plist, err := service.RenderLaunchdPlist(spec, wrapperPath)
	if err != nil {
		t.Fatal(err)
	}
	assertValidXML(t, plist)
	for _, want := range []string{
		"<string>" + service.LaunchdLabel + "</string>",
		"<string>" + service.ManagedMarker + "</string>",
		"<string>" + wrapperPath + "</string>",
		"<key>BCN_DATA_DIR</key>",
		"<string>/home/alice/.bcn</string>",
		"<key>BCN_HOME</key>",
		"<string>/home/alice</string>",
		"<key>BCN_EXECUTABLE</key>",
		"<key>BCN_BINARY_PATH</key>",
		"<string>/usr/local/bin/bcn</string>",
		"<key>BCN_LOG_DIR</key>",
		"<string>/home/alice/.bcn/logs</string>",
		"<key>BCN_LOG_MAX_BYTES</key>",
		"<string>10485760</string>",
		"<key>BCN_LOG_RETENTION_DAYS</key>",
		"<string>14</string>",
		"<key>BCN_ENV_FILE</key>",
		"<string>/home/alice/.config/bcn/runtime.env</string>",
		"<string>--config</string>",
		"<string>/home/alice/.bcn/config.04.toml</string>",
		"<key>ProcessType</key>",
		"<string>Background</string>",
		"<key>ThrottleInterval</key>",
		"<integer>1</integer>",
	} {
		if !strings.Contains(plist, want) {
			t.Fatalf("expected %q in launchd plist:\n%s", want, plist)
		}
	}
	if strings.Contains(plist, "<key>BCN_HOME</key>\n    <string>/home/alice/.bcn</string>") {
		t.Fatalf("launchd plist must export parent dir as BCN_HOME, not .bcn subdir:\n%s", plist)
	}
	if strings.Contains(plist, "supervise") || !service.IsManagedContent([]byte(plist)) {
		t.Fatalf("unexpected launchd plist:\n%s", plist)
	}
	if got := service.ParseRegisteredHomeDir("darwin", plist); got != spec.HomeDir {
		t.Fatalf("ParseRegisteredHomeDir(darwin) = %q, want %q", got, spec.HomeDir)
	}

	// 2. Linux systemd --user unit (copies to runtime/bcn.running, exports parent BCN_HOME & BCN_BINARY_PATH).
	unit, err := service.RenderSystemdUnit(spec)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"Description=Bazaar Compute Node",
		"WorkingDirectory=/home/alice/.bcn",
		`Environment="BCN_HOME=/home/alice"`,
		`Environment="BCN_BINARY_PATH=/usr/local/bin/bcn"`,
		`ExecStartPre=:/usr/bin/env install -D -m 0755 "/usr/local/bin/bcn" "/home/alice/.bcn/runtime/bcn.running"`,
		`ExecStart=:/usr/bin/env -- "/home/alice/.bcn/runtime/bcn.running" run --home "/home/alice/.bcn" --env-file "/home/alice/.config/bcn/runtime.env" --config "/home/alice/.bcn/config.04.toml"`,
		"Restart=always",
		"RestartSec=1",
		"KillSignal=SIGTERM",
		"TimeoutStopSec=15",
		"StandardOutput=journal",
		"StandardError=journal",
	} {
		if !strings.Contains(unit, want) {
			t.Fatalf("expected %q in systemd unit:\n%s", want, unit)
		}
	}
	if strings.Contains(unit, `BCN_HOME=/home/alice/.bcn`) {
		t.Fatalf("systemd unit must export parent dir as BCN_HOME, not .bcn subdir:\n%s", unit)
	}
	if strings.Contains(unit, "supervise") || strings.Contains(unit, "EnvironmentFile=") || !service.IsManagedContent([]byte(unit)) {
		t.Fatalf("unexpected systemd unit:\n%s", unit)
	}
	if got := service.ParseRegisteredHomeDir("linux", unit); got != spec.HomeDir {
		t.Fatalf("ParseRegisteredHomeDir(linux) = %q, want %q", got, spec.HomeDir)
	}

	// Percent escaping in systemd WorkingDirectory round-trips through ParseRegisteredHomeDir.
	pctSpec := spec
	pctSpec.HomeDir = "/home/100%user/.bcn"
	pctUnit, err := service.RenderSystemdUnit(pctSpec)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(pctUnit, "WorkingDirectory=/home/100%%user/.bcn") {
		t.Fatalf("expected %% escaped in systemd unit:\n%s", pctUnit)
	}
	if got := service.ParseRegisteredHomeDir("linux", pctUnit); got != pctSpec.HomeDir {
		t.Fatalf("ParseRegisteredHomeDir(linux percent) = %q, want %q", got, pctSpec.HomeDir)
	}

	// 3. Windows Task Scheduler trio: PowerShell wrapper (UTF-8 BOM) + VBS launcher (UTF-16 LE BOM) + XML task (UTF-16 LE BOM).
	winSpec := service.Spec{
		BinaryPath:       `C:\Users\O'Neil & 有马加奈\bin\bcn.exe`,
		HomeDir:          `C:\Users\O'Neil & 有马加奈\.bcn`,
		LogDir:           `C:\Users\O'Neil & 有马加奈\.bcn\logs`,
		LogMaxBytes:      10 * 1024 * 1024,
		LogRetentionDays: 14,
		EnvFile:          `C:\Users\O'Neil & 有马加奈\.config\bcn\runtime.ps1`,
		Config:           `C:\Users\O'Neil & 有马加奈\configs\my config.toml`,
	}
	ps1Bytes, err := service.RenderWindowsWrapper(winSpec)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(ps1Bytes, []byte{0xEF, 0xBB, 0xBF}) {
		t.Fatalf("expected UTF-8 BOM on windows.ps1, got prefix %x", ps1Bytes[:min(len(ps1Bytes), 4)])
	}
	ps1 := string(ps1Bytes[3:])
	for _, want := range []string{
		"# " + service.ManagedMarker,
		`$executable = 'C:\Users\O''Neil & 有马加奈\bin\bcn.exe'`,
		`$homeDir = 'C:\Users\O''Neil & 有马加奈\.bcn'`,
		`$bcnHomeEnv = 'C:\Users\O''Neil & 有马加奈'`,
		`$arguments = 'run --home "C:\Users\O''Neil & 有马加奈\.bcn" --config "C:\Users\O''Neil & 有马加奈\configs\my config.toml"'`,
		`$logPath = 'C:\Users\O''Neil & 有马加奈\.bcn\logs\service.log'`,
		`$logMaxBytes = [int64]10485760`,
		`$logRetentionDays = [int]14`,
		"public static class BcnNoWindowProcess",
		"RotatingLogWriter",
		"bcn.running.exe",
		"$env:BCN_HOME = $bcnHomeEnv",
		"$env:BCN_BINARY_PATH = $executable",
		"Reset-BcnEnvironment $baseEnv",
		"Import-BcnEnvironment $environmentScript",
	} {
		if !strings.Contains(ps1, want) {
			t.Fatalf("expected %q in windows.ps1:\n%s", want, ps1)
		}
	}
	if strings.Contains(ps1, "supervise") || !service.IsManagedContent(ps1Bytes) {
		t.Fatalf("unexpected windows.ps1:\n%s", ps1)
	}
	if got := service.ParseRegisteredHomeDir("windows", string(ps1Bytes)); got != winSpec.HomeDir {
		t.Fatalf("ParseRegisteredHomeDir(windows ps1) = %q, want %q", got, winSpec.HomeDir)
	}

	ps1Path := `C:\Users\O'Neil & 有马加奈\.bcn\service\bcn-system-service.ps1`
	vbsBytes, err := service.RenderWindowsLauncher(ps1Path)
	if err != nil {
		t.Fatal(err)
	}
	if !service.IsManagedContent(vbsBytes) {
		t.Fatal("expected UTF-16 LE windows.vbs to be recognized as managed")
	}
	vbs := decodeUTF16LE(t, vbsBytes)
	for _, want := range []string{
		"' " + service.ManagedMarker,
		`CreateObject("WScript.Shell")`,
		`shell.Run(command, 0, True)`,
		`powershell.exe -NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File ""C:\Users\O'Neil & 有马加奈\.bcn\service\bcn-system-service.ps1""`,
	} {
		if !strings.Contains(vbs, want) {
			t.Fatalf("expected %q in windows.vbs:\n%s", want, vbs)
		}
	}

	vbsPath := `C:\Users\O'Neil & 有马加奈\.bcn\service\bcn-system-service.vbs`
	xmlBytes, err := service.RenderWindowsTask(winSpec, vbsPath, `WORKSTATION\O'Neil & Co`)
	if err != nil {
		t.Fatal(err)
	}
	if !service.IsManagedContent(xmlBytes) {
		t.Fatal("expected UTF-16 LE windows.xml to be recognized as managed")
	}
	xmlDoc := decodeUTF16LE(t, xmlBytes)
	assertValidXML(t, xmlDoc)
	for _, want := range []string{
		"<Description>" + service.ManagedMarker + "</Description>",
		"<Author>WORKSTATION\\O'Neil &amp; Co</Author>",
		"<ExecutionTimeLimit>PT0S</ExecutionTimeLimit>",
		"<Command>wscript.exe</Command>",
		`<Arguments>//B //Nologo "C:\Users\O'Neil &amp; 有马加奈\.bcn\service\bcn-system-service.vbs"</Arguments>`,
		`<WorkingDirectory>C:\Users\O'Neil &amp; 有马加奈\.bcn</WorkingDirectory>`,
	} {
		if !strings.Contains(xmlDoc, want) {
			t.Fatalf("expected %q in windows.xml:\n%s", want, xmlDoc)
		}
	}
	if strings.Contains(xmlDoc, "supervise") {
		t.Fatalf("windows.xml must not reference supervise:\n%s", xmlDoc)
	}
	if got := service.ParseRegisteredHomeDir("windows", string(xmlBytes)); got != winSpec.HomeDir {
		t.Fatalf("ParseRegisteredHomeDir(windows utf16 xml) = %q, want %q", got, winSpec.HomeDir)
	}

	// 4. Test ParseEnvFile (Unix).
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

	// 5. Test Windows PowerShell runtime.ps1 assignments & $env:PATH extension (with UTF-8 BOM).
	ps1EnvPath := filepath.Join(t.TempDir(), "runtime.ps1")
	ps1Body := "\xEF\xBB\xBF" + strings.Join([]string{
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
	if err := os.WriteFile(ps1EnvPath, []byte(ps1Body), 0o600); err != nil {
		t.Fatal(err)
	}
	baseEnv := map[string]string{"PATH": `C:\Windows\System32`}
	psEnv, err := service.LoadEnvFile(context.Background(), ps1EnvPath, baseEnv)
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

func TestLaunchdWrapperExecutesBinaryAndProtectsHomeAndExecutable(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX /bin/sh launchd wrapper test")
	}
	dir := t.TempDir()
	home := filepath.Join(dir, "my home")
	logDir := filepath.Join(home, "custom logs")
	if err := os.MkdirAll(logDir, 0o700); err != nil {
		t.Fatal(err)
	}

	wrapperContent, err := service.RenderLaunchdWrapper()
	if err != nil {
		t.Fatal(err)
	}
	wrapperPath := filepath.Join(dir, "io.github.yuchanns.bazaar-compute.sh")
	if err := os.WriteFile(wrapperPath, []byte(wrapperContent), 0o700); err != nil {
		t.Fatal(err)
	}

	binPath := filepath.Join(dir, "test bcn")
	binScript := "#!/bin/sh\nprintf 'args=%s|home=%s|envfile=%s|derived=%s\\n' \"$*\" \"$BCN_HOME\" \"${BCN_ENV_FILE:-unset}\" \"${DERIVED_TOKEN:-}\"\n"
	if err := os.WriteFile(binPath, []byte(binScript), 0o700); err != nil {
		t.Fatal(err)
	}

	// 0.3 parity (F92): launchd.sh sources the env file via /bin/sh (`set -a; . "$env_file"; set +a`),
	// supporting shell variable expansion while preserving BCN_HOME and BCN_EXECUTABLE.
	envPath := filepath.Join(dir, "runtime.env")
	envBody := "BASE_TOKEN=alpha\nDERIVED_TOKEN=\"${BASE_TOKEN}-expanded\"\nBCN_HOME=/should/be/ignored\nBCN_EXECUTABLE=/nonexistent/hijack\n"
	if err := os.WriteFile(envPath, []byte(envBody), 0o600); err != nil {
		t.Fatal(err)
	}

	// Seed an oversized service.out.log, an expired archive (must be pruned), and an unrelated file (must survive).
	stdoutLog := filepath.Join(logDir, "service.out.log")
	expiredArchive := filepath.Join(logDir, "service.out.2020-01-01T00-00-00.1.log")
	keepFile := filepath.Join(logDir, "keep.txt")
	if err := os.WriteFile(stdoutLog, []byte(strings.Repeat("x", 64)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(expiredArchive, []byte("expired\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	oldTime := time.Now().AddDate(0, 0, -10)
	if err := os.Chtimes(expiredArchive, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keepFile, []byte("keep\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	cfgPath := filepath.Join(home, "custom.toml")
	cmd := exec.Command(wrapperPath, "--config", cfgPath)
	cmd.Env = append(os.Environ(),
		"BCN_DATA_DIR="+home,
		"BCN_HOME="+dir,
		"BCN_EXECUTABLE="+binPath,
		"BCN_ENV_FILE="+envPath,
		"BCN_LOG_DIR="+logDir,
		"BCN_LOG_MAX_BYTES=32",
		"BCN_LOG_RETENTION_DAYS=3",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("launchd wrapper failed: %v\n%s", err, string(out))
	}

	if _, err := os.Stat(filepath.Join(home, "runtime", "bcn.running")); err != nil {
		t.Fatalf("expected runtime copy bcn.running under %s: %v", home, err)
	}
	if _, err := os.Stat(expiredArchive); !os.IsNotExist(err) {
		t.Fatalf("expected expired archive %s to be pruned, stat err=%v", expiredArchive, err)
	}
	if _, err := os.Stat(keepFile); err != nil {
		t.Fatalf("expected companion file %s to be preserved: %v", keepFile, err)
	}
	rotated, err := filepath.Glob(filepath.Join(logDir, "service.out.*.log"))
	if err != nil || len(rotated) != 1 {
		t.Fatalf("expected 1 rotated service.out archive, got %v (err=%v)", rotated, err)
	}
	freshOut, err := os.ReadFile(stdoutLog)
	if err != nil {
		t.Fatalf("read rotated fresh service.out.log: %v", err)
	}
	want := "args=run --home " + home + " --config " + cfgPath + "|home=" + dir + "|envfile=unset|derived=alpha-expanded"
	if got := strings.TrimSpace(string(freshOut)); got != want {
		t.Fatalf("launchd wrapper stdout log:\n got: %q\nwant: %q", got, want)
	}
}

func TestWindowsWrapperPowerShellSyntaxRotationAndEnvReset(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("Windows PowerShell validation runs on Windows")
	}
	dir := t.TempDir()
	logDir := filepath.Join(dir, "O'Neil Home", ".bcn", "logs")
	spec := service.Spec{
		BinaryPath:       filepath.Join(dir, "bcn.exe"),
		HomeDir:          filepath.Join(dir, "O'Neil Home", ".bcn"),
		LogDir:           logDir,
		LogMaxBytes:      64,
		LogRetentionDays: 3,
		EnvFile:          filepath.Join(dir, "runtime.ps1"),
		Config:           filepath.Join(dir, "my config.toml"),
	}
	ps1Bytes, err := service.RenderWindowsWrapper(spec)
	if err != nil {
		t.Fatal(err)
	}
	ps1Path := filepath.Join(dir, "bcn-system-service.ps1")
	if err := os.WriteFile(ps1Path, ps1Bytes, 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Validate PowerShell AST parses with zero syntax errors.
	esc := strings.ReplaceAll(ps1Path, "'", "''")
	parseScript := `$ErrorActionPreference = 'Stop'
$tokens = $null
$errors = $null
[void][System.Management.Automation.Language.Parser]::ParseFile('` + esc + `', [ref]$tokens, [ref]$errors)
if ($errors.Count -gt 0) {
    $errors | ForEach-Object { $_.ToString() }
    exit 1
}
`
	out, err := exec.Command("powershell.exe", "-NoProfile", "-NonInteractive", "-Command", parseScript).CombinedOutput()
	if err != nil {
		t.Fatalf("PowerShell AST parse failed: %v\n%s", err, string(out))
	}

	// 2. Compile embedded C# BcnNoWindowProcess via Add-Type and verify bounded rotation + retention pruning + env reset.
	ps1Text := strings.ReplaceAll(string(ps1Bytes[3:]), "\r\n", "\n")
	_, afterStart, ok1 := strings.Cut(ps1Text, "Add-Type -TypeDefinition @'\n")
	csCode, _, ok2 := strings.Cut(afterStart, "\n'@")
	if !ok1 || !ok2 {
		t.Fatal("failed to locate embedded C# Add-Type block in rendered windows.ps1")
	}
	beforeLoop, _, ok3 := strings.Cut(ps1Text, "\nwhile ($true) {")
	if !ok3 {
		t.Fatal("failed to locate while ($true) loop in rendered windows.ps1")
	}
	preludePath := filepath.Join(dir, "prelude.ps1")
	if err := os.WriteFile(preludePath, append([]byte{0xEF, 0xBB, 0xBF}, []byte(beforeLoop)...), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := os.MkdirAll(logDir, 0o700); err != nil {
		t.Fatal(err)
	}
	expiredArchive := filepath.Join(logDir, "service.2020-01-01T00-00-00.0000000.log")
	keepFile := filepath.Join(logDir, "keep.txt")
	if err := os.WriteFile(expiredArchive, []byte("expired\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keepFile, []byte("keep\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	verifyScript := `$ErrorActionPreference = 'Stop'
$expiredPath = '` + strings.ReplaceAll(expiredArchive, "'", "''") + `'
(Get-Item -LiteralPath $expiredPath).LastWriteTime = (Get-Date).AddDays(-10)

. '` + strings.ReplaceAll(preludePath, "'", "''") + `'
if (-not ('BcnNoWindowProcess' -as [type])) { throw 'BcnNoWindowProcess type not loaded' }

# Exercise bounded rotation + retention pruning.
[BcnNoWindowProcess]::AppendMessage($logPath, 64, 3, ("a" * 50) + "` + "`n" + `")
[BcnNoWindowProcess]::AppendMessage($logPath, 64, 3, ("b" * 50) + "` + "`n" + `")
[BcnNoWindowProcess]::AppendMessage($logPath, 64, 3, ("c" * 50) + "` + "`n" + `")

if (Test-Path -LiteralPath $expiredPath) { throw 'expired archive was not pruned' }
if (-not (Test-Path -LiteralPath '` + strings.ReplaceAll(keepFile, "'", "''") + `')) { throw 'companion file was pruned' }
$archives = @(Get-ChildItem -LiteralPath $logDir -Filter 'service.*.log')
if ($archives.Count -lt 2) { throw ("expected at least 2 rotated archives, got " + $archives.Count) }

# Exercise Reset-BcnEnvironment + Import-BcnEnvironment across two simulated restarts.
$envFile = '` + strings.ReplaceAll(spec.EnvFile, "'", "''") + `'
Set-Content -LiteralPath $envFile -Encoding utf8 -Value @'
$env:BCN_TEST_EXT = "$env:BCN_TEST_EXT;extra"
$env:BCN_TEST_TEMP = 'first-run'
'@
$env:BCN_TEST_EXT = 'base'
$baseEnv['BCN_TEST_EXT'] = 'base'
Reset-BcnEnvironment $baseEnv
Import-BcnEnvironment $envFile
if ($env:BCN_TEST_EXT -ne 'base;extra') { throw ("run1 BCN_TEST_EXT=" + $env:BCN_TEST_EXT) }
if ($env:BCN_TEST_TEMP -ne 'first-run') { throw ("run1 BCN_TEST_TEMP=" + $env:BCN_TEST_TEMP) }

# Second simulated restart removes BCN_TEST_TEMP and must not duplicate ';extra'.
Set-Content -LiteralPath $envFile -Encoding utf8 -Value '$env:BCN_TEST_EXT = "$env:BCN_TEST_EXT;extra"'
Reset-BcnEnvironment $baseEnv
Import-BcnEnvironment $envFile
if ($env:BCN_TEST_EXT -ne 'base;extra') { throw ("run2 duplicated suffix BCN_TEST_EXT=" + $env:BCN_TEST_EXT) }
if ($null -ne $env:BCN_TEST_TEMP) { throw ("run2 leaked stale BCN_TEST_TEMP=" + $env:BCN_TEST_TEMP) }
`
	_ = csCode
	out, err = exec.Command("powershell.exe", "-NoProfile", "-NonInteractive", "-Command", verifyScript).CombinedOutput()
	if err != nil {
		t.Fatalf("Windows wrapper behavior verification failed: %v\n%s", err, string(out))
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

	// UTF-16 LE managed files (Windows XML/VBS) are recognized by WriteManagedFile.
	xmlPath := filepath.Join(dir, "bcn-system-service.xml")
	xmlBytes, err := service.RenderWindowsTask(service.Spec{HomeDir: `C:\Users\u\.bcn`}, `C:\Users\u\.bcn\service\bcn-system-service.vbs`, `HOST\u`)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.WriteManagedFile(xmlPath, xmlBytes, 0o600, false); err != nil {
		t.Fatalf("initial UTF-16 managed write failed: %v", err)
	}
	if err := service.WriteManagedFile(xmlPath, xmlBytes, 0o600, false); err != nil {
		t.Fatalf("subsequent UTF-16 managed overwrite failed: %v", err)
	}

	// Status parsers.
	if got := service.ParseLaunchdState("  pid = 1234\n  state = running\n"); got != "running" {
		t.Fatalf("ParseLaunchdState = %q, want running", got)
	}
	if active, known := service.ParseWindowsTaskActive("running"); !known || !active {
		t.Fatalf("expected bare running active=true, got active=%v known=%v", active, known)
	}
	if active, known := service.ParseWindowsTaskActive("ready"); !known || active {
		t.Fatalf("expected bare ready active=false, got active=%v known=%v", active, known)
	}
	if active, known := service.ParseWindowsTaskActive("TaskName: \\BazaarComputeNode\nStatus: Running\n"); !known || !active {
		t.Fatalf("expected English Running active=true, got active=%v known=%v", active, known)
	}
	if active, known := service.ParseWindowsTaskActive("状态: 就绪\n"); !known || active {
		t.Fatalf("expected Chinese Ready active=false, got active=%v known=%v", active, known)
	}

	// Service path helpers.
	if got := service.ServiceConfigPath("windows", "/Users/u"); !strings.HasSuffix(filepath.ToSlash(got), "/.bcn/service/bcn-system-service.xml") {
		t.Fatalf("unexpected windows ServiceConfigPath: %q", got)
	}
	if got := service.LaunchdWrapperPath("/Users/u"); !strings.HasSuffix(filepath.ToSlash(got), "/Library/LaunchAgents/"+service.LaunchdLabel+".sh") {
		t.Fatalf("unexpected LaunchdWrapperPath: %q", got)
	}
	wx, wp, wv := service.WindowsServicePaths("/Users/u/.bcn")
	if filepath.Base(wx) != "bcn-system-service.xml" || filepath.Base(wp) != "bcn-system-service.ps1" || filepath.Base(wv) != "bcn-system-service.vbs" {
		t.Fatalf("unexpected WindowsServicePaths: %q %q %q", wx, wp, wv)
	}

	// Legacy Windows script argument extractor.
	for _, tc := range []struct {
		args string
		want string
	}{
		{`-NoProfile -ExecutionPolicy Bypass -File "C:\Users\Alice Smith\.bcn\service\run-bcn.ps1"`, `C:\Users\Alice Smith\.bcn\service\run-bcn.ps1`},
		{`-File C:\bcn\service\run-bcn.ps1`, `C:\bcn\service\run-bcn.ps1`},
		{`-FileName C:\bcn\service\run-bcn.ps1`, ""},
		{`-File "C:\other\custom.ps1"`, ""},
	} {
		if got := service.ExtractLegacyWindowsScriptPath(tc.args); got != tc.want {
			t.Fatalf("ExtractLegacyWindowsScriptPath(%q) = %q, want %q", tc.args, got, tc.want)
		}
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
