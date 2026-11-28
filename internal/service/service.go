package service

import (
	"bufio"
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"text/template"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

//go:embed *.tmpl
var serviceTemplateFS embed.FS

var serviceTemplates = template.Must(template.ParseFS(serviceTemplateFS, "*.tmpl"))

const (
	LaunchdLabel       = "io.github.yuchanns.bazaar-compute"
	LegacyLaunchdLabel = "xyz.bazaarcompute.bcn"
	SystemdUnit        = "bcn.service"
	WindowsTask        = "BazaarComputeNode"
	ManagedMarker      = "Managed by bazaar-compute-node."
)

// ErrNotInstalled indicates the user-level native host service has not been installed yet.
var ErrNotInstalled = errors.New("system service is not installed; run `bcn service install` first")

// Spec holds platform-independent parameters for rendering and managing a user-level bcn service.
type Spec struct {
	BinaryPath string
	HomeDir    string
	LogDir     string
	EnvFile    string
	Bootstrap  string
	Force      bool
}

// Status reports service registration, enablement, active running state, and registered home directory.
type Status struct {
	Platform   string `json:"platform"`
	Registered bool   `json:"registered"`
	Enabled    bool   `json:"enabled"`
	Active     bool   `json:"active"`
	ConfigPath string `json:"configPath"`
	HomeDir    string `json:"homeDir,omitempty"`
	Detail     string `json:"detail,omitempty"`
}

// SupervisorOptions controls the resident copy-and-respawn supervisor loop (N-MG-26, N-MG-27).
type SupervisorOptions struct {
	BinaryPath  string
	HomeDir     string
	EnvFile     string
	Bootstrap   string
	ExtraArgs   []string
	Stdout      io.Writer
	Stderr      io.Writer
	MinBackoff  time.Duration
	MaxBackoff  time.Duration
	MaxRestarts int // 0 means unlimited (production resident mode)
}

// ServiceConfigPath returns the native service definition file path for the given OS.
func ServiceConfigPath(goos, userHome string) string {
	switch goos {
	case "darwin":
		return filepath.Join(userHome, "Library", "LaunchAgents", LaunchdLabel+".plist")
	case "linux":
		if xdg := strings.TrimSpace(os.Getenv("XDG_CONFIG_HOME")); xdg != "" {
			return filepath.Join(xdg, "systemd", "user", SystemdUnit)
		}
		return filepath.Join(userHome, ".config", "systemd", "user", SystemdUnit)
	default:
		return filepath.Join(userHome, ".bcn", "service", "run-bcn.ps1")
	}
}

// DefaultEnvFilePath returns ~/.config/bcn/runtime.env (or runtime.ps1 on Windows).
func DefaultEnvFilePath(goos, userHome string) string {
	if goos == "windows" {
		return filepath.Join(userHome, ".config", "bcn", "runtime.ps1")
	}
	return filepath.Join(userHome, ".config", "bcn", "runtime.env")
}

// RenderLaunchdPlist renders a macOS launchd user-agent plist via launchd.plist.tmpl.
func RenderLaunchdPlist(spec Spec) (string, error) {
	data := map[string]string{
		"ManagedMarker": ManagedMarker,
		"Label":         LaunchdLabel,
		"BinaryPath":    xmlEscape(spec.BinaryPath),
		"HomeDir":       xmlEscape(spec.HomeDir),
		"EnvFile":       xmlEscape(spec.EnvFile),
		"Bootstrap":     xmlEscape(spec.Bootstrap),
		"StdoutLog":     xmlEscape(filepath.Join(spec.LogDir, "service.out.log")),
		"StderrLog":     xmlEscape(filepath.Join(spec.LogDir, "service.err.log")),
	}
	return executeServiceTemplate("launchd.plist.tmpl", data)
}

// RenderSystemdUnit renders a Linux systemd --user service unit via systemd.service.tmpl.
func RenderSystemdUnit(spec Spec) (string, error) {
	data := map[string]string{
		"ManagedMarker": ManagedMarker,
		"BinaryPath":    systemdQuote(spec.BinaryPath, true),
		"HomeDir":       systemdQuote(spec.HomeDir, true),
		"HomeDirRaw":    systemdQuote(spec.HomeDir, false),
		"HomeEnv":       systemdQuote("BCN_HOME="+spec.HomeDir, true),
		"EnvFile":       "",
		"Bootstrap":     "",
	}
	if spec.EnvFile != "" {
		data["EnvFile"] = systemdQuote(spec.EnvFile, true)
	}
	if spec.Bootstrap != "" {
		data["Bootstrap"] = systemdQuote(spec.Bootstrap, true)
	}
	return executeServiceTemplate("systemd.service.tmpl", data)
}

// RenderWindowsScript renders a Windows Task Scheduler script via windows.ps1.tmpl.
func RenderWindowsScript(spec Spec) (string, error) {
	esc := func(s string) string { return strings.ReplaceAll(s, "'", "''") }
	data := map[string]string{
		"ManagedMarker": ManagedMarker,
		"BinaryPathPS":  esc(spec.BinaryPath),
		"HomeDirPS":     esc(spec.HomeDir),
		"EnvFilePS":     esc(spec.EnvFile),
		"BootstrapPS":   esc(spec.Bootstrap),
	}
	return executeServiceTemplate("windows.ps1.tmpl", data)
}

func systemdQuote(value string, quote bool) string {
	escaped := strings.ReplaceAll(value, "%", "%%")
	if !quote {
		return escaped
	}
	escaped = strings.ReplaceAll(escaped, `\`, `\\`)
	escaped = strings.ReplaceAll(escaped, `"`, `\"`)
	return `"` + escaped + `"`
}

func executeServiceTemplate(name string, data any) (string, error) {
	var buf bytes.Buffer
	if err := serviceTemplates.ExecuteTemplate(&buf, name, data); err != nil {
		return "", fmt.Errorf("service: render %s: %w", name, err)
	}
	return buf.String(), nil
}

// ParseEnvFile parses Unix KEY=VALUE files or PowerShell .ps1 $env: assignment files
// against the current process environment.
func ParseEnvFile(path string) (map[string]string, error) {
	base := make(map[string]string)
	for _, kv := range os.Environ() {
		if k, v, ok := strings.Cut(kv, "="); ok {
			base[k] = v
		}
	}
	return LoadEnvFile(context.Background(), path, base)
}

// LoadEnvFile loads environment overrides from a Unix KEY=VALUE file or a Windows PowerShell
// .ps1 file (evaluating PowerShell assignments and $env: expansions against baseEnv).
func LoadEnvFile(ctx context.Context, path string, baseEnv map[string]string) (map[string]string, error) {
	if strings.TrimSpace(path) == "" {
		return nil, nil
	}
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	if strings.EqualFold(filepath.Ext(path), ".ps1") {
		if runtime.GOOS == "windows" {
			if evalEnv, err := evalPowerShellEnvFile(ctx, path, baseEnv); err == nil {
				return evalEnv, nil
			}
		}
		return parsePowerShellEnv(string(raw), baseEnv), nil
	}
	return parseUnixEnv(string(raw)), nil
}

func parseUnixEnv(content string) map[string]string {
	out := make(map[string]string)
	scanner := bufio.NewScanner(strings.NewReader(content))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = strings.TrimPrefix(line, "export ")
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if len(v) >= 2 && ((v[0] == '"' && v[len(v)-1] == '"') || (v[0] == '\'' && v[len(v)-1] == '\'')) {
			v = v[1 : len(v)-1]
		}
		if k != "" {
			out[k] = v
		}
	}
	return out
}

var (
	psAssignRe   = regexp.MustCompile(`(?i)^\$(?:\{env:([^}]+)\}|env:([A-Za-z_][A-Za-z0-9_]*))\s*=\s*(.+)$`)
	psEnvRefRe   = regexp.MustCompile(`(?i)\$(?:\{env:([^}]+)\}|env:([A-Za-z_][A-Za-z0-9_]*))`)
	psBlockComRe = regexp.MustCompile(`(?s)<#.*?#>`)
)

func parsePowerShellEnv(content string, baseEnv map[string]string) map[string]string {
	cleaned := psBlockComRe.ReplaceAllString(content, "")
	working := make(map[string]string, len(baseEnv))
	maps.Copy(working, baseEnv)
	lookupEnv := func(name string) string {
		if v, ok := working[name]; ok {
			return v
		}
		for k, v := range working {
			if strings.EqualFold(k, name) {
				return v
			}
		}
		return ""
	}
	setWorking := func(name, val string) {
		for k := range working {
			if strings.EqualFold(k, name) {
				working[k] = val
				return
			}
		}
		working[name] = val
	}

	out := make(map[string]string)
	scanner := bufio.NewScanner(strings.NewReader(cleaned))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = stripPSInlineComment(line)
		line = strings.TrimSpace(strings.TrimSuffix(line, ";"))
		m := psAssignRe.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		key := m[1]
		if key == "" {
			key = m[2]
		}
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		val := evalPSExpr(strings.TrimSpace(m[3]), lookupEnv)
		setWorking(key, val)
		out[key] = val
	}
	return out
}

func stripPSInlineComment(line string) string {
	var inSingle, inDouble bool
	for i := 0; i < len(line); i++ {
		c := line[i]
		if inSingle {
			if c == '\'' {
				if i+1 < len(line) && line[i+1] == '\'' {
					i++
					continue
				}
				inSingle = false
			}
			continue
		}
		if inDouble {
			if c == '`' && i+1 < len(line) {
				i++
				continue
			}
			if c == '"' {
				inDouble = false
			}
			continue
		}
		switch c {
		case '\'':
			inSingle = true
		case '"':
			inDouble = true
		case '#':
			return line[:i]
		}
	}
	return line
}

func evalPSExpr(expr string, lookupEnv func(string) string) string {
	parts := splitPSConcat(expr)
	var b strings.Builder
	for _, p := range parts {
		tok := strings.TrimSpace(p)
		if tok == "" {
			continue
		}
		switch {
		case len(tok) >= 2 && tok[0] == '\'' && tok[len(tok)-1] == '\'':
			// Single-quoted PowerShell strings are literal except '' -> '.
			b.WriteString(strings.ReplaceAll(tok[1:len(tok)-1], "''", "'"))
		case len(tok) >= 2 && tok[0] == '"' && tok[len(tok)-1] == '"':
			inner := unescapePSDoubleQuoted(tok[1 : len(tok)-1])
			b.WriteString(expandPSEnvVars(inner, lookupEnv))
		default:
			b.WriteString(expandPSEnvVars(tok, lookupEnv))
		}
	}
	return b.String()
}

func splitPSConcat(expr string) []string {
	var parts []string
	var inSingle, inDouble bool
	start := 0
	for i := 0; i < len(expr); i++ {
		c := expr[i]
		if inSingle {
			if c == '\'' {
				if i+1 < len(expr) && expr[i+1] == '\'' {
					i++
					continue
				}
				inSingle = false
			}
			continue
		}
		if inDouble {
			if c == '`' && i+1 < len(expr) {
				i++
				continue
			}
			if c == '"' {
				inDouble = false
			}
			continue
		}
		switch c {
		case '\'':
			inSingle = true
		case '"':
			inDouble = true
		case '+':
			parts = append(parts, expr[start:i])
			start = i + 1
		}
	}
	parts = append(parts, expr[start:])
	return parts
}

func unescapePSDoubleQuoted(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '`' && i+1 < len(s) {
			i++
			switch s[i] {
			case 'n':
				b.WriteByte('\n')
			case 'r':
				b.WriteByte('\r')
			case 't':
				b.WriteByte('\t')
			default:
				b.WriteByte(s[i])
			}
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func expandPSEnvVars(s string, lookupEnv func(string) string) string {
	return psEnvRefRe.ReplaceAllStringFunc(s, func(match string) string {
		sm := psEnvRefRe.FindStringSubmatch(match)
		if sm == nil {
			return match
		}
		name := sm[1]
		if name == "" {
			name = sm[2]
		}
		return lookupEnv(name)
	})
}

func evalPowerShellEnvFile(ctx context.Context, path string, baseEnv map[string]string) (map[string]string, error) {
	shell := ""
	for _, cand := range []string{"pwsh.exe", "powershell.exe", "pwsh"} {
		if p, err := exec.LookPath(cand); err == nil {
			shell = p
			break
		}
	}
	if shell == "" {
		return nil, errors.New("powershell not found")
	}
	evalCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	escPath := strings.ReplaceAll(path, "'", "''")
	script := fmt.Sprintf(`$ErrorActionPreference='Stop'; . '%s'; $m=@{}; Get-ChildItem Env: | ForEach-Object { $m[$_.Name]=$_.Value }; $m | ConvertTo-Json -Compress`, escPath)
	cmd := exec.CommandContext(evalCtx, shell, "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-Command", script)
	childBase := make(map[string]string, len(baseEnv)+6)
	maps.Copy(childBase, baseEnv)
	for _, sysKey := range []string{"SYSTEMROOT", "WINDIR", "COMSPEC", "TEMP", "TMP", "USERPROFILE", "PSModulePath"} {
		if _, ok := lookupCaseInsensitive(childBase, sysKey); !ok {
			if val, found := os.LookupEnv(sysKey); found {
				childBase[sysKey] = val
			}
		}
	}
	envSlice := make([]string, 0, len(childBase))
	for k, v := range childBase {
		envSlice = append(envSlice, k+"="+v)
	}
	cmd.Env = envSlice

	out, err := cmd.Output()
	if err != nil {
		return nil, err
	}
	trimmed := bytes.TrimSpace(out)
	// Strip any leading stdout emitted by the profile script before the JSON object.
	if idx := bytes.LastIndexByte(trimmed, '{'); idx >= 0 {
		trimmed = trimmed[idx:]
	}
	var all map[string]string
	if err := json.Unmarshal(trimmed, &all); err != nil {
		return nil, err
	}
	// Return only keys added or modified relative to childBase, preserving baseEnv casing when matched.
	delta := make(map[string]string)
	for k, v := range all {
		prev, existed := lookupCaseInsensitive(childBase, k)
		if !existed || prev != v {
			outKey := k
			for bk := range baseEnv {
				if strings.EqualFold(bk, k) {
					outKey = bk
					break
				}
			}
			delta[outKey] = v
		}
	}
	return delta, nil
}

func lookupCaseInsensitive(m map[string]string, key string) (string, bool) {
	if v, ok := m[key]; ok {
		return v, true
	}
	for k, v := range m {
		if strings.EqualFold(k, key) {
			return v, true
		}
	}
	return "", false
}

func mergeEnvValue(envMap map[string]string, key, val string) {
	if runtime.GOOS == "windows" {
		for k := range envMap {
			if strings.EqualFold(k, key) {
				delete(envMap, k)
				break
			}
		}
	}
	envMap[key] = val
}

// RunSupervisor copies BinaryPath to <home>/runtime/bcn.running[.exe] before each launch
// so upgrades can replace the installed binary cleanly, then respawns on exit until ctx is canceled.
func RunSupervisor(ctx context.Context, opts SupervisorOptions) error {
	if opts.HomeDir == "" {
		return errors.New("service: HomeDir is required")
	}
	binPath := opts.BinaryPath
	if binPath == "" {
		exe, err := os.Executable()
		if err != nil {
			return fmt.Errorf("service: resolve executable: %w", err)
		}
		binPath = exe
	}
	if absBin, err := filepath.Abs(binPath); err == nil {
		binPath = absBin
	}
	if opts.MinBackoff <= 0 {
		opts.MinBackoff = 500 * time.Millisecond
	}
	if opts.MaxBackoff <= 0 {
		opts.MaxBackoff = 15 * time.Second
	}
	stdout := opts.Stdout
	if stdout == nil {
		stdout = os.Stdout
	}
	stderr := opts.Stderr
	if stderr == nil {
		stderr = os.Stderr
	}

	runtimeDir := filepath.Join(opts.HomeDir, "runtime")
	if err := os.MkdirAll(runtimeDir, 0o700); err != nil {
		return err
	}
	runningName := "bcn.running"
	if runtime.GOOS == "windows" {
		runningName = "bcn.running.exe"
	}
	runningPath := filepath.Join(runtimeDir, runningName)

	wheel := timerwheel.StartNew()
	defer wheel.Close()

	backoff := opts.MinBackoff
	restarts := 0

	for {
		if ctx.Err() != nil {
			return nil
		}

		// Copy fresh binary into bcn.running before each spawn (enables atomic upgrade on restart, N-MG-27).
		if err := copyExecutable(binPath, runningPath); err != nil {
			return fmt.Errorf("service: stage running binary: %w", err)
		}

		args := []string{"run", "--home", opts.HomeDir}
		if opts.Bootstrap != "" {
			args = append(args, "--bootstrap", opts.Bootstrap)
		}
		args = append(args, opts.ExtraArgs...)

		cmd := exec.CommandContext(ctx, runningPath, args...)
		cmd.Cancel = func() error {
			if cmd.Process == nil {
				return nil
			}
			if err := cmd.Process.Signal(os.Interrupt); err != nil {
				return cmd.Process.Kill()
			}
			return nil
		}
		cmd.WaitDelay = 8 * time.Second
		cmd.Stdout = stdout
		cmd.Stderr = stderr

		envMap := make(map[string]string)
		for _, kv := range os.Environ() {
			if k, v, ok := strings.Cut(kv, "="); ok {
				envMap[k] = v
			}
		}
		if fileEnv, err := LoadEnvFile(ctx, opts.EnvFile, envMap); err == nil {
			for k, v := range fileEnv {
				mergeEnvValue(envMap, k, v)
			}
		}
		// Recorded BCN_HOME, BCN_BINARY_PATH, and BCN_SUPERVISED always win (N-MG-26 / in-session upgrade).
		mergeEnvValue(envMap, "BCN_HOME", opts.HomeDir)
		mergeEnvValue(envMap, "BCN_BINARY_PATH", binPath)
		mergeEnvValue(envMap, "BCN_SUPERVISED", "1")
		envSlice := make([]string, 0, len(envMap))
		for k, v := range envMap {
			envSlice = append(envSlice, k+"="+v)
		}
		cmd.Env = envSlice

		started := time.Now()
		runErr := cmd.Run()
		if ctx.Err() != nil {
			return nil
		}

		restarts++
		if opts.MaxRestarts > 0 && restarts >= opts.MaxRestarts {
			return runErr
		}
		// Reset backoff if child exited cleanly (e.g. planned upgrade restart) or ran healthy for >= 10s.
		if runErr == nil || time.Since(started) >= 10*time.Second {
			backoff = opts.MinBackoff
		}
		if err := wheel.Sleep(ctx, backoff); err != nil {
			return nil
		}
		if runErr != nil {
			backoff *= 2
			if backoff > opts.MaxBackoff {
				backoff = opts.MaxBackoff
			}
		}
	}
}

func copyExecutable(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	dir := filepath.Dir(dst)
	tmp, err := os.CreateTemp(dir, ".bcn-running-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	if err := tmp.Chmod(0o700); err != nil {
		tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if _, err := io.Copy(tmp, in); err != nil {
		tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, dst); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

func checkManagedOverwrite(path string, force bool) error {
	st, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if st.IsDir() {
		return fmt.Errorf("service: managed path is a directory: %s", path)
	}
	if !force {
		existing, readErr := os.ReadFile(path)
		if readErr != nil {
			return fmt.Errorf("service: read existing %s: %w", path, readErr)
		}
		if !IsManagedContent(existing) {
			return fmt.Errorf("refusing to overwrite unmanaged service file %s; pass --force to replace it", path)
		}
	}
	return nil
}

// WriteManagedFile atomically writes a service definition file after verifying any existing file
// contains ManagedMarker (unless force is true).
func WriteManagedFile(path string, content []byte, mode os.FileMode, force bool) error {
	if err := checkManagedOverwrite(path, force); err != nil {
		return err
	}

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".bcn-service-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(content); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if runtime.GOOS != "windows" {
		if err := tmp.Chmod(mode); err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
			return err
		}
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

// IsManagedContent reports whether raw contains the BCN ManagedMarker or a legacy
// pre-marker BCN 0.4 supervisor service definition generated by an earlier build.
func IsManagedContent(raw []byte) bool {
	if bytes.Contains(raw, []byte(ManagedMarker)) {
		return true
	}
	// Legacy BCN 0.4 macOS launchd plist (current or pre-rename label).
	if (bytes.Contains(raw, []byte("<string>"+LaunchdLabel+"</string>")) ||
		bytes.Contains(raw, []byte("<string>"+LegacyLaunchdLabel+"</string>"))) &&
		bytes.Contains(raw, []byte("<string>supervise</string>")) {
		return true
	}
	// Legacy BCN 0.4 Linux systemd unit.
	if bytes.Contains(raw, []byte("Description=Bazaar Compute Node Supervisor")) &&
		bytes.Contains(raw, []byte("service supervise --home")) {
		return true
	}
	// Legacy BCN 0.4 Windows PowerShell runner.
	if bytes.Contains(raw, []byte("$env:BCN_HOME = '")) &&
		bytes.Contains(raw, []byte("service supervise --home")) {
		return true
	}
	return false
}

func requireManagedFile(path string) error {
	st, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if st.IsDir() {
		return fmt.Errorf("service: managed path is a directory: %s", path)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if !IsManagedContent(raw) {
		return fmt.Errorf("refusing to remove unmanaged service file %s", path)
	}
	return nil
}

func runNativeCmd(name string, args ...string) (string, error) {
	out, err := exec.Command(name, args...).CombinedOutput()
	text := strings.TrimSpace(string(out))
	if err != nil {
		if text != "" {
			return text, fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, text)
		}
		return text, fmt.Errorf("%s %s: %w", name, strings.Join(args, " "), err)
	}
	return text, nil
}

func launchdDomain() string {
	return fmt.Sprintf("gui/%d", os.Getuid())
}

func launchdTargetFor(label string) string {
	return fmt.Sprintf("%s/%s", launchdDomain(), label)
}

func launchdPlistPath(userHome, label string) string {
	return filepath.Join(userHome, "Library", "LaunchAgents", label+".plist")
}

// ResolveDarwinService resolves the active BCN macOS launchd registration, preferring
// the canonical LaunchdLabel and falling back to a BCN-managed LegacyLaunchdLabel plist
// created by earlier 0.4 builds.
func ResolveDarwinService(userHome string) (label, cfgPath string, raw []byte, registered bool) {
	canonicalPath := launchdPlistPath(userHome, LaunchdLabel)
	if data, err := os.ReadFile(canonicalPath); err == nil {
		return LaunchdLabel, canonicalPath, data, true
	}
	legacyPath := launchdPlistPath(userHome, LegacyLaunchdLabel)
	if data, err := os.ReadFile(legacyPath); err == nil && IsManagedContent(data) {
		return LegacyLaunchdLabel, legacyPath, data, true
	}
	return LaunchdLabel, canonicalPath, nil, false
}

func isLaunchdNotLoaded(out string, err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, os.ErrNotExist) {
		return true
	}
	combined := strings.ToLower(out + " " + err.Error())
	return strings.Contains(combined, "could not find service") ||
		strings.Contains(combined, "no such process") ||
		strings.Contains(combined, "exit status 113") ||
		strings.Contains(combined, "exit status 3")
}

// MigrateLegacyDarwinService unloads and removes a BCN-managed pre-rename macOS
// launchd plist (LegacyLaunchdLabel) so a newly installed canonical service does not
// collide with an already-running legacy daemon. If unloading cannot be confirmed,
// the legacy plist is preserved and an error is returned.
func MigrateLegacyDarwinService(userHome string, runner func(name string, args ...string) (string, error)) (bool, error) {
	legacyPath := launchdPlistPath(userHome, LegacyLaunchdLabel)
	data, err := os.ReadFile(legacyPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("read legacy macOS plist %s: %w", legacyPath, err)
	}
	if !IsManagedContent(data) {
		return false, nil
	}
	if runner == nil {
		runner = runNativeCmd
	}
	target := launchdTargetFor(LegacyLaunchdLabel)
	_, bootoutErr := runner("launchctl", "bootout", target)

	unloaded := false
	deadline := time.Now().Add(2 * time.Second)
	for {
		out, perr := runner("launchctl", "print", target)
		if perr != nil {
			if isLaunchdNotLoaded(out, perr) {
				unloaded = true
				break
			}
			if bootoutErr != nil {
				return false, fmt.Errorf("unload legacy macOS service %s: %w (verify failed: %v)", LegacyLaunchdLabel, bootoutErr, perr)
			}
			return false, fmt.Errorf("verify legacy macOS service %s unload: %w", LegacyLaunchdLabel, perr)
		}
		if !time.Now().Before(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !unloaded {
		if bootoutErr != nil {
			return false, fmt.Errorf("unload legacy macOS service %s: %w", LegacyLaunchdLabel, bootoutErr)
		}
		return false, fmt.Errorf("unload legacy macOS service %s: service is still loaded after bootout", LegacyLaunchdLabel)
	}
	if err := os.Remove(legacyPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, fmt.Errorf("remove legacy macOS plist %s: %w", legacyPath, err)
	}
	return true, nil
}

// Install writes the native user-service definition and registers it with the OS service manager.
func Install(spec Spec) (string, error) {
	userHome, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	if spec.LogDir == "" {
		spec.LogDir = filepath.Join(spec.HomeDir, "logs")
	}
	if err := os.MkdirAll(spec.LogDir, 0o700); err != nil {
		return "", err
	}
	cfgPath := ServiceConfigPath(runtime.GOOS, userHome)

	var content string
	switch runtime.GOOS {
	case "darwin":
		content, err = RenderLaunchdPlist(spec)
	case "linux":
		content, err = RenderSystemdUnit(spec)
	case "windows":
		content, err = RenderWindowsScript(spec)
	default:
		return "", fmt.Errorf("service: unsupported OS %s", runtime.GOOS)
	}
	if err != nil {
		return "", err
	}

	if err := checkManagedOverwrite(cfgPath, spec.Force); err != nil {
		return "", err
	}
	if runtime.GOOS == "darwin" {
		if _, err := MigrateLegacyDarwinService(userHome, runNativeCmd); err != nil {
			return "", err
		}
	}
	if err := WriteManagedFile(cfgPath, []byte(content), 0o600, spec.Force); err != nil {
		return "", err
	}

	switch runtime.GOOS {
	case "darwin":
		// Legacy pre-rename plist was already unloaded and removed prior to writing cfgPath.
	case "linux":
		if _, err := runNativeCmd("systemctl", "--user", "daemon-reload"); err != nil {
			return "", err
		}
		if _, err := runNativeCmd("systemctl", "--user", "enable", SystemdUnit); err != nil {
			return "", err
		}
	case "windows":
		if _, err := runNativeCmd("schtasks", "/Create", "/TN", WindowsTask, "/SC", "ONLOGON", "/F",
			"/TR", fmt.Sprintf(`powershell.exe -NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File "%s"`, cfgPath)); err != nil {
			return "", err
		}
	}
	return cfgPath, nil
}

// Uninstall stops and removes the native user-service registration.
func Uninstall() error {
	return UninstallWithForce(false)
}

// UninstallWithForce stops and removes the native user-service registration,
// optionally bypassing the managed-file ownership check when force is true.
func UninstallWithForce(force bool) error {
	userHome, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	cfgPath := ServiceConfigPath(runtime.GOOS, userHome)
	if !force {
		if err := requireManagedFile(cfgPath); err != nil {
			return fmt.Errorf("%w; pass --force to remove it anyway", err)
		}
	}
	_ = Stop()
	switch runtime.GOOS {
	case "darwin":
		_ = os.Remove(cfgPath)
		if _, err := MigrateLegacyDarwinService(userHome, runNativeCmd); err != nil {
			return err
		}
	case "linux":
		_, _ = runNativeCmd("systemctl", "--user", "disable", "--now", SystemdUnit)
		_ = os.Remove(cfgPath)
		_, _ = runNativeCmd("systemctl", "--user", "daemon-reload")
	case "windows":
		_, _ = runNativeCmd("schtasks", "/Delete", "/TN", WindowsTask, "/F")
		_ = os.Remove(cfgPath)
	default:
		_ = os.Remove(cfgPath)
	}
	return nil
}

// RequireInstalled returns ErrNotInstalled when the native service has not been installed yet.
func RequireInstalled() (Status, error) {
	st, err := QueryStatus()
	if err != nil {
		return Status{}, err
	}
	if !st.Registered {
		return st, ErrNotInstalled
	}
	return st, nil
}

// Start starts (or restarts via kickstart on macOS if already loaded) the registered user service.
func Start() error {
	userHome, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	if runtime.GOOS == "darwin" {
		label, cfgPath, _, registered := ResolveDarwinService(userHome)
		if !registered {
			return ErrNotInstalled
		}
		target := launchdTargetFor(label)
		if _, err := runNativeCmd("launchctl", "print", target); err == nil {
			_, err = runNativeCmd("launchctl", "kickstart", "-k", target)
			return err
		}
		_, err := runNativeCmd("launchctl", "bootstrap", launchdDomain(), cfgPath)
		return err
	}
	cfgPath := ServiceConfigPath(runtime.GOOS, userHome)
	if _, err := os.Stat(cfgPath); errors.Is(err, os.ErrNotExist) {
		return ErrNotInstalled
	}
	switch runtime.GOOS {
	case "linux":
		_, err := runNativeCmd("systemctl", "--user", "start", SystemdUnit)
		return err
	case "windows":
		_, err := runNativeCmd("schtasks", "/Run", "/TN", WindowsTask)
		return err
	default:
		return fmt.Errorf("service: unsupported OS %s", runtime.GOOS)
	}
}

// Stop stops the registered user service.
func Stop() error {
	switch runtime.GOOS {
	case "darwin":
		_, _ = runNativeCmd("launchctl", "bootout", launchdTargetFor(LaunchdLabel))
		if userHome, err := os.UserHomeDir(); err == nil {
			legacyPath := launchdPlistPath(userHome, LegacyLaunchdLabel)
			if data, rerr := os.ReadFile(legacyPath); rerr == nil && IsManagedContent(data) {
				_, _ = runNativeCmd("launchctl", "bootout", launchdTargetFor(LegacyLaunchdLabel))
			}
		}
		return nil
	case "linux":
		_, err := runNativeCmd("systemctl", "--user", "stop", SystemdUnit)
		return err
	case "windows":
		_, _ = runNativeCmd("schtasks", "/End", "/TN", WindowsTask)
		return nil
	default:
		return fmt.Errorf("service: unsupported OS %s", runtime.GOOS)
	}
}

// Restart restarts the registered user service cleanly.
func Restart() error {
	switch runtime.GOOS {
	case "darwin":
		return Start()
	case "linux":
		_, err := runNativeCmd("systemctl", "--user", "restart", SystemdUnit)
		return err
	case "windows":
		_ = Stop()
		return Start()
	default:
		return fmt.Errorf("service: unsupported OS %s", runtime.GOOS)
	}
}

// QueryStatus reports whether the native service is registered, enabled, and currently active.
func QueryStatus() (Status, error) {
	userHome, err := os.UserHomeDir()
	if err != nil {
		return Status{}, err
	}
	if runtime.GOOS == "darwin" {
		label, cfgPath, raw, registered := ResolveDarwinService(userHome)
		st := Status{
			Platform:   runtime.GOOS,
			Registered: registered,
			ConfigPath: cfgPath,
		}
		if !registered {
			st.Detail = "plist is absent"
			return st, nil
		}
		st.HomeDir = ParseRegisteredHomeDir(runtime.GOOS, string(raw))
		st.Enabled = true
		out, err := exec.Command("launchctl", "print", launchdTargetFor(label)).CombinedOutput()
		if err != nil {
			st.Active = false
			st.Detail = "launchd job is not loaded"
			return st, nil
		}
		if state := ParseLaunchdState(string(out)); state != "" {
			st.Active = state == "running"
			st.Detail = "launchd state=" + state
		} else {
			st.Detail = "launchd job loaded"
		}
		return st, nil
	}
	cfgPath := ServiceConfigPath(runtime.GOOS, userHome)
	raw, readErr := os.ReadFile(cfgPath)
	registered := readErr == nil
	st := Status{
		Platform:   runtime.GOOS,
		Registered: registered,
		ConfigPath: cfgPath,
	}
	if registered {
		st.HomeDir = ParseRegisteredHomeDir(runtime.GOOS, string(raw))
	}
	switch runtime.GOOS {
	case "linux":
		if !registered {
			st.Detail = "unit file is absent"
			return st, nil
		}
		enOut, enErr := exec.Command("systemctl", "--user", "is-enabled", SystemdUnit).CombinedOutput()
		actOut, actErr := exec.Command("systemctl", "--user", "is-active", SystemdUnit).CombinedOutput()
		enStr := strings.TrimSpace(string(enOut))
		if enStr == "" {
			enStr = "unknown"
		}
		actStr := strings.TrimSpace(string(actOut))
		if actStr == "" {
			actStr = "unknown"
		}
		st.Enabled = enErr == nil
		st.Active = actErr == nil && actStr == "active"
		st.Detail = fmt.Sprintf("enabled=%s active=%s", enStr, actStr)
	case "windows":
		out, err := exec.Command("schtasks", "/Query", "/TN", WindowsTask, "/FO", "LIST").CombinedOutput()
		if err != nil {
			st.Registered = false
			st.Detail = "task is absent"
			return st, nil
		}
		st.Registered = true
		st.Enabled = true
		active, known := ParseWindowsTaskActive(string(out))
		st.Active = active
		if known {
			if active {
				st.Detail = "state=running"
			} else {
				st.Detail = "state=ready"
			}
		} else {
			st.Detail = "registered"
		}
	}
	return st, nil
}

// ParseLaunchdState extracts the `state = <value>` field from `launchctl print` output.
func ParseLaunchdState(output string) string {
	for line := range strings.SplitSeq(output, "\n") {
		k, v, ok := strings.Cut(line, "=")
		if ok && strings.TrimSpace(k) == "state" {
			return strings.ToLower(strings.TrimSpace(v))
		}
	}
	return ""
}

// ParseWindowsTaskActive extracts running vs inactive state from `schtasks /Query /FO LIST` output.
func ParseWindowsTaskActive(output string) (active bool, known bool) {
	for line := range strings.SplitSeq(output, "\n") {
		trimmed := strings.TrimSpace(line)
		val := strings.ToLower(trimmed)
		if k, v, ok := strings.Cut(trimmed, ":"); ok {
			key := strings.ToLower(strings.TrimSpace(k))
			if key == "status" || key == "task state" || key == "状态" {
				val = strings.ToLower(strings.TrimSpace(v))
			} else {
				continue
			}
		}
		switch val {
		case "running", "运行中", "正在运行":
			return true, true
		case "ready", "disabled", "queued", "就绪", "已禁用", "排队":
			return false, true
		}
	}
	return false, false
}

var (
	plistHomeRe   = regexp.MustCompile(`(?s)<key>BCN_HOME</key>\s*<string>([^<]+)</string>`)
	systemdHomeRe = regexp.MustCompile(`(?m)^WorkingDirectory=(.+)$`)
	psHomeRe      = regexp.MustCompile(`(?im)^\$env:BCN_HOME\s*=\s*'((?:[^']|'')*)'`)
)

// ParseRegisteredHomeDir extracts the recorded BCN_HOME path from a managed service config file.
func ParseRegisteredHomeDir(goos, content string) string {
	switch goos {
	case "darwin":
		if m := plistHomeRe.FindStringSubmatch(content); len(m) == 2 {
			return xmlUnescape(strings.TrimSpace(m[1]))
		}
	case "linux":
		if m := systemdHomeRe.FindStringSubmatch(content); len(m) == 2 {
			return strings.ReplaceAll(strings.TrimSpace(m[1]), "%%", "%")
		}
	case "windows":
		if m := psHomeRe.FindStringSubmatch(content); len(m) == 2 {
			return strings.ReplaceAll(strings.TrimSpace(m[1]), "''", "'")
		}
	}
	return ""
}

func xmlEscape(s string) string {
	r := strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;", "\"", "&quot;", "'", "&apos;")
	return r.Replace(s)
}

func xmlUnescape(s string) string {
	r := strings.NewReplacer("&apos;", "'", "&quot;", "\"", "&gt;", ">", "&lt;", "<", "&amp;", "&")
	return r.Replace(s)
}
