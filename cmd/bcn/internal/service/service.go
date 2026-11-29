package service

import (
	"bufio"
	"bytes"
	"context"
	"embed"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"os/user"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"text/template"
	"time"
	"unicode/utf16"

	"github.com/yuchanns/bazaar-compute-node/internal/node/ipc"
)

//go:embed *.tmpl
var serviceTemplateFS embed.FS

var serviceTemplates = template.Must(template.ParseFS(serviceTemplateFS, "*.tmpl"))

const (
	LaunchdLabel          = "io.github.yuchanns.bazaar-compute"
	LegacyLaunchdLabel    = "xyz.bazaarcompute.bcn"
	LegacyV03LaunchdLabel = "io.github.yuchanns.bazaar-compute-node"
	SystemdUnit           = "bcn.service"
	WindowsTask           = "BazaarComputeNode"
	ManagedMarker         = "Managed by bazaar-compute-node."

	windowsStopAttempts = 100
	windowsStopInterval = 50 * time.Millisecond
	windowsStopTimeout  = 10 * time.Second

	defaultServiceLogMaxBytes      int64 = 20 * 1024 * 1024 // 20 MiB
	defaultServiceLogRetentionDays       = 7
)

var (
	managedMarkerUTF8    = []byte(ManagedMarker)
	managedMarkerUTF16LE = encodeUTF16Bytes(ManagedMarker, false)
	managedMarkerUTF16BE = encodeUTF16Bytes(ManagedMarker, true)
)

// ErrNotInstalled indicates the user-level native host service has not been installed yet.
var ErrNotInstalled = errors.New("system service is not installed; run `bcn service install` first")

// Spec holds platform-independent parameters for rendering and managing a user-level bcn service.
type Spec struct {
	BinaryPath       string
	HomeDir          string
	LogDir           string
	LogMaxBytes      int64
	LogRetentionDays int
	EnvFile          string
	Config           string
	Force            bool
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

// ServiceConfigPath returns the canonical native service definition file path for the given OS.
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
		xmlPath, _, _ := WindowsServicePaths(filepath.Join(userHome, ".bcn"))
		return xmlPath
	}
}

// LaunchdWrapperPath returns the managed POSIX shell wrapper executed by the macOS launchd agent.
func LaunchdWrapperPath(userHome string) string {
	return filepath.Join(userHome, "Library", "LaunchAgents", LaunchdLabel+".sh")
}

// WindowsServicePaths returns the managed Task Scheduler XML, PowerShell copy-and-respawn wrapper,
// and VBScript hidden launcher paths under <homeDir>/service/.
func WindowsServicePaths(homeDir string) (xmlPath, ps1Path, vbsPath string) {
	dir := filepath.Join(homeDir, "service")
	return filepath.Join(dir, "bcn-system-service.xml"),
		filepath.Join(dir, "bcn-system-service.ps1"),
		filepath.Join(dir, "bcn-system-service.vbs")
}

func legacyWindowsScriptPath(homeDir string) string {
	return filepath.Join(homeDir, "service", "run-bcn.ps1")
}

func windowsTaskFullName() string {
	return `\` + windowsTaskShortName()
}

func windowsTaskShortName() string {
	return strings.TrimLeft(WindowsTask, `\`)
}

// DefaultEnvFilePath returns ~/.config/bcn/runtime.env (or runtime.ps1 on Windows).
func DefaultEnvFilePath(goos, userHome string) string {
	if goos == "windows" {
		return filepath.Join(userHome, ".config", "bcn", "runtime.ps1")
	}
	return filepath.Join(userHome, ".config", "bcn", "runtime.env")
}

// RenderLaunchdWrapper renders the POSIX /bin/sh wrapper used by macOS launchd.
func RenderLaunchdWrapper() (string, error) {
	return executeServiceTemplate("launchd.sh.tmpl", map[string]string{
		"ManagedMarker": ManagedMarker,
	})
}

// bcnHomeEnvDir returns the parent directory to export as BCN_HOME when homeDir ends
// with ".bcn" (0.3 parity B1: BCN_HOME is the parent directory whose ".bcn" child holds
// node state). For custom non-".bcn" home paths, returns "" so BCN_HOME is omitted rather
// than causing subprocesses to resolve "<homeDir>/.bcn".
func bcnHomeEnvDir(homeDir string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(homeDir), `\/`)
	if trimmed == "" {
		return ""
	}
	sepIdx := strings.LastIndexAny(trimmed, `\/`)
	if sepIdx < 0 {
		return ""
	}
	if trimmed[sepIdx+1:] != ".bcn" {
		return ""
	}
	parent := trimmed[:sepIdx]
	if parent == "" {
		return trimmed[:sepIdx+1]
	}
	if len(parent) == 2 && parent[1] == ':' {
		return parent + string(trimmed[sepIdx])
	}
	return parent
}

// RenderLaunchdPlist renders a macOS launchd user-agent plist via launchd.plist.tmpl.
func RenderLaunchdPlist(spec Spec, wrapperPath string) (string, error) {
	if strings.TrimSpace(spec.BinaryPath) == "" {
		return "", errors.New("service: BinaryPath is required")
	}
	if strings.TrimSpace(spec.HomeDir) == "" {
		return "", errors.New("service: HomeDir is required")
	}
	if strings.TrimSpace(wrapperPath) == "" {
		return "", errors.New("service: wrapperPath is required")
	}
	logDir := spec.LogDir
	if strings.TrimSpace(logDir) == "" {
		logDir = filepath.Join(spec.HomeDir, "logs")
	}
	logMaxBytes := spec.LogMaxBytes
	if logMaxBytes <= 0 {
		logMaxBytes = defaultServiceLogMaxBytes
	}
	logRetentionDays := spec.LogRetentionDays
	if logRetentionDays <= 0 {
		logRetentionDays = defaultServiceLogRetentionDays
	}
	data := map[string]string{
		"ManagedMarker":    xmlEscape(ManagedMarker),
		"Label":            xmlEscape(LaunchdLabel),
		"WrapperPath":      xmlEscape(wrapperPath),
		"BinaryPath":       xmlEscape(spec.BinaryPath),
		"HomeDir":          xmlEscape(spec.HomeDir),
		"HomeEnvDir":       xmlEscape(bcnHomeEnvDir(spec.HomeDir)),
		"LogDir":           xmlEscape(logDir),
		"LogMaxBytes":      strconv.FormatInt(logMaxBytes, 10),
		"LogRetentionDays": strconv.Itoa(logRetentionDays),
		"EnvFile":          xmlEscape(spec.EnvFile),
		"Config":           xmlEscape(spec.Config),
		"StdoutLog":        xmlEscape(filepath.Join(logDir, "service.out.log")),
		"StderrLog":        xmlEscape(filepath.Join(logDir, "service.err.log")),
	}
	return executeServiceTemplate("launchd.plist.tmpl", data)
}

// RenderSystemdUnit renders a Linux systemd --user service unit via systemd.service.tmpl.
func RenderSystemdUnit(spec Spec) (string, error) {
	if strings.TrimSpace(spec.BinaryPath) == "" {
		return "", errors.New("service: BinaryPath is required")
	}
	if strings.TrimSpace(spec.HomeDir) == "" {
		return "", errors.New("service: HomeDir is required")
	}
	runningPath := path.Join(strings.TrimRight(spec.HomeDir, "/"), "runtime", "bcn.running")
	homeEnv := ""
	if parent := bcnHomeEnvDir(spec.HomeDir); parent != "" {
		homeEnv = systemdQuote("BCN_HOME="+parent, true)
	}
	data := map[string]string{
		"ManagedMarker": ManagedMarker,
		"BinaryPath":    systemdQuote(spec.BinaryPath, true),
		"RunningPath":   systemdQuote(runningPath, true),
		"HomeDir":       systemdQuote(spec.HomeDir, true),
		"HomeDirRaw":    systemdQuote(spec.HomeDir, false),
		"HomeEnv":       homeEnv,
		"BinaryEnv":     systemdQuote("BCN_BINARY_PATH="+spec.BinaryPath, true),
		"EnvFile":       "",
		"Config":        "",
	}
	if spec.EnvFile != "" {
		data["EnvFile"] = systemdQuote(spec.EnvFile, true)
	}
	if spec.Config != "" {
		data["Config"] = systemdQuote(spec.Config, true)
	}
	return executeServiceTemplate("systemd.service.tmpl", data)
}

// RenderWindowsWrapper renders the UTF-8 (with BOM) PowerShell copy-and-respawn wrapper
// so Windows upgrades can replace bcn.exe without holding an open handle on it.
func RenderWindowsWrapper(spec Spec) ([]byte, error) {
	if strings.TrimSpace(spec.BinaryPath) == "" {
		return nil, errors.New("service: BinaryPath is required")
	}
	if strings.TrimSpace(spec.HomeDir) == "" {
		return nil, errors.New("service: HomeDir is required")
	}
	logDir := spec.LogDir
	if strings.TrimSpace(logDir) == "" {
		logDir = joinWindowsPath(spec.HomeDir, "logs")
	}
	logMaxBytes := spec.LogMaxBytes
	if logMaxBytes <= 0 {
		logMaxBytes = defaultServiceLogMaxBytes
	}
	logRetentionDays := spec.LogRetentionDays
	if logRetentionDays <= 0 {
		logRetentionDays = defaultServiceLogRetentionDays
	}
	args := []string{"run", "--home", spec.HomeDir}
	if strings.TrimSpace(spec.Config) != "" {
		args = append(args, "--config", spec.Config)
	}
	logPath := joinWindowsPath(logDir, "service.log")
	data := map[string]string{
		"ManagedMarker":      ManagedMarker,
		"BinaryPathPS":       psLiteral(spec.BinaryPath),
		"HomeDirPS":          psLiteral(spec.HomeDir),
		"HomeEnvDirPS":       psLiteral(bcnHomeEnvDir(spec.HomeDir)),
		"ArgumentsPS":        psLiteral(windowsCmdLine(args)),
		"EnvFilePS":          psLiteral(spec.EnvFile),
		"LogPathPS":          psLiteral(logPath),
		"LogMaxBytesPS":      strconv.FormatInt(logMaxBytes, 10),
		"LogRetentionDaysPS": strconv.Itoa(logRetentionDays),
	}
	rendered, err := executeServiceTemplate("windows.ps1.tmpl", data)
	if err != nil {
		return nil, err
	}
	// Windows PowerShell 5.1 reads BOM-less scripts using the ANSI code page, garbling non-ASCII paths.
	out := make([]byte, 0, 3+len(rendered))
	out = append(out, 0xEF, 0xBB, 0xBF)
	out = append(out, rendered...)
	return out, nil
}

// RenderWindowsLauncher renders the UTF-16 LE (with BOM) VBScript hidden launcher
// invoked by Windows Task Scheduler to start the PowerShell wrapper without flashing a console.
func RenderWindowsLauncher(wrapperPath string) ([]byte, error) {
	if strings.TrimSpace(wrapperPath) == "" {
		return nil, errors.New("service: wrapperPath is required")
	}
	cmdLine := fmt.Sprintf(
		`powershell.exe -NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File "%s"`,
		wrapperPath,
	)
	rendered, err := executeServiceTemplate("windows.vbs.tmpl", map[string]string{
		"ManagedMarker": ManagedMarker,
		"Command":       vbsLiteral(cmdLine),
	})
	if err != nil {
		return nil, err
	}
	// wscript.exe reads BOM-less VBS files in the ANSI code page; UTF-16 LE + BOM preserves all Unicode paths.
	return encodeUTF16LEWithBOM(rendered), nil
}

// RenderWindowsTask renders the UTF-16 LE (with BOM) Windows Task Scheduler XML definition.
func RenderWindowsTask(spec Spec, launcherPath, currentUser string) ([]byte, error) {
	if strings.TrimSpace(spec.HomeDir) == "" {
		return nil, errors.New("service: HomeDir is required")
	}
	if strings.TrimSpace(launcherPath) == "" {
		return nil, errors.New("service: launcherPath is required")
	}
	if strings.TrimSpace(currentUser) == "" {
		return nil, errors.New("service: currentUser is required")
	}
	rendered, err := executeServiceTemplate("windows.xml.tmpl", map[string]string{
		"User":          xmlEscapeText(currentUser),
		"ManagedMarker": xmlEscapeText(ManagedMarker),
		"Arguments":     xmlEscapeText(fmt.Sprintf(`//B //Nologo "%s"`, launcherPath)),
		"HomeDir":       xmlEscapeText(spec.HomeDir),
	})
	if err != nil {
		return nil, err
	}
	return encodeUTF16LEWithBOM(rendered), nil
}

func psLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func vbsLiteral(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

func joinWindowsPath(dir, elem string) string {
	if strings.Contains(dir, `\`) {
		return strings.TrimRight(dir, `\/`) + `\` + elem
	}
	return filepath.Join(dir, elem)
}

func quoteWindowsArg(s string) string {
	if len(s) == 0 {
		return `""`
	}
	needsQuote := false
	for i := range len(s) {
		if s[i] == ' ' || s[i] == '\t' || s[i] == '"' {
			needsQuote = true
			break
		}
	}
	if !needsQuote {
		return s
	}
	var b strings.Builder
	b.WriteByte('"')
	slashes := 0
	for i := range len(s) {
		switch s[i] {
		case '\\':
			slashes++
		case '"':
			for range slashes*2 + 1 {
				b.WriteByte('\\')
			}
			slashes = 0
			b.WriteByte('"')
		default:
			for range slashes {
				b.WriteByte('\\')
			}
			slashes = 0
			b.WriteByte(s[i])
		}
	}
	for range slashes * 2 {
		b.WriteByte('\\')
	}
	b.WriteByte('"')
	return b.String()
}

func windowsCmdLine(args []string) string {
	quoted := make([]string, len(args))
	for i, arg := range args {
		quoted[i] = quoteWindowsArg(arg)
	}
	return strings.Join(quoted, " ")
}

func encodeUTF16Bytes(s string, bigEndian bool) []byte {
	units := utf16.Encode([]rune(s))
	buf := make([]byte, len(units)*2)
	for i, u := range units {
		if bigEndian {
			binary.BigEndian.PutUint16(buf[i*2:], u)
		} else {
			binary.LittleEndian.PutUint16(buf[i*2:], u)
		}
	}
	return buf
}

func encodeUTF16LEWithBOM(s string) []byte {
	body := encodeUTF16Bytes(s, false)
	out := make([]byte, 2+len(body))
	out[0] = 0xFF
	out[1] = 0xFE
	copy(out[2:], body)
	return out
}

func decodeUTF16(raw []byte, bigEndian bool) (string, bool) {
	if len(raw)%2 != 0 {
		return "", false
	}
	units := make([]uint16, len(raw)/2)
	for i := range units {
		if bigEndian {
			units[i] = binary.BigEndian.Uint16(raw[i*2:])
		} else {
			units[i] = binary.LittleEndian.Uint16(raw[i*2:])
		}
	}
	return string(utf16.Decode(units)), true
}

func decodeServiceText(raw []byte) string {
	if len(raw) >= 2 {
		if raw[0] == 0xFF && raw[1] == 0xFE {
			if decoded, ok := decodeUTF16(raw[2:], false); ok {
				return decoded
			}
		}
		if raw[0] == 0xFE && raw[1] == 0xFF {
			if decoded, ok := decodeUTF16(raw[2:], true); ok {
				return decoded
			}
		}
	}
	if bytes.HasPrefix(raw, []byte{0xEF, 0xBB, 0xBF}) {
		return string(raw[3:])
	}
	if len(raw) >= 2 && len(raw)%2 == 0 && bytes.IndexByte(raw, 0) >= 0 {
		if bytes.Contains(raw, managedMarkerUTF16BE) {
			if decoded, ok := decodeUTF16(raw, true); ok {
				return decoded
			}
		}
		if decoded, ok := decodeUTF16(raw, false); ok {
			return decoded
		}
	}
	return string(raw)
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
	return strings.ReplaceAll(buf.String(), "\r\n", "\n"), nil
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
		return parsePowerShellEnv(decodeServiceText(raw), baseEnv), nil
	}
	return parseUnixEnv(decodeServiceText(raw))
}

func parseUnixEnv(content string) (map[string]string, error) {
	out := make(map[string]string)
	scanner := bufio.NewScanner(strings.NewReader(content))
	for scanner.Scan() {
		// Preserve trailing spaces (e.g. `FOO=alpha\ ` or `FOO='alpha ' # comment`);
		// only trim CR and leading horizontal whitespace.
		line := strings.TrimLeft(strings.TrimSuffix(scanner.Text(), "\r"), " \t")
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		// Strip optional leading `export` keyword separated by POSIX whitespace (space or tab).
		if strings.HasPrefix(line, "export") && len(line) > len("export") && (line[len("export")] == ' ' || line[len("export")] == '\t') {
			line = strings.TrimLeft(line[len("export"):], " \t")
		}
		k, rawVal, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		if k == "" {
			continue
		}
		out[k] = parsePOSIXEnvValue(strings.TrimLeft(rawVal, " \t"))
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("service: scan env file: %w", err)
	}
	return out, nil
}

// parsePOSIXEnvValue parses a single POSIX shell assignment RHS supporting concatenated
// single/double quoted segments (e.g. `'alpha'\''beta'`), POSIX double-quote escapes
// (only `"`, `\`, `$`, `` ` `` — preserving literal `\n`/`\t`/`\r`), backslash-escaped
// whitespace, and unquoted `#` trailing comments without stripping quoted/escaped spaces.
func parsePOSIXEnvValue(raw string) string {
	var b strings.Builder
	b.Grow(len(raw))
	const (
		stateUnquoted = iota
		stateSingle
		stateDouble
	)
	state := stateUnquoted
	lastKeepLen := 0
	atWordBoundary := true
	n := len(raw)
	for i := 0; i < n; i++ {
		ch := raw[i]
		switch state {
		case stateUnquoted:
			switch ch {
			case '\'':
				state = stateSingle
				atWordBoundary = false
			case '"':
				state = stateDouble
				atWordBoundary = false
			case '\\':
				if i+1 < n {
					i++
					b.WriteByte(raw[i])
					lastKeepLen = b.Len()
				} else {
					b.WriteByte('\\')
					lastKeepLen = b.Len()
				}
				atWordBoundary = false
			case '#':
				// Unquoted '#' starts a comment only at a POSIX shell word boundary
				// (start of value or preceded by unquoted, unescaped whitespace).
				if atWordBoundary {
					return b.String()[:lastKeepLen]
				}
				b.WriteByte(ch)
				lastKeepLen = b.Len()
				atWordBoundary = false
			case ' ', '\t':
				b.WriteByte(ch)
				atWordBoundary = true
			default:
				b.WriteByte(ch)
				lastKeepLen = b.Len()
				atWordBoundary = false
			}
		case stateSingle:
			if ch == '\'' {
				state = stateUnquoted
			} else {
				b.WriteByte(ch)
				lastKeepLen = b.Len()
			}
			atWordBoundary = false
		case stateDouble:
			switch ch {
			case '"':
				state = stateUnquoted
			case '\\':
				if i+1 < n {
					next := raw[i+1]
					switch next {
					case '"', '\\', '$', '`':
						b.WriteByte(next)
						i++
					default:
						b.WriteByte('\\')
					}
				} else {
					b.WriteByte('\\')
				}
				lastKeepLen = b.Len()
			default:
				b.WriteByte(ch)
				lastKeepLen = b.Len()
			}
			atWordBoundary = false
		}
	}
	res := b.String()
	if state == stateUnquoted {
		return res[:lastKeepLen]
	}
	return res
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
	script := fmt.Sprintf(`$ErrorActionPreference='Stop'; [Console]::OutputEncoding=[Text.UTF8Encoding]::new($false); . '%s'; $m=@{}; Get-ChildItem Env: | ForEach-Object { $m[$_.Name]=$_.Value }; $m | ConvertTo-Json -Compress`, escPath)
	cmd := exec.CommandContext(evalCtx, shell, "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-Command", script)
	configureNativeCmd(cmd)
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

// IsManagedContent reports whether raw contains the BCN ManagedMarker (in UTF-8 or UTF-16 LE/BE)
// or a legacy pre-marker BCN 0.4 service definition generated by an earlier build.
func IsManagedContent(raw []byte) bool {
	if bytes.Contains(raw, managedMarkerUTF8) ||
		bytes.Contains(raw, managedMarkerUTF16LE) ||
		bytes.Contains(raw, managedMarkerUTF16BE) {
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
	cmd := exec.Command(name, args...)
	configureNativeCmd(cmd)
	out, err := cmd.CombinedOutput()
	text := strings.TrimSpace(string(out))
	if err != nil {
		if text != "" {
			return text, fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, text)
		}
		return text, fmt.Errorf("%s %s: %w", name, strings.Join(args, " "), err)
	}
	return text, nil
}

func runPowerShell(script string) (string, error) {
	fullScript := "$ProgressPreference = 'SilentlyContinue'\n" +
		"[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false)\n" +
		script
	cmd := exec.Command(
		"powershell.exe",
		"-NoProfile",
		"-NonInteractive",
		"-Command",
		fullScript,
	)
	configureNativeCmd(cmd)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	outText := strings.TrimSpace(stdout.String())
	if err != nil {
		detail := strings.TrimSpace(stderr.String())
		if detail == "" {
			detail = outText
		}
		if detail != "" {
			return outText, fmt.Errorf("powershell.exe: %w: %s", err, detail)
		}
		return outText, fmt.Errorf("powershell.exe: %w", err)
	}
	return outText, nil
}

func resolveWindowsUser() (string, error) {
	if u, err := user.Current(); err == nil && strings.TrimSpace(u.Username) != "" {
		return strings.TrimSpace(u.Username), nil
	}
	out, err := runNativeCmd("whoami")
	if err == nil && strings.TrimSpace(out) != "" {
		return strings.TrimSpace(out), nil
	}
	return "", errors.New("service: cannot resolve the current Windows user")
}

type windowsTaskInfo struct {
	Exists           bool   `json:"exists"`
	State            string `json:"state"`
	Description      string `json:"description"`
	WorkingDirectory string `json:"workingDirectory"`
	Execute          string `json:"execute"`
	Arguments        string `json:"arguments"`
}

func queryWindowsTaskInfo() (windowsTaskInfo, error) {
	script := fmt.Sprintf(`$ErrorActionPreference = 'Stop'
$task = Get-ScheduledTask -TaskPath %s -TaskName %s -ErrorAction SilentlyContinue
if (-not $task) {
    '{"exists":false}'
} else {
    $action = $task.Actions | Select-Object -First 1
    @{
        exists = $true
        state = $task.State.ToString().ToLowerInvariant()
        description = [string]$task.Description
        workingDirectory = if ($action) { [string]$action.WorkingDirectory } else { '' }
        execute = if ($action) { [string]$action.Execute } else { '' }
        arguments = if ($action) { [string]$action.Arguments } else { '' }
    } | ConvertTo-Json -Compress
}
`, psLiteral(`\`), psLiteral(windowsTaskShortName()))
	out, err := runPowerShell(script)
	if err != nil {
		return windowsTaskInfo{}, err
	}
	var info windowsTaskInfo
	if err := json.Unmarshal([]byte(out), &info); err != nil {
		return windowsTaskInfo{}, fmt.Errorf("service: parse Windows scheduled task metadata: %w", err)
	}
	return info, nil
}

var legacyPSFileFlagRe = regexp.MustCompile(`(?i)(?:^|\s)-file\s+(?:"([^"]+)"|(\S+))`)

// ExtractLegacyWindowsScriptPath extracts a legacy BCN 0.4 run-bcn.ps1 path from a scheduled task's
// PowerShell command arguments, returning empty when the arguments do not reference run-bcn.ps1.
func ExtractLegacyWindowsScriptPath(arguments string) string {
	m := legacyPSFileFlagRe.FindStringSubmatch(arguments)
	if m == nil {
		return ""
	}
	candidate := m[1]
	if candidate == "" {
		candidate = m[2]
	}
	base := candidate
	if i := strings.LastIndexAny(base, `\/`); i >= 0 {
		base = base[i+1:]
	}
	if !strings.EqualFold(base, "run-bcn.ps1") {
		return ""
	}
	return candidate
}

func isWindowsTaskUnmanaged(info windowsTaskInfo, readFile func(string) ([]byte, error)) bool {
	if !info.Exists {
		return false
	}
	if strings.TrimSpace(info.Description) == ManagedMarker {
		return false
	}
	// Recognize legacy 0.4 tasks created via `schtasks /Create /TR "powershell.exe ... -File ...\run-bcn.ps1"`.
	if legacyPath := ExtractLegacyWindowsScriptPath(info.Arguments); legacyPath != "" {
		if readFile == nil {
			readFile = os.ReadFile
		}
		if raw, err := readFile(legacyPath); err == nil && IsManagedContent(raw) {
			return false
		}
	}
	return true
}

func resolveWindowsServiceHomeDir(userHome string, info windowsTaskInfo) string {
	if info.Exists && strings.TrimSpace(info.Description) == ManagedMarker && strings.TrimSpace(info.WorkingDirectory) != "" {
		return strings.TrimSpace(info.WorkingDirectory)
	}
	if info.Exists {
		if legacyPath := ExtractLegacyWindowsScriptPath(info.Arguments); legacyPath != "" {
			if raw, err := os.ReadFile(legacyPath); err == nil && IsManagedContent(raw) {
				if parsed := ParseRegisteredHomeDir("windows", string(raw)); parsed != "" {
					return parsed
				}
			}
		}
	}
	return filepath.Join(userHome, ".bcn")
}

type windowsProcessTargets struct {
	RunningExe string
	VBSScripts []string
	PS1Scripts []string
}

func managedWindowsTargets(homeDir string, info windowsTaskInfo) windowsProcessTargets {
	_, ps1Path, vbsPath := WindowsServicePaths(homeDir)
	dedup := func(items ...string) []string {
		seen := make(map[string]struct{}, len(items))
		var out []string
		for _, p := range items {
			p = strings.TrimSpace(p)
			if p == "" {
				continue
			}
			key := strings.ToLower(p)
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			out = append(out, p)
		}
		return out
	}
	return windowsProcessTargets{
		RunningExe: filepath.Join(homeDir, "runtime", "bcn.running.exe"),
		VBSScripts: dedup(vbsPath),
		PS1Scripts: dedup(ps1Path, legacyWindowsScriptPath(homeDir), ExtractLegacyWindowsScriptPath(info.Arguments)),
	}
}

func buildManagedWindowsProcessQueryScript(targets windowsProcessTargets) string {
	formatArray := func(items []string) string {
		if len(items) == 0 {
			return "@()"
		}
		exprs := make([]string, len(items))
		for i, p := range items {
			exprs[i] = fmt.Sprintf("[IO.Path]::GetFullPath(%s).ToLowerInvariant()", psLiteral(p))
		}
		return "@(\n    " + strings.Join(exprs, ",\n    ") + "\n)"
	}
	runningExpr := "''"
	if strings.TrimSpace(targets.RunningExe) != "" {
		runningExpr = fmt.Sprintf("[IO.Path]::GetFullPath(%s).ToLowerInvariant()", psLiteral(targets.RunningExe))
	}
	return fmt.Sprintf(`$ErrorActionPreference = 'Stop'
$queryProcessId = $PID
$runningTarget = %s
$vbsTargets = %s
$ps1Targets = %s
Get-CimInstance -ClassName Win32_Process |
    Where-Object {
        if ($_.ProcessId -eq $queryProcessId) { return $false }
        $name = if ($_.Name) { $_.Name.ToLowerInvariant() } else { '' }
        $exe = if ($_.ExecutablePath) { $_.ExecutablePath.ToLowerInvariant() } else { '' }
        $cmd = if ($_.CommandLine) { $_.CommandLine.ToLowerInvariant() } else { '' }
        if ($runningTarget -and $exe -eq $runningTarget) {
            return $true
        }
        if (($name -eq 'wscript.exe' -or $name -eq 'cscript.exe') -and $cmd) {
            foreach ($t in $vbsTargets) {
                if ($cmd.Contains($t)) { return $true }
            }
        }
        if (($name -eq 'powershell.exe' -or $name -eq 'pwsh.exe') -and $cmd) {
            $m = [regex]::Match($cmd, '(?:^|\s)(?:-f|-file)\s+(?:"([^"]+)"|(\S+))')
            if ($m.Success) {
                $scriptArg = if ($m.Groups[1].Success) { $m.Groups[1].Value } else { $m.Groups[2].Value }
                try { $scriptFull = [IO.Path]::GetFullPath($scriptArg).ToLowerInvariant() } catch { $scriptFull = $scriptArg }
                if ($ps1Targets -contains $scriptFull) { return $true }
            }
        }
        return $false
    } |
    ForEach-Object { $_.ProcessId }
`, runningExpr, formatArray(targets.VBSScripts), formatArray(targets.PS1Scripts))
}

func managedWindowsProcessIDs(targets windowsProcessTargets) ([]int, error) {
	if targets.RunningExe == "" && len(targets.VBSScripts) == 0 && len(targets.PS1Scripts) == 0 {
		return nil, nil
	}
	script := buildManagedWindowsProcessQueryScript(targets)
	out, err := runPowerShell(script)
	if err != nil {
		return nil, err
	}
	pidSet := make(map[int]struct{})
	for line := range strings.SplitSeq(out, "\n") {
		val := strings.TrimSpace(line)
		if val == "" {
			continue
		}
		pid, convErr := strconv.Atoi(val)
		if convErr != nil || pid <= 0 {
			continue
		}
		pidSet[pid] = struct{}{}
	}
	pids := make([]int, 0, len(pidSet))
	for pid := range pidSet {
		pids = append(pids, pid)
	}
	slices.Sort(pids)
	return pids, nil
}

func stopWindowsService(userHome string) error {
	info, err := queryWindowsTaskInfo()
	if err != nil {
		return err
	}
	return stopWindowsServiceWithInfo(userHome, info)
}

func stopWindowsServiceWithInfo(userHome string, info windowsTaskInfo) error {
	homeDir := resolveWindowsServiceHomeDir(userHome, info)
	targets := managedWindowsTargets(homeDir, info)

	initialPIDs, err := managedWindowsProcessIDs(targets)
	if err != nil {
		return err
	}
	// Request graceful daemon shutdown over local admin IPC before terminating via schtasks/taskkill
	// so in-flight sends drain, node.stopped flushes, and SQLite closes cleanly.
	if homeDir != "" && (len(initialPIDs) > 0 || info.Exists) {
		graceCtx, graceCancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		online, _ := ipc.CallAdmin(graceCtx, homeDir, "node.shutdown", nil, nil)
		graceCancel()
		if online {
			graceDeadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(graceDeadline) {
				pids, pidErr := managedWindowsProcessIDs(targets)
				if pidErr == nil && len(pids) == 0 {
					break
				}
				time.Sleep(windowsStopInterval)
			}
		}
	}
	if info.Exists {
		_, _ = runNativeCmd("schtasks", "/End", "/TN", windowsTaskFullName())
	}

	deadline := time.Now().Add(windowsStopTimeout)
	var lastPIDs []int
	var lastDetail string

	for attempt := 0; attempt < windowsStopAttempts; attempt++ {
		pids, pidErr := managedWindowsProcessIDs(targets)
		if pidErr != nil {
			return pidErr
		}
		lastPIDs = pids

		killSet := make(map[int]struct{}, len(pids)+len(initialPIDs))
		for _, pid := range pids {
			killSet[pid] = struct{}{}
		}
		if attempt == 0 {
			for _, pid := range initialPIDs {
				killSet[pid] = struct{}{}
			}
		}
		if len(killSet) > 0 {
			toKill := make([]int, 0, len(killSet))
			for pid := range killSet {
				toKill = append(toKill, pid)
			}
			slices.Sort(toKill)
			for _, pid := range toKill {
				_, _ = runNativeCmd("taskkill", "/PID", strconv.Itoa(pid), "/T", "/F")
			}
		}

		curInfo, qErr := queryWindowsTaskInfo()
		if qErr != nil {
			return qErr
		}
		active := false
		lastDetail = "task is absent"
		if curInfo.Exists {
			isActive, known := ParseWindowsTaskActive(curInfo.State)
			active = isActive
			if known {
				if isActive {
					lastDetail = "state=running"
				} else {
					lastDetail = "state=" + strings.ToLower(strings.TrimSpace(curInfo.State))
				}
			} else {
				lastDetail = "registered"
			}
		}
		if len(pids) == 0 && !active {
			return nil
		}
		if attempt >= 2 && time.Now().After(deadline) {
			break
		}
		time.Sleep(windowsStopInterval)
	}

	rem := make([]string, len(lastPIDs))
	for i, pid := range lastPIDs {
		rem[i] = strconv.Itoa(pid)
	}
	return fmt.Errorf("Windows native service did not stop: remaining_pids=%s detail=%s", strings.Join(rem, ","), lastDetail)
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

// MigrateLegacyDarwinService unloads and removes BCN-managed pre-rename macOS
// launchd plists (both earlier 0.4 LegacyLaunchdLabel and 0.3 LegacyV03LaunchdLabel)
// so a newly installed canonical service does not collide with an already-running legacy daemon.
// If unloading cannot be confirmed, the legacy plist is preserved and an error is returned.
func MigrateLegacyDarwinService(userHome string, runner func(name string, args ...string) (string, error)) (bool, error) {
	if runner == nil {
		runner = runNativeCmd
	}
	migratedAny := false
	for _, legacyLabel := range []string{LegacyLaunchdLabel, LegacyV03LaunchdLabel} {
		legacyPath := launchdPlistPath(userHome, legacyLabel)
		data, err := os.ReadFile(legacyPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return migratedAny, fmt.Errorf("read legacy macOS plist %s: %w", legacyPath, err)
		}
		isOwn := IsManagedContent(data)
		if !isOwn && legacyLabel == LegacyV03LaunchdLabel {
			// 0.3 plists did not include 0.4's ManagedMarker comment; match the canonical 0.3 label tag.
			isOwn = bytes.Contains(data, []byte("<string>"+LegacyV03LaunchdLabel+"</string>"))
		}
		if !isOwn {
			continue
		}
		target := launchdTargetFor(legacyLabel)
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
					return migratedAny, fmt.Errorf("unload legacy macOS service %s: %w (verify failed: %v)", legacyLabel, bootoutErr, perr)
				}
				return migratedAny, fmt.Errorf("verify legacy macOS service %s unload: %w", legacyLabel, perr)
			}
			if !time.Now().Before(deadline) {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		if !unloaded {
			if bootoutErr != nil {
				return migratedAny, fmt.Errorf("unload legacy macOS service %s: %w", legacyLabel, bootoutErr)
			}
			return migratedAny, fmt.Errorf("unload legacy macOS service %s: service is still loaded after bootout", legacyLabel)
		}
		if err := os.Remove(legacyPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return migratedAny, fmt.Errorf("remove legacy macOS plist %s: %w", legacyPath, err)
		}
		migratedAny = true
	}
	return migratedAny, nil
}

// Install writes the native user-service definition and registers it with the OS service manager.
func Install(spec Spec) (string, error) {
	if strings.TrimSpace(spec.HomeDir) == "" {
		return "", errors.New("service: HomeDir is required")
	}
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

	switch runtime.GOOS {
	case "darwin":
		cfgPath := ServiceConfigPath("darwin", userHome)
		wrapperPath := LaunchdWrapperPath(userHome)
		wrapperContent, err := RenderLaunchdWrapper()
		if err != nil {
			return "", err
		}
		plistContent, err := RenderLaunchdPlist(spec, wrapperPath)
		if err != nil {
			return "", err
		}
		if err := checkManagedOverwrite(wrapperPath, spec.Force); err != nil {
			return "", err
		}
		if err := checkManagedOverwrite(cfgPath, spec.Force); err != nil {
			return "", err
		}
		if _, err := MigrateLegacyDarwinService(userHome, runNativeCmd); err != nil {
			return "", err
		}
		if err := WriteManagedFile(wrapperPath, []byte(wrapperContent), 0o700, spec.Force); err != nil {
			return "", err
		}
		if err := WriteManagedFile(cfgPath, []byte(plistContent), 0o600, spec.Force); err != nil {
			return "", err
		}
		return cfgPath, nil

	case "linux":
		cfgPath := ServiceConfigPath("linux", userHome)
		unitContent, err := RenderSystemdUnit(spec)
		if err != nil {
			return "", err
		}
		if err := WriteManagedFile(cfgPath, []byte(unitContent), 0o600, spec.Force); err != nil {
			return "", err
		}
		if _, err := runNativeCmd("systemctl", "--user", "daemon-reload"); err != nil {
			return "", err
		}
		if _, err := runNativeCmd("systemctl", "--user", "enable", SystemdUnit); err != nil {
			return "", err
		}
		return cfgPath, nil

	case "windows":
		info, err := queryWindowsTaskInfo()
		if err != nil {
			return "", err
		}
		if !spec.Force && isWindowsTaskUnmanaged(info, os.ReadFile) {
			return "", fmt.Errorf("refusing to overwrite unmanaged scheduled task %s; pass --force to replace it", windowsTaskFullName())
		}
		currentUser, err := resolveWindowsUser()
		if err != nil {
			return "", err
		}
		xmlPath, ps1Path, vbsPath := WindowsServicePaths(spec.HomeDir)
		ps1Bytes, err := RenderWindowsWrapper(spec)
		if err != nil {
			return "", err
		}
		vbsBytes, err := RenderWindowsLauncher(ps1Path)
		if err != nil {
			return "", err
		}
		xmlBytes, err := RenderWindowsTask(spec, vbsPath, currentUser)
		if err != nil {
			return "", err
		}
		for _, p := range []string{ps1Path, vbsPath, xmlPath} {
			if err := checkManagedOverwrite(p, spec.Force); err != nil {
				return "", err
			}
		}
		if err := WriteManagedFile(ps1Path, ps1Bytes, 0o600, spec.Force); err != nil {
			return "", err
		}
		if err := WriteManagedFile(vbsPath, vbsBytes, 0o600, spec.Force); err != nil {
			return "", err
		}
		if err := WriteManagedFile(xmlPath, xmlBytes, 0o600, spec.Force); err != nil {
			return "", err
		}
		if _, err := runNativeCmd("schtasks", "/Create", "/TN", windowsTaskFullName(), "/XML", xmlPath, "/F"); err != nil {
			return "", err
		}
		// Clean up legacy 0.4 run-bcn.ps1 if managed.
		legacyPS1 := legacyWindowsScriptPath(spec.HomeDir)
		if raw, rerr := os.ReadFile(legacyPS1); rerr == nil && IsManagedContent(raw) {
			_ = os.Remove(legacyPS1)
		}
		return xmlPath, nil

	default:
		return "", fmt.Errorf("service: unsupported OS %s", runtime.GOOS)
	}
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
	switch runtime.GOOS {
	case "darwin":
		cfgPath := ServiceConfigPath("darwin", userHome)
		wrapperPath := LaunchdWrapperPath(userHome)
		var registeredHome string
		if raw, rerr := os.ReadFile(cfgPath); rerr == nil {
			registeredHome = ParseRegisteredHomeDir("darwin", string(raw))
		}
		if !force {
			if err := requireManagedFile(cfgPath); err != nil {
				return fmt.Errorf("%w; pass --force to remove it anyway", err)
			}
			if err := requireManagedFile(wrapperPath); err != nil {
				return fmt.Errorf("%w; pass --force to remove it anyway", err)
			}
		}
		_ = Stop()
		var errs []error
		removeIfPresent := func(p string) {
			if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
				errs = append(errs, fmt.Errorf("remove %s: %w", p, err))
			}
		}
		removeIfPresent(cfgPath)
		removeIfPresent(wrapperPath)
		if registeredHome != "" {
			removeIfPresent(filepath.Join(registeredHome, "runtime", "bcn.running"))
		}
		if _, err := MigrateLegacyDarwinService(userHome, runNativeCmd); err != nil {
			errs = append(errs, err)
		}
		return errors.Join(errs...)

	case "linux":
		cfgPath := ServiceConfigPath("linux", userHome)
		raw, rerr := os.ReadFile(cfgPath)
		if errors.Is(rerr, os.ErrNotExist) {
			return nil
		}
		if rerr != nil {
			return rerr
		}
		registeredHome := ParseRegisteredHomeDir("linux", string(raw))
		if !force {
			if err := requireManagedFile(cfgPath); err != nil {
				return fmt.Errorf("%w; pass --force to remove it anyway", err)
			}
		}
		var errs []error
		if _, err := runNativeCmd("systemctl", "--user", "disable", "--now", SystemdUnit); err != nil {
			errs = append(errs, fmt.Errorf("disable %s: %w", SystemdUnit, err))
		}
		if err := os.Remove(cfgPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, fmt.Errorf("remove %s: %w", cfgPath, err))
		}
		if registeredHome != "" {
			if err := os.Remove(filepath.Join(registeredHome, "runtime", "bcn.running")); err != nil && !errors.Is(err, os.ErrNotExist) {
				errs = append(errs, err)
			}
		}
		if _, err := runNativeCmd("systemctl", "--user", "daemon-reload"); err != nil {
			errs = append(errs, fmt.Errorf("systemd daemon-reload: %w", err))
		}
		return errors.Join(errs...)

	case "windows":
		info, err := queryWindowsTaskInfo()
		if err != nil {
			return err
		}
		homeDir := resolveWindowsServiceHomeDir(userHome, info)
		xmlPath, ps1Path, vbsPath := WindowsServicePaths(homeDir)
		legacyPS1 := legacyWindowsScriptPath(homeDir)
		if !force {
			if isWindowsTaskUnmanaged(info, os.ReadFile) {
				return fmt.Errorf("refusing to remove unmanaged scheduled task %s; pass --force to remove it anyway", windowsTaskFullName())
			}
			for _, p := range []string{xmlPath, vbsPath, ps1Path, legacyPS1} {
				if err := requireManagedFile(p); err != nil {
					return fmt.Errorf("%w; pass --force to remove it anyway", err)
				}
			}
		}
		if err := stopWindowsServiceWithInfo(userHome, info); err != nil {
			return err
		}
		var errs []error
		if info.Exists {
			if _, err := runNativeCmd("schtasks", "/Delete", "/TN", windowsTaskFullName(), "/F"); err != nil {
				errs = append(errs, err)
			}
		}
		for _, p := range []string{xmlPath, vbsPath, ps1Path, legacyPS1, filepath.Join(homeDir, "runtime", "bcn.running.exe")} {
			if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
				errs = append(errs, fmt.Errorf("remove %s: %w", p, err))
			}
		}
		if extraLegacy := ExtractLegacyWindowsScriptPath(info.Arguments); extraLegacy != "" && !strings.EqualFold(extraLegacy, legacyPS1) {
			if raw, rerr := os.ReadFile(extraLegacy); rerr == nil && (force || IsManagedContent(raw)) {
				if err := os.Remove(extraLegacy); err != nil && !errors.Is(err, os.ErrNotExist) {
					errs = append(errs, fmt.Errorf("remove %s: %w", extraLegacy, err))
				}
			}
		}
		return errors.Join(errs...)

	default:
		return fmt.Errorf("service: unsupported OS %s", runtime.GOOS)
	}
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
	switch runtime.GOOS {
	case "darwin":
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

	case "linux":
		cfgPath := ServiceConfigPath("linux", userHome)
		if _, err := os.Stat(cfgPath); errors.Is(err, os.ErrNotExist) {
			return ErrNotInstalled
		}
		// 0.3 parity (service.py:605-613, 850-862, F88): restart already-running service so new config/binary takes effect.
		_, err := runNativeCmd("systemctl", "--user", "restart", SystemdUnit)
		return err

	case "windows":
		info, err := queryWindowsTaskInfo()
		if err != nil {
			return err
		}
		if !info.Exists {
			return ErrNotInstalled
		}
		// 0.3 parity (service.py:609-611, 850-862, F88): stop before start so running instance restarts.
		if err := stopWindowsServiceWithInfo(userHome, info); err != nil {
			return err
		}
		_, err = runNativeCmd("schtasks", "/Run", "/TN", windowsTaskFullName())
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
		userHome, err := os.UserHomeDir()
		if err != nil {
			return err
		}
		return stopWindowsService(userHome)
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
		if err := Stop(); err != nil {
			return err
		}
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
	switch runtime.GOOS {
	case "darwin":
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

	case "linux":
		cfgPath := ServiceConfigPath("linux", userHome)
		raw, readErr := os.ReadFile(cfgPath)
		registered := readErr == nil
		st := Status{
			Platform:   runtime.GOOS,
			Registered: registered,
			ConfigPath: cfgPath,
		}
		if !registered {
			st.Detail = "unit file is absent"
			return st, nil
		}
		st.HomeDir = ParseRegisteredHomeDir("linux", string(raw))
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
		return st, nil

	case "windows":
		info, err := queryWindowsTaskInfo()
		if err != nil {
			return Status{}, err
		}
		homeDir := resolveWindowsServiceHomeDir(userHome, info)
		xmlPath, _, _ := WindowsServicePaths(homeDir)
		st := Status{
			Platform:   runtime.GOOS,
			Registered: info.Exists,
			ConfigPath: xmlPath,
		}
		if !info.Exists {
			st.Detail = "task is absent"
			return st, nil
		}
		st.HomeDir = homeDir
		st.Enabled = !strings.EqualFold(strings.TrimSpace(info.State), "disabled")
		active, known := ParseWindowsTaskActive(info.State)
		st.Active = active
		if known {
			if active {
				st.Detail = "state=running"
			} else if !st.Enabled {
				st.Detail = "state=disabled"
			} else {
				st.Detail = "state=ready"
			}
		} else {
			st.Detail = "registered"
		}
		return st, nil

	default:
		return Status{Platform: runtime.GOOS, Detail: "unsupported OS"}, nil
	}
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

// ParseWindowsTaskActive extracts running vs inactive state from `Get-ScheduledTask` state
// or `schtasks /Query /FO LIST` output.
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
	plistDataDirRe   = regexp.MustCompile(`(?s)<key>BCN_DATA_DIR</key>\s*<string>([^<]+)</string>`)
	plistWorkDirRe   = regexp.MustCompile(`(?s)<key>WorkingDirectory</key>\s*<string>([^<]+)</string>`)
	plistHomeRe      = regexp.MustCompile(`(?s)<key>BCN_HOME</key>\s*<string>([^<]+)</string>`)
	systemdHomeRe    = regexp.MustCompile(`(?m)^WorkingDirectory=(.+)$`)
	windowsXMLHomeRe = regexp.MustCompile(`(?s)<WorkingDirectory>([^<]+)</WorkingDirectory>`)
	psHomeVarRe      = regexp.MustCompile(`(?im)^\$homeDir\s*=\s*'((?:[^']|'')*)'`)
	psLegacyHomeRe   = regexp.MustCompile(`(?im)^\$env:BCN_HOME\s*=\s*'((?:[^']|'')*)'`)
)

// ParseRegisteredHomeDir extracts the recorded data directory path from a managed service config file.
func ParseRegisteredHomeDir(goos, content string) string {
	decoded := decodeServiceText([]byte(content))
	switch goos {
	case "darwin":
		if m := plistDataDirRe.FindStringSubmatch(decoded); len(m) == 2 {
			return xmlUnescape(strings.TrimSpace(m[1]))
		}
		if m := plistWorkDirRe.FindStringSubmatch(decoded); len(m) == 2 {
			return xmlUnescape(strings.TrimSpace(m[1]))
		}
		if m := plistHomeRe.FindStringSubmatch(decoded); len(m) == 2 {
			return xmlUnescape(strings.TrimSpace(m[1]))
		}
	case "linux":
		if m := systemdHomeRe.FindStringSubmatch(decoded); len(m) == 2 {
			return strings.ReplaceAll(strings.TrimSpace(m[1]), "%%", "%")
		}
	case "windows":
		if m := windowsXMLHomeRe.FindStringSubmatch(decoded); len(m) == 2 {
			return xmlUnescape(strings.TrimSpace(m[1]))
		}
		if m := psHomeVarRe.FindStringSubmatch(decoded); len(m) == 2 {
			return strings.ReplaceAll(strings.TrimSpace(m[1]), "''", "'")
		}
		if m := psLegacyHomeRe.FindStringSubmatch(decoded); len(m) == 2 {
			return strings.ReplaceAll(strings.TrimSpace(m[1]), "''", "'")
		}
	}
	return ""
}

func xmlEscape(s string) string {
	r := strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;", `"`, "&quot;", "'", "&apos;")
	return r.Replace(s)
}

func xmlEscapeText(s string) string {
	r := strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;")
	return r.Replace(s)
}

func xmlUnescape(s string) string {
	r := strings.NewReplacer("&apos;", "'", "&quot;", `"`, "&gt;", ">", "&lt;", "<", "&amp;", "&")
	return r.Replace(s)
}
