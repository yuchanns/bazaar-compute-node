package systemservice

import (
	"bytes"
	"embed"
	"encoding/binary"
	"encoding/xml"
	"errors"
	"io"
	"path/filepath"
	"strings"
	"text/template"
	"unicode/utf16"
)

//go:embed resources/*
var resourceFS embed.FS

var templates = template.Must(
	template.New("").
		Funcs(template.FuncMap{
			"xml": xmlEscape,
		}).
		ParseFS(resourceFS, "resources/*"),
)

func xmlEscape(s string) string {
	var buf bytes.Buffer
	_ = xml.EscapeText(&buf, []byte(s))
	return buf.String()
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

func powershellLiteral(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

func vbsLiteral(value string) string {
	return `"` + strings.ReplaceAll(value, `"`, `""`) + `"`
}

// quoteWindowsArg quotes one argument using Windows CommandLineToArgvW rules,
// matching Python's subprocess.list2cmdline.
func quoteWindowsArg(arg string) string {
	if arg == "" {
		return `""`
	}
	needQuote := strings.ContainsAny(arg, " \t")
	var buf strings.Builder
	if needQuote {
		buf.WriteByte('"')
	}
	backslashes := 0
	for i := 0; i < len(arg); i++ {
		switch arg[i] {
		case '\\':
			backslashes++
		case '"':
			for range backslashes*2 + 1 {
				buf.WriteByte('\\')
			}
			buf.WriteByte('"')
			backslashes = 0
		default:
			for range backslashes {
				buf.WriteByte('\\')
			}
			buf.WriteByte(arg[i])
			backslashes = 0
		}
	}
	if needQuote {
		for range backslashes * 2 {
			buf.WriteByte('\\')
		}
		buf.WriteByte('"')
	} else {
		for range backslashes {
			buf.WriteByte('\\')
		}
	}
	return buf.String()
}

func windowsCommandLine(args []string) string {
	quoted := make([]string, len(args))
	for i, arg := range args {
		quoted[i] = quoteWindowsArg(arg)
	}
	return strings.Join(quoted, " ")
}

func encodeUTF8BOM(s string) []byte {
	out := make([]byte, 3+len(s))
	out[0], out[1], out[2] = 0xEF, 0xBB, 0xBF
	copy(out[3:], s)
	return out
}

func encodeUTF16LEBOM(s string) []byte {
	units := utf16.Encode([]rune(s))
	out := make([]byte, 2+len(units)*2)
	out[0], out[1] = 0xFF, 0xFE
	for i, u := range units {
		binary.LittleEndian.PutUint16(out[2+i*2:], u)
	}
	return out
}

func decodeUTF16(content []byte, order binary.ByteOrder) (string, bool) {
	if len(content) < 2 || len(content)%2 != 0 {
		return "", false
	}
	units := make([]uint16, len(content)/2)
	for i := range units {
		units[i] = order.Uint16(content[i*2:])
	}
	return string(utf16.Decode(units)), true
}

func containsManagedMarker(content []byte) bool {
	if bytes.Contains(content, []byte(ManagedMarker)) {
		return true
	}
	if len(content) >= 2 && content[0] == 0xFF && content[1] == 0xFE {
		if s, ok := decodeUTF16(content[2:], binary.LittleEndian); ok && strings.Contains(s, ManagedMarker) {
			return true
		}
	}
	if len(content) >= 2 && content[0] == 0xFE && content[1] == 0xFF {
		if s, ok := decodeUTF16(content[2:], binary.BigEndian); ok && strings.Contains(s, ManagedMarker) {
			return true
		}
	}
	if s, ok := decodeUTF16(content, binary.LittleEndian); ok && strings.Contains(s, ManagedMarker) {
		return true
	}
	if s, ok := decodeUTF16(content, binary.BigEndian); ok && strings.Contains(s, ManagedMarker) {
		return true
	}
	return false
}

func requireExecutable(ctx Context) (string, error) {
	if ctx.Executable == "" {
		return "", errors.New("the bcn executable is required to render a service")
	}
	return ctx.Executable, nil
}

func renderTemplate(name string, data any) (string, error) {
	var buf bytes.Buffer
	if err := templates.ExecuteTemplate(&buf, name, data); err != nil {
		return "", err
	}
	return buf.String(), nil
}

// RenderSupervisorScript returns the POSIX shell supervisor that copies bcn to
// bcn.running and restarts it 1 second after exit.
func RenderSupervisorScript() (string, error) {
	return renderTemplate("supervisor.sh", struct {
		ManagedMarker string
	}{
		ManagedMarker: ManagedMarker,
	})
}

func posixJoin(dir, name string) string {
	return strings.TrimRight(dir, "/") + "/" + name
}

// RenderSystemdUnit renders the Linux systemd user unit for ctx.
func RenderSystemdUnit(ctx Context) (string, error) {
	exe, err := requireExecutable(ctx)
	if err != nil {
		return "", err
	}
	return renderTemplate("systemd.service", struct {
		ManagedMarker   string
		Executable      string
		SupervisorPath  string
		HomeArg         string
		DataDir         string
		HomeEnvironment string
		EnvironmentFile string
	}{
		ManagedMarker:   ManagedMarker,
		Executable:      systemdQuote(exe, true),
		SupervisorPath:  systemdQuote(posixJoin(ctx.DataDir, supervisorScriptName), true),
		HomeArg:         systemdQuote(ctx.DataDir, true),
		DataDir:         systemdQuote(ctx.DataDir, false),
		HomeEnvironment: systemdQuote("BCN_HOME="+ctx.DataDir, true),
		EnvironmentFile: systemdQuote(ctx.EnvFile, false),
	})
}

// RenderLaunchdWrapper renders the macOS launchd shell wrapper.
func RenderLaunchdWrapper() (string, error) {
	return renderTemplate("launchd.sh", struct {
		ManagedMarker string
	}{
		ManagedMarker: ManagedMarker,
	})
}

// RenderLaunchdPlist renders the macOS launchd plist pointing at wrapperPath.
func RenderLaunchdPlist(ctx Context, wrapperPath string) ([]byte, error) {
	exe, err := requireExecutable(ctx)
	if err != nil {
		return nil, err
	}
	rendered, err := renderTemplate("launchd.plist", struct {
		Label           string
		ManagedMarker   string
		WrapperPath     string
		DataDir         string
		HomeDir         string
		EnvironmentFile string
		Executable      string
		SupervisorPath  string
		LogPath         string
	}{
		Label:           LaunchdLabel,
		ManagedMarker:   ManagedMarker,
		WrapperPath:     wrapperPath,
		DataDir:         ctx.DataDir,
		HomeDir:         ctx.DataDir,
		EnvironmentFile: ctx.EnvFile,
		Executable:      exe,
		SupervisorPath:  posixJoin(ctx.DataDir, supervisorScriptName),
		LogPath:         ctx.LogPath,
	})
	if err != nil {
		return nil, err
	}
	return []byte(rendered), nil
}

// RenderWindowsWrapper renders the UTF-8 BOM PowerShell supervisor wrapper.
func RenderWindowsWrapper(ctx Context) ([]byte, error) {
	exe, err := requireExecutable(ctx)
	if err != nil {
		return nil, err
	}
	runningPath := strings.TrimRight(ctx.DataDir, `\`) + `\` + runningWindowsName
	if !strings.Contains(ctx.DataDir, `\`) && strings.Contains(ctx.DataDir, "/") {
		runningPath = filepath.Join(ctx.DataDir, runningWindowsName)
	}
	args := windowsCommandLine([]string{"run", "--home", ctx.DataDir})
	rendered, err := renderTemplate("windows.ps1", struct {
		ManagedMarker     string
		Executable        string
		RunningPath       string
		Arguments         string
		HomeDir           string
		EnvironmentScript string
		LogPath           string
	}{
		ManagedMarker:     ManagedMarker,
		Executable:        powershellLiteral(exe),
		RunningPath:       powershellLiteral(runningPath),
		Arguments:         powershellLiteral(args),
		HomeDir:           powershellLiteral(ctx.DataDir),
		EnvironmentScript: powershellLiteral(ctx.EnvFile),
		LogPath:           powershellLiteral(ctx.LogPath),
	})
	if err != nil {
		return nil, err
	}
	return encodeUTF8BOM(rendered), nil
}

// RenderWindowsLauncher renders the UTF-16LE BOM VBS launcher for wrapperPath.
func RenderWindowsLauncher(wrapperPath string) ([]byte, error) {
	cmd := vbsLiteral(
		`powershell.exe -NoProfile -NonInteractive -WindowStyle Hidden ` +
			`-ExecutionPolicy Bypass -File "` + wrapperPath + `"`,
	)
	rendered, err := renderTemplate("windows.vbs", struct {
		ManagedMarker string
		Command       string
	}{
		ManagedMarker: ManagedMarker,
		Command:       cmd,
	})
	if err != nil {
		return nil, err
	}
	return encodeUTF16LEBOM(rendered), nil
}

// RenderWindowsTask renders the UTF-16LE BOM Windows Task Scheduler XML.
func RenderWindowsTask(ctx Context, launcherPath string) ([]byte, error) {
	rendered, err := renderTemplate("windows.xml", struct {
		User          string
		ManagedMarker string
		Arguments     string
		DataDir       string
	}{
		User:          ctx.User,
		ManagedMarker: ManagedMarker,
		Arguments:     `//B //Nologo "` + launcherPath + `"`,
		DataDir:       ctx.DataDir,
	})
	if err != nil {
		return nil, err
	}
	return encodeUTF16LEBOM(rendered), nil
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
