package systemservice

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/xml"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	bcn "github.com/yuchanns/bazaar-compute-node"
)

func samplePOSIXContext() Context {
	root := "/tmp/bcn-test"
	dataDir := root + "/installed ${TEAM} %Q '夜班'/.bcn"
	return Context{
		Executable: root + "/tools bin/bcn",
		DataDir:    dataDir,
		EnvFile:    root + "/.config/bcn/runtime.env",
		LogPath:    dataDir + "/system-service.log",
		User:       "editor",
	}
}

func TestRenderSystemdUnit(t *testing.T) {
	ctx := samplePOSIXContext()
	unit, err := RenderSystemdUnit(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(unit, ManagedMarker) {
		t.Fatalf("missing managed marker in unit:\n%s", unit)
	}
	values := map[string]string{}
	for _, line := range strings.Split(unit, "\n") {
		line = strings.TrimRight(line, "\r")
		if k, v, ok := strings.Cut(line, "="); ok {
			values[k] = v
		}
	}
	execStart := values["ExecStart"]
	if !strings.HasPrefix(execStart, ":env ") {
		t.Fatalf("ExecStart = %q, want :env prefix to disable env expansion", execStart)
	}
	unescapedExec := strings.ReplaceAll(execStart, "%%", "%")
	for _, want := range []string{
		"BCN_HOME=" + ctx.DataDir,
		posixJoin(ctx.DataDir, supervisorScriptName),
		"--executable",
		ctx.Executable,
		"--home",
	} {
		if !strings.Contains(unescapedExec, want) {
			t.Fatalf("ExecStart %q missing %q", unescapedExec, want)
		}
	}
	if got := strings.ReplaceAll(values["WorkingDirectory"], "%%", "%"); got != ctx.DataDir {
		t.Fatalf("WorkingDirectory = %q, want %q", got, ctx.DataDir)
	}
	if got := strings.ReplaceAll(values["EnvironmentFile"], "%%", "%"); got != "-"+ctx.EnvFile {
		t.Fatalf("EnvironmentFile = %q, want %q", got, "-"+ctx.EnvFile)
	}
	if values["KillSignal"] != "SIGTERM" || values["TimeoutStopSec"] != "15" {
		t.Fatalf("unexpected stop policy: KillSignal=%q TimeoutStopSec=%q", values["KillSignal"], values["TimeoutStopSec"])
	}
}

func TestRenderLaunchdAgent(t *testing.T) {
	ctx := samplePOSIXContext()
	wrapper := "/tmp/bcn-test/LaunchAgents/bcn-run.sh"

	wrapperBody, err := RenderLaunchdWrapper()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(wrapperBody, ManagedMarker) || !strings.Contains(wrapperBody, `exec /bin/sh "$BCN_SUPERVISOR"`) {
		t.Fatalf("unexpected launchd wrapper:\n%s", wrapperBody)
	}

	plistBytes, err := RenderLaunchdPlist(ctx, wrapper)
	if err != nil {
		t.Fatal(err)
	}
	if !containsManagedMarker(plistBytes) {
		t.Fatalf("missing managed marker in plist:\n%s", string(plistBytes))
	}

	// Parse XML key/string values to verify XML escaping with special chars and CJK.
	dec := xml.NewDecoder(bytes.NewReader(plistBytes))
	top := map[string]string{}
	envVars := map[string]string{}
	var progArgs []string
	dictDepth := 0
	inEnv := false
	inArray := false
	var lastKey string
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("invalid plist XML: %v\n%s", err, string(plistBytes))
		}
		switch el := tok.(type) {
		case xml.StartElement:
			switch el.Name.Local {
			case "dict":
				dictDepth++
				if dictDepth == 2 && lastKey == "EnvironmentVariables" {
					inEnv = true
				}
			case "array":
				if dictDepth == 1 && lastKey == "ProgramArguments" {
					inArray = true
				}
			case "key":
				var k string
				if err := dec.DecodeElement(&k, &el); err != nil {
					t.Fatal(err)
				}
				lastKey = k
			case "string":
				var s string
				if err := dec.DecodeElement(&s, &el); err != nil {
					t.Fatal(err)
				}
				switch {
				case inArray:
					progArgs = append(progArgs, s)
				case inEnv:
					envVars[lastKey] = s
				case dictDepth == 1:
					top[lastKey] = s
				}
			}
		case xml.EndElement:
			switch el.Name.Local {
			case "dict":
				if inEnv && dictDepth == 2 {
					inEnv = false
				}
				dictDepth--
			case "array":
				inArray = false
			}
		}
	}

	if top["Label"] != LaunchdLabel {
		t.Fatalf("Label = %q, want %q", top["Label"], LaunchdLabel)
	}
	if top["Comment"] != ManagedMarker {
		t.Fatalf("Comment = %q, want %q", top["Comment"], ManagedMarker)
	}
	if top["WorkingDirectory"] != ctx.DataDir {
		t.Fatalf("WorkingDirectory = %q, want %q", top["WorkingDirectory"], ctx.DataDir)
	}
	if len(progArgs) != 1 || progArgs[0] != wrapper {
		t.Fatalf("ProgramArguments = %v, want [%q]", progArgs, wrapper)
	}
	if envVars["BCN_HOME"] != ctx.DataDir {
		t.Fatalf("BCN_HOME = %q, want %q", envVars["BCN_HOME"], ctx.DataDir)
	}
	if envVars["BCN_EXECUTABLE"] != ctx.Executable {
		t.Fatalf("BCN_EXECUTABLE = %q, want %q", envVars["BCN_EXECUTABLE"], ctx.Executable)
	}
	if envVars["BCN_SUPERVISOR"] != posixJoin(ctx.DataDir, supervisorScriptName) {
		t.Fatalf("BCN_SUPERVISOR = %q", envVars["BCN_SUPERVISOR"])
	}
}

func TestRenderWindowsArtifacts(t *testing.T) {
	ctx := Context{
		Executable: `C:\tools bin\bcn.exe`,
		DataDir:    `C:\Users\夜班\installed ${TEAM} %Q '夜班'\.bcn`,
		EnvFile:    `C:\Users\夜班\.config\bcn\runtime.ps1`,
		LogPath:    `C:\Users\夜班\installed ${TEAM} %Q '夜班'\.bcn\system-service.log`,
		User:       `WORKGROUP\editor`,
	}
	wrapperPath := ctx.DataDir + `\bcn-system-service.ps1`
	launcherPath := ctx.DataDir + `\bcn-system-service.vbs`

	wrapper, err := RenderWindowsWrapper(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(wrapper, []byte{0xEF, 0xBB, 0xBF}) {
		t.Fatal("windows wrapper missing UTF-8 BOM")
	}
	if !containsManagedMarker(wrapper) {
		t.Fatal("windows wrapper missing managed marker")
	}

	launcher, err := RenderWindowsLauncher(wrapperPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(launcher, []byte{0xFF, 0xFE}) {
		t.Fatal("windows launcher missing UTF-16LE BOM")
	}
	if !containsManagedMarker(launcher) {
		t.Fatal("windows launcher missing managed marker")
	}
	launcherText, ok := decodeUTF16(launcher[2:], binary.LittleEndian)
	if !ok || !strings.Contains(launcherText, wrapperPath) {
		t.Fatalf("windows launcher missing wrapper path:\n%s", launcherText)
	}

	task, err := RenderWindowsTask(ctx, launcherPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(task, []byte{0xFF, 0xFE}) {
		t.Fatal("windows task XML missing UTF-16LE BOM")
	}
	if !containsManagedMarker(task) {
		t.Fatal("windows task XML missing managed marker")
	}
	taskText, ok := decodeUTF16(task[2:], binary.LittleEndian)
	if !ok {
		t.Fatal("failed to decode UTF-16LE task XML")
	}
	// Strip <?xml encoding="utf-16"?> so Go's UTF-8 xml decoder parses the decoded string.
	_, body, found := strings.Cut(taskText, "?>")
	if !found {
		t.Fatalf("missing XML declaration:\n%s", taskText)
	}
	var parsed struct {
		RegistrationInfo struct {
			Author      string `xml:"Author"`
			Description string `xml:"Description"`
		} `xml:"RegistrationInfo"`
		Actions struct {
			Exec struct {
				Command          string `xml:"Command"`
				Arguments        string `xml:"Arguments"`
				WorkingDirectory string `xml:"WorkingDirectory"`
			} `xml:"Exec"`
		} `xml:"Actions"`
	}
	if err := xml.Unmarshal([]byte(body), &parsed); err != nil {
		t.Fatalf("invalid task XML: %v\n%s", err, body)
	}
	if parsed.RegistrationInfo.Author != ctx.User {
		t.Fatalf("Author = %q, want %q", parsed.RegistrationInfo.Author, ctx.User)
	}
	if parsed.RegistrationInfo.Description != ManagedMarker {
		t.Fatalf("Description = %q, want %q", parsed.RegistrationInfo.Description, ManagedMarker)
	}
	if parsed.Actions.Exec.Command != "wscript.exe" {
		t.Fatalf("Command = %q, want wscript.exe", parsed.Actions.Exec.Command)
	}
	if !strings.Contains(parsed.Actions.Exec.Arguments, launcherPath) {
		t.Fatalf("Arguments = %q, missing %q", parsed.Actions.Exec.Arguments, launcherPath)
	}
	if parsed.Actions.Exec.WorkingDirectory != ctx.DataDir {
		t.Fatalf("WorkingDirectory = %q, want %q", parsed.Actions.Exec.WorkingDirectory, ctx.DataDir)
	}
}

func TestQuoteWindowsArg(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"run", "run"},
		{"", `""`},
		{"two words", `"two words"`},
		{`C:\data dir\`, `"C:\data dir\\"`},
		{`{"token": "two words"}`, `"{\"token\": \"two words\"}"`},
		{`a\"b`, `a\\\"b`},
	}
	for _, tc := range cases {
		if got := quoteWindowsArg(tc.in); got != tc.want {
			t.Errorf("quoteWindowsArg(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestManagedFileGuards(t *testing.T) {
	root := t.TempDir()
	unit := filepath.Join(root, "systemd", "bcn.service")
	if err := WriteManagedFile(unit, []byte("# "+ManagedMarker+"\n[Unit]\n"), 0o600, false); err != nil {
		t.Fatal(err)
	}
	if err := WriteManagedFile(unit, []byte("# "+ManagedMarker+"\n[Service]\n"), 0o600, false); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(unit)
	if err != nil || !strings.Contains(string(data), "[Service]") {
		t.Fatalf("expected updated managed content, got %q err=%v", string(data), err)
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(unit)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("mode = %o, want 600", info.Mode().Perm())
		}
	}

	handwritten := filepath.Join(root, "systemd", "handwritten.service")
	if err := os.WriteFile(handwritten, []byte("[Unit]\nDescription=Written by hand\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := WriteManagedFile(handwritten, []byte("# "+ManagedMarker+"\n"), 0o600, false); err == nil || !strings.Contains(err.Error(), "refusing to overwrite unmanaged file") {
		t.Fatalf("expected overwrite refusal, got %v", err)
	}
	if err := RemoveManagedFile(handwritten); err == nil || !strings.Contains(err.Error(), "refusing to remove unmanaged file") {
		t.Fatalf("expected remove refusal, got %v", err)
	}
	if err := WriteManagedFile(handwritten, []byte("# "+ManagedMarker+"\n"), 0o600, true); err != nil {
		t.Fatalf("force overwrite failed: %v", err)
	}
	if err := RemoveManagedFile(handwritten); err != nil {
		t.Fatalf("removing force-replaced managed file failed: %v", err)
	}
	if _, err := os.Stat(handwritten); !os.IsNotExist(err) {
		t.Fatalf("expected handwritten file removed, stat err=%v", err)
	}

	// Non-file path must be rejected cleanly.
	dirPath := filepath.Join(root, "not-a-file")
	if err := os.Mkdir(dirPath, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := WriteManagedFile(dirPath, []byte("# "+ManagedMarker+"\n"), 0o600, true); err == nil {
		t.Fatal("expected error writing to directory path")
	}
	if err := RemoveManagedFile(dirPath); err == nil {
		t.Fatal("expected error removing directory path")
	}
}

func TestCheckEndpointConflictRejectsOccupiedEndpoint(t *testing.T) {
	base := ""
	if runtime.GOOS != "windows" {
		base = "/tmp"
	}
	home, err := os.MkdirTemp(base, "bcn-conf-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(home) })

	var ready atomic.Bool
	node, err := bcn.New(
		bcn.WithHome(home),
		bcn.WithRemote("system-service-readiness", func(_ context.Context, _ bcn.Request) (any, error) {
			return ready.Load(), nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- node.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		_ = node.Close()
		<-runDone
	})

	// Wait until the IPC endpoint responds with not-ready.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if Health(ctx, home) == "not-ready" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := Health(ctx, home); got != "not-ready" {
		t.Fatalf("health = %q, want not-ready", got)
	}

	inactive := NativeStatus{Installed: true, Enabled: boolPtr(true), Active: boolPtr(false)}
	if msg := checkEndpointConflict(ctx, inactive, home); !strings.Contains(msg, "already serving (not-ready)") {
		t.Fatalf("conflict while not-ready = %q, want occupied endpoint error", msg)
	}

	ready.Store(true)
	if msg := checkEndpointConflict(ctx, inactive, home); !strings.Contains(msg, "endpoint is healthy while the native service is inactive") {
		t.Fatalf("conflict while ready = %q, want healthy endpoint error", msg)
	}

	active := NativeStatus{Installed: true, Enabled: boolPtr(true), Active: boolPtr(true)}
	if msg := checkEndpointConflict(ctx, active, home); msg != "" {
		t.Fatalf("unexpected conflict when native service is active: %q", msg)
	}
}
