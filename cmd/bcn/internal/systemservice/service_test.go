package systemservice

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/xml"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	bcn "github.com/yuchanns/bazaar-compute-node"
)

func TestRenderPlatformArtifacts(t *testing.T) {
	posix := Context{
		Executable: "/tmp/bcn-test/tools bin/bcn",
		HomeDir:    "/tmp/bcn-test/installed ${TEAM} %Q '夜班'",
		DataDir:    "/tmp/bcn-test/installed ${TEAM} %Q '夜班'/.bcn",
		EnvFile:    "/tmp/bcn-test/.config/bcn/runtime.env",
		LogPath:    "/tmp/bcn-test/installed ${TEAM} %Q '夜班'/.bcn/system-service.log",
		User:       "editor",
	}

	unit, err := RenderSystemdUnit(posix)
	if err != nil {
		t.Fatal(err)
	}
	values := map[string]string{}
	var envLines []string
	for _, line := range strings.Split(unit, "\n") {
		line = strings.TrimRight(line, "\r")
		if k, v, ok := strings.Cut(line, "="); ok {
			unescaped := strings.ReplaceAll(v, "%%", "%")
			values[k] = unescaped
			if k == "Environment" {
				envLines = append(envLines, unescaped)
			}
		}
	}
	wantHomeEnv := `"BCN_HOME=` + posix.HomeDir + `"`
	wantHomeArg := `run --home "` + posix.HomeDir + `"`
	if !strings.Contains(unit, ManagedMarker) || !strings.HasPrefix(values["ExecStart"], ":env ") ||
		!strings.Contains(values["ExecStart"], wantHomeEnv) ||
		strings.Contains(values["ExecStart"], "BCN_HOME="+posix.DataDir) ||
		!strings.Contains(values["ExecStart"], "BCN_SYSTEM_SERVICE=1") ||
		!strings.Contains(values["ExecStart"], posix.Executable) ||
		!strings.Contains(values["ExecStart"], wantHomeArg) ||
		!strings.Contains(strings.Join(envLines, "\n"), wantHomeEnv) ||
		!strings.Contains(unit, "Environment=BCN_SYSTEM_SERVICE=1") ||
		values["Restart"] != "always" ||
		values["WorkingDirectory"] != posix.DataDir || values["EnvironmentFile"] != "-"+posix.EnvFile {
		t.Fatalf("unexpected systemd unit:\n%s", unit)
	}

	wrapper, err := RenderLaunchdWrapper()
	if err != nil || !strings.Contains(wrapper, ManagedMarker) ||
		!strings.Contains(wrapper, "export BCN_SYSTEM_SERVICE=1") ||
		!strings.Contains(wrapper, `exec "$BCN_EXECUTABLE" run --home "$BCN_HOME"`) {
		t.Fatalf("unexpected launchd wrapper: err=%v\n%s", err, wrapper)
	}
	plistBytes, err := RenderLaunchdPlist(posix, "/tmp/bcn-test/LaunchAgents/bcn-run.sh")
	plistText := strings.ReplaceAll(string(plistBytes), "\r\n", "\n")
	wantLaunchdHome := "<key>BCN_HOME</key>\n        <string>" + xmlEscape(posix.HomeDir) + "</string>"
	if err != nil || !containsManagedMarker(plistBytes) ||
		!strings.Contains(plistText, "<key>BCN_SYSTEM_SERVICE</key>") ||
		!strings.Contains(plistText, wantLaunchdHome) {
		t.Fatalf("unexpected launchd plist: err=%v\n%s", err, string(plistBytes))
	}
	if dir, ok := parsePlistWorkingDirectory(plistBytes); !ok || dir != posix.DataDir {
		t.Fatalf("parsePlistWorkingDirectory = (%q, %v), want %q", dir, ok, posix.DataDir)
	}

	win := Context{
		Executable: `C:\tools bin\bcn.exe`,
		HomeDir:    `C:\Users\夜班\installed ${TEAM} %Q '夜班'`,
		DataDir:    `C:\Users\夜班\installed ${TEAM} %Q '夜班'\.bcn`,
		EnvFile:    `C:\Users\夜班\.config\bcn\runtime.ps1`,
		LogPath:    `C:\Users\夜班\installed ${TEAM} %Q '夜班'\.bcn\system-service.log`,
		User:       `WORKGROUP\editor`,
	}
	ps1, err := RenderWindowsWrapper(win)
	wantWinArgs := `$arguments = ` + powershellLiteral(windowsCommandLine([]string{"run", "--home", win.HomeDir}))
	wantWinHome := `$env:BCN_HOME = ` + powershellLiteral(win.HomeDir)
	if err != nil || !bytes.HasPrefix(ps1, []byte{0xEF, 0xBB, 0xBF}) || !containsManagedMarker(ps1) ||
		!bytes.Contains(ps1, []byte(wantWinArgs)) || !bytes.Contains(ps1, []byte(wantWinHome)) {
		t.Fatalf("unexpected windows wrapper: err=%v\n%s", err, string(ps1))
	}
	vbs, err := RenderWindowsLauncher(win.DataDir + `\bcn-system-service.ps1`)
	if err != nil || !bytes.HasPrefix(vbs, []byte{0xFF, 0xFE}) || !containsManagedMarker(vbs) {
		t.Fatalf("unexpected windows launcher: err=%v", err)
	}
	taskBytes, err := RenderWindowsTask(win, win.DataDir+`\bcn-system-service.vbs`)
	if err != nil || !bytes.HasPrefix(taskBytes, []byte{0xFF, 0xFE}) || !containsManagedMarker(taskBytes) {
		t.Fatalf("unexpected windows task: err=%v", err)
	}
	taskText, ok := decodeUTF16(taskBytes[2:], binary.LittleEndian)
	_, body, hasDecl := strings.Cut(taskText, "?>")
	var parsed struct {
		RegistrationInfo struct {
			Author      string `xml:"Author"`
			Description string `xml:"Description"`
		} `xml:"RegistrationInfo"`
		Actions struct {
			Exec struct {
				Arguments        string `xml:"Arguments"`
				WorkingDirectory string `xml:"WorkingDirectory"`
			} `xml:"Exec"`
		} `xml:"Actions"`
	}
	if !ok || !hasDecl || xml.Unmarshal([]byte(body), &parsed) != nil ||
		parsed.RegistrationInfo.Author != win.User ||
		parsed.RegistrationInfo.Description != ManagedMarker ||
		parsed.Actions.Exec.WorkingDirectory != win.DataDir ||
		!strings.Contains(parsed.Actions.Exec.Arguments, win.DataDir+`\bcn-system-service.vbs`) {
		t.Fatalf("unexpected parsed windows task: %+v", parsed)
	}

	for in, want := range map[string]string{
		"":                       `""`,
		"two words":              `"two words"`,
		`E:\`:                    `E:\`,
		`C:\data dir\`:           `"C:\data dir\\"`,
		`{"token": "two words"}`: `"{\"token\": \"two words\"}"`,
	} {
		if got := quoteWindowsArg(in); got != want {
			t.Errorf("quoteWindowsArg(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestManagedFileGuards(t *testing.T) {
	root := t.TempDir()
	managed := filepath.Join(root, "bcn.service")
	if err := WriteManagedFile(managed, []byte("# "+ManagedMarker+"\n[Unit]\n"), 0o600, false); err != nil {
		t.Fatal(err)
	}
	if err := WriteManagedFile(managed, []byte("# "+ManagedMarker+"\n[Service]\n"), 0o600, false); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" {
		if info, err := os.Stat(managed); err != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("managed mode = %v err=%v, want 0600", info, err)
		}
	}

	unmanaged := filepath.Join(root, "handwritten.service")
	if err := os.WriteFile(unmanaged, []byte("[Unit]\nDescription=Custom\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := WriteManagedFile(unmanaged, []byte("# "+ManagedMarker+"\n"), 0o600, false); err == nil {
		t.Fatal("expected refusal overwriting unmanaged file")
	}
	if err := RemoveManagedFile(unmanaged); err == nil {
		t.Fatal("expected refusal removing unmanaged file")
	}
	if err := WriteManagedFile(unmanaged, []byte("# "+ManagedMarker+"\n"), 0o600, true); err != nil {
		t.Fatalf("force overwrite failed: %v", err)
	}
	if err := RemoveManagedFile(unmanaged); err != nil {
		t.Fatalf("remove after force failed: %v", err)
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

	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if Health(ctx, home) == "not-ready" {
			break
		}
	}
	inactive := NativeStatus{Installed: true, Enabled: boolPtr(true), Active: boolPtr(false)}
	if msg := checkEndpointConflict(ctx, inactive, home); !strings.Contains(msg, "already serving (not-ready)") {
		t.Fatalf("conflict while not-ready = %q", msg)
	}
	ready.Store(true)
	if msg := checkEndpointConflict(ctx, inactive, home); !strings.Contains(msg, "endpoint is healthy") {
		t.Fatalf("conflict while ready = %q", msg)
	}
	active := NativeStatus{Installed: true, Enabled: boolPtr(true), Active: boolPtr(true)}
	if msg := checkEndpointConflict(ctx, active, home); msg != "" {
		t.Fatalf("unexpected conflict when active: %q", msg)
	}
}
