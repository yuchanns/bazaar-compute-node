//go:build windows

package systemservice

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestWindowsWrapperSupervisorRestartsFreshCopyOfReadOnlyExecutable(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "installed ${T} %Q '夜班'", ".bcn")
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	record := filepath.Join(root, "runs.log")
	exeDir := filepath.Join(root, "bin ${T}")
	if err := os.MkdirAll(exeDir, 0o755); err != nil {
		t.Fatal(err)
	}
	exePath := filepath.Join(exeDir, "bcn.exe")

	buildFake := func(release string) {
		t.Helper()
		srcDir := t.TempDir()
		src := fmt.Sprintf(`package main
import (
	"fmt"
	"os"
	"strings"
	"time"
)
func main() {
	f, err := os.OpenFile(%q, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err == nil {
		fmt.Fprintf(f, "%%s %%s home=%%s\n", %q, strings.Join(os.Args[1:], " "), os.Getenv("BCN_HOME"))
		f.Close()
	}
	time.Sleep(200 * time.Millisecond)
}
`, record, release)
		srcPath := filepath.Join(srcDir, "main.go")
		if err := os.WriteFile(srcPath, []byte(src), 0o600); err != nil {
			t.Fatal(err)
		}
		tmpExe := filepath.Join(srcDir, "bcn.exe")
		build := exec.Command("go", "build", "-o", tmpExe, srcPath)
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("go build fake bcn failed: %v\n%s", err, string(out))
		}
		_ = os.Chmod(exePath, 0o600)
		_ = os.Remove(exePath)
		data, err := os.ReadFile(tmpExe)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(exePath, data, 0o444); err != nil {
			t.Fatal(err)
		}
	}

	buildFake("0.4.0-rc.1")

	ctx := Context{
		Executable: exePath,
		DataDir:    dataDir,
		EnvFile:    filepath.Join(root, "missing.ps1"),
		LogPath:    filepath.Join(dataDir, "system-service.log"),
		User:       "runner",
	}
	wrapperBytes, err := RenderWindowsWrapper(ctx)
	if err != nil {
		t.Fatal(err)
	}
	wrapperPath := filepath.Join(dataDir, "bcn-system-service.ps1")
	if err := WriteManagedFile(wrapperPath, wrapperBytes, 0o600, false); err != nil {
		t.Fatal(err)
	}

	// Verify the rendered $arguments literal contains properly quoted run --home <dataDir>.
	re := regexp.MustCompile(`(?m)^\$arguments = '((?:[^']|'')*)'\r?$`)
	if !re.Match(wrapperBytes) {
		t.Fatalf("missing $arguments assignment in wrapper:\n%s", string(wrapperBytes))
	}

	cmd := exec.Command(
		"powershell.exe",
		"-NoProfile",
		"-NonInteractive",
		"-ExecutionPolicy", "Bypass",
		"-File", wrapperPath,
	)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = exec.Command("taskkill", "/PID", strconv.Itoa(cmd.Process.Pid), "/T", "/F").Run()
			_ = cmd.Wait()
		}
	})

	waitForRecord := func(substr string) {
		t.Helper()
		deadline := time.Now().Add(45 * time.Second)
		for time.Now().Before(deadline) {
			if data, err := os.ReadFile(record); err == nil && strings.Contains(string(data), substr) {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		data, _ := os.ReadFile(record)
		logData, _ := os.ReadFile(ctx.LogPath)
		t.Fatalf("timed out waiting for %q\nruns.log:\n%s\nsystem-service.log:\n%s", substr, string(data), string(logData))
	}

	waitForRecord("0.4.0-rc.1")
	buildFake("0.4.0-rc.2")
	waitForRecord("0.4.0-rc.2")

	runs, err := os.ReadFile(record)
	if err != nil {
		t.Fatal(err)
	}
	want := "run --home " + dataDir + " home=" + dataDir
	if !strings.Contains(string(runs), want) {
		t.Fatalf("runs.log missing %q:\n%s", want, string(runs))
	}
	if _, err := os.Stat(filepath.Join(dataDir, runningWindowsName)); err != nil {
		t.Fatalf("expected bcn.running.exe copy: %v", err)
	}
}
