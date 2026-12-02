//go:build !windows

package systemservice

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestSupervisorRestartsFreshCopyOfReadOnlyExecutable(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "${T} %Q '夜班'", ".bcn")
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	script, err := RenderSupervisorScript()
	if err != nil {
		t.Fatal(err)
	}
	supervisorPath := filepath.Join(dataDir, supervisorScriptName)
	if err := os.WriteFile(supervisorPath, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}

	record := filepath.Join(root, "runs.log")
	exeDir := filepath.Join(root, "bin ${T}")
	if err := os.MkdirAll(exeDir, 0o755); err != nil {
		t.Fatal(err)
	}
	exePath := filepath.Join(exeDir, "bcn")

	installRelease := func(release string) {
		t.Helper()
		_ = os.Remove(exePath)
		body := fmt.Sprintf("#!/bin/sh\nprintf '%%s %%s\\n' %q \"$*\" >> %q\nsleep 0.2\n", release, record)
		if err := os.WriteFile(exePath, []byte(body), 0o555); err != nil {
			t.Fatal(err)
		}
	}

	installRelease("0.4.0-rc.1")
	cmd := exec.Command("/bin/sh", supervisorPath, "--executable", exePath, "--home", dataDir)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	waitDone := make(chan error, 1)
	go func() {
		waitDone <- cmd.Wait()
	}()
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Signal(syscall.SIGKILL)
		}
	})

	waitForRecord := func(substr string) {
		t.Helper()
		deadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(deadline) {
			if data, err := os.ReadFile(record); err == nil && strings.Contains(string(data), substr) {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		data, _ := os.ReadFile(record)
		t.Fatalf("timed out waiting for %q in runs.log:\n%s", substr, string(data))
	}

	waitForRecord("0.4.0-rc.1")
	installRelease("0.4.0-rc.2")
	waitForRecord("0.4.0-rc.2")

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-waitDone:
		if err != nil {
			t.Fatalf("supervisor exited with error after SIGTERM: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("supervisor did not exit after SIGTERM")
	}

	runs, err := os.ReadFile(record)
	if err != nil {
		t.Fatal(err)
	}
	wantArgs := "run --home " + dataDir
	if !strings.Contains(string(runs), wantArgs) {
		t.Fatalf("runs.log missing %q:\n%s", wantArgs, string(runs))
	}
	runningCopy, err := os.ReadFile(filepath.Join(dataDir, runningUnixName))
	if err != nil || !strings.HasPrefix(string(runningCopy), "#!/bin/sh") {
		t.Fatalf("expected bcn.running copy, err=%v", err)
	}
}
