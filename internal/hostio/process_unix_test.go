//go:build !windows

package hostio

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/shirou/gopsutil/v4/process"
)

func waitPIDDead(t *testing.T, pid int32, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		p, err := process.NewProcess(pid)
		if err != nil {
			return
		}
		running, err := p.IsRunning()
		if err != nil || !running {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("process %d is still alive after %v", pid, timeout)
}

func waitPIDFile(t *testing.T, path string, timeout time.Duration) int32 {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		raw, err := os.ReadFile(path)
		if err == nil {
			text := strings.TrimSpace(string(raw))
			if text != "" {
				pid, convErr := strconv.Atoi(text)
				if convErr == nil && pid > 0 {
					return int32(pid)
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for pid file %s", path)
	return 0
}

// startDetachedChildScript launches a child process in a brand-new session/PGID
// using python3 (available on both Linux and macOS CI runners) so it detaches
// from the root's process group just like Claude Code's background Bash tasks.
func detachedSpawnScript(pidFile string, scrubEnv bool, exitAfterSpawn bool) string {
	envExpr := "None"
	if scrubEnv {
		envExpr = `{"PATH": os.environ.get("PATH", "")}`
	}
	waitBlock := "sys.stdin.read()\n"
	if exitAfterSpawn {
		waitBlock = ""
	}
	return fmt.Sprintf(`
import os, subprocess, sys
p = subprocess.Popen(
    [sys.executable, "-c", "import time; time.sleep(60)"],
    start_new_session=True,
    stdin=subprocess.DEVNULL,
    stdout=subprocess.DEVNULL,
    stderr=subprocess.DEVNULL,
    env=%s,
)
with open(%q, "w") as f:
    f.write(str(p.pid) + "\n")
    f.flush()
%s`, envExpr, pidFile, waitBlock)
}

func TestUnixTreeTerminateKillsDetachedDescendants(t *testing.T) {
	py, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not available")
	}

	t.Run("forced_kill", func(t *testing.T) {
		pidFile := filepath.Join(t.TempDir(), "child.pid")
		cmd := exec.Command(py, "-c", detachedSpawnScript(pidFile, false, false))
		cmd.Env = os.Environ()
		stdin, err := cmd.StdinPipe()
		if err != nil {
			t.Fatalf("stdin pipe: %v", err)
		}
		defer stdin.Close()
		group(cmd)
		if err := cmd.Start(); err != nil {
			t.Fatalf("start: %v", err)
		}
		tr, err := adopt(cmd)
		if err != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatalf("adopt: %v", err)
		}

		detachedPID := waitPIDFile(t, pidFile, 5*time.Second)
		started := time.Now()
		tr.terminate(false)
		_ = cmd.Wait()
		tr.terminate(true)
		t.Logf("forced_kill cleanup elapsed=%v", time.Since(started))
		waitPIDDead(t, detachedPID, 3*time.Second)
	})

	t.Run("close_stdin_with_scrubbed_env_detached_child", func(t *testing.T) {
		pidFile := filepath.Join(t.TempDir(), "child.pid")
		cmd := exec.Command(py, "-c", detachedSpawnScript(pidFile, true, false))
		cmd.Env = os.Environ()
		stdin, err := cmd.StdinPipe()
		if err != nil {
			t.Fatalf("stdin pipe: %v", err)
		}
		group(cmd)
		if err := cmd.Start(); err != nil {
			_ = stdin.Close()
			t.Fatalf("start: %v", err)
		}
		tr, err := adopt(cmd)
		if err != nil {
			_ = stdin.Close()
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatalf("adopt: %v", err)
		}

		detachedPID := waitPIDFile(t, pidFile, 5*time.Second)
		started := time.Now()
		tr.snapshot()
		_ = stdin.Close()
		if err := cmd.Wait(); err != nil {
			t.Fatalf("root did not exit cleanly on stdin EOF: %v", err)
		}
		tr.terminate(true)
		t.Logf("close_stdin cleanup elapsed=%v", time.Since(started))
		waitPIDDead(t, detachedPID, 3*time.Second)
	})

	t.Run("self_exit_kills_detached_child", func(t *testing.T) {
		pidFile := filepath.Join(t.TempDir(), "child.pid")
		cmd := exec.Command(py, "-c", detachedSpawnScript(pidFile, false, true))
		cmd.Env = os.Environ()
		group(cmd)
		if err := cmd.Start(); err != nil {
			t.Fatalf("start: %v", err)
		}
		tr, err := adopt(cmd)
		if err != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatalf("adopt: %v", err)
		}

		if err := cmd.Wait(); err != nil {
			t.Fatalf("root self-exit failed: %v", err)
		}
		detachedPID := waitPIDFile(t, pidFile, 5*time.Second)
		started := time.Now()
		tr.terminate(true)
		t.Logf("self_exit cleanup elapsed=%v", time.Since(started))
		waitPIDDead(t, detachedPID, 3*time.Second)
	})

	t.Run("mismatched_root_create_time_does_not_touch_unrelated_process", func(t *testing.T) {
		pidFile := filepath.Join(t.TempDir(), "unrelated-child.pid")
		cmd := exec.Command(py, "-c", detachedSpawnScript(pidFile, true, false))
		cmd.Env = os.Environ()
		stdin, err := cmd.StdinPipe()
		if err != nil {
			t.Fatalf("stdin pipe: %v", err)
		}
		group(cmd)
		if err := cmd.Start(); err != nil {
			_ = stdin.Close()
			t.Fatalf("start: %v", err)
		}
		realTree, err := adopt(cmd)
		if err != nil {
			_ = stdin.Close()
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatalf("adopt: %v", err)
		}
		defer func() {
			realTree.terminate(false)
			_ = stdin.Close()
			_ = cmd.Wait()
			realTree.terminate(true)
		}()

		childPID := waitPIDFile(t, pidFile, 5*time.Second)
		stale := &tree{
			pgid:     cmd.Process.Pid,
			rootCT:   realTree.rootCT - 1000, // simulates recycled PID with different start time
			captured: make(map[int32]int64),
		}
		stale.snapshot()
		if len(stale.captured) != 0 {
			t.Fatalf("stale tree captured unrelated children: %v", stale.captured)
		}
		stale.terminate(false)
		stale.terminate(true)

		// Both the unrelated root and its child must still be alive.
		for _, pid := range []int32{int32(cmd.Process.Pid), childPID} {
			p, err := process.NewProcess(pid)
			if err != nil {
				t.Fatalf("unrelated process %d disappeared: %v", pid, err)
			}
			running, err := p.IsRunning()
			if err != nil || !running {
				t.Fatalf("unrelated process %d stopped: running=%v err=%v", pid, running, err)
			}
		}
	})
}
