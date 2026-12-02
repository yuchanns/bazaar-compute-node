package logging

import (
	"encoding/json/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// logDir is a temporary directory for a test's logs. phuslu finishes a rotation in a
// goroutine of its own that keeps working in the directory after the test returns,
// so removing it is retried until that goroutine is done.
func logDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "bcnlog")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		deadline := time.Now().Add(5 * time.Second)
		for {
			err := os.RemoveAll(dir)
			if err == nil {
				return
			}
			if time.Now().After(deadline) {
				t.Errorf("removing %s: %v", dir, err)
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	})
	return dir
}

// lines reads every file phuslu wrote for path: <name>.<timestamp><ext>.
func lines(t *testing.T, path string) []string {
	t.Helper()
	ext := filepath.Ext(path)
	files, _ := filepath.Glob(strings.TrimSuffix(path, ext) + ".*" + ext)
	var all []string
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if text := strings.TrimSpace(string(data)); text != "" {
			all = append(all, strings.Split(text, "\n")...)
		}
	}
	return all
}

func TestLevelsGoToTheirPaths(t *testing.T) {
	dir := logDir(t)
	logger, closeLog, err := New(Config{
		Level: "info",
		Path:  filepath.Join(dir, "bcn.log"),
		Paths: map[string]string{"error": filepath.Join(dir, "error.log")},
	})
	if err != nil {
		t.Fatal(err)
	}
	logger.Debug("hidden")
	logger.Info("started", "publisher", "probe")
	logger.Error("broken")
	if err := closeLog(); err != nil {
		t.Fatal(err)
	}

	main := lines(t, filepath.Join(dir, "bcn.log"))
	if len(main) != 2 {
		t.Fatalf("bcn.log = %q", main)
	}
	var rec map[string]any
	if err := json.Unmarshal([]byte(main[0]), &rec); err != nil {
		t.Fatal(err)
	}
	if rec["message"] != "started" || rec["level"] != "info" || rec["publisher"] != "probe" || rec["caller"] == nil {
		t.Fatalf("record %v", rec)
	}
	if errs := lines(t, filepath.Join(dir, "error.log")); len(errs) != 1 || !strings.Contains(errs[0], `"message":"broken"`) {
		t.Fatalf("error.log = %q", errs)
	}
}

func TestTextFormat(t *testing.T) {
	path := filepath.Join(logDir(t), "bcn.log")
	logger, closeLog, err := New(Config{Path: path, Format: "text", Level: "warning"})
	if err != nil {
		t.Fatal(err)
	}
	logger.Info("hidden")
	logger.Warn("slow", "elapsed", 3)
	if err := closeLog(); err != nil {
		t.Fatal(err)
	}
	got := lines(t, path)
	if len(got) != 1 || !strings.Contains(got[0], " WRN ") || !strings.Contains(got[0], "slow") || !strings.Contains(got[0], "elapsed=3") {
		t.Fatalf("lines %q", got)
	}
}

func backups(t *testing.T, dir string) []string {
	t.Helper()
	names, _ := filepath.Glob(filepath.Join(dir, "bcn.*.log"))
	return names
}

func TestRotatesBySize(t *testing.T) {
	dir := logDir(t)
	logger, closeLog, err := New(Config{Path: filepath.Join(dir, "bcn.log"), MaxSize: 200})
	if err != nil {
		t.Fatal(err)
	}
	for range 4 {
		logger.Info(strings.Repeat("x", 120))
	}
	if err := closeLog(); err != nil {
		t.Fatal(err)
	}
	if n := len(backups(t, dir)); n < 2 {
		t.Fatalf("%d log files after exceeding max_size", n)
	}
}

func TestRotatesAfterMidnight(t *testing.T) {
	dir := logDir(t)
	f, err := openDaily(filepath.Join(dir, "bcn.log"), 7, 20<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Write([]byte("before\n")); err != nil {
		t.Fatal(err)
	}
	before := len(backups(t, dir))
	f.next.Store(time.Now().Add(-time.Second).UnixNano())
	time.Sleep(time.Millisecond)
	if _, err := f.Write([]byte("after\n")); err != nil {
		t.Fatal(err)
	}
	if after := len(backups(t, dir)); after != before+1 {
		t.Fatalf("log files %d -> %d across midnight", before, after)
	}
	if f.next.Load() <= time.Now().UnixNano() {
		t.Fatal("next midnight was not moved forward")
	}
}

func TestRetentionDropsOldBackups(t *testing.T) {
	dir := logDir(t)
	old := filepath.Join(dir, "bcn.2026-01-01T00-00-00.000000000.log")
	recent := filepath.Join(dir, "bcn.2026-01-02T00-00-00.000000000.log")
	other := filepath.Join(dir, "service.err.log")
	for _, p := range []string{old, recent, other} {
		if err := os.WriteFile(p, nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	long := time.Now().AddDate(0, 0, -10)
	_ = os.Chtimes(old, long, long)
	_, closeLog, err := New(Config{Path: filepath.Join(dir, "bcn.log"), RetentionDays: 3})
	if err != nil {
		t.Fatal(err)
	}
	if err := closeLog(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		if _, err := os.Stat(old); os.IsNotExist(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("backup older than retention was kept")
		}
		time.Sleep(10 * time.Millisecond)
	}
	for _, p := range []string{recent, other} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("%s removed", p)
		}
	}
}
