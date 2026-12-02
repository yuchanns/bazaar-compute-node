package bcn

import (
	"context"
	"encoding/json/v2"
	"io"
	"log/slog"
	"strings"
	"testing"
	"testing/fstest"
	"time"
)

func TestLogLevelFollowsLogger(t *testing.T) {
	for level, want := range map[slog.Level]string{
		slog.LevelDebug: "debug", slog.LevelInfo: "info", slog.LevelWarn: "warning",
		slog.LevelError: "error", slog.LevelError + 1: "off",
	} {
		logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: level}))
		if got := logLevel(logger); got != want {
			t.Errorf("logLevel(%v) = %q, want %q", level, got, want)
		}
	}
}

func TestPluginPrintRespectsLogLevel(t *testing.T) {
	script := `
local bcn = require "bcn"
bcn.start({
	emit = function()
		print("hello", 42, true)
		bcn.log.warning("warn-msg")
		return "ok"
	end,
})
`
	runCase := func(t *testing.T, lvl slog.Level) string {
		t.Helper()
		logs := &syncBuffer{}
		pkg := &LuaPlugin{
			Manifest: Manifest{Name: "printer", Version: "1.0.0", Kind: KindChannel, Main: "main.lua"},
			Files:    fstest.MapFS{"main.lua": {Data: []byte(script)}},
			Revision: "1",
		}
		node, err := New(
			WithHome(testHome(t)),
			WithLogger(slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: lvl}))),
			WithPlugin(pkg),
		)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- node.Run(ctx) }()
		t.Cleanup(func() {
			cancel()
			_ = node.Close()
			<-done
		})

		var addr string
		waitFor(t, func() bool {
			callCtx, callCancel := context.WithTimeout(t.Context(), time.Second)
			defer callCancel()
			res, err := node.sn.Call(callCtx, ".plugins", "start", "printer-1", "printer", "", t.TempDir())
			if err != nil || len(res) < 2 || res[0] != "ok" {
				return false
			}
			addr, _ = res[1].(string)
			return addr != ""
		})
		callCtx, callCancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer callCancel()
		if _, err := node.sn.Call(callCtx, addr, "emit"); err != nil {
			t.Fatal(err)
		}
		flushCtx, flushCancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer flushCancel()
		if _, err := node.sn.Call(flushCtx, ".audit", "flush"); err != nil {
			t.Fatal(err)
		}
		return logs.String()
	}

	infoLogs := runCase(t, slog.LevelInfo)
	var foundPrint bool
	for line := range strings.Lines(infoLogs) {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatal(err)
		}
		if rec["msg"] == "hello\t42\ttrue" {
			foundPrint = true
			if rec["level"] != "INFO" {
				t.Fatalf("print level = %v, want INFO", rec["level"])
			}
			if src, _ := rec["source"].(string); !strings.Contains(src, "printer/main.lua:") {
				t.Fatalf("print source = %q, want printer/main.lua:<line>", src)
			}
		}
	}
	if !foundPrint {
		t.Fatalf("expected print log in infoLogs:\n%s", infoLogs)
	}

	warnLogs := runCase(t, slog.LevelWarn)
	if strings.Contains(warnLogs, "hello\t42\ttrue") {
		t.Fatalf("expected print to be gated at warn level:\n%s", warnLogs)
	}
	if !strings.Contains(warnLogs, "warn-msg") {
		t.Fatalf("expected warning log at warn level:\n%s", warnLogs)
	}
}
