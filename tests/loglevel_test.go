package tests

import (
	"encoding/json/v2"
	"log/slog"
	"strings"
	"testing"
	"testing/fstest"

	bcn "github.com/yuchanns/bazaar-compute-node"
)

func TestLogLevelFollowsLogger(t *testing.T) {
	script := `
local bcn = require "bcn"
bcn.start({
	emit = function()
		bcn.log.debug("dbg-msg")
		bcn.log.info("info-msg")
		bcn.log.warning("warn-msg")
		bcn.log.error("err-msg")
		return "ok"
	end,
})
`
	cases := []struct {
		name  string
		level slog.Level
		want  []string
		drop  []string
	}{
		{"debug", slog.LevelDebug, []string{"dbg-msg", "info-msg", "warn-msg", "err-msg"}, nil},
		{"info", slog.LevelInfo, []string{"info-msg", "warn-msg", "err-msg"}, []string{"dbg-msg"}},
		{"warn", slog.LevelWarn, []string{"warn-msg", "err-msg"}, []string{"dbg-msg", "info-msg"}},
		{"error", slog.LevelError, []string{"err-msg"}, []string{"dbg-msg", "info-msg", "warn-msg"}},
		{"off", slog.LevelError + 1, nil, []string{"dbg-msg", "info-msg", "warn-msg", "err-msg"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logs := &syncBuffer{}
			pkg := &bcn.LuaPlugin{
				Manifest: bcn.Manifest{Name: "logger", Version: "1.0.0", Kind: bcn.KindChannel, Main: "main.lua"},
				Files:    fstest.MapFS{"main.lua": {Data: []byte(script)}},
				Revision: "1",
			}
			node := pluginNodeWithOptions(t, "",
				[]bcn.Option{bcn.WithLogger(slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: tc.level})))},
				pkg,
			)
			addr := startInstance(t, node, "logger-1", "logger")
			if _, err := nodeCall(t, node, addr, "emit"); err != nil {
				t.Fatal(err)
			}
			if _, err := nodeCall(t, node, ".audit", "flush"); err != nil {
				t.Fatal(err)
			}
			out := logs.String()
			for _, msg := range tc.want {
				if !strings.Contains(out, msg) {
					t.Fatalf("level %s missing %q in logs:\n%s", tc.name, msg, out)
				}
			}
			for _, msg := range tc.drop {
				if strings.Contains(out, msg) {
					t.Fatalf("level %s unexpectedly emitted %q in logs:\n%s", tc.name, msg, out)
				}
			}
		})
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
		pkg := &bcn.LuaPlugin{
			Manifest: bcn.Manifest{Name: "printer", Version: "1.0.0", Kind: bcn.KindChannel, Main: "main.lua"},
			Files:    fstest.MapFS{"main.lua": {Data: []byte(script)}},
			Revision: "1",
		}
		node := pluginNodeWithOptions(t, "",
			[]bcn.Option{bcn.WithLogger(slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: lvl})))},
			pkg,
		)
		res, err := nodeCall(t, node, ".plugins", "start", "printer-1", "printer", "", t.TempDir())
		if err != nil || len(res) < 2 || res[0] != "ok" {
			t.Fatalf("start printer = %v %v", res, err)
		}
		addr := res[1].(string)
		if _, err := nodeCall(t, node, addr, "emit"); err != nil {
			t.Fatal(err)
		}
		if _, err := nodeCall(t, node, ".audit", "flush"); err != nil {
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
