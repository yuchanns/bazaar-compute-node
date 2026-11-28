package bridge_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bridge"
)

func TestEventBusLoggerLevelClassification(t *testing.T) {
	var buf bytes.Buffer
	bus := bridge.NewEventBus(nil)
	bus.SetLogger(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelError})))

	for _, evType := range []string{
		"node.started",
		"channel.disconnected",
		"harness.pool.banned",
		"harness.session_expired",
		"channel.error",
		"harness.turn_failed",
		"harness.tool_failed",
	} {
		if _, err := bus.Publish(t.Context(), evType, "ag-1", "act-1", "plug-1", map[string]any{"k": "v"}); err != nil {
			t.Fatalf("Publish(%s): %v", evType, err)
		}
	}

	var got []string
	for line := range strings.SplitSeq(strings.TrimSpace(buf.String()), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("unmarshal log line %q: %v", line, err)
		}
		if rec["level"] != "ERROR" || rec["source"] != "audit" {
			t.Fatalf("unexpected error-filtered audit log record: %+v", rec)
		}
		msg, _ := rec["msg"].(string)
		got = append(got, msg)
	}
	want := []string{"channel.error", "harness.turn_failed", "harness.tool_failed"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("expected error-level audit events %v, got %v", want, got)
	}

	buf.Reset()
	bus.SetLogger(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	for _, evType := range []string{"node.started", "channel.disconnected", "harness.pool.banned", "harness.session_expired"} {
		if _, err := bus.Publish(t.Context(), evType, "ag-1", "", "", nil); err != nil {
			t.Fatalf("Publish(%s): %v", evType, err)
		}
	}
	var warnGot []string
	for line := range strings.SplitSeq(strings.TrimSpace(buf.String()), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("unmarshal warn log line %q: %v", line, err)
		}
		if rec["level"] != "WARN" {
			t.Fatalf("expected WARN level for %+v", rec)
		}
		msg, _ := rec["msg"].(string)
		warnGot = append(warnGot, msg)
	}
	warnWant := []string{"channel.disconnected", "harness.pool.banned", "harness.session_expired"}
	if strings.Join(warnGot, ",") != strings.Join(warnWant, ",") {
		t.Fatalf("expected warn-level audit events %v, got %v", warnWant, warnGot)
	}
}
