package bcc

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestFormatCheckReminderSuffix(t *testing.T) {
	ts := time.Date(2026, 12, 1, 9, 30, 0, 0, time.UTC).UnixMilli()
	oneTime := FormatCheckMessage(map[string]any{
		"target":              "dm:@alice",
		"message_id":          "m1",
		"received_at_ms":      ts,
		"sender_kind":         "system",
		"system_message_kind": "reminder",
		"body":                "Reminder #1 — check CI",
		"attachments":         []any{},
	}, time.UTC)
	if !strings.Contains(oneTime, "(to snooze/cancel: bcc reminder --help)") || strings.Contains(oneTime, "snooze/update/cancel") {
		t.Fatalf("one-time reminder = %q", oneTime)
	}
	repeating := FormatCheckMessage(map[string]any{
		"target":              "dm:@alice",
		"message_id":          "m2",
		"received_at_ms":      ts,
		"sender_kind":         "system",
		"system_message_kind": "reminder",
		"body":                "Reminder #2 — standup\nNext iteration: 2026-12-02 09:30",
		"attachments":         []any{},
	}, time.UTC)
	if !strings.Contains(repeating, "(to snooze/update/cancel: bcc reminder --help)") {
		t.Fatalf("repeating reminder = %q", repeating)
	}
}

func TestFormatFreshnessHoldOmittedAndRefs(t *testing.T) {
	ts := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC).UnixMilli()
	out := FormatFreshnessHold(map[string]any{
		"target":              "#dev:123",
		"newer_message_total": int64(25),
		"referenced_messages": []any{
			map[string]any{
				"seq": int64(5), "message_id": "ref-1", "received_at_ms": ts, "sender_kind": "human",
				"target": "#dev:123", "sender": map[string]any{"name": "bob"}, "body": "earlier", "attachments": []any{},
			},
		},
		"messages": []any{
			map[string]any{
				"seq": int64(10), "message_id": "m-10", "received_at_ms": ts, "sender_kind": "human",
				"target": "#dev:123", "reply_to_message_id": "ref-1", "sender": map[string]any{"name": "alice"},
				"body": "latest", "attachments": []any{},
			},
		},
	}, time.UTC)
	for _, want := range []string{
		"Unreviewed synced context for this target: 25 messages.",
		"Read window: 1 returned, seq 10-10, oldest to newest. Older unreviewed messages are omitted. No newer unreviewed messages.",
		"Referenced messages: 1\n[1/1 seq=5 msg=ref-1",
		"Window messages:\n[1/1 seq=10 msg=m-10",
		"End of window: 1/25 shown.",
		`bcc message send --target "#dev:123" <<'BCCMSG'`,
		`bcc message send --send-draft --target "#dev:123"`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("freshness hold missing %q in:\n%s", want, out)
		}
	}
}

func TestParseTimeBound(t *testing.T) {
	loc := time.FixedZone("UTC+8", 8*3600)
	after, err := parseTimeBound("2026-12-01", false, loc)
	if err != nil {
		t.Fatal(err)
	}
	before, err := parseTimeBound("2026-12-01", true, loc)
	if err != nil {
		t.Fatal(err)
	}
	if time.UnixMilli(after).In(loc).Format("2006-01-02 15:04:05.000") != "2026-12-01 00:00:00.000" {
		t.Fatalf("after = %s", time.UnixMilli(after).In(loc))
	}
	if time.UnixMilli(before).In(loc).Format("2006-01-02 15:04:05.000") != "2026-12-01 23:59:59.999" {
		t.Fatalf("before = %s", time.UnixMilli(before).In(loc))
	}
	dt, err := parseTimeBound("2026-12-01T01:02:03Z", false, loc)
	if err != nil || dt != time.Date(2026, 12, 1, 1, 2, 3, 0, time.UTC).UnixMilli() {
		t.Fatalf("rfc3339 = %d %v", dt, err)
	}
	naive, err := parseTimeBound("2026-12-01 01:02:03", false, loc)
	if err != nil || naive != time.Date(2026, 12, 1, 1, 2, 3, 0, loc).UnixMilli() {
		t.Fatalf("naive = %d %v", naive, err)
	}
}

func TestResolveAttachmentsValidation(t *testing.T) {
	ws := t.TempDir()
	good := filepath.Join(ws, "sub", "hello.txt")
	if err := os.MkdirAll(filepath.Dir(good), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(good, []byte("abc"), 0o600); err != nil {
		t.Fatal(err)
	}
	items, err := ResolveAttachments(ws, []string{good})
	if err != nil || len(items) != 1 || items[0]["relative_path"] != "sub/hello.txt" || items[0]["size_bytes"] != int64(3) || items[0]["media_type"] != "text/plain" {
		t.Fatalf("good = %v %v", items, err)
	}
	if _, err := ResolveAttachments(ws, []string{"relative.txt"}); err == nil || err.Error() != "attachment paths must be absolute" {
		t.Fatalf("relative = %v", err)
	}
	if _, err := ResolveAttachments(ws, []string{good, good}); err == nil || err.Error() != "attachment paths must not contain duplicates" {
		t.Fatalf("duplicate = %v", err)
	}
	if _, err := ResolveAttachments(ws, []string{filepath.Dir(good)}); err == nil || err.Error() != "attachment path must identify a regular file" {
		t.Fatalf("dir = %v", err)
	}
	if runtime.GOOS != "windows" {
		link := filepath.Join(ws, "link.txt")
		if err := os.Symlink(good, link); err != nil {
			t.Fatal(err)
		}
		if _, err := ResolveAttachments(ws, []string{link}); err == nil || err.Error() != "attachment path cannot contain symbolic links" {
			t.Fatalf("symlink = %v", err)
		}
	}
}

func TestCobraCLIUsageAndHelp(t *testing.T) {
	noop := func(context.Context, string, string, ...any) (any, error) {
		t.Fatal("invoke should not be called")
		return nil, nil
	}
	diEnv := map[string]string{"BCN_AGENT_ID": "a1", "BCN_AGENT_MODE": "dangerous_individual"}
	sessEnv := map[string]string{"BCN_AGENT_ID": "a1", "BCN_AGENT_MODE": "session"}

	// Nil Args must not fall back to os.Args[1:].
	out := Run(context.Background(), Invocation{Args: nil, Env: diEnv}, noop)
	if out.ExitCode != 0 || !strings.Contains(out.Stdout, "inbox") || !strings.Contains(out.Stdout, "message") {
		t.Fatalf("nil args = %+v", out)
	}
	// Bare group prints subcommands and exits 0.
	out = Run(context.Background(), Invocation{Args: []string{"message"}, Env: diEnv}, noop)
	if out.ExitCode != 0 || !strings.Contains(out.Stdout, "search") || !strings.Contains(out.Stdout, "send") {
		t.Fatalf("bare group = %+v", out)
	}
	// Usage errors all return exit code 2.
	usageCases := []struct {
		name string
		env  map[string]string
		args []string
		want string
	}{
		{"unknown flag", diEnv, []string{"--bogus"}, "unknown flag: --bogus"},
		{"missing target", diEnv, []string{"message", "read"}, `required flag(s) "target" not set`},
		{"extra arg", diEnv, []string{"message", "check", "extra"}, "unknown command"},
		{"bad sort", diEnv, []string{"message", "search", "--sort", "bogus"}, "not one of 'time', 'relevance'"},
		{"bad offset", diEnv, []string{"message", "search", "--offset", "-1"}, "x>=0"},
		{"hidden inbox", sessEnv, []string{"inbox", "check"}, `unknown command "inbox"`},
	}
	for _, tc := range usageCases {
		got := Run(context.Background(), Invocation{Args: tc.args, Env: tc.env}, noop)
		if got.ExitCode != 2 || !strings.Contains(got.Stderr, tc.want) {
			t.Fatalf("%s: got %+v, want exit 2 containing %q", tc.name, got, tc.want)
		}
	}
	// Invalid mode returns exit code 1.
	badMode := Run(context.Background(), Invocation{
		Args: []string{"--help"},
		Env:  map[string]string{"BCN_AGENT_ID": "a1", "BCN_AGENT_MODE": "invalid"},
	}, noop)
	if badMode.ExitCode != 1 || !strings.Contains(badMode.Stderr, "not a valid Mode") {
		t.Fatalf("bad mode = %+v", badMode)
	}
}

func TestWrapperTemplates(t *testing.T) {
	sh := renderUnixWrapper("ag'1", "session", "/tmp/a'b.sock")
	if !strings.HasPrefix(sh, "#!/bin/sh\n") || !strings.HasSuffix(sh, "\n") || !strings.Contains(sh, `export BCN_AGENT_ID='ag'\''1'`) {
		t.Fatalf("unix wrapper = %q", sh)
	}
	cmd := renderWindowsCmd("ag1", "session")
	if !strings.Contains(cmd, "\r\n") || !strings.Contains(cmd, "-InputFormat None") || strings.Contains(strings.ReplaceAll(cmd, "\r\n", ""), "\n") {
		t.Fatalf("windows cmd = %q", cmd)
	}
	ps := renderWindowsPS("ag'1", "session", `\\.\pipe\bcn`)
	if !strings.Contains(ps, "$env:BCN_AGENT_ID = 'ag''1'") || !strings.Contains(ps, `$_bcnDefaultEndpoint = '\\.\pipe\bcn'`) {
		t.Fatalf("windows ps = %q", ps)
	}
}
