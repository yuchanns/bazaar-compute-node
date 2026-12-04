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
	refSeq := "019a0000-0000-7005-8000-000000000001"
	msgSeq := "019a0000-0000-700a-8000-000000000002"
	out := FormatFreshnessHold(map[string]any{
		"target":              "#dev:123",
		"newer_message_total": int64(25),
		"referenced_messages": []any{
			map[string]any{
				"seq": refSeq, "message_id": "ref-1", "received_at_ms": ts, "sender_kind": "human",
				"target": "#dev:123", "sender": map[string]any{"name": "bob"}, "body": "earlier", "attachments": []any{},
			},
		},
		"messages": []any{
			map[string]any{
				"seq": msgSeq, "message_id": "m-10", "received_at_ms": ts, "sender_kind": "human",
				"target": "#dev:123", "reply_to_message_id": "ref-1", "sender": map[string]any{"name": "alice"},
				"body": "latest", "attachments": []any{},
			},
		},
	}, time.UTC)
	for _, want := range []string{
		"Unreviewed synced context for this target: 25 messages.",
		"Read window: 1 returned, seq " + msgSeq + "-" + msgSeq + ", oldest to newest. Older unreviewed messages are omitted. No newer unreviewed messages.",
		"Referenced messages: 1\n[1/1 seq=" + refSeq + " msg=ref-1",
		"Window messages:\n[1/1 seq=" + msgSeq + " msg=m-10",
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

func TestFormatReminderTemplates(t *testing.T) {
	tNext := time.Date(2026, 12, 1, 10, 0, 0, 500_000_000, time.UTC).UnixMilli()
	tFired := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC).UnixMilli()
	tCanceled := time.Date(2026, 12, 1, 9, 30, 0, 0, time.UTC).UnixMilli()

	schedOne := FormatReminderSchedule(map[string]any{
		"reminder": map[string]any{
			"reminder_id":     "019a1b2c-3d4e-7f00-8000-000000000001",
			"title":           `确认 <讲师> & "介绍"`,
			"next_fire_at_ms": tNext,
		},
	})
	wantSchedOne := "Reminder scheduled: #019a1b2c-3d4e-7f00-8000-000000000001 (one-time) \"确认 <讲师> & \\\"介绍\\\"\"\nNext: 2026-12-01T10:00:00.500Z"
	if schedOne != wantSchedOne {
		t.Fatalf("schedOne =\n%q\nwant:\n%q", schedOne, wantSchedOne)
	}

	schedRec := FormatReminderSchedule(map[string]any{
		"reminder": map[string]any{
			"reminder_id":     "019a1b2c-3d4e-7f00-8000-000000000002",
			"repeat_rule":     "daily@09:00",
			"title":           "standup",
			"next_fire_at_ms": tNext,
		},
	})
	wantSchedRec := "Reminder scheduled: #019a1b2c-3d4e-7f00-8000-000000000002 (daily@09:00) \"standup\"\nNext: 2026-12-01T10:00:00.500Z"
	if schedRec != wantSchedRec {
		t.Fatalf("schedRec =\n%q\nwant:\n%q", schedRec, wantSchedRec)
	}

	if got := FormatReminderList(map[string]any{"reminders": []any{}}); got != "No reminders." {
		t.Fatalf("empty list = %q", got)
	}

	listed := FormatReminderList(map[string]any{
		"reminders": []any{
			map[string]any{
				"reminder_id":       "r1",
				"state":             "scheduled",
				"repeat_rule":       "every:15m",
				"next_fire_at_ms":   tNext,
				"title":             "check CI",
				"anchor_message_id": "a1",
			},
			map[string]any{
				"reminder_id":       "r2",
				"state":             "fired",
				"last_fired_at_ms":  tFired,
				"title":             "one-shot",
				"anchor_message_id": "a2",
			},
			map[string]any{
				"reminder_id":       "r3",
				"state":             "canceled",
				"repeat_rule":       "daily@09:00",
				"canceled_at_ms":    tCanceled,
				"title":             "retired",
				"anchor_message_id": "a3",
			},
		},
	})
	wantList := strings.Join([]string{
		`#r1 [scheduled] (every:15m) next=2026-12-01T10:00:00.500Z "check CI" anchor=a1`,
		`#r2 [fired] (one-time) fired_at=2026-12-01T09:00:00.000Z "one-shot" anchor=a2`,
		`#r3 [canceled] (daily@09:00) canceled_at=2026-12-01T09:30:00.000Z "retired" anchor=a3`,
	}, "\n")
	if listed != wantList {
		t.Fatalf("listed =\n%q\nwant:\n%q", listed, wantList)
	}

	if got := FormatReminderSnooze(map[string]any{"reminder": map[string]any{"reminder_id": "r1", "next_fire_at_ms": tNext}}); got != "Reminder snoozed: #r1\nNext: 2026-12-01T10:00:00.500Z" {
		t.Fatalf("snooze = %q", got)
	}
	if got := FormatReminderUpdate(map[string]any{"reminder": map[string]any{"reminder_id": "r1", "next_fire_at_ms": tNext}}); got != "Reminder updated: #r1\nNext: 2026-12-01T10:00:00.500Z" {
		t.Fatalf("update = %q", got)
	}
	if got := FormatReminderCancel(map[string]any{"reminder": map[string]any{"reminder_id": "r1"}}); got != "Reminder canceled: #r1" {
		t.Fatalf("cancel = %q", got)
	}
}

func TestReminderCLIRequestPayloads(t *testing.T) {
	env := map[string]string{
		"BCN_ENDPOINT":           "/tmp/test.sock",
		"BCN_AGENT_ID":           "a1",
		"BCN_AGENT_MODE":         "session",
		"BCN_ACTOR_ID":           "t1",
		"BCN_RUNTIME_SESSION_ID": "s1",
		"BCN_COMMAND_CAPABILITY": "c1",
	}
	var gotService, gotMethod string
	var gotReq map[string]any
	invoke := func(_ context.Context, service, method string, args ...any) (any, error) {
		gotService, gotMethod = service, method
		gotReq = args[0].(map[string]any)
		return map[string]any{
			"ok": true,
			"result": map[string]any{
				"reminder": map[string]any{
					"reminder_id":     "019a1b2c-3d4e-7f00-8000-000000000001",
					"title":           "ping",
					"repeat_rule":     "daily@09:00",
					"next_fire_at_ms": int64(1796119200000),
				},
			},
		}, nil
	}

	out := Run(context.Background(), Invocation{
		Args: []string{"reminder", "schedule", "--title", "ping", "--repeat", "daily@09:00", "--tz", "Asia/Shanghai", "--message-id", "m1"},
		Env:  env,
	}, invoke)
	if out.ExitCode != 0 || gotService != "reminder" || gotMethod != "request" {
		t.Fatalf("schedule: out=%+v svc=%q method=%q", out, gotService, gotMethod)
	}
	if gotReq["command"] != "schedule" || gotReq["repeat_rule"] != "daily@09:00" || gotReq["timezone"] != "Asia/Shanghai" {
		t.Fatalf("schedule req = %#v", gotReq)
	}
	if _, hasDelay := gotReq["delay_seconds"]; hasDelay {
		t.Fatalf("unset --delay-seconds should be omitted from payload: %#v", gotReq)
	}

	out = Run(context.Background(), Invocation{
		Args: []string{"reminder", "update", "--id", "r1", "--in", "15m"},
		Env:  env,
	}, invoke)
	if out.ExitCode != 0 || gotReq["command"] != "update" || gotReq["in"] != "15m" || gotReq["reminder_id"] != "r1" {
		t.Fatalf("update: out=%+v req=%#v", out, gotReq)
	}
	if _, hasTitle := gotReq["title"]; hasTitle {
		t.Fatalf("unset --title should be omitted from update payload: %#v", gotReq)
	}

	// Non-integer --delay-seconds is a usage error (exit 2).
	bad := Run(context.Background(), Invocation{
		Args: []string{"reminder", "schedule", "--delay-seconds", "nope"},
		Env:  env,
	}, invoke)
	if bad.ExitCode != 2 {
		t.Fatalf("bad delay-seconds = %+v, want exit 2", bad)
	}

	// Help text documents monthly recurrence.
	for _, helpArgs := range [][]string{
		{"reminder", "schedule", "--help"},
		{"reminder", "update", "--help"},
	} {
		help := Run(context.Background(), Invocation{Args: helpArgs, Env: env}, invoke)
		if help.ExitCode != 0 || !strings.Contains(help.Stdout, "monthly:1,15,31@09:00") {
			t.Fatalf("%v help = %+v, want monthly grammar", helpArgs, help)
		}
	}
}

func TestReconcileAttachments(t *testing.T) {
	ws := t.TempDir()
	root := filepath.Join(ws, "attachments")
	if err := os.MkdirAll(filepath.Join(root, "nested-dir"), 0o700); err != nil {
		t.Fatal(err)
	}
	keepUUID := "01950123-4567-789a-bcde-000000000001.png"
	orphanUUID := "01950123-4567-789a-bcde-000000000002.pdf"
	orphanNoExt := "01950123-4567-789a-bcde-000000000003"
	partFile := ".bcn-staging-123.part"
	userFile := "notes.txt"
	for _, name := range []string{keepUUID, orphanUUID, orphanNoExt, partFile, userFile} {
		if err := os.WriteFile(filepath.Join(root, name), []byte("data"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	symlinkName := "01950123-4567-789a-bcde-000000000004.txt"
	if runtime.GOOS != "windows" {
		if err := os.Symlink(filepath.Join(root, userFile), filepath.Join(root, symlinkName)); err != nil {
			t.Fatal(err)
		}
	}

	if err := ReconcileAttachments(ws, []string{"attachments/" + keepUUID}); err != nil {
		t.Fatal(err)
	}

	mustExist := []string{keepUUID, userFile, "nested-dir"}
	if runtime.GOOS != "windows" {
		mustExist = append(mustExist, symlinkName)
	}
	for _, name := range mustExist {
		if _, err := os.Lstat(filepath.Join(root, name)); err != nil {
			t.Fatalf("expected %s to remain after reconcile: %v", name, err)
		}
	}
	for _, name := range []string{orphanUUID, orphanNoExt, partFile} {
		if _, err := os.Lstat(filepath.Join(root, name)); !os.IsNotExist(err) {
			t.Fatalf("expected %s to be deleted by reconcile, err=%v", name, err)
		}
	}

	// Reject a symlinked attachments directory without deleting files in its target.
	if runtime.GOOS != "windows" {
		extDir := t.TempDir()
		extFile := filepath.Join(extDir, orphanUUID)
		if err := os.WriteFile(extFile, []byte("keep-external"), 0o600); err != nil {
			t.Fatal(err)
		}
		symWS := t.TempDir()
		if err := os.Symlink(extDir, filepath.Join(symWS, "attachments")); err != nil {
			t.Fatal(err)
		}
		if err := ReconcileAttachments(symWS, nil); err == nil {
			t.Fatal("expected ReconcileAttachments to reject symlinked attachments directory")
		}
		if _, err := os.Lstat(extFile); err != nil {
			t.Fatalf("external file behind symlinked attachments dir was touched: %v", err)
		}
	}
}

func TestVersionCLI(t *testing.T) {
	env := map[string]string{
		"BCN_ENDPOINT":           "/tmp/test.sock",
		"BCN_AGENT_ID":           "a1",
		"BCN_AGENT_MODE":         "session",
		"BCN_ACTOR_ID":           "t1",
		"BCN_RUNTIME_SESSION_ID": "s1",
		"BCN_COMMAND_CAPABILITY": "c1",
	}
	invoke := func(_ context.Context, _, _ string, _ ...any) (any, error) {
		t.Fatal("bcc version should not invoke any remote service")
		return nil, nil
	}

	verOut := Run(context.Background(), Invocation{Args: []string{"version"}, Env: env, Version: "0.4.0-rc.1"}, invoke)
	if verOut.ExitCode != 0 || strings.TrimSpace(verOut.Stdout) != "bazaar-compute-node 0.4.0-rc.1" {
		t.Fatalf("version = %+v", verOut)
	}
	flagOut := Run(context.Background(), Invocation{Args: []string{"-v"}, Env: env, Version: "0.4.0-rc.1"}, invoke)
	if flagOut.ExitCode != 0 || strings.TrimSpace(flagOut.Stdout) != "bcc version 0.4.0-rc.1" {
		t.Fatalf("-v = %+v", flagOut)
	}

	defOut := Run(context.Background(), Invocation{Args: []string{"version"}, Env: env}, invoke)
	if defOut.ExitCode != 0 || strings.TrimSpace(defOut.Stdout) != "bazaar-compute-node dev" {
		t.Fatalf("default version = %+v", defOut)
	}

	// bcc node must not be registered in core.
	if nodeOut := Run(context.Background(), Invocation{Args: []string{"node", "version"}, Env: env}, invoke); nodeOut.ExitCode != 2 {
		t.Fatalf("bcc node unexpectedly succeeded: %+v", nodeOut)
	}
}
