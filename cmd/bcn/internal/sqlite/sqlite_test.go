package sqlite

import (
	"context"
	"database/sql"
	_ "embed"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"uuid"
)

// schema.sql is the reference SQLite schema dump without FTS5 shadow tables
// that creating message_search adds back.
//
//go:embed testdata/v03_schema.sql
var v03Schema string

func objects(t *testing.T, db *sql.DB) map[string]string {
	t.Helper()
	rows, err := db.Query(`SELECT type || ':' || name, COALESCE(sql, '') FROM sqlite_master`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var name, text string
		if err := rows.Scan(&name, &text); err != nil {
			t.Fatal(err)
		}
		out[name] = text
	}
	return out
}

func TestOpeningA03DatabaseUpgradesSeqAndPreservesData(t *testing.T) {
	path := filepath.Join(t.TempDir(), "telegram.sqlite3")
	seed, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := seed.Exec(v03Schema); err != nil {
		t.Fatal(err)
	}
	// Seed legacy integer-seq messages (including reply chain, reminder anchor,
	// unread cursor boundary, empty cursor = 0, and gap cursor).
	if _, err := seed.Exec(`
INSERT INTO channel_sessions(id, agent_id, channel, provider_thread_id, target_kind, following, review)
VALUES ('cs-1', 'agent-1', 'telegram', 'p-1', 'dm', 1, 'approved'),
       ('cs-2', 'agent-1', 'telegram', 'p-2', 'group', 1, 'approved');
INSERT INTO threads(id, agent_id, channel_session_id, workspace_id, created_at_ms, updated_at_ms)
VALUES ('t-1', 'agent-1', 'cs-1', 'agent-1', 100, 100),
       ('t-2', 'agent-1', 'cs-2', 'agent-1', 100, 100);
INSERT INTO messages(message_id, seq, direction, agent_id, thread_id, channel_session_id, channel, provider_thread_id,
    provider_message_id, received_at_ms, sender, message_type, target, target_kind, reply_to_message_id, body, mentions_agent, notifies_runtime)
VALUES ('m-1', 1, 'inbound', 'agent-1', 't-1', 'cs-1', 'telegram', 'p-1', 'pm-1', 1000, 'alice', 'text', 'dm:cs-1', 'dm', NULL, '历史部署计划一', 0, 1),
       ('m-2', 4096, 'inbound', 'agent-1', 't-1', 'cs-1', 'telegram', 'p-1', 'pm-2', 2000, 'alice', 'text', 'dm:cs-1', 'dm', 'm-1', '历史部署计划二', 0, 1),
       ('m-3', 4097, 'inbound', 'agent-1', 't-2', 'cs-2', 'telegram', 'p-2', 'pm-3', 3000, 'bob', 'text', 'group:cs-2', 'group', NULL, '未读群消息三', 1, 1);
INSERT INTO consumer_cursors(thread_id, delivered_through_seq, updated_at_ms)
VALUES ('t-1', 1, 1500),
       ('t-2', 0, 1500);
INSERT INTO reminders(reminder_id, owner_thread_id, anchor_message_id, title, state, next_fire_at_ms, timezone, revision, last_occurrence_no, created_at_ms, updated_at_ms, agent_id)
VALUES ('rem-1', 't-1', 'm-1', 'follow up', 'scheduled', 9000, 'UTC', 1, 0, 1000, 1000, 'agent-1');
`); err != nil {
		t.Fatal(err)
	}
	seed.Close()

	db, err := Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Verify UUIDv7 conversion, order preservation, reply ref, reminder anchor, and cursor split.
	var seq1, seq2, seq3, replyTo, anchorID, cursor1, cursor2 string
	if err := db.QueryRow(`SELECT seq FROM messages WHERE message_id = 'm-1'`).Scan(&seq1); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT seq, reply_to_message_id FROM messages WHERE message_id = 'm-2'`).Scan(&seq2, &replyTo); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT seq FROM messages WHERE message_id = 'm-3'`).Scan(&seq3); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT anchor_message_id FROM reminders WHERE reminder_id = 'rem-1'`).Scan(&anchorID); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT delivered_through_seq FROM consumer_cursors WHERE thread_id = 't-1'`).Scan(&cursor1); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT delivered_through_seq FROM consumer_cursors WHERE thread_id = 't-2'`).Scan(&cursor2); err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{seq1, seq2, seq3, cursor1} {
		u, err := uuid.Parse(s)
		if err != nil || u[6]>>4 != 7 || u[8]>>6 != 2 {
			t.Fatalf("upgraded seq %q is not a valid UUIDv7 (err=%v)", s, err)
		}
	}
	if !(seq1 < seq2 && seq2 < seq3) {
		t.Fatalf("order broken after upgrade: %q, %q, %q", seq1, seq2, seq3)
	}
	if cursor1 != seq1 || !(seq2 > cursor1) || cursor2 != "" || !(seq3 > cursor2) {
		t.Fatalf("cursor boundary broken: c1=%q c2=%q seqs=(%q,%q,%q)", cursor1, cursor2, seq1, seq2, seq3)
	}
	if replyTo != "m-1" || anchorID != "m-1" {
		t.Fatalf("references changed: replyTo=%q anchor=%q", replyTo, anchorID)
	}

	// Verify FTS5 trigram search works via search_id both before and after VACUUM.
	searchSQL, searchArg := (Database{}).Search("message.seq")
	checkSearch := func(term, wantID string) {
		t.Helper()
		var gotID string
		if err := db.QueryRow(`SELECT message.message_id FROM messages AS message WHERE `+searchSQL, searchArg(term)).Scan(&gotID); err != nil || gotID != wantID {
			t.Fatalf("search(%q) = %q, %v; want %q", term, gotID, err, wantID)
		}
	}
	checkSearch("部署计划二", "m-2")
	checkSearch("群消息三", "m-3")
	if _, err := db.Exec(`VACUUM`); err != nil {
		t.Fatalf("VACUUM: %v", err)
	}
	checkSearch("部署计划一", "m-1")
	checkSearch("部署计划二", "m-2")

	// Re-opening the upgraded database must leave every schema object untouched (idempotent).
	before := objects(t, db)
	db.Close()

	reopened, err := Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	after := objects(t, reopened)
	if len(after) != len(before) {
		t.Fatalf("reopen objects %d -> %d", len(before), len(after))
	}
	for name, text := range before {
		if after[name] != text {
			t.Fatalf("reopen %s changed:\n%s\n->\n%s", name, text, after[name])
		}
	}
}

func TestFreshDatabaseHasCurrentSchema(t *testing.T) {
	ctx := context.Background()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "node.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var mode string
	if err := db.QueryRow(`PRAGMA journal_mode`).Scan(&mode); err != nil || mode != "wal" {
		t.Fatalf("journal_mode = %q, %v", mode, err)
	}
	seq := uuid.NewV7().String()
	if _, err := db.Exec(`INSERT INTO messages (message_id, seq, direction, agent_id, thread_id, channel_session_id,
		channel, provider_thread_id, provider_message_id, received_at_ms, message_type, target, target_kind, body,
		mentions_agent, notifies_runtime) VALUES ('m1', ?, 'inbound', 'a', 't', 'c', 'telegram', 'p', '1', 1, 'text',
		'group:c', 'group', '今天的部署计划', 0, 1)`, seq); err != nil {
		t.Fatal(err)
	}
	searchSQL, searchArg := (Database{}).Search("message.seq")
	var gotID string
	if err := db.QueryRow(`SELECT message.message_id FROM messages AS message WHERE `+searchSQL, searchArg("部署计")).Scan(&gotID); err != nil || gotID != "m1" {
		t.Fatalf("trigram search = %q, %v", gotID, err)
	}
	if _, err := db.Exec(`INSERT INTO messages (message_id, seq, direction, agent_id, thread_id, channel_session_id,
		channel, provider_thread_id, message_type, target, target_kind, body) VALUES ('m2', ?, 'inbound', 'a', 't', 'c',
		'telegram', 'p', 'text', 'group:c', 'group', 'x')`, uuid.NewV7().String()); err == nil {
		t.Fatal("an inbound message without received_at_ms was accepted")
	}
	for _, table := range []string{"channel_sessions", "threads", "inbound_attachments", "consumer_cursors", "reminders", "runtime_attempts", "settings"} {
		if _, err := db.Exec(`SELECT * FROM ` + table + ` LIMIT 0`); err != nil {
			t.Fatalf("%s: %v", table, err)
		}
	}
}

func TestOpenEscapesURIReservedPathCharacters(t *testing.T) {
	q := url.Values{"_txlock": {"immediate"}}
	for _, tc := range []struct {
		name string
		path string
		want string
	}{
		{
			name: "unix reserved chars",
			path: "/data/node#1/a?b%20/node.sqlite3",
			want: "file:/data/node%231/a%3Fb%2520/node.sqlite3?_txlock=immediate",
		},
		{
			name: "relative reserved chars",
			path: "node#1/a?b%20/node.sqlite3",
			want: "file:node%231/a%3Fb%2520/node.sqlite3?_txlock=immediate",
		},
		{
			name: "windows drive slash path",
			path: "C:/data/node#1/a%20b/node.sqlite3",
			want: "file:C:/data/node%231/a%2520b/node.sqlite3?_txlock=immediate",
		},
		{
			name: "unc double slash path",
			path: "//server/share/node#1/node.sqlite3",
			want: "file:%2F/server/share/node%231/node.sqlite3?_txlock=immediate",
		},
	} {
		if got := fileURI(tc.path, q); got != tc.want {
			t.Fatalf("%s: fileURI(%q) = %q, want %q", tc.name, tc.path, got, tc.want)
		}
	}

	dirName := "node#1%20home"
	if runtime.GOOS != "windows" {
		dirName = "node#1?query%20home"
	}
	base := t.TempDir()
	dir := filepath.Join(base, dirName)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(dir, "node.sqlite3")
	db, err := Open(t.Context(), dbPath)
	if err != nil {
		t.Fatalf("Open(%q): %v", dbPath, err)
	}
	defer db.Close()

	var mode string
	if err := db.QueryRow(`PRAGMA journal_mode`).Scan(&mode); err != nil || mode != "wal" {
		t.Fatalf("journal_mode = %q, %v", mode, err)
	}
	if _, err := os.Stat(dbPath); err != nil {
		t.Fatalf("expected database at %q: %v", dbPath, err)
	}
	truncated := filepath.Join(base, "node")
	if _, err := os.Stat(truncated); !os.IsNotExist(err) {
		t.Fatalf("unexpected truncated database created at %q (err=%v)", truncated, err)
	}
}
