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
)

// v03_schema.sql is the schema of a live 0.3 database, as sqlite3 .schema prints it,
// without the FTS5 shadow tables that creating message_search adds back.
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

func TestOpeningA03DatabaseLeavesItsSchemaAlone(t *testing.T) {
	path := filepath.Join(t.TempDir(), "telegram.sqlite3")
	seed, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := seed.Exec(v03Schema); err != nil {
		t.Fatal(err)
	}
	before := objects(t, seed)
	seed.Close()

	db, err := Open(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	after := objects(t, db)
	if len(after) != len(before) {
		t.Fatalf("objects %d -> %d", len(before), len(after))
	}
	for name, text := range before {
		if after[name] != text {
			t.Fatalf("%s changed:\n%s\n->\n%s", name, text, after[name])
		}
	}
}

func TestFreshDatabaseHas03Tables(t *testing.T) {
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
	if _, err := db.Exec(`INSERT INTO messages (message_id, seq, direction, agent_id, thread_id, channel_session_id,
		channel, provider_thread_id, provider_message_id, received_at_ms, message_type, target, target_kind, body,
		mentions_agent, notifies_runtime) VALUES ('m1', 1, 'inbound', 'a', 't', 'c', 'telegram', 'p', '1', 1, 'text',
		'group:c', 'group', '今天的部署计划', 0, 1)`); err != nil {
		t.Fatal(err)
	}
	var seq int64
	if err := db.QueryRow(`SELECT rowid FROM message_search WHERE message_search MATCH '部署计'`).Scan(&seq); err != nil || seq != 1 {
		t.Fatalf("trigram search = %d, %v", seq, err)
	}
	if _, err := db.Exec(`INSERT INTO messages (message_id, seq, direction, agent_id, thread_id, channel_session_id,
		channel, provider_thread_id, message_type, target, target_kind, body) VALUES ('m2', 2, 'inbound', 'a', 't', 'c',
		'telegram', 'p', 'text', 'group:c', 'group', 'x')`); err == nil {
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
