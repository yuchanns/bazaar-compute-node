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
	"testing/synctest"
	"time"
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
		mentions_agent, notifies_runtime) VALUES ('m1', 1, 'inbound', 'a', 't1', 'c1', 'telegram', 'p1', '1', 1, 'text',
		'group:c1', 'group', '今天的部署计划', 0, 1)`); err != nil {
		t.Fatal(err)
	}
	// A different thread starts at seq=1 independently without violating uniqueness or FTS rowids.
	if _, err := db.Exec(`INSERT INTO messages (message_id, seq, direction, agent_id, thread_id, channel_session_id,
		channel, provider_thread_id, provider_message_id, received_at_ms, message_type, target, target_kind, body,
		mentions_agent, notifies_runtime) VALUES ('m2', 1, 'inbound', 'a', 't2', 'c2', 'telegram', 'p2', '1', 2, 'text',
		'group:c2', 'group', '明天的发布清单', 0, 1)`); err != nil {
		t.Fatalf("second thread seq=1 rejected: %v", err)
	}
	// Duplicate (thread_id, seq) must be rejected.
	if _, err := db.Exec(`INSERT INTO messages (message_id, seq, direction, agent_id, thread_id, channel_session_id,
		channel, provider_thread_id, provider_message_id, received_at_ms, message_type, target, target_kind, body,
		mentions_agent, notifies_runtime) VALUES ('m1-dup', 1, 'inbound', 'a', 't1', 'c1', 'telegram', 'p1', '2', 3, 'text',
		'group:c1', 'group', '重复序号', 0, 1)`); err == nil {
		t.Fatal("duplicate (thread_id, seq) was accepted")
	}
	pred, arg := (Database{DB: db}).Search("message.message_id")
	var matchedID string
	if err := db.QueryRow(`SELECT message.message_id FROM messages AS message WHERE `+pred, arg("部署计")).Scan(&matchedID); err != nil || matchedID != "m1" {
		t.Fatalf("trigram search = %q, %v; want m1", matchedID, err)
	}
	if _, err := db.Exec(`UPDATE messages SET body = '改期到下周发布' WHERE message_id = 'm1'`); err != nil {
		t.Fatal(err)
	}
	var hits int
	if err := db.QueryRow(`SELECT COUNT(*) FROM messages AS message WHERE `+pred, arg("部署计")).Scan(&hits); err != nil || hits != 0 {
		t.Fatalf("stale FTS hit after update = %d, %v", hits, err)
	}
	if err := db.QueryRow(`SELECT message.message_id FROM messages AS message WHERE `+pred, arg("下周发")).Scan(&matchedID); err != nil || matchedID != "m1" {
		t.Fatalf("updated FTS search = %q, %v; want m1", matchedID, err)
	}
	if _, err := db.Exec(`DELETE FROM messages WHERE message_id = 'm2'`); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM messages AS message WHERE `+pred, arg("发布清")).Scan(&hits); err != nil || hits != 0 {
		t.Fatalf("stale FTS hit after delete = %d, %v", hits, err)
	}
	if _, err := db.Exec(`INSERT INTO message_search(message_search) VALUES('integrity-check')`); err != nil {
		t.Fatalf("message_search integrity-check failed: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO messages (message_id, seq, direction, agent_id, thread_id, channel_session_id,
		channel, provider_thread_id, message_type, target, target_kind, body) VALUES ('m3', 2, 'inbound', 'a', 't1', 'c1',
		'telegram', 'p1', 'text', 'group:c1', 'group', 'x')`); err == nil {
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

func TestOpenKeepsIdleConnectionsOpen(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "node.sqlite3")

	synctest.Test(t, func(t *testing.T) {
		db, err := Open(t.Context(), dbPath)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		conns := make([]*sql.Conn, 4)
		for i := range conns {
			conns[i], err = db.Conn(t.Context())
			if err != nil {
				t.Fatalf("Conn %d: %v", i, err)
			}
		}
		for i, c := range conns {
			if err := c.Close(); err != nil {
				t.Fatalf("Close conn %d: %v", i, err)
			}
		}

		stats := db.Stats()
		if stats.Idle != 3 || stats.MaxIdleClosed != 1 {
			t.Fatalf("after releasing 4 conns: Idle=%d MaxIdleClosed=%d; want Idle=3 MaxIdleClosed=1", stats.Idle, stats.MaxIdleClosed)
		}
		if _, err := os.Stat(dbPath + "-wal"); err != nil {
			t.Fatalf("expected WAL file before idle wait: %v", err)
		}

		time.Sleep(5 * time.Minute)
		synctest.Wait()

		stats = db.Stats()
		if stats.Idle != 3 || stats.OpenConnections != 3 || stats.MaxIdleTimeClosed != 0 {
			t.Fatalf("after 5m idle: Open=%d Idle=%d MaxIdleTimeClosed=%d; want Open=3 Idle=3 MaxIdleTimeClosed=0",
				stats.OpenConnections, stats.Idle, stats.MaxIdleTimeClosed)
		}
		if _, err := os.Stat(dbPath + "-wal"); err != nil {
			t.Fatalf("expected WAL file to remain open after idle wait: %v", err)
		}
	})
}
