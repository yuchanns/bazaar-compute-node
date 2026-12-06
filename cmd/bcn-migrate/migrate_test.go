package main

import (
	"bytes"
	"database/sql"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/config"
)

const v1Config = `[node]
channel = "telegram"
runtime = "codex"
[runtime]
model = "model-old"
effort = "high"
idle_timeout = 12.5
sandbox_mode = "danger-full-access"
[channel.telegram]
token_env = "MY_TOKEN"
`

func TestConfigurationVersions(t *testing.T) {
	// Every intermediate format can resume the same ordered migration chain.
	path, _ := legacyDatabase(t, 1)
	home := filepath.Dir(path)
	want, _, err := convertConfig(t.Context(), []byte(v1Config), home)
	if err != nil {
		t.Fatal(err)
	}
	m := configMigration{Context: t.Context(), home: home}
	intermediate := []byte(v1Config)
	for _, version := range configurationVersions().versions[1:] {
		intermediate, err = version.fromPrevious(&m, intermediate)
		if err != nil {
			t.Fatal(err)
		}
		document := append([]byte(fmt.Sprintf("version = %q\n\n", version.number)), intermediate...)
		got, _, err := convertConfig(t.Context(), document, home)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("resume v%s: %v\n%s", version.number, err, got)
		}
	}
	for _, version := range []string{"2", "3", "4"} {
		t.Run(version, func(t *testing.T) {
			runtimeTable, channelTable := "[agent.runtime]", "[agent.channel]"
			if version != "2" {
				runtimeTable = "[[agent.runtime]]"
			}
			if version == "4" {
				channelTable = "[[agent.channel]]"
			}
			raw := fmt.Sprintf(`version = %q
[node]
database_name = "history.sqlite3"
[[agent]]
id = "agent-old"
name = "default"
%s
kind = "codex"
model = "model-old"
sandbox_mode = "danger-full-access"
%s
kind = "telegram"
token_env = "MY_TOKEN"
`, version, runtimeTable, channelTable)
			data, name, err := convertConfig(t.Context(), []byte(raw), t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			cfg, err := config.Parse(data)
			if err != nil || name != "history.sqlite3" || len(cfg.Agents) != 1 {
				t.Fatalf("config=%+v db=%s err=%v", cfg, name, err)
			}
			a := cfg.Agents[0]
			if a.ID != "agent-old" || a.Sandbox != "danger-full-access" || a.Harness[0]["model"] != "model-old" || a.Channel[0]["token_env"] != "MY_TOKEN" {
				t.Fatalf("settings=%+v", a)
			}
			if _, exists := a.Harness[0]["sandbox_mode"]; exists {
				t.Fatal("sandbox not moved")
			}
		})
	}
	raw := `version = "5"
[[contribs]]
package = "old dependency text is not a migration input"
[[contribs.enabled]]
entry = "agent"
[[contribs.enabled.config.agents]]
id = "agent-old"
name = "default"
mode = "session"
idle_timeout = 2.5
[contribs.enabled.config.agents.session.config.sandbox]
policy = "workspace-write"
[[contribs.enabled.config.agents.harness]]
kind = "codex"
model = "m1"
[[contribs.enabled.config.agents.harness]]
kind = "claudecode"
model = "m2"
[[contribs.enabled.config.agents.harness]]
kind = "antigravity"
model = "m3"
[[contribs.enabled.config.agents.channel]]
kind = "telegram"
token_env = "MY_TOKEN"
[[contribs.enabled.config.agents.channel]]
kind = "lark"
app_id = "app-old"
[[contribs.enabled.config.agents.channel]]
kind = "wecom"
secret_env = "MY_SECRET"
[[contribs.enabled]]
entry = "logging"
[contribs.enabled.config]
max_size = "1.5 MiB"
[[contribs.enabled]]
entry = "starlink"
[contribs.enabled.config]
server = "http://127.0.0.1:8765"
token_env = "LOCAL_STARLINK_TOKEN"
[[contribs.enabled]]
entry = "starlink"
[contribs.enabled.config]
server = "https://example.test"
token_env = "REMOTE_STARLINK_TOKEN"
`
	data, _, err := convertConfig(t.Context(), []byte(raw), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Parse(data)
	if err != nil || len(cfg.Agents) != 1 {
		t.Fatalf("config=%+v err=%v", cfg, err)
	}
	a := cfg.Agents[0]
	if len(a.Harness) != 3 || len(a.Channel) != 3 || a.Sandbox != "workspace-write" || a.IdleTimeout != 2.5 {
		t.Fatalf("agent=%+v", a)
	}
	if cfg.Section("logging").(map[string]any)["max_size"] != int64(1572864) ||
		len(cfg.Starlink) != 2 ||
		cfg.Starlink[0].Kind() != "starlink-legacy" || cfg.Starlink[0]["server"] != "http://127.0.0.1:8765" || cfg.Starlink[0]["token_env"] != "LOCAL_STARLINK_TOKEN" ||
		cfg.Starlink[1].Kind() != "starlink-legacy" || cfg.Starlink[1]["server"] != "https://example.test" || cfg.Starlink[1]["token_env"] != "REMOTE_STARLINK_TOKEN" {
		t.Fatalf("settings=%s", data)
	}
	again, _, err := convertConfig(t.Context(), data, t.TempDir())
	if err != nil || !bytes.Equal(data, again) {
		t.Fatalf("v6 changed: %v", err)
	}
}

func legacyDatabase(t *testing.T, version int) (string, *sql.DB) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "bcn.sqlite3")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	files, err := fs.Glob(migrations, "migrations/*.sql")
	if err != nil {
		t.Fatal(err)
	}
	for i, name := range files[:version] {
		script, err := migrations.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = db.Exec(string(script)); err != nil {
			t.Fatalf("fixture %s: %v", name, err)
		}
		if _, err = db.Exec(`INSERT INTO schema_migrations(version,migration_name,checksum) VALUES(?,?,?)`, i+1, strings.TrimSuffix(filepath.Base(name)[3:], ".sql"), "original-checksum"); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			_, err = db.Exec(`INSERT INTO node_state(singleton_key,workspace_id) VALUES(1,'agent-old');
    INSERT INTO channel_sessions(id,channel,provider_thread_id,target_kind,following) VALUES('channel-old','telegram','group-old','group',1);
    INSERT INTO bcn_sessions(id,channel_session_id,workspace_id) VALUES('thread-old','channel-old','agent-old');
    INSERT INTO inbound_messages(message_id,seq,session_id,channel_session_id,channel,provider_thread_id,provider_message_id,provider_time_ms,received_at_ms,sender,message_type,canonical_target,target_kind,body,mentions_agent,notifies_runtime,metadata_json)
     VALUES('message-1',1,'thread-old','channel-old','telegram','group-old','p1',1000,1000,'alice','text','group:channel-old','group','historical alpha',1,1,'{}'),
     ('message-2',2,'thread-old','channel-old','telegram','group-old','p2',2000,2000,'alice','text','group:channel-old','group','historical beta',1,1,'{}');
    INSERT INTO inbound_attachments(attachment_id,message_id,ordinal,name,kind,media_type,state) VALUES('attachment-old','message-1',0,'photo.png','image','image/png','ready');
    INSERT INTO consumer_cursors(session_id,delivered_through_seq,inbox_snapshot_seq,updated_at_ms) VALUES('thread-old',1,1,1000);`)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	return path, db
}

func TestHistoricalDatabases(t *testing.T) {
	for _, version := range []int{1, 12, 17, 18, 26, 32} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			path, db := legacyDatabase(t, version)
			if err := migrateDatabase(t.Context(), path); err != nil {
				t.Fatal(err)
			}
			var count int
			if err := db.QueryRow(`SELECT COUNT(*) FROM messages WHERE agent_id='agent-old' AND thread_id='thread-old'`).Scan(&count); err != nil || count != 2 {
				t.Fatalf("messages=%d err=%v", count, err)
			}
			if err := db.QueryRow(`SELECT COUNT(*) FROM message_search WHERE message_search MATCH '"historical"'`).Scan(&count); err != nil || count != 2 {
				t.Fatalf("search=%d err=%v", count, err)
			}
			// Existing seq and cursor values remain untouched verbatim.
			var s1, s2, cursorSeq int64
			if err := db.QueryRow(`SELECT seq FROM messages WHERE message_id='message-1'`).Scan(&s1); err != nil || s1 != 1 {
				t.Fatalf("message-1 seq=%d err=%v", s1, err)
			}
			if err := db.QueryRow(`SELECT seq FROM messages WHERE message_id='message-2'`).Scan(&s2); err != nil || s2 != 2 {
				t.Fatalf("message-2 seq=%d err=%v", s2, err)
			}
			if err := db.QueryRow(`SELECT delivered_through_seq FROM consumer_cursors WHERE thread_id='thread-old'`).Scan(&cursorSeq); err != nil || cursorSeq != 1 {
				t.Fatalf("cursor=%d err=%v", cursorSeq, err)
			}
			// A new thread can now allocate seq=1 independently, while duplicate (thread_id, seq) is rejected.
			if _, err := db.Exec(`INSERT INTO messages(message_id,seq,direction,agent_id,thread_id,channel_session_id,channel,provider_thread_id,provider_message_id,received_at_ms,message_type,target,target_kind,body,mentions_agent,notifies_runtime)
  VALUES('message-other',1,'inbound','agent-old','thread-new','channel-new','telegram','group-new','p-new',3000,'text','group:channel-new','group','post migration gamma',1,1)`); err != nil {
				t.Fatalf("new thread seq=1 failed after migration: %v", err)
			}
			if _, err := db.Exec(`INSERT INTO messages(message_id,seq,direction,agent_id,thread_id,channel_session_id,channel,provider_thread_id,provider_message_id,received_at_ms,message_type,target,target_kind,body,mentions_agent,notifies_runtime)
  VALUES('message-dup',1,'inbound','agent-old','thread-old','channel-old','telegram','group-old','p-dup',3001,'text','group:channel-old','group','dup',1,1)`); err == nil {
				t.Fatal("duplicate (thread_id, seq) accepted after migration")
			}
			if _, err := db.Exec(`INSERT INTO message_search(message_search) VALUES('integrity-check')`); err != nil {
				t.Fatalf("fts integrity-check: %v", err)
			}
			if err := db.QueryRow(`SELECT COUNT(*) FROM schema_migrations WHERE checksum='original-checksum'`).Scan(&count); err != nil || count != version {
				t.Fatalf("ledger=%d err=%v", count, err)
			}
			if err := migrateDatabase(t.Context(), path); err != nil {
				t.Fatalf("repeat: %v", err)
			}
			var check string
			if err := db.QueryRow(`PRAGMA integrity_check`).Scan(&check); err != nil || check != "ok" {
				t.Fatalf("integrity=%s err=%v", check, err)
			}
		})
	}
}

func TestHomeMigrationPreservesIdentity(t *testing.T) {
	path, db := legacyDatabase(t, 1)
	home := t.TempDir()
	if _, err := db.Exec(`PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
  UPDATE inbound_messages SET body='uncheckpointed history' WHERE message_id='message-2'`); err != nil {
		t.Fatal(err)
	}
	// Copy a stopped/crashed node's WAL-bearing snapshot, without touching a real home.
	for _, suffix := range []string{"", "-wal", "-shm"} {
		data, err := os.ReadFile(path + suffix)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(home, "bcn.sqlite3")+suffix, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(home, "config.toml"), []byte(v1Config), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := migrate(t.Context(), home, io.Discard); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(home, "config.toml"))
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Parse(raw)
	if err != nil || cfg.Agents[0].ID != "agent-old" {
		t.Fatalf("identity=%+v err=%v", cfg, err)
	}
	if cfg.Agents[0].IdleTimeout != 12.5 || cfg.Agents[0].Harness[0]["idle_timeout"] != nil {
		t.Fatalf("idle timeout not moved: %+v", cfg.Agents[0])
	}
	if _, err = os.Stat(filepath.Join(home, "node.sqlite3")); err != nil {
		t.Fatal(err)
	}
	migrated, err := sql.Open("sqlite", filepath.Join(home, "node.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	defer migrated.Close()
	var body string
	if err := migrated.QueryRow(`SELECT body FROM messages WHERE message_id='message-2'`).Scan(&body); err != nil || body != "uncheckpointed history" {
		t.Fatalf("WAL body=%q err=%v", body, err)
	}
	if err := migrate(t.Context(), home, io.Discard); err != nil {
		t.Fatalf("repeat: %v", err)
	}
}

func TestReorderedMessagesRemainUnread(t *testing.T) {
	path, db := legacyDatabase(t, 17)
	if _, err := db.Exec(`UPDATE inbound_messages SET provider_time_ms=500 WHERE message_id='message-2'`); err != nil {
		t.Fatal(err)
	}
	if err := migrateDatabase(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	var unread int
	err := db.QueryRow(`SELECT COUNT(*) FROM messages m JOIN consumer_cursors c ON c.thread_id=m.thread_id
  WHERE m.message_id='message-2' AND m.seq>c.delivered_through_seq`).Scan(&unread)
	if err != nil || unread != 1 {
		t.Fatalf("unread=%d err=%v", unread, err)
	}
}

func TestMultipleDMAliasesKeepUnread(t *testing.T) {
	path, db := legacyDatabase(t, 26)
	_, err := db.Exec(`UPDATE channel_sessions SET target_kind='dm',provider_thread_id='telegram:99:bot' WHERE id='channel-old';
  UPDATE consumer_cursors SET delivered_through_seq=6;
  INSERT INTO channel_sessions(id,agent_id,channel,provider_thread_id,target_kind,target_handle,target_handle_key)
   VALUES('alias-a','agent-old','telegram','telegram:@alice:bot','dm','alice','alice'),
   ('alias-b','agent-old','telegram','telegram:@bob:bot','dm','bob','bob');
  INSERT INTO threads(id,agent_id,channel_session_id) VALUES('thread-a','agent-old','alias-a'),('thread-b','agent-old','alias-b');
  INSERT INTO consumer_cursors(thread_id,delivered_through_seq,updated_at_ms) VALUES('thread-a',5,1000),('thread-b',0,1000);
  INSERT INTO messages(message_id,seq,direction,agent_id,thread_id,channel_session_id,channel,provider_thread_id,provider_message_id,received_at_ms,sender,sender_id,message_type,target,target_kind,body,mentions_agent,notifies_runtime)
   VALUES('peer-read',6,'inbound','agent-old','thread-old','channel-old','telegram','telegram:99:bot','peer6',6000,'peer','99','text','dm:channel-old','dm','read peer',1,1),
   ('alias-a-read',5,'inbound','agent-old','thread-a','alias-a','telegram','telegram:@alice:bot','alias5',5000,'alice','99','text','dm:alias-a','dm','read alias',1,1),
   ('alias-b-unread',3,'inbound','agent-old','thread-b','alias-b','telegram','telegram:@bob:bot','alias3',3000,'bob','99','text','dm:alias-b','dm','still unread',1,1);`)
	if err != nil {
		t.Fatal(err)
	}
	if err := migrateDatabase(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	var unread int
	err = db.QueryRow(`SELECT COUNT(*) FROM messages m JOIN consumer_cursors c ON c.thread_id=m.thread_id
  WHERE m.message_id='alias-b-unread' AND m.thread_id='thread-old' AND m.seq>c.delivered_through_seq`).Scan(&unread)
	if err != nil || unread != 1 {
		t.Fatalf("merged unread=%d err=%v", unread, err)
	}
}

func TestCurrentDatabase(t *testing.T) {
	path, db := legacyDatabase(t, 32)
	if err := migrateDatabase(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	// A legacy module-baselined installation has module ledgers without the old node chain.
	if _, err := db.Exec(`DROP TABLE schema_migrations;
  DELETE FROM contrib_schema_migrations WHERE package='bazaar-contrib-legacy-node-migrations'`); err != nil {
		t.Fatal(err)
	}
	if err := migrateDatabase(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM messages`).Scan(&count); err != nil || count != 2 {
		t.Fatalf("messages=%d err=%v", count, err)
	}
	// A newly created database has the same final tables without a legacy migration ledger.
	if _, err := db.Exec(`DROP TABLE contrib_schema_migrations`); err != nil {
		t.Fatal(err)
	}
	if err := migrateDatabase(t.Context(), path); err != nil {
		t.Fatal(err)
	}
}

const unledgeredGlobalSeqSchema = `
CREATE TABLE messages (
    message_id TEXT PRIMARY KEY,
    seq INTEGER NOT NULL UNIQUE CHECK (seq > 0),
    direction TEXT NOT NULL CHECK (direction IN ('inbound', 'outbound')),
    agent_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    channel_session_id TEXT NOT NULL,
    channel TEXT NOT NULL,
    provider_thread_id TEXT NOT NULL,
    provider_message_id TEXT,
    provider_time_ms INTEGER,
    received_at_ms INTEGER,
    sender TEXT,
    message_type TEXT NOT NULL,
    target TEXT NOT NULL,
    target_kind TEXT NOT NULL CHECK (target_kind IN ('dm', 'group')),
    reply_to_message_id TEXT,
    body TEXT NOT NULL,
    mentions_agent INTEGER CHECK (mentions_agent IN (0, 1)),
    notifies_runtime INTEGER CHECK (notifies_runtime IN (0, 1)),
    provider_payload_ref TEXT,
    delivery_state TEXT CHECK (delivery_state IN ('pending', 'queued', 'sent', 'partial', 'failed', 'unknown')),
    provider_receipt_ref TEXT,
    created_at_ms INTEGER,
    provider_attempted_at_ms INTEGER,
    completed_at_ms INTEGER,
    error_kind TEXT,
    error_message TEXT,
    metadata_json TEXT,
    attachments_json TEXT,
    sender_id TEXT,
    sender_display_name TEXT,
    edit_version TEXT NOT NULL DEFAULT '',
    edit_of_message_id TEXT
);
CREATE VIRTUAL TABLE message_search USING fts5(
    body,
    content = 'messages',
    content_rowid = 'seq',
    tokenize = 'trigram'
);
CREATE TRIGGER message_search_insert AFTER INSERT ON messages BEGIN
    INSERT INTO message_search(rowid, body) VALUES (new.seq, new.body);
END;
CREATE TRIGGER message_search_delete AFTER DELETE ON messages BEGIN
    INSERT INTO message_search(message_search, rowid, body) VALUES ('delete', old.seq, old.body);
END;
CREATE TRIGGER message_search_update AFTER UPDATE OF body, seq ON messages BEGIN
    INSERT INTO message_search(message_search, rowid, body) VALUES ('delete', old.seq, old.body);
    INSERT INTO message_search(rowid, body) VALUES (new.seq, new.body);
END;
CREATE TABLE consumer_cursors (
    thread_id TEXT PRIMARY KEY,
    delivered_through_seq INTEGER NOT NULL,
    last_check_at_ms INTEGER,
    last_read_at_ms INTEGER,
    updated_at_ms INTEGER NOT NULL
);
`

func TestThreadScopedSeqMigrationUnledgeredAndFTS(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.sqlite3")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if _, err := db.Exec(unledgeredGlobalSeqSchema); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`
INSERT INTO messages(message_id,seq,direction,agent_id,thread_id,channel_session_id,channel,provider_thread_id,provider_message_id,received_at_ms,message_type,target,target_kind,body,mentions_agent,notifies_runtime)
VALUES
  ('m-a1',1,'inbound','agent-1','thread-a','cs-a','telegram','pt-a','p1',1000,'text','dm:cs-a','dm','alpha historic message',1,1),
  ('m-a2',2,'inbound','agent-1','thread-a','cs-a','telegram','pt-a','p2',2000,'text','dm:cs-a','dm','alpha second message',1,1),
  ('m-b5',5,'inbound','agent-1','thread-b','cs-b','telegram','pt-b','p5',3000,'text','dm:cs-b','dm','beta legacy gap',1,1);
INSERT INTO consumer_cursors(thread_id,delivered_through_seq,updated_at_ms)
VALUES ('thread-a',1,1000), ('thread-b',5,3000);
`); err != nil {
		t.Fatal(err)
	}

	if err := migrateDatabase(t.Context(), path); err != nil {
		t.Fatal(err)
	}

	// Unledgered DB remains ledger-free.
	var hasLedger bool
	if err := db.QueryRow(`SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='contrib_schema_migrations')`).Scan(&hasLedger); err != nil || hasLedger {
		t.Fatalf("unexpected ledger created: %v err=%v", hasLedger, err)
	}
	// Existing seqs and cursors are preserved verbatim.
	for id, want := range map[string]int64{"m-a1": 1, "m-a2": 2, "m-b5": 5} {
		var got int64
		if err := db.QueryRow(`SELECT seq FROM messages WHERE message_id=?`, id).Scan(&got); err != nil || got != want {
			t.Fatalf("%s seq=%d err=%v, want %d", id, got, err, want)
		}
	}
	for tid, want := range map[string]int64{"thread-a": 1, "thread-b": 5} {
		var got int64
		if err := db.QueryRow(`SELECT delivered_through_seq FROM consumer_cursors WHERE thread_id=?`, tid).Scan(&got); err != nil || got != want {
			t.Fatalf("%s cursor=%d err=%v, want %d", tid, got, err, want)
		}
	}

	// A brand-new thread can insert seq=1 without colliding with thread-a's seq=1,
	// while duplicate (thread-a, seq=1) fails.
	if _, err := db.Exec(`INSERT INTO messages(message_id,seq,direction,agent_id,thread_id,channel_session_id,channel,provider_thread_id,provider_message_id,received_at_ms,message_type,target,target_kind,body,mentions_agent,notifies_runtime)
VALUES ('m-c1',1,'inbound','agent-1','thread-c','cs-c','telegram','pt-c','pc1',4000,'text','dm:cs-c','dm','gamma fresh deploy',1,1)`); err != nil {
		t.Fatalf("thread-c seq=1 insert failed: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO messages(message_id,seq,direction,agent_id,thread_id,channel_session_id,channel,provider_thread_id,provider_message_id,received_at_ms,message_type,target,target_kind,body,mentions_agent,notifies_runtime)
VALUES ('m-a-dup',1,'inbound','agent-1','thread-a','cs-a','telegram','pt-a','pdup',4001,'text','dm:cs-a','dm','dup',1,1)`); err == nil {
		t.Fatal("duplicate (thread-a, 1) was accepted")
	}

	// FTS search resolves by message_id via rowid without cross-thread seq=1 collision.
	var matched string
	if err := db.QueryRow(`SELECT message_id FROM messages WHERE rowid IN (SELECT rowid FROM message_search WHERE message_search MATCH '{ body } : "gamma"')`).Scan(&matched); err != nil || matched != "m-c1" {
		t.Fatalf("FTS match gamma = %q err=%v", matched, err)
	}
	// FTS update and delete triggers stay in sync with implicit rowid.
	if _, err := db.Exec(`UPDATE messages SET body='delta updated copy' WHERE message_id='m-c1'`); err != nil {
		t.Fatal(err)
	}
	var hits int
	if err := db.QueryRow(`SELECT COUNT(*) FROM message_search WHERE message_search MATCH '{ body } : "gamma"'`).Scan(&hits); err != nil || hits != 0 {
		t.Fatalf("stale FTS hit after update=%d err=%v", hits, err)
	}
	if err := db.QueryRow(`SELECT message_id FROM messages WHERE rowid IN (SELECT rowid FROM message_search WHERE message_search MATCH '{ body } : "delta"')`).Scan(&matched); err != nil || matched != "m-c1" {
		t.Fatalf("FTS match delta = %q err=%v", matched, err)
	}
	if _, err := db.Exec(`DELETE FROM messages WHERE message_id='m-c1'`); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM message_search WHERE message_search MATCH '{ body } : "delta"'`).Scan(&hits); err != nil || hits != 0 {
		t.Fatalf("stale FTS hit after delete=%d err=%v", hits, err)
	}
	if _, err := db.Exec(`INSERT INTO message_search(message_search) VALUES('integrity-check')`); err != nil {
		t.Fatalf("FTS integrity-check failed: %v", err)
	}

	// Idempotent repeat migration leaves everything intact.
	if err := migrateDatabase(t.Context(), path); err != nil {
		t.Fatalf("repeat migration: %v", err)
	}
	var check string
	if err := db.QueryRow(`PRAGMA integrity_check`).Scan(&check); err != nil || check != "ok" {
		t.Fatalf("integrity=%q err=%v", check, err)
	}
}

func TestThreadScopedSeqMigrationRollbackOnFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.sqlite3")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if _, err := db.Exec(unledgeredGlobalSeqSchema); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`
INSERT INTO messages(message_id,seq,direction,agent_id,thread_id,channel_session_id,channel,provider_thread_id,provider_message_id,received_at_ms,message_type,target,target_kind,body,mentions_agent,notifies_runtime)
VALUES ('m-1',1,'inbound','agent-1','thread-a','cs-a','telegram','pt-a','p1',1000,'text','dm:cs-a','dm','rollback sentinel body',1,1);
CREATE TABLE _messages_thread_seq (blocker INTEGER);
`); err != nil {
		t.Fatal(err)
	}

	// Fails mid-transaction after DROP TABLE message_search because _messages_thread_seq already exists.
	if err := migrateDatabase(t.Context(), path); err == nil {
		t.Fatal("expected migration error when staging table already exists")
	}

	// Full transaction rolled back: messages, global UNIQUE(seq), and message_search remain intact.
	var hits int
	if err := db.QueryRow(`SELECT COUNT(*) FROM message_search WHERE message_search MATCH '"sentinel"'`).Scan(&hits); err != nil || hits != 1 {
		t.Fatalf("message_search not rolled back: hits=%d err=%v", hits, err)
	}
	if _, err := db.Exec(`INSERT INTO messages(message_id,seq,direction,agent_id,thread_id,channel_session_id,channel,provider_thread_id,provider_message_id,received_at_ms,message_type,target,target_kind,body,mentions_agent,notifies_runtime)
VALUES ('m-2',1,'inbound','agent-1','thread-b','cs-b','telegram','pt-b','p2',2000,'text','dm:cs-b','dm','other',1,1)`); err == nil {
		t.Fatal("expected original global UNIQUE(seq) to remain after rollback")
	}
	var check string
	if err := db.QueryRow(`PRAGMA integrity_check`).Scan(&check); err != nil || check != "ok" {
		t.Fatalf("integrity=%q err=%v", check, err)
	}
}
