// Package dbtest opens a fresh test database in the dialect CI asks for: SQLite by
// default, PostgreSQL when BCN_TEST_POSTGRES holds a DSN, MySQL when BCN_TEST_MYSQL does.
// Only tests import it.
package dbtest

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"uuid"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	_ "modernc.org/sqlite"

	"github.com/yuchanns/bazaar-compute-node/internal/db"
)

// Schemas holds the DDL schema in each dialect; tests pass their own files.
type Schemas struct {
	SQLite, Postgres, MySQL string
}

// Dialect is the test-side twin of the embedder's dialect for the opened database.
type Dialect = db.Dialect

// Open returns a database holding only schema, dropped when the test ends.
func Open(t *testing.T, schemas Schemas) (*sql.DB, Dialect) {
	t.Helper()
	return OpenWithPrefix(t, schemas, "")
}

// OpenWithPrefix returns a database initialized with schemas prefixed by prefix,
// alongside a dialect bound to prefix.
func OpenWithPrefix(t *testing.T, schemas Schemas, prefix string) (*sql.DB, Dialect) {
	t.Helper()
	name := "t" + strings.ReplaceAll(uuid.NewV7().String(), "-", "")
	switch {
	case os.Getenv("BCN_TEST_POSTGRES") != "":
		return open(t, "pgx", os.Getenv("BCN_TEST_POSTGRES"), "CREATE SCHEMA "+name, "DROP SCHEMA "+name+" CASCADE",
			addParam(os.Getenv("BCN_TEST_POSTGRES"), "search_path="+name), PrefixSchema(schemas.Postgres, prefix)), postgres{prefix: prefix}
	case os.Getenv("BCN_TEST_MYSQL") != "":
		dsn := os.Getenv("BCN_TEST_MYSQL")
		base, query, _ := strings.Cut(dsn, "?")
		server := base[:strings.LastIndex(base, "/")+1]
		return open(t, "mysql", dsn, "CREATE DATABASE "+name+" CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",
			"DROP DATABASE "+name, server+name+"?"+query+"&multiStatements=true", PrefixSchema(schemas.MySQL, prefix)), mysql{prefix: prefix}
	}
	// the node's own connection settings: WAL so a test reading alongside the
	// node does not lock it out, _txlock=immediate so write transactions wait out
	// the busy timeout instead of failing on read-to-write upgrade
	dbConn, err := sql.Open("sqlite", "file:"+filepath.Join(t.TempDir(), "node.sqlite3")+
		"?_txlock=immediate&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { dbConn.Close() })
	if _, err := dbConn.Exec(PrefixSchema(schemas.SQLite, prefix)); err != nil {
		t.Fatal(err)
	}
	return dbConn, sqlite{prefix: prefix}
}

// PrefixSchema rewrites Core table, index, trigger, and FTS5 identifiers in a DDL
// fixture script to include prefix.
func PrefixSchema(schema, prefix string) string {
	if prefix == "" {
		return schema
	}
	replacer := strings.NewReplacer(
		"CREATE TABLE channel_sessions", "CREATE TABLE "+prefix+"channel_sessions",
		"CREATE TABLE IF NOT EXISTS channel_sessions", "CREATE TABLE IF NOT EXISTS "+prefix+"channel_sessions",
		"ON channel_sessions ", "ON "+prefix+"channel_sessions ",
		`CREATE TABLE IF NOT EXISTS "threads"`, `CREATE TABLE IF NOT EXISTS "`+prefix+`threads"`,
		"CREATE TABLE threads", "CREATE TABLE "+prefix+"threads",
		"CREATE TABLE IF NOT EXISTS threads", "CREATE TABLE IF NOT EXISTS "+prefix+"threads",
		"ON threads ", "ON "+prefix+"threads ",
		"CREATE TABLE inbound_attachments", "CREATE TABLE "+prefix+"inbound_attachments",
		"CREATE TABLE IF NOT EXISTS inbound_attachments", "CREATE TABLE IF NOT EXISTS "+prefix+"inbound_attachments",
		"CREATE TABLE runtime_attempts", "CREATE TABLE "+prefix+"runtime_attempts",
		"CREATE TABLE IF NOT EXISTS runtime_attempts", "CREATE TABLE IF NOT EXISTS "+prefix+"runtime_attempts",
		"ON runtime_attempts ", "ON "+prefix+"runtime_attempts ",
		"CREATE TABLE reminders", "CREATE TABLE "+prefix+"reminders",
		"CREATE TABLE IF NOT EXISTS reminders", "CREATE TABLE IF NOT EXISTS "+prefix+"reminders",
		"ON reminders ", "ON "+prefix+"reminders ",
		"CREATE TABLE consumer_cursors", "CREATE TABLE "+prefix+"consumer_cursors",
		"CREATE TABLE IF NOT EXISTS consumer_cursors", "CREATE TABLE IF NOT EXISTS "+prefix+"consumer_cursors",
		"CREATE TABLE messages", "CREATE TABLE "+prefix+"messages",
		"CREATE TABLE IF NOT EXISTS messages", "CREATE TABLE IF NOT EXISTS "+prefix+"messages",
		`ON "messages"`, `ON "`+prefix+`messages"`,
		"ON messages ", "ON "+prefix+"messages ",
		"ON messages(", "ON "+prefix+"messages(",
		"content = 'messages'", "content = '"+prefix+"messages'",
		"CREATE TABLE settings", "CREATE TABLE "+prefix+"settings",
		"CREATE TABLE IF NOT EXISTS settings", "CREATE TABLE IF NOT EXISTS "+prefix+"settings",
		"CREATE VIRTUAL TABLE message_search", "CREATE VIRTUAL TABLE "+prefix+"message_search",
		"CREATE VIRTUAL TABLE IF NOT EXISTS message_search", "CREATE VIRTUAL TABLE IF NOT EXISTS "+prefix+"message_search",
		"CREATE TRIGGER message_search_insert", "CREATE TRIGGER "+prefix+"message_search_insert",
		"CREATE TRIGGER IF NOT EXISTS message_search_insert", "CREATE TRIGGER IF NOT EXISTS "+prefix+"message_search_insert",
		"CREATE TRIGGER message_search_delete", "CREATE TRIGGER "+prefix+"message_search_delete",
		"CREATE TRIGGER IF NOT EXISTS message_search_delete", "CREATE TRIGGER IF NOT EXISTS "+prefix+"message_search_delete",
		"CREATE TRIGGER message_search_update", "CREATE TRIGGER "+prefix+"message_search_update",
		"CREATE TRIGGER IF NOT EXISTS message_search_update", "CREATE TRIGGER IF NOT EXISTS "+prefix+"message_search_update",
		"INSERT INTO message_search(rowid", "INSERT INTO "+prefix+"message_search(rowid",
		"INSERT INTO message_search(message_search,", "INSERT INTO "+prefix+"message_search("+prefix+"message_search,",
		"CREATE INDEX idx_", "CREATE INDEX "+prefix+"idx_",
		"CREATE INDEX IF NOT EXISTS idx_", "CREATE INDEX IF NOT EXISTS "+prefix+"idx_",
		`CREATE UNIQUE INDEX "idx_`, `CREATE UNIQUE INDEX "`+prefix+`idx_`,
		"CREATE UNIQUE INDEX idx_", "CREATE UNIQUE INDEX "+prefix+"idx_",
		"CREATE UNIQUE INDEX IF NOT EXISTS idx_", "CREATE UNIQUE INDEX IF NOT EXISTS "+prefix+"idx_",
	)
	return replacer.Replace(schema)
}

func open(t *testing.T, driver, adminDSN, create, drop, dsn, schema string) *sql.DB {
	t.Helper()
	admin, err := sql.Open(driver, adminDSN)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(create); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		admin.Exec(drop)
		admin.Close()
	})
	db, err := sql.Open(driver, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec(schema); err != nil {
		t.Fatal(err)
	}
	return db
}

func addParam(dsn, param string) string {
	if strings.Contains(dsn, "?") {
		return dsn + "&" + param
	}
	return dsn + "?" + param
}

type sqlite struct{ prefix string }

func (s sqlite) WithTablePrefix(prefix string) db.Dialect { return sqlite{prefix: prefix} }
func (sqlite) Rebind(q string) string                     { return q }
func (sqlite) Greatest(e ...string) string                { return "MAX(" + strings.Join(e, ", ") + ")" }
func (sqlite) Contains(expr string) string                { return "instr(lower(" + expr + "), lower(?)) > 0" }
func (sqlite) CharLength(expr string) string              { return "LENGTH(" + expr + ")" }
func (s sqlite) Search(rowKey string) (string, func(string) any) {
	key := rowKey
	if key == "seq" {
		key = "search_id"
	} else if strings.HasSuffix(key, ".seq") {
		key = strings.TrimSuffix(key, ".seq") + ".search_id"
	}
	searchTable := s.prefix + "message_search"
	return key + " IN (SELECT rowid FROM " + searchTable + " WHERE " + searchTable + " MATCH ?)", func(t string) any {
		return `{ body } : "` + strings.ReplaceAll(t, `"`, `""`) + `"`
	}
}

type postgres struct{ prefix string }

func (p postgres) WithTablePrefix(prefix string) db.Dialect { return postgres{prefix: prefix} }

// Rebind numbers the ? placeholders outside string literals as $1, $2, ...
func (postgres) Rebind(q string) string {
	var b strings.Builder
	n, quoted := 0, false
	for _, r := range q {
		switch {
		case r == '\'':
			quoted = !quoted
		case r == '?' && !quoted:
			n++
			fmt.Fprintf(&b, "$%d", n)
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}
func (postgres) Greatest(e ...string) string { return "GREATEST(" + strings.Join(e, ", ") + ")" }
func (postgres) Contains(expr string) string {
	return "strpos(lower(" + expr + "), lower(?::text)) > 0"
}
func (postgres) CharLength(expr string) string { return "LENGTH((" + expr + ")::text)" }
func (p postgres) Search(rowKey string) (string, func(string) any) {
	return rowKey + " IN (SELECT seq FROM " + p.prefix + "messages WHERE strpos(lower(body), lower(?::text)) > 0)", func(t string) any { return t }
}

type mysql struct{ prefix string }

func (m mysql) WithTablePrefix(prefix string) db.Dialect { return mysql{prefix: prefix} }
func (mysql) Rebind(q string) string                     { return q }
func (mysql) Greatest(e ...string) string                { return "GREATEST(" + strings.Join(e, ", ") + ")" }
func (mysql) Contains(expr string) string                { return "INSTR(LOWER(" + expr + "), LOWER(?)) > 0" }
func (mysql) CharLength(expr string) string              { return "CHAR_LENGTH(" + expr + ")" }
func (m mysql) Search(rowKey string) (string, func(string) any) {
	return rowKey + " IN (SELECT seq FROM " + m.prefix + "messages WHERE INSTR(LOWER(body), LOWER(?)) > 0)", func(t string) any { return t }
}
