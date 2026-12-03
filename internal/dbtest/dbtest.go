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
)

// Schemas holds the DDL schema in each dialect; tests pass their own files.
type Schemas struct {
	SQLite, Postgres, MySQL string
}

// Dialect is the test-side twin of the embedder's dialect for the opened database.
type Dialect interface {
	Rebind(query string) string
	Greatest(exprs ...string) string
	Contains(expr string) string
	CharLength(expr string) string
	Search(rowKey string) (string, func(string) any)
}

// Open returns a database holding only schema, dropped when the test ends.
func Open(t *testing.T, schemas Schemas) (*sql.DB, Dialect) {
	t.Helper()
	name := "t" + strings.ReplaceAll(uuid.NewV7().String(), "-", "")
	switch {
	case os.Getenv("BCN_TEST_POSTGRES") != "":
		return open(t, "pgx", os.Getenv("BCN_TEST_POSTGRES"), "CREATE SCHEMA "+name, "DROP SCHEMA "+name+" CASCADE",
			addParam(os.Getenv("BCN_TEST_POSTGRES"), "search_path="+name), schemas.Postgres), postgres{}
	case os.Getenv("BCN_TEST_MYSQL") != "":
		dsn := os.Getenv("BCN_TEST_MYSQL")
		base, query, _ := strings.Cut(dsn, "?")
		server := base[:strings.LastIndex(base, "/")+1]
		return open(t, "mysql", dsn, "CREATE DATABASE "+name+" CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",
			"DROP DATABASE "+name, server+name+"?"+query+"&multiStatements=true", schemas.MySQL), mysql{}
	}
	// the node's own connection settings: WAL so a test reading alongside the
	// node does not lock it out, and a busy timeout for the writers
	db, err := sql.Open("sqlite", "file:"+filepath.Join(t.TempDir(), "node.sqlite3")+
		"?_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec(schemas.SQLite); err != nil {
		t.Fatal(err)
	}
	return db, sqlite{}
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

type sqlite struct{}

func (sqlite) Rebind(q string) string        { return q }
func (sqlite) Greatest(e ...string) string   { return "MAX(" + strings.Join(e, ", ") + ")" }
func (sqlite) Contains(expr string) string   { return "instr(lower(" + expr + "), lower(?)) > 0" }
func (sqlite) CharLength(expr string) string { return "LENGTH(" + expr + ")" }
func (sqlite) Search(rowKey string) (string, func(string) any) {
	return rowKey + " IN (SELECT rowid FROM message_search WHERE message_search MATCH ?)", func(t string) any {
		return `{ body } : "` + strings.ReplaceAll(t, `"`, `""`) + `"`
	}
}

type postgres struct{}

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
func (postgres) Search(rowKey string) (string, func(string) any) {
	return rowKey + " IN (SELECT seq FROM messages WHERE strpos(lower(body), lower(?::text)) > 0)", func(t string) any { return t }
}

type mysql struct{}

func (mysql) Rebind(q string) string        { return q }
func (mysql) Greatest(e ...string) string   { return "GREATEST(" + strings.Join(e, ", ") + ")" }
func (mysql) Contains(expr string) string   { return "INSTR(LOWER(" + expr + "), LOWER(?)) > 0" }
func (mysql) CharLength(expr string) string { return "CHAR_LENGTH(" + expr + ")" }
func (mysql) Search(rowKey string) (string, func(string) any) {
	return rowKey + " IN (SELECT seq FROM messages WHERE INSTR(LOWER(body), LOWER(?)) > 0)", func(t string) any { return t }
}
