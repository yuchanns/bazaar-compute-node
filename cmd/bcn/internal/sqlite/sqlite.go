// Package sqlite is bcn's database: the 0.3 SQLite file opened with 0.3's settings and
// its final table shapes.
package sqlite

import (
	"context"
	"database/sql"
	_ "embed"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

//go:embed schema.sql
var schema string

// Open opens path with 0.3's connection settings (WAL, synchronous NORMAL, 5s busy
// timeout, idle connections kept for 60s) and creates any missing table, index or
// trigger in 0.3's final shape; existing ones are left as they are. Write
// transactions begin IMMEDIATE, so they take the write lock up front and wait out the
// busy timeout for it instead of failing when a read upgrades to a write.
func Open(ctx context.Context, path string) (*sql.DB, error) {
	q := url.Values{"_txlock": {"immediate"}}
	for _, p := range []string{"journal_mode(WAL)", "synchronous(NORMAL)", "busy_timeout(5000)"} {
		q.Add("_pragma", p)
	}
	db, err := sql.Open("sqlite", fileURI(path, q))
	if err != nil {
		return nil, err
	}
	db.SetMaxIdleConns(3)
	db.SetConnMaxIdleTime(60 * time.Second)
	if _, err := db.ExecContext(ctx, schema); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

// fileURI builds an escaped SQLite file: URI so reserved characters in path (#, ?, %)
// keep their literal filesystem meaning while preserving query parameters.
func fileURI(path string, query url.Values) string {
	u := url.URL{
		Scheme:   "file",
		OmitHost: true,
		Path:     filepath.ToSlash(path),
		RawQuery: query.Encode(),
	}
	return u.String()
}

// Database is the single-file resolver and dialect bcn hands to the node.
type Database struct {
	DB *sql.DB
}

// Resolve ignores metadata: every tenant shares the one file.
func (d Database) Resolve(context.Context, map[string]string) (*sql.DB, error) {
	return d.DB, nil
}

// Rebind keeps ? placeholders, which SQLite understands.
func (Database) Rebind(query string) string {
	return query
}

// Contains is 0.3's instr(lower(expr), lower(?)) > 0.
func (Database) Contains(expr string) string {
	return "instr(lower(" + expr + "), lower(?)) > 0"
}

// Search matches the trigram message_search index with 0.3's { body } : "term" query.
func (Database) Search(rowKey string) (string, func(string) any) {
	return rowKey + " IN (SELECT rowid FROM message_search WHERE message_search MATCH ?)", func(term string) any {
		return `{ body } : "` + strings.ReplaceAll(term, `"`, `""`) + `"`
	}
}

// CharLength is SQLite's LENGTH, which counts characters.
func (Database) CharLength(expr string) string {
	return "LENGTH(" + expr + ")"
}

// Greatest is SQLite's multi-argument MAX.
func (Database) Greatest(exprs ...string) string {
	return "MAX(" + strings.Join(exprs, ", ") + ")"
}
