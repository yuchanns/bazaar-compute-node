package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/config"
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	_ "modernc.org/sqlite"
)

// Dialect adapts SQL placeholders and minor DDL differences across SQLite, PostgreSQL, and MySQL.
type Dialect string

const (
	DialectSQLite   Dialect = "sqlite"
	DialectPostgres Dialect = "postgres"
	DialectMySQL    Dialect = "mysql"
)

func (d Dialect) Rebind(query string) string {
	if d != DialectPostgres {
		return query
	}
	var b strings.Builder
	b.Grow(len(query) + 16)
	idx := 1
	for i := 0; i < len(query); i++ {
		if query[i] == '?' {
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(idx))
			idx++
		} else {
			b.WriteByte(query[i])
		}
	}
	return b.String()
}

// Store owns the database connection pools, dialect helpers, and optional SecretBox.
// For SQLite, writes are serialized on a single-connection pool with _txlock=immediate
// while reads use a bounded concurrent WAL reader pool — avoiding SQLITE_BUSY storms
// and eliminating 0.3's startup VACUUM lock.
type Store struct {
	dialect Dialect
	readDB  *sql.DB
	writeDB *sql.DB
	writeMu sync.Mutex
	secrets *config.SecretBox
}

// Open opens and migrates the BCS database.
func Open(ctx context.Context, driver, dsn string, secrets *config.SecretBox) (*Store, error) {
	d := Dialect(strings.ToLower(strings.TrimSpace(driver)))
	if d == "" {
		d = DialectSQLite
	}

	var readDB, writeDB *sql.DB
	var err error
	switch d {
	case DialectSQLite:
		if dsn == "" {
			return nil, errors.New("sqlite dsn is required")
		}
		if dsn != ":memory:" && !strings.HasPrefix(dsn, "file:") {
			if err := os.MkdirAll(filepath.Dir(dsn), 0o700); err != nil {
				return nil, fmt.Errorf("create db directory: %w", err)
			}
		}
		writeDSN := sqliteURI(dsn, false)
		writeDB, err = sql.Open("sqlite", writeDSN)
		if err != nil {
			return nil, fmt.Errorf("open sqlite writer: %w", err)
		}
		writeDB.SetMaxOpenConns(1)
		writeDB.SetMaxIdleConns(1)
		if err := configureSQLite(ctx, writeDB, false); err != nil {
			_ = writeDB.Close()
			return nil, err
		}
		if dsn == ":memory:" {
			readDB = writeDB
		} else {
			readDSN := sqliteURI(dsn, true)
			readDB, err = sql.Open("sqlite", readDSN)
			if err != nil {
				_ = writeDB.Close()
				return nil, fmt.Errorf("open sqlite reader: %w", err)
			}
			readDB.SetMaxOpenConns(4)
			readDB.SetMaxIdleConns(4)
			if err := configureSQLite(ctx, readDB, true); err != nil {
				_ = readDB.Close()
				_ = writeDB.Close()
				return nil, err
			}
		}
	case DialectPostgres, DialectMySQL:
		sqlDriver := string(d)
		if d == DialectPostgres {
			sqlDriver = "pgx"
		}
		writeDB, err = sql.Open(sqlDriver, dsn)
		if err != nil {
			return nil, fmt.Errorf("open %s: %w", d, err)
		}
		writeDB.SetMaxOpenConns(16)
		writeDB.SetMaxIdleConns(4)
		readDB = writeDB
	default:
		return nil, fmt.Errorf("unsupported database driver %q", driver)
	}

	s := &Store{
		dialect: d,
		readDB:  readDB,
		writeDB: writeDB,
		secrets: secrets,
	}
	if err := s.migrate(ctx); err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

func sqliteURI(dsn string, readOnly bool) string {
	if dsn == ":memory:" {
		return "file::memory:?cache=shared&_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)&_txlock=immediate"
	}
	base := "file:" + filepath.ToSlash(dsn)
	q := url.Values{}
	if strings.HasPrefix(dsn, "file:") {
		var rawQuery string
		base, rawQuery, _ = strings.Cut(dsn, "?")
		if parsed, err := url.ParseQuery(rawQuery); err == nil {
			q = parsed
		}
	}
	ensurePragma := func(prefix, full string) {
		for _, v := range q["_pragma"] {
			if strings.HasPrefix(strings.ToLower(v), prefix) {
				return
			}
		}
		q.Add("_pragma", full)
	}
	ensurePragma("busy_timeout(", "busy_timeout(5000)")
	ensurePragma("foreign_keys(", "foreign_keys(ON)")
	ensurePragma("temp_store(", "temp_store(MEMORY)")
	ensurePragma("cache_size(", "cache_size(-32000)")
	if readOnly {
		ensurePragma("query_only(", "query_only(ON)")
	} else {
		if !q.Has("_txlock") {
			q.Set("_txlock", "immediate")
		}
		ensurePragma("journal_mode(", "journal_mode(WAL)")
		ensurePragma("synchronous(", "synchronous(NORMAL)")
	}
	return base + "?" + q.Encode()
}

func configureSQLite(ctx context.Context, db *sql.DB, readOnly bool) error {
	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("ping sqlite: %w", err)
	}
	if !readOnly {
		pragmas := []string{
			"PRAGMA journal_mode = WAL",
			"PRAGMA synchronous = NORMAL",
			"PRAGMA busy_timeout = 5000",
			"PRAGMA foreign_keys = ON",
			"PRAGMA temp_store = MEMORY",
			"PRAGMA cache_size = -32000",
			"PRAGMA auto_vacuum = INCREMENTAL",
		}
		for _, p := range pragmas {
			if _, err := db.ExecContext(ctx, p); err != nil {
				return fmt.Errorf("%s: %w", p, err)
			}
		}
	}
	return nil
}

func (s *Store) Dialect() Dialect { return s.dialect }

func (s *Store) Close() error {
	var firstErr error
	if s.readDB != nil && s.readDB != s.writeDB {
		if err := s.readDB.Close(); err != nil {
			firstErr = err
		}
	}
	if s.writeDB != nil {
		if err := s.writeDB.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// withTx serializes writes for SQLite and executes fn within a single transaction.
func (s *Store) withTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	if s.dialect == DialectSQLite {
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
	}
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func (s *Store) queryRow(ctx context.Context, query string, args ...any) *sql.Row {
	return s.readDB.QueryRowContext(ctx, s.dialect.Rebind(query), args...)
}

func (s *Store) query(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return s.readDB.QueryContext(ctx, s.dialect.Rebind(query), args...)
}

func (s *Store) execTx(ctx context.Context, tx *sql.Tx, query string, args ...any) (sql.Result, error) {
	return tx.ExecContext(ctx, s.dialect.Rebind(query), args...)
}
