package hostio

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	_ "modernc.org/sqlite"
)

func readFile(resolved, original, workspace string, opts table) ([]byte, error) {
	if field[bool](opts, "no_follow") {
		full, err := within(workspace, original)
		if err != nil {
			return nil, err
		}
		full, err = filepath.Abs(full)
		if err != nil {
			return nil, err
		}
		if full != resolved {
			return nil, fmt.Errorf("fs.read: symbolic links are not allowed")
		}
	}
	f, err := os.Open(resolved)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	limit := field[int64](opts, "max_bytes")
	if limit < 0 {
		return nil, fmt.Errorf("fs.read: negative byte limit")
	}
	if field[bool](opts, "tail") {
		if limit == 0 {
			return nil, fmt.Errorf("fs.read: tail requires max_bytes")
		}
		info, err := f.Stat()
		if err != nil {
			return nil, err
		}
		if _, err := f.Seek(max(0, info.Size()-limit), io.SeekStart); err != nil {
			return nil, err
		}
	}
	var reader io.Reader = f
	if limit > 0 {
		reader = io.LimitReader(f, limit)
	}
	return io.ReadAll(reader)
}

// sqlite_select exposes bounded table reads, not SQL execution. Identifiers are
// quoted and filter values bound; a plugin cannot attach another unapproved file.
func (s *service) sqliteSelect(c caller, session int32, args []any) {
	opts := arg[table](args, 0)
	s.async(c, session, field[int64](opts, "timeout_ms"), func(ctx context.Context) ([]any, error) {
		filename, err := readable(c, field[string](opts, "path"))
		if err != nil {
			return nil, err
		}
		uri := url.URL{Scheme: "file", Path: filepath.ToSlash(filename), RawQuery: "mode=ro&_pragma=query_only(1)"}
		db, err := sql.Open("sqlite", uri.String())
		if err != nil {
			return nil, err
		}
		defer db.Close()
		return selectSQLite(ctx, db, opts)
	})
}

func selectSQLite(ctx context.Context, db *sql.DB, opts table) ([]any, error) {
	quote := func(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }
	columns := list(opts, "columns")
	if len(columns) == 0 || field[string](opts, "table") == "" {
		return nil, fmt.Errorf("sqlite_select: table and columns are required")
	}
	parts, params := make([]string, len(columns)), []any{}
	for i, col := range columns {
		parts[i] = quote(col)
		if limit := field[int64](field[table](opts, "text_limits"), col); limit > 0 {
			parts[i] = "substr(" + parts[i] + ", 1, ?)"
			params = append(params, limit)
		}
	}
	query := "SELECT " + strings.Join(parts, ", ") + " FROM " + quote(field[string](opts, "table"))
	where := field[table](opts, "where")
	for i := int64(1); i <= int64(len(where)); i++ {
		condition, ok := where[i].(table)
		if !ok {
			return nil, fmt.Errorf("sqlite_select: invalid condition")
		}
		column, _ := condition[int64(1)].(string)
		op, _ := condition[int64(2)].(string)
		switch op {
		case "=", "!=", ">", ">=", "<", "<=":
		default:
			return nil, fmt.Errorf("sqlite_select: invalid comparison")
		}
		if i == 1 {
			query += " WHERE "
		} else {
			query += " AND "
		}
		query += quote(column) + " " + op + " ?"
		params = append(params, condition[int64(3)])
	}
	if order := field[string](opts, "order_by"); order != "" {
		query += " ORDER BY " + quote(order)
		if field[bool](opts, "descending") {
			query += " DESC"
		}
	}
	limit := field[int64](opts, "limit")
	if limit == 0 {
		limit = 100
	}
	if limit < 1 || limit > 10000 {
		return nil, fmt.Errorf("sqlite_select: limit must be 1..10000")
	}
	query += " LIMIT ?"
	params = append(params, limit)
	rows, err := db.QueryContext(ctx, query, params...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []any{}
	for rows.Next() {
		values, dest := make([]any, len(columns)), make([]any, len(columns))
		for i := range values {
			dest[i] = &values[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		row := make(map[string]any, len(columns))
		for i, v := range values {
			if b, ok := v.([]byte); ok {
				v = string(b)
			}
			row[columns[i]] = v
		}
		out = append(out, row)
	}
	return []any{out}, rows.Err()
}
