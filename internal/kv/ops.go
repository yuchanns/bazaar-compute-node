// Package kv stores the values a channel keeps for itself, such as credentials it
// obtained at login, scoped to one agent's channel connection.
package kv

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/db"
)

func str(args []any, i int) string {
	if i < len(args) {
		v, _ := args[i].(string)
		return v
	}
	return ""
}

// Ops returns kv.get, kv.set, kv.delete and kv.list, each taking (agent_id, channel, ...).
func Ops(tables db.Tables) []db.Op {
	t := tables.ChannelValues
	where := ` WHERE agent_id = ? AND channel = ?`
	get := func(ctx context.Context, q db.Querier, d db.Dialect, args []any) (*string, error) {
		var value []byte
		err := q.QueryRowContext(ctx, d.Rebind(`SELECT value FROM `+t+where+` AND name = ?`), str(args, 0), str(args, 1), str(args, 2)).Scan(&value)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		v := string(value)
		return &v, nil
	}
	return []db.Op{
		{
			Name: "kv.get",
			Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
				v, err := get(ctx, q, d, args)
				if err != nil || v == nil {
					return []any{nil}, err
				}
				return []any{*v}, nil
			},
		},
		{
			Name:  "kv.set",
			Write: true,
			Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
				existing, err := get(ctx, q, d, args)
				if err != nil {
					return nil, err
				}
				agent, channel, name, value := str(args, 0), str(args, 1), str(args, 2), []byte(str(args, 3))
				now := time.Now().UnixMilli()
				if existing != nil {
					_, err = q.ExecContext(ctx, d.Rebind(`UPDATE `+t+` SET value = ?, updated_at_ms = ?`+where+` AND name = ?`), value, now, agent, channel, name)
				} else {
					_, err = q.ExecContext(ctx, d.Rebind(`INSERT INTO `+t+` (agent_id, channel, name, value, updated_at_ms) VALUES (?, ?, ?, ?, ?)`), agent, channel, name, value, now)
				}
				return nil, err
			},
		},
		{
			Name:  "kv.delete",
			Write: true,
			Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
				_, err := q.ExecContext(ctx, d.Rebind(`DELETE FROM `+t+where+` AND name = ?`), str(args, 0), str(args, 1), str(args, 2))
				return nil, err
			},
		},
		{
			Name: "kv.list",
			Run: func(ctx context.Context, q db.Querier, d db.Dialect, args []any) ([]any, error) {
				rows, err := q.QueryContext(ctx, d.Rebind(`SELECT name FROM `+t+where), str(args, 0), str(args, 1))
				if err != nil {
					return nil, err
				}
				defer rows.Close()
				prefix := str(args, 2)
				names := []any{}
				for rows.Next() {
					var name string
					if err := rows.Scan(&name); err != nil {
						return nil, err
					}
					if strings.HasPrefix(name, prefix) {
						names = append(names, name)
					}
				}
				if err := rows.Err(); err != nil {
					return nil, err
				}
				slices.SortFunc(names, func(a, b any) int { return strings.Compare(a.(string), b.(string)) })
				return []any{names}, nil
			},
		},
	}
}
