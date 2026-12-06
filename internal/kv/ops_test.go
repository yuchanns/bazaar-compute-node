package kv

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/db"
	"github.com/yuchanns/bazaar-compute-node/internal/dbtest"
)

func readSchema(t *testing.T, name string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "messages", "testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestValuesAcrossDialects(t *testing.T) {
	tables, err := db.NewTables("app_")
	if err != nil {
		t.Fatal(err)
	}
	d, dialect := dbtest.Open(t, dbtest.Schemas{
		SQLite:   readSchema(t, "v03_schema.sql"),
		Postgres: readSchema(t, "v03_schema_postgres.sql"),
		MySQL:    readSchema(t, "v03_schema_mysql.sql"),
		Prefix:   "app_",
	})
	ops := map[string]db.Op{}
	for _, op := range Ops(tables) {
		ops[op.Name] = op
	}
	run := func(name string, args ...any) []any {
		t.Helper()
		out, err := ops[name].Run(context.Background(), d, dialect, args)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return out
	}
	binary := "\x00\xff\x01not utf-8 \xc3"
	run("kv.set", "agent-a", "chat:0", "token", "old")
	run("kv.set", "agent-a", "chat:0", "token", binary)
	run("kv.set", "agent-a", "chat:0", "session", "s")
	run("kv.set", "agent-a", "chat:1", "token", "other connection")
	run("kv.set", "agent-b", "chat:0", "token", "other agent")
	if got := run("kv.get", "agent-a", "chat:0", "token")[0]; got != binary {
		t.Fatalf("token = %q", got)
	}
	if got := run("kv.get", "agent-a", "chat:1", "token")[0]; got != "other connection" {
		t.Fatalf("chat:1 token = %q", got)
	}
	if got := run("kv.get", "agent-a", "chat:0", "missing")[0]; got != nil {
		t.Fatalf("missing = %q", got)
	}
	if got := run("kv.list", "agent-a", "chat:0", "")[0].([]any); !slices.Equal(got, []any{"session", "token"}) {
		t.Fatalf("list = %v", got)
	}
	run("kv.delete", "agent-a", "chat:0", "token")
	if got := run("kv.list", "agent-a", "chat:0", "to")[0].([]any); len(got) != 0 {
		t.Fatalf("list after delete = %v", got)
	}
	if got := run("kv.get", "agent-b", "chat:0", "token")[0]; got != "other agent" {
		t.Fatalf("agent-b token = %q", got)
	}
}
