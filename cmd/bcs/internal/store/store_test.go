package store

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/config"
)

func openTestStore(t *testing.T) *Store {
	t.Helper()
	t.Setenv("BCS_MASTER_KEY", "")
	dir := filepath.Join(t.TempDir(), ".bcs")
	box, err := config.OpenSecretBox(dir)
	if err != nil {
		t.Fatal(err)
	}
	if pgDSN := os.Getenv("BCN_TEST_POSTGRES"); pgDSN != "" {
		schema := "bcs_" + strings.ReplaceAll(uuid.NewString(), "-", "")
		adminDB, err := sql.Open("pgx", pgDSN)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := adminDB.Exec("CREATE SCHEMA " + schema); err != nil {
			_ = adminDB.Close()
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_, _ = adminDB.Exec("DROP SCHEMA " + schema + " CASCADE")
			_ = adminDB.Close()
		})
		sep := "?"
		if strings.Contains(pgDSN, "?") {
			sep = "&"
		}
		st, err := Open(context.Background(), "postgres", pgDSN+sep+"search_path="+schema, box)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		return st
	}
	if myDSN := os.Getenv("BCN_TEST_MYSQL"); myDSN != "" {
		dbName := "bcs_" + strings.ReplaceAll(uuid.NewString(), "-", "")
		adminDB, err := sql.Open("mysql", myDSN)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := adminDB.Exec("CREATE DATABASE " + dbName + " CHARACTER SET utf8mb4 COLLATE utf8mb4_bin"); err != nil {
			_ = adminDB.Close()
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_, _ = adminDB.Exec("DROP DATABASE " + dbName)
			_ = adminDB.Close()
		})
		base, query, _ := strings.Cut(myDSN, "?")
		serverPrefix := base[:strings.LastIndex(base, "/")+1]
		dsn := serverPrefix + dbName
		if query != "" {
			dsn += "?" + query
		}
		st, err := Open(context.Background(), "mysql", dsn, box)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		return st
	}
	st, err := Open(context.Background(), "sqlite", filepath.Join(dir, "bcs.sqlite3"), box)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestStoreSchemaIndexesAndExplainPlans(t *testing.T) {
	st := openTestStore(t)
	if st.Dialect() != DialectSQLite {
		t.Skip("SQLite EXPLAIN QUERY PLAN check")
	}
	ctx := context.Background()

	// Verify critical indexes exist and SQLite planner uses them instead of full table SCAN.
	queries := []struct {
		name      string
		sql       string
		wantIndex string
	}{
		{
			name:      "agents-by-agent-id",
			sql:       `EXPLAIN QUERY PLAN SELECT * FROM agents WHERE agent_id = 'a1'`,
			wantIndex: "idx_agents_agent_id",
		},
		{
			name:      "audit-by-received",
			sql:       `EXPLAIN QUERY PLAN SELECT id FROM audit_events WHERE received_at_ms < 1000 ORDER BY received_at_ms ASC LIMIT 100`,
			wantIndex: "idx_audit_received",
		},
		{
			name:      "conv-summary-directory",
			sql:       `EXPLAIN QUERY PLAN SELECT * FROM conversation_summaries WHERE computer_id = 'c1' AND agent_id = 'a1' AND review = 'approved' ORDER BY last_activity_at_ms DESC, thread_id LIMIT 50`,
			wantIndex: "idx_conv_sum_dir",
		},
	}
	for _, tc := range queries {
		rows, err := st.query(ctx, tc.sql)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		var details []string
		for rows.Next() {
			var id, parent, notused int
			var detail string
			if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
				t.Fatal(err)
			}
			details = append(details, detail)
		}
		_ = rows.Close()
		joined := strings.Join(details, " | ")
		if !strings.Contains(joined, tc.wantIndex) {
			t.Fatalf("%s plan = %q, want index %q", tc.name, joined, tc.wantIndex)
		}
	}
}

func TestStoreComputerTokenAuthRotationRBACAndAuditBatch(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	admin, err := st.CreateAccount(ctx, AdminAccountName, "Admin", AuthTypeLocal, "hash-admin")
	if err != nil {
		t.Fatal(err)
	}
	alice, err := st.CreateAccount(ctx, "alice", "Alice", AuthTypeLocal, "hash-alice")
	if err != nil {
		t.Fatal(err)
	}

	comp, tok1, err := st.EnrolComputer(ctx, "mac-mini", admin.ID)
	if err != nil {
		t.Fatal(err)
	}
	got, err := st.AuthenticateComputer(ctx, tok1)
	if err != nil || got.ID != comp.ID {
		t.Fatalf("AuthenticateComputer(tok1) = (%+v, %v)", got, err)
	}
	if _, err := st.AuthenticateComputer(ctx, comp.ID+":wrong"); err == nil {
		t.Fatal("expected invalid secret rejection")
	}

	// Token rotation invalidates old token immediately.
	tok2, err := st.RotateComputerToken(ctx, comp.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.AuthenticateComputer(ctx, tok1); err == nil {
		t.Fatal("old token unexpectedly accepted after rotation")
	}
	if _, err := st.AuthenticateComputer(ctx, tok2); err != nil {
		t.Fatalf("rotated token failed: %v", err)
	}

	// RBAC + resource sharing: alice denied initially, granted viewer after share, denied write.
	if ok, err := st.CanAccessComputer(ctx, alice, comp.ID, false); err != nil || ok {
		t.Fatalf("alice before share = (%v, %v), want false", ok, err)
	}
	if err := st.ShareComputer(ctx, comp.ID, alice.ID, "viewer"); err != nil {
		t.Fatal(err)
	}
	if ok, err := st.CanAccessComputer(ctx, alice, comp.ID, false); err != nil || !ok {
		t.Fatalf("alice viewer read = (%v, %v), want true", ok, err)
	}
	if ok, err := st.CanAccessComputer(ctx, alice, comp.ID, true); err != nil || ok {
		t.Fatalf("alice viewer write = (%v, %v), want false", ok, err)
	}
	list, err := st.ListAccessibleComputers(ctx, alice)
	if err != nil || len(list) != 1 || list[0].ID != comp.ID {
		t.Fatalf("ListAccessibleComputers(alice) = %+v, %v", list, err)
	}

	// Sync agents & verify zero-RPC listing.
	if err := st.SyncComputerAgents(ctx, comp.ID, []Agent{
		{AgentID: "bot-1", Name: "Kana", State: "running", Workspace: "/ws/kana", Channels: []string{"telegram"}, Harnesses: []string{"codex"}},
	}); err != nil {
		t.Fatal(err)
	}
	agents, err := st.ListAccessibleAgents(ctx, alice, "")
	if err != nil || len(agents) != 1 || agents[0].Name != "Kana" {
		t.Fatalf("ListAccessibleAgents(alice) = %+v, %v", agents, err)
	}

	// Single-tx batched audit ingest (idempotent on duplicate seq) + gap marker + bounded sweep.
	n, err := st.IngestAuditBatch(ctx, comp.ID, "run-1", 1, 2, 3, []AuditRecordInput{
		{Seq: 1, EventName: "node.started", OccurredAtMs: 100, PayloadJSON: `{"ok":1}`},
		{Seq: 2, EventName: "turn.completed", AgentID: "bot-1", ThreadID: "t1", OccurredAtMs: 200, PayloadJSON: `{"ok":2}`},
	})
	if err != nil || n != 2 {
		t.Fatalf("IngestAuditBatch #1 = (%d, %v), want (2, nil)", n, err)
	}
	n2, err := st.IngestAuditBatch(ctx, comp.ID, "run-1", 1, 2, 3, []AuditRecordInput{
		{Seq: 1, EventName: "node.started", OccurredAtMs: 100, PayloadJSON: `{"ok":1}`},
		{Seq: 2, EventName: "turn.completed", AgentID: "bot-1", ThreadID: "t1", OccurredAtMs: 200, PayloadJSON: `{"ok":2}`},
	})
	if err != nil || n2 != 0 {
		t.Fatalf("IngestAuditBatch duplicate = (%d, %v), want (0, nil)", n2, err)
	}
	gaps, err := st.ListRecentAuditGaps(ctx, comp.ID, 10)
	if err != nil || len(gaps) != 1 || gaps[0].DroppedCount != 3 {
		t.Fatalf("ListRecentAuditGaps after replay = %+v, %v (want exactly 1 deduplicated gap)", gaps, err)
	}
	deleted, err := st.SweepAuditBatch(ctx, time.Now().UnixMilli()+60_000, 1)
	if err != nil || deleted != 1 {
		t.Fatalf("SweepAuditBatch(limit=1) = (%d, %v), want (1, nil)", deleted, err)
	}

	// Encrypted secrets at rest.
	if err := st.SetSecret(ctx, "registry", "gitlab-corp", []byte("glpat-123")); err != nil {
		t.Fatal(err)
	}
	sec, err := st.GetSecret(ctx, "registry", "gitlab-corp")
	if err != nil || string(sec) != "glpat-123" {
		t.Fatalf("GetSecret = (%q, %v)", sec, err)
	}
}

func TestOpenSQLiteURIDSNPreserved(t *testing.T) {
	t.Setenv("BCS_MASTER_KEY", "")
	dir := filepath.Join(t.TempDir(), ".bcs")
	box, err := config.OpenSecretBox(dir)
	if err != nil {
		t.Fatal(err)
	}
	rawURI := "file:" + filepath.ToSlash(filepath.Join(dir, "uri.sqlite3")) + "?cache=shared"
	st, err := Open(context.Background(), "sqlite", rawURI, box)
	if err != nil {
		t.Fatalf("Open(file: URI): %v", err)
	}
	defer st.Close()
	if _, err := st.CreateAccount(context.Background(), "admin", "Admin", AuthTypeLocal, "h"); err != nil {
		t.Fatalf("CreateAccount on URI sqlite: %v", err)
	}
}
