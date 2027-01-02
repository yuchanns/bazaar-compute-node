package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
)

const computerTokenHashPrefix = "sha256:"

type Computer struct {
	ID            string
	Name          string
	OwnerID       string
	Status        string
	LastSeenMs    int64
	PluginVersion string
	CreatedAtMs   int64
	AgentCount    int
}

type Agent struct {
	ComputerID    string
	ComputerName  string
	ComputerState string
	AgentID       string
	Name          string
	State         string
	Workspace     string
	Channels      []string
	Harnesses     []string
	MetaJSON      string
	UpdatedAtMs   int64
}

type AuditEvent struct {
	ID           int64
	ComputerID   string
	RunID        string
	Seq          int64
	EventName    string
	AgentID      string
	ThreadID     string
	OccurredAtMs int64
	ReceivedAtMs int64
	PayloadJSON  string
}

type AuditGap struct {
	ID           int64
	ComputerID   string
	RunID        string
	SeqStart     int64
	SeqEnd       int64
	DroppedCount int64
	RecordedAtMs int64
}

func generateComputerSecret() (plain, digest string, err error) {
	var raw [32]byte
	if _, err = io.ReadFull(rand.Reader, raw[:]); err != nil {
		return "", "", err
	}
	plain = base64.RawURLEncoding.EncodeToString(raw[:])
	sum := sha256.Sum256([]byte(plain))
	return plain, computerTokenHashPrefix + hex.EncodeToString(sum[:]), nil
}

func verifyComputerSecret(plain, storedHash string) bool {
	wantHex, ok := strings.CutPrefix(storedHash, computerTokenHashPrefix)
	if !ok {
		return false
	}
	wantBytes, err := hex.DecodeString(wantHex)
	if err != nil || len(wantBytes) != sha256.Size {
		return false
	}
	got := sha256.Sum256([]byte(plain))
	return subtle.ConstantTimeCompare(got[:], wantBytes) == 1
}

// EnrolComputer registers a new computer owned by ownerID and returns its one-time
// "<computer_id>:<secret>" bearer token.
func (s *Store) EnrolComputer(ctx context.Context, name, ownerID string) (Computer, string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return Computer{}, "", errors.New("computer name is required")
	}
	if len([]rune(name)) > 100 {
		name = string([]rune(name)[:100])
	}
	secret, digest, err := generateComputerSecret()
	if err != nil {
		return Computer{}, "", err
	}
	c := Computer{
		ID:          newID(),
		Name:        name,
		OwnerID:     ownerID,
		Status:      "offline",
		CreatedAtMs: time.Now().UnixMilli(),
	}
	if err := s.withTx(ctx, func(tx *sql.Tx) error {
		_, err := s.execTx(ctx, tx,
			`INSERT INTO computers (id, name, secret_hash, owner_id, status, last_seen_ms, plugin_version, created_at_ms) VALUES (?, ?, ?, ?, 'offline', 0, '', ?)`,
			c.ID, c.Name, digest, c.OwnerID, c.CreatedAtMs,
		)
		return err
	}); err != nil {
		return Computer{}, "", err
	}
	return c, c.ID + ":" + secret, nil
}

// RotateComputerToken replaces the computer's token secret hash and returns the new token.
func (s *Store) RotateComputerToken(ctx context.Context, computerID string) (string, error) {
	secret, digest, err := generateComputerSecret()
	if err != nil {
		return "", err
	}
	err = s.withTx(ctx, func(tx *sql.Tx) error {
		res, err := s.execTx(ctx, tx, `UPDATE computers SET secret_hash = ? WHERE id = ?`, digest, computerID)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrNotFound
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return computerID + ":" + secret, nil
}

// AuthenticateComputer validates a "<computer_id>:<secret>" bearer token in O(1) time
// using SHA-256 + constant-time comparison (eliminating 0.3's per-request scrypt bottleneck).
func (s *Store) AuthenticateComputer(ctx context.Context, token string) (Computer, error) {
	compID, secret, ok := strings.Cut(strings.TrimSpace(token), ":")
	if !ok || compID == "" || secret == "" {
		return Computer{}, ErrNotFound
	}
	var c Computer
	var hash string
	err := s.queryRow(ctx,
		`SELECT id, name, owner_id, status, last_seen_ms, plugin_version, created_at_ms, secret_hash FROM computers WHERE id = ?`,
		compID,
	).Scan(&c.ID, &c.Name, &c.OwnerID, &c.Status, &c.LastSeenMs, &c.PluginVersion, &c.CreatedAtMs, &hash)
	if errors.Is(err, sql.ErrNoRows) {
		return Computer{}, ErrNotFound
	}
	if err != nil {
		return Computer{}, err
	}
	if !verifyComputerSecret(secret, hash) {
		return Computer{}, ErrNotFound
	}
	return c, nil
}

func (s *Store) GetComputer(ctx context.Context, computerID string) (Computer, error) {
	var c Computer
	err := s.queryRow(ctx, `
		SELECT c.id, c.name, c.owner_id, c.status, c.last_seen_ms, c.plugin_version, c.created_at_ms,
		       (SELECT COUNT(1) FROM agents a WHERE a.computer_id = c.id)
		FROM computers c WHERE c.id = ?
	`, computerID).Scan(&c.ID, &c.Name, &c.OwnerID, &c.Status, &c.LastSeenMs, &c.PluginVersion, &c.CreatedAtMs, &c.AgentCount)
	if errors.Is(err, sql.ErrNoRows) {
		return Computer{}, ErrNotFound
	}
	return c, err
}

// CanManageComputer reports whether acc owns computerID or holds global computers.manage/admin
// (required for destructive/sharing/token-rotation actions; NOT granted to shared operators).
func (s *Store) CanManageComputer(ctx context.Context, acc Account, computerID string) (bool, error) {
	if acc.IsAdmin() {
		return true, nil
	}
	if ok, err := s.HasPermission(ctx, acc, PermComputersManage); err != nil || ok {
		return ok, err
	}
	var ownerID string
	err := s.queryRow(ctx, `SELECT owner_id FROM computers WHERE id = ?`, computerID).Scan(&ownerID)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return ownerID == acc.ID, nil
}

// CanAccessAgent evaluates whether acc may view agents hosted on computerID, matching
// ListAccessibleAgents by honoring agents.view / agents.manage in addition to computer access.
func (s *Store) CanAccessAgent(ctx context.Context, acc Account, computerID string) (bool, error) {
	if acc.IsAdmin() {
		return true, nil
	}
	perms, err := s.EffectivePermissions(ctx, acc)
	if err != nil {
		return false, err
	}
	if perms[PermAgentsManage] || perms[PermAgentsView] || perms[PermComputersManage] || perms[PermComputersView] {
		return true, nil
	}
	return s.CanAccessComputer(ctx, acc, computerID, false)
}

// CanAccessComputer evaluates owner, share, and RBAC permission in a single query.
func (s *Store) CanAccessComputer(ctx context.Context, acc Account, computerID string, write bool) (bool, error) {
	if acc.IsAdmin() {
		return true, nil
	}
	perms, err := s.EffectivePermissions(ctx, acc)
	if err != nil {
		return false, err
	}
	if perms[PermComputersManage] {
		return true, nil
	}
	if !write && perms[PermComputersView] {
		return true, nil
	}
	var ownerID string
	var shareRole sql.NullString
	err = s.queryRow(ctx, `
		SELECT c.owner_id, rs.role
		FROM computers c
		LEFT JOIN resource_shares rs
			ON rs.resource_type = 'computer' AND rs.resource_id = c.id AND rs.account_id = ?
		WHERE c.id = ?
	`, acc.ID, computerID).Scan(&ownerID, &shareRole)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if ownerID == acc.ID {
		return true, nil
	}
	if !shareRole.Valid {
		return false, nil
	}
	if write {
		return shareRole.String == "operator", nil
	}
	return shareRole.String == "viewer" || shareRole.String == "operator", nil
}

// ListAccessibleComputers returns every computer visible to acc in one query (zero N+1).
func (s *Store) ListAccessibleComputers(ctx context.Context, acc Account) ([]Computer, error) {
	perms, err := s.EffectivePermissions(ctx, acc)
	if err != nil {
		return nil, err
	}
	var rows *sql.Rows
	if acc.IsAdmin() || perms[PermComputersManage] || perms[PermComputersView] {
		rows, err = s.query(ctx, `
			SELECT c.id, c.name, c.owner_id, c.status, c.last_seen_ms, c.plugin_version, c.created_at_ms,
			       (SELECT COUNT(1) FROM agents a WHERE a.computer_id = c.id)
			FROM computers c
			ORDER BY c.created_at_ms ASC, c.id ASC
		`)
	} else {
		rows, err = s.query(ctx, `
			SELECT c.id, c.name, c.owner_id, c.status, c.last_seen_ms, c.plugin_version, c.created_at_ms,
			       (SELECT COUNT(1) FROM agents a WHERE a.computer_id = c.id)
			FROM computers c
			WHERE c.owner_id = ?
			   OR EXISTS (
				   SELECT 1 FROM resource_shares rs
				   WHERE rs.resource_type = 'computer' AND rs.resource_id = c.id AND rs.account_id = ?
			   )
			ORDER BY c.created_at_ms ASC, c.id ASC
		`, acc.ID, acc.ID)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Computer
	for rows.Next() {
		var c Computer
		if err := rows.Scan(&c.ID, &c.Name, &c.OwnerID, &c.Status, &c.LastSeenMs, &c.PluginVersion, &c.CreatedAtMs, &c.AgentCount); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *Store) RenameComputer(ctx context.Context, computerID, name string) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return errors.New("computer name is required")
	}
	if len([]rune(name)) > 100 {
		name = string([]rune(name)[:100])
	}
	return s.withTx(ctx, func(tx *sql.Tx) error {
		res, err := s.execTx(ctx, tx, `UPDATE computers SET name = ? WHERE id = ?`, name, computerID)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrNotFound
		}
		return nil
	})
}

func (s *Store) DeleteComputer(ctx context.Context, computerID string) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		if _, err := s.execTx(ctx, tx, `DELETE FROM resource_shares WHERE resource_type = 'computer' AND resource_id = ?`, computerID); err != nil {
			return err
		}
		res, err := s.execTx(ctx, tx, `DELETE FROM computers WHERE id = ?`, computerID)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrNotFound
		}
		return nil
	})
}

func (s *Store) SetComputerConnectionState(ctx context.Context, computerID, status, pluginVersion string) error {
	now := time.Now().UnixMilli()
	return s.withTx(ctx, func(tx *sql.Tx) error {
		if pluginVersion != "" {
			_, err := s.execTx(ctx, tx,
				`UPDATE computers SET status = ?, last_seen_ms = ?, plugin_version = ? WHERE id = ?`,
				status, now, pluginVersion, computerID,
			)
			return err
		}
		_, err := s.execTx(ctx, tx,
			`UPDATE computers SET status = ?, last_seen_ms = ? WHERE id = ?`,
			status, now, computerID,
		)
		return err
	})
}

// MarkAllComputersOffline resets transient online flags cleanly on server startup.
func (s *Store) MarkAllComputersOffline(ctx context.Context) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		_, err := s.execTx(ctx, tx, `UPDATE computers SET status = 'offline' WHERE status != 'offline'`)
		return err
	})
}

// SyncComputerAgents atomically reconciles a computer's local agent directory snapshot.
func (s *Store) SyncComputerAgents(ctx context.Context, computerID string, agents []Agent) error {
	now := time.Now().UnixMilli()
	return s.withTx(ctx, func(tx *sql.Tx) error {
		keep := make(map[string]struct{}, len(agents))
		for _, a := range agents {
			if a.AgentID == "" {
				continue
			}
			keep[a.AgentID] = struct{}{}
			chJSON, _ := json.Marshal(nonNilStrings(a.Channels))
			haJSON, _ := json.Marshal(nonNilStrings(a.Harnesses))
			meta := a.MetaJSON
			if meta == "" {
				meta = "{}"
			}
			state := a.State
			if state == "" {
				state = "stopped"
			}
			name := a.Name
			if name == "" {
				name = a.AgentID
			}
			upsertAgent := `
				INSERT INTO agents (computer_id, agent_id, name, state, workspace, channels_json, harnesses_json, meta_json, updated_at_ms)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
				ON CONFLICT (computer_id, agent_id) DO UPDATE SET
					name = excluded.name,
					state = excluded.state,
					workspace = excluded.workspace,
					channels_json = excluded.channels_json,
					harnesses_json = excluded.harnesses_json,
					meta_json = excluded.meta_json,
					updated_at_ms = excluded.updated_at_ms
			`
			if s.dialect == DialectMySQL {
				upsertAgent = `
					INSERT INTO agents (computer_id, agent_id, name, state, workspace, channels_json, harnesses_json, meta_json, updated_at_ms)
					VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) AS new_row
					ON DUPLICATE KEY UPDATE
						name = new_row.name,
						state = new_row.state,
						workspace = new_row.workspace,
						channels_json = new_row.channels_json,
						harnesses_json = new_row.harnesses_json,
						meta_json = new_row.meta_json,
						updated_at_ms = new_row.updated_at_ms
				`
			}
			if _, err := s.execTx(ctx, tx, upsertAgent, computerID, a.AgentID, name, state, a.Workspace, string(chJSON), string(haJSON), meta, now); err != nil {
				return err
			}
		}
		// Prune removed agents belonging to this computer.
		rows, err := tx.QueryContext(ctx, s.dialect.Rebind(`SELECT agent_id FROM agents WHERE computer_id = ?`), computerID)
		if err != nil {
			return err
		}
		var stale []string
		for rows.Next() {
			var aid string
			if err := rows.Scan(&aid); err != nil {
				_ = rows.Close()
				return err
			}
			if _, ok := keep[aid]; !ok {
				stale = append(stale, aid)
			}
		}
		if err := rows.Close(); err != nil {
			return err
		}
		for _, aid := range stale {
			if _, err := s.execTx(ctx, tx, `DELETE FROM agents WHERE computer_id = ? AND agent_id = ?`, computerID, aid); err != nil {
				return err
			}
		}
		return nil
	})
}

func nonNilStrings(in []string) []string {
	if in == nil {
		return []string{}
	}
	return in
}

// ListAccessibleAgents returns indexed local agent snapshots for all computers visible to acc
// (zero remote RPCs on initial page load).
func (s *Store) ListAccessibleAgents(ctx context.Context, acc Account, computerFilter string) ([]Agent, error) {
	perms, err := s.EffectivePermissions(ctx, acc)
	if err != nil {
		return nil, err
	}
	allVisible := acc.IsAdmin() || perms[PermAgentsManage] || perms[PermAgentsView] || perms[PermComputersManage] || perms[PermComputersView]
	var query string
	var args []any
	if allVisible {
		query = `
			SELECT a.computer_id, c.name, c.status, a.agent_id, a.name, a.state, a.workspace,
			       a.channels_json, a.harnesses_json, a.meta_json, a.updated_at_ms
			FROM agents a
			JOIN computers c ON c.id = a.computer_id
		`
		if computerFilter != "" {
			query += ` WHERE a.computer_id = ?`
			args = append(args, computerFilter)
		}
		query += ` ORDER BY c.name ASC, a.name ASC, a.agent_id ASC`
	} else {
		query = `
			SELECT a.computer_id, c.name, c.status, a.agent_id, a.name, a.state, a.workspace,
			       a.channels_json, a.harnesses_json, a.meta_json, a.updated_at_ms
			FROM agents a
			JOIN computers c ON c.id = a.computer_id
			WHERE (c.owner_id = ? OR EXISTS (
				SELECT 1 FROM resource_shares rs
				WHERE rs.resource_type = 'computer' AND rs.resource_id = c.id AND rs.account_id = ?
			))
		`
		args = append(args, acc.ID, acc.ID)
		if computerFilter != "" {
			query += ` AND a.computer_id = ?`
			args = append(args, computerFilter)
		}
		query += ` ORDER BY c.name ASC, a.name ASC, a.agent_id ASC`
	}
	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Agent
	for rows.Next() {
		a, err := scanAgent(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *Store) GetAgent(ctx context.Context, computerID, agentID string) (Agent, error) {
	a, err := scanAgent(s.queryRow(ctx, `
		SELECT a.computer_id, c.name, c.status, a.agent_id, a.name, a.state, a.workspace,
		       a.channels_json, a.harnesses_json, a.meta_json, a.updated_at_ms
		FROM agents a
		JOIN computers c ON c.id = a.computer_id
		WHERE a.computer_id = ? AND a.agent_id = ?
	`, computerID, agentID).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return Agent{}, ErrNotFound
	}
	return a, err
}

func scanAgent(scan func(dest ...any) error) (Agent, error) {
	var a Agent
	var chRaw, haRaw string
	if err := scan(
		&a.ComputerID, &a.ComputerName, &a.ComputerState,
		&a.AgentID, &a.Name, &a.State, &a.Workspace,
		&chRaw, &haRaw, &a.MetaJSON, &a.UpdatedAtMs,
	); err != nil {
		return Agent{}, err
	}
	_ = json.Unmarshal([]byte(chRaw), &a.Channels)
	_ = json.Unmarshal([]byte(haRaw), &a.Harnesses)
	return a, nil
}

// AuditRecordInput represents one parsed raw audit JSON item from a Starlink EVENT_BATCH.
type AuditRecordInput struct {
	Seq          int64
	EventName    string
	AgentID      string
	ThreadID     string
	OccurredAtMs int64
	PayloadJSON  string
}

// IngestAuditBatch persists an entire EVENT_BATCH, optional dropped_count gap marker,
// and audit cursor advancement inside ONE database transaction (eliminating 0.3's per-event fsync).
func (s *Store) IngestAuditBatch(
	ctx context.Context,
	computerID, runID string,
	seqStart, seqEnd, droppedCount int64,
	records []AuditRecordInput,
) (int, error) {
	now := time.Now().UnixMilli()
	inserted := 0
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		insertAudit := `
			INSERT INTO audit_events (computer_id, run_id, seq, event_name, agent_id, thread_id, occurred_at_ms, received_at_ms, payload_json)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT (computer_id, run_id, seq) DO NOTHING
		`
		if s.dialect == DialectMySQL {
			insertAudit = `
				INSERT IGNORE INTO audit_events (computer_id, run_id, seq, event_name, agent_id, thread_id, occurred_at_ms, received_at_ms, payload_json)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
			`
		}
		for _, r := range records {
			res, err := s.execTx(ctx, tx, insertAudit, computerID, runID, r.Seq, r.EventName, r.AgentID, r.ThreadID, r.OccurredAtMs, now, r.PayloadJSON)
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n > 0 {
				inserted++
			}
		}
		if droppedCount > 0 {
			insertGap := `
				INSERT INTO audit_gaps (computer_id, run_id, seq_start, seq_end, dropped_count, recorded_at_ms)
				VALUES (?, ?, ?, ?, ?, ?)
				ON CONFLICT (computer_id, run_id, seq_start, seq_end) DO NOTHING
			`
			if s.dialect == DialectMySQL {
				insertGap = `
					INSERT IGNORE INTO audit_gaps (computer_id, run_id, seq_start, seq_end, dropped_count, recorded_at_ms)
					VALUES (?, ?, ?, ?, ?, ?)
				`
			}
			if _, err := s.execTx(ctx, tx, insertGap, computerID, runID, seqStart, seqEnd, droppedCount, now); err != nil {
				return err
			}
		}
		if runID != "" {
			upsertCursor := `
				INSERT INTO audit_cursors (computer_id, run_id, last_seq, updated_at_ms)
				VALUES (?, ?, ?, ?)
				ON CONFLICT (computer_id, run_id) DO UPDATE SET
					last_seq = CASE WHEN excluded.last_seq > audit_cursors.last_seq THEN excluded.last_seq ELSE audit_cursors.last_seq END,
					updated_at_ms = excluded.updated_at_ms
			`
			if s.dialect == DialectMySQL {
				upsertCursor = `
					INSERT INTO audit_cursors (computer_id, run_id, last_seq, updated_at_ms)
					VALUES (?, ?, ?, ?) AS new_row
					ON DUPLICATE KEY UPDATE
						last_seq = GREATEST(audit_cursors.last_seq, new_row.last_seq),
						updated_at_ms = new_row.updated_at_ms
				`
			}
			if _, err := s.execTx(ctx, tx, upsertCursor, computerID, runID, seqEnd, now); err != nil {
				return err
			}
		}
		return nil
	})
	return inserted, err
}

func (s *Store) ListRecentAuditEvents(ctx context.Context, computerID string, limit int) ([]AuditEvent, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.query(ctx, `
		SELECT id, computer_id, run_id, seq, event_name, agent_id, thread_id, occurred_at_ms, received_at_ms, payload_json
		FROM audit_events
		WHERE computer_id = ?
		ORDER BY id DESC
		LIMIT ?
	`, computerID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AuditEvent
	for rows.Next() {
		var e AuditEvent
		if err := rows.Scan(&e.ID, &e.ComputerID, &e.RunID, &e.Seq, &e.EventName, &e.AgentID, &e.ThreadID, &e.OccurredAtMs, &e.ReceivedAtMs, &e.PayloadJSON); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *Store) ListRecentAuditGaps(ctx context.Context, computerID string, limit int) ([]AuditGap, error) {
	if limit <= 0 || limit > 50 {
		limit = 10
	}
	rows, err := s.query(ctx, `
		SELECT id, computer_id, run_id, seq_start, seq_end, dropped_count, recorded_at_ms
		FROM audit_gaps
		WHERE computer_id = ?
		ORDER BY id DESC
		LIMIT ?
	`, computerID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AuditGap
	for rows.Next() {
		var g AuditGap
		if err := rows.Scan(&g.ID, &g.ComputerID, &g.RunID, &g.SeqStart, &g.SeqEnd, &g.DroppedCount, &g.RecordedAtMs); err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

// SweepAuditBatch deletes at most batchLimit expired audit rows in a single short transaction
// (avoiding 0.3's full-table-scan lock bomb) and performs bounded incremental page reclamation on SQLite.
func (s *Store) SweepAuditBatch(ctx context.Context, cutoffMs int64, batchLimit int) (int64, error) {
	if batchLimit <= 0 {
		batchLimit = 500
	}
	var deleted int64
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		q := `
			DELETE FROM audit_events
			WHERE id IN (SELECT id FROM audit_events WHERE received_at_ms < ? ORDER BY received_at_ms ASC LIMIT ?)
		`
		if s.dialect == DialectMySQL {
			q = `DELETE FROM audit_events WHERE received_at_ms < ? ORDER BY received_at_ms ASC LIMIT ?`
		}
		res, err := s.execTx(ctx, tx, q, cutoffMs, batchLimit)
		if err != nil {
			return err
		}
		deleted, _ = res.RowsAffected()
		return nil
	})
	if err != nil {
		return 0, err
	}
	if deleted > 0 && s.dialect == DialectSQLite {
		s.writeMu.Lock()
		_, _ = s.writeDB.ExecContext(ctx, "PRAGMA incremental_vacuum(64)")
		s.writeMu.Unlock()
	}
	return deleted, nil
}

// SetSecret encrypts plaintext via SecretBox bound to namespace/key and stores it.
func (s *Store) SetSecret(ctx context.Context, namespace, key string, plaintext []byte) error {
	if s.secrets == nil {
		return errors.New("secret box not configured")
	}
	ct, err := s.secrets.Encrypt(plaintext, []byte(namespace+"/"+key))
	if err != nil {
		return err
	}
	now := time.Now().UnixMilli()
	return s.withTx(ctx, func(tx *sql.Tx) error {
		q := `
			INSERT INTO secrets (namespace, secret_key, ciphertext, updated_at_ms)
			VALUES (?, ?, ?, ?)
			ON CONFLICT (namespace, secret_key) DO UPDATE SET
				ciphertext = excluded.ciphertext,
				updated_at_ms = excluded.updated_at_ms
		`
		if s.dialect == DialectMySQL {
			q = `
				INSERT INTO secrets (namespace, secret_key, ciphertext, updated_at_ms)
				VALUES (?, ?, ?, ?) AS new_row
				ON DUPLICATE KEY UPDATE
					ciphertext = new_row.ciphertext,
					updated_at_ms = new_row.updated_at_ms
			`
		}
		_, err := s.execTx(ctx, tx, q, namespace, key, ct, now)
		return err
	})
}

func (s *Store) GetSecret(ctx context.Context, namespace, key string) ([]byte, error) {
	if s.secrets == nil {
		return nil, errors.New("secret box not configured")
	}
	var ct string
	err := s.queryRow(ctx, `SELECT ciphertext FROM secrets WHERE namespace = ? AND secret_key = ?`, namespace, key).Scan(&ct)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return s.secrets.Decrypt(ct, []byte(namespace+"/"+key))
}

func FormatStoreError(err error) string {
	if err == nil {
		return ""
	}
	return fmt.Sprintf("%v", err)
}
