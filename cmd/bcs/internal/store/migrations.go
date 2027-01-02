package store

import (
	"context"
	"fmt"
	"time"
)

type migration struct {
	version int
	name    string
	stmts   func(Dialect) []string
}

var migrations = []migration{
	{
		version: 1,
		name:    "001_initial_schema",
		stmts: func(d Dialect) []string {
			autoPK := "INTEGER PRIMARY KEY AUTOINCREMENT"
			idCol := "TEXT"
			keyCol := "TEXT"
			shortCol := "TEXT"
			strCol := "TEXT"
			longCol := "TEXT"
			idxPrefix := "CREATE INDEX IF NOT EXISTS"
			if d == DialectPostgres {
				autoPK = "BIGSERIAL PRIMARY KEY"
			} else if d == DialectMySQL {
				autoPK = "BIGINT PRIMARY KEY AUTO_INCREMENT"
				idCol = "VARCHAR(64)"
				keyCol = "VARCHAR(128)"
				shortCol = "VARCHAR(64)"
				strCol = "VARCHAR(512)"
				longCol = "LONGTEXT"
				idxPrefix = "CREATE INDEX"
			}

			return []string{
				`CREATE TABLE IF NOT EXISTS accounts (
					id ` + idCol + ` PRIMARY KEY,
					name ` + keyCol + ` NOT NULL UNIQUE,
					auth_type ` + shortCol + ` NOT NULL DEFAULT 'local',
					password_hash ` + strCol + ` NOT NULL DEFAULT '',
					display_name ` + strCol + ` NOT NULL DEFAULT '',
					avatar_url ` + strCol + ` NOT NULL DEFAULT '',
					language ` + shortCol + ` NOT NULL DEFAULT '',
					theme ` + shortCol + ` NOT NULL DEFAULT '',
					day_theme ` + shortCol + ` NOT NULL DEFAULT '',
					night_theme ` + shortCol + ` NOT NULL DEFAULT '',
					session_version BIGINT NOT NULL DEFAULT 1,
					created_at_ms BIGINT NOT NULL
				)`,
				`CREATE TABLE IF NOT EXISTS roles (
					id ` + idCol + ` PRIMARY KEY,
					name ` + keyCol + ` NOT NULL UNIQUE,
					description ` + strCol + ` NOT NULL DEFAULT '',
					created_at_ms BIGINT NOT NULL
				)`,
				`CREATE TABLE IF NOT EXISTS role_permissions (
					role_id ` + idCol + ` NOT NULL,
					permission ` + shortCol + ` NOT NULL,
					PRIMARY KEY (role_id, permission),
					FOREIGN KEY (role_id) REFERENCES roles(id) ON DELETE CASCADE
				)`,
				`CREATE TABLE IF NOT EXISTS account_roles (
					account_id ` + idCol + ` NOT NULL,
					role_id ` + idCol + ` NOT NULL,
					PRIMARY KEY (account_id, role_id),
					FOREIGN KEY (account_id) REFERENCES accounts(id) ON DELETE CASCADE,
					FOREIGN KEY (role_id) REFERENCES roles(id) ON DELETE CASCADE
				)`,
				idxPrefix + ` idx_account_roles_role ON account_roles(role_id)`,
				`CREATE TABLE IF NOT EXISTS resource_shares (
					resource_type ` + shortCol + ` NOT NULL,
					resource_id ` + keyCol + ` NOT NULL,
					account_id ` + idCol + ` NOT NULL,
					role ` + shortCol + ` NOT NULL DEFAULT 'viewer',
					created_at_ms BIGINT NOT NULL,
					PRIMARY KEY (resource_type, resource_id, account_id),
					FOREIGN KEY (account_id) REFERENCES accounts(id) ON DELETE CASCADE
				)`,
				idxPrefix + ` idx_shares_account ON resource_shares(account_id, resource_type)`,
				`CREATE TABLE IF NOT EXISTS computers (
					id ` + idCol + ` PRIMARY KEY,
					name ` + strCol + ` NOT NULL,
					secret_hash ` + strCol + ` NOT NULL,
					owner_id ` + idCol + ` NOT NULL,
					status ` + shortCol + ` NOT NULL DEFAULT 'offline',
					last_seen_ms BIGINT NOT NULL DEFAULT 0,
					plugin_version ` + shortCol + ` NOT NULL DEFAULT '',
					created_at_ms BIGINT NOT NULL,
					FOREIGN KEY (owner_id) REFERENCES accounts(id) ON DELETE CASCADE
				)`,
				idxPrefix + ` idx_computers_owner ON computers(owner_id)`,
				`CREATE TABLE IF NOT EXISTS agents (
					computer_id ` + idCol + ` NOT NULL,
					agent_id ` + keyCol + ` NOT NULL,
					name ` + strCol + ` NOT NULL,
					state ` + shortCol + ` NOT NULL DEFAULT 'stopped',
					workspace ` + strCol + ` NOT NULL DEFAULT '',
					channels_json ` + longCol + ` NOT NULL,
					harnesses_json ` + longCol + ` NOT NULL,
					meta_json ` + longCol + ` NOT NULL,
					updated_at_ms BIGINT NOT NULL,
					PRIMARY KEY (computer_id, agent_id),
					FOREIGN KEY (computer_id) REFERENCES computers(id) ON DELETE CASCADE
				)`,
				idxPrefix + ` idx_agents_agent_id ON agents(agent_id)`,
				`CREATE TABLE IF NOT EXISTS audit_events (
					id ` + autoPK + `,
					computer_id ` + idCol + ` NOT NULL,
					run_id ` + keyCol + ` NOT NULL,
					seq BIGINT NOT NULL,
					event_name ` + keyCol + ` NOT NULL DEFAULT '',
					agent_id ` + keyCol + ` NOT NULL DEFAULT '',
					thread_id ` + keyCol + ` NOT NULL DEFAULT '',
					occurred_at_ms BIGINT NOT NULL DEFAULT 0,
					received_at_ms BIGINT NOT NULL,
					payload_json ` + longCol + ` NOT NULL,
					UNIQUE (computer_id, run_id, seq),
					FOREIGN KEY (computer_id) REFERENCES computers(id) ON DELETE CASCADE
				)`,
				idxPrefix + ` idx_audit_received ON audit_events(received_at_ms)`,
				idxPrefix + ` idx_audit_comp_agent_thread ON audit_events(computer_id, agent_id, thread_id, event_name, id)`,
				`CREATE TABLE IF NOT EXISTS audit_gaps (
					id ` + autoPK + `,
					computer_id ` + idCol + ` NOT NULL,
					run_id ` + keyCol + ` NOT NULL,
					seq_start BIGINT NOT NULL,
					seq_end BIGINT NOT NULL,
					dropped_count BIGINT NOT NULL,
					recorded_at_ms BIGINT NOT NULL,
					UNIQUE (computer_id, run_id, seq_start, seq_end),
					FOREIGN KEY (computer_id) REFERENCES computers(id) ON DELETE CASCADE
				)`,
				idxPrefix + ` idx_audit_gaps_comp ON audit_gaps(computer_id, recorded_at_ms)`,
				`CREATE TABLE IF NOT EXISTS audit_cursors (
					computer_id ` + idCol + ` NOT NULL,
					run_id ` + keyCol + ` NOT NULL,
					last_seq BIGINT NOT NULL,
					updated_at_ms BIGINT NOT NULL,
					PRIMARY KEY (computer_id, run_id),
					FOREIGN KEY (computer_id) REFERENCES computers(id) ON DELETE CASCADE
				)`,
				`CREATE TABLE IF NOT EXISTS conversation_summaries (
					computer_id ` + idCol + ` NOT NULL,
					agent_id ` + keyCol + ` NOT NULL,
					thread_id ` + keyCol + ` NOT NULL,
					target ` + strCol + ` NOT NULL DEFAULT '',
					target_kind ` + shortCol + ` NOT NULL DEFAULT '',
					title ` + strCol + ` NOT NULL DEFAULT '',
					preview ` + strCol + ` NOT NULL DEFAULT '',
					review ` + shortCol + ` NOT NULL DEFAULT 'approved',
					unread_count INTEGER NOT NULL DEFAULT 0,
					last_activity_at_ms BIGINT NOT NULL DEFAULT 0,
					updated_at_ms BIGINT NOT NULL,
					PRIMARY KEY (computer_id, agent_id, thread_id),
					FOREIGN KEY (computer_id) REFERENCES computers(id) ON DELETE CASCADE
				)`,
				idxPrefix + ` idx_conv_sum_dir ON conversation_summaries(computer_id, agent_id, review, last_activity_at_ms DESC, thread_id)`,
				`CREATE TABLE IF NOT EXISTS secrets (
					namespace ` + keyCol + ` NOT NULL,
					secret_key ` + keyCol + ` NOT NULL,
					ciphertext ` + longCol + ` NOT NULL,
					updated_at_ms BIGINT NOT NULL,
					PRIMARY KEY (namespace, secret_key)
				)`,
			}
		},
	},
}

func (s *Store) migrate(ctx context.Context) error {
	if s.dialect == DialectSQLite {
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
	}
	nameCol := "TEXT"
	if s.dialect == DialectMySQL {
		nameCol = "VARCHAR(255)"
	}
	if _, err := s.writeDB.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS bcs_schema_migrations (
		version INTEGER PRIMARY KEY,
		name `+nameCol+` NOT NULL,
		applied_at_ms BIGINT NOT NULL
	)`); err != nil {
		return fmt.Errorf("create migrations table: %w", err)
	}
	var current int
	if err := s.writeDB.QueryRowContext(ctx, `SELECT COALESCE(MAX(version), 0) FROM bcs_schema_migrations`).Scan(&current); err != nil {
		return fmt.Errorf("read migration version: %w", err)
	}
	now := time.Now().UnixMilli()
	for _, m := range migrations {
		if m.version <= current {
			continue
		}
		for _, stmt := range m.stmts(s.dialect) {
			if _, err := s.writeDB.ExecContext(ctx, stmt); err != nil {
				return fmt.Errorf("migration %d (%s): %w", m.version, m.name, err)
			}
		}
		if _, err := s.writeDB.ExecContext(ctx,
			s.dialect.Rebind(`INSERT INTO bcs_schema_migrations (version, name, applied_at_ms) VALUES (?, ?, ?)`),
			m.version, m.name, now,
		); err != nil {
			return fmt.Errorf("record migration %d: %w", m.version, err)
		}
	}
	return nil
}
