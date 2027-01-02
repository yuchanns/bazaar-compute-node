package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	AdminAccountName = "admin"
	AuthTypeLocal    = "local"

	PermComputersView   = "computers.view"
	PermComputersManage = "computers.manage"
	PermAgentsView      = "agents.view"
	PermAgentsManage    = "agents.manage"
	PermAccessManage    = "access.manage"
	PermSettingsManage  = "settings.manage"
)

var AllPermissions = []string{
	PermComputersView,
	PermComputersManage,
	PermAgentsView,
	PermAgentsManage,
	PermAccessManage,
	PermSettingsManage,
}

var (
	ErrNotFound = errors.New("not found")
	ErrConflict = errors.New("already exists")
)

type Account struct {
	ID             string
	Name           string
	AuthType       string
	PasswordHash   string
	DisplayName    string
	AvatarURL      string
	Language       string
	Theme          string
	DayTheme       string
	NightTheme     string
	SessionVersion int64
	CreatedAtMs    int64
}

func (a Account) IsAdmin() bool {
	return a.Name == AdminAccountName && a.AuthType == AuthTypeLocal
}

func (a Account) ShownName() string {
	if a.DisplayName != "" {
		return a.DisplayName
	}
	return a.Name
}

type Role struct {
	ID          string
	Name        string
	Description string
	Permissions []string
	CreatedAtMs int64
}

type ResourceShare struct {
	ResourceType string
	ResourceID   string
	AccountID    string
	AccountName  string
	Role         string
	CreatedAtMs  int64
}

func newID() string {
	id, err := uuid.NewV7()
	if err != nil {
		return uuid.NewString()
	}
	return id.String()
}

func scanAccount(scan func(dest ...any) error) (Account, error) {
	var a Account
	err := scan(
		&a.ID, &a.Name, &a.AuthType, &a.PasswordHash,
		&a.DisplayName, &a.AvatarURL, &a.Language, &a.Theme,
		&a.DayTheme, &a.NightTheme, &a.SessionVersion, &a.CreatedAtMs,
	)
	return a, err
}

const accountCols = `id, name, auth_type, password_hash, display_name, avatar_url, language, theme, day_theme, night_theme, session_version, created_at_ms`

func (s *Store) GetAccountByID(ctx context.Context, id string) (Account, error) {
	a, err := scanAccount(s.queryRow(ctx, `SELECT `+accountCols+` FROM accounts WHERE id = ?`, id).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return Account{}, ErrNotFound
	}
	return a, err
}

func (s *Store) GetAccountByName(ctx context.Context, name string) (Account, error) {
	a, err := scanAccount(s.queryRow(ctx, `SELECT `+accountCols+` FROM accounts WHERE name = ?`, name).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return Account{}, ErrNotFound
	}
	return a, err
}

func (s *Store) ListAccounts(ctx context.Context) ([]Account, error) {
	rows, err := s.query(ctx, `SELECT `+accountCols+` FROM accounts ORDER BY created_at_ms ASC, id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Account
	for rows.Next() {
		a, err := scanAccount(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *Store) CreateAccount(ctx context.Context, name, displayName, authType, passwordHash string) (Account, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return Account{}, errors.New("account name is required")
	}
	if authType == "" {
		authType = AuthTypeLocal
	}
	a := Account{
		ID:             newID(),
		Name:           name,
		AuthType:       authType,
		PasswordHash:   passwordHash,
		DisplayName:    strings.TrimSpace(displayName),
		SessionVersion: 1,
		CreatedAtMs:    time.Now().UnixMilli(),
	}
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		var exists int
		if err := tx.QueryRowContext(ctx, s.dialect.Rebind(`SELECT COUNT(1) FROM accounts WHERE name = ?`), name).Scan(&exists); err != nil {
			return err
		}
		if exists > 0 {
			return ErrConflict
		}
		_, err := s.execTx(ctx, tx,
			`INSERT INTO accounts (id, name, auth_type, password_hash, display_name, session_version, created_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?)`,
			a.ID, a.Name, a.AuthType, a.PasswordHash, a.DisplayName, a.SessionVersion, a.CreatedAtMs,
		)
		return err
	})
	if err != nil {
		return Account{}, err
	}
	return a, nil
}

// UpdatePassword updates an account's password hash and increments session_version so all
// existing sessions for that account are immediately invalidated.
func (s *Store) UpdatePassword(ctx context.Context, accountID, newHash string) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		res, err := s.execTx(ctx, tx,
			`UPDATE accounts SET password_hash = ?, session_version = session_version + 1 WHERE id = ?`,
			newHash, accountID,
		)
		if err != nil {
			return err
		}
		n, _ := res.RowsAffected()
		if n == 0 {
			return ErrNotFound
		}
		return nil
	})
}

func (s *Store) UpdateAppearance(ctx context.Context, accountID, language, theme, dayTheme, nightTheme string) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		res, err := s.execTx(ctx, tx,
			`UPDATE accounts SET language = ?, theme = ?, day_theme = ?, night_theme = ? WHERE id = ?`,
			language, theme, dayTheme, nightTheme, accountID,
		)
		if err != nil {
			return err
		}
		n, _ := res.RowsAffected()
		if n == 0 {
			return ErrNotFound
		}
		return nil
	})
}

// DeleteAccount deletes a non-admin account and returns the IDs of any owned computers
// removed by cascading foreign keys so callers can tear down their live sessions/actors.
func (s *Store) DeleteAccount(ctx context.Context, accountID string) ([]string, error) {
	var ownedComputers []string
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		var name, authType string
		err := tx.QueryRowContext(ctx, s.dialect.Rebind(`SELECT name, auth_type FROM accounts WHERE id = ?`), accountID).Scan(&name, &authType)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if name == AdminAccountName && authType == AuthTypeLocal {
			return errors.New("cannot delete built-in admin account")
		}
		rows, err := tx.QueryContext(ctx, s.dialect.Rebind(`SELECT id FROM computers WHERE owner_id = ?`), accountID)
		if err != nil {
			return err
		}
		for rows.Next() {
			var cid string
			if err := rows.Scan(&cid); err != nil {
				_ = rows.Close()
				return err
			}
			ownedComputers = append(ownedComputers, cid)
		}
		if err := rows.Close(); err != nil {
			return err
		}
		_, err = s.execTx(ctx, tx, `DELETE FROM accounts WHERE id = ?`, accountID)
		return err
	})
	if err != nil {
		return nil, err
	}
	return ownedComputers, nil
}

func (s *Store) ListRoles(ctx context.Context) ([]Role, error) {
	rows, err := s.query(ctx, `SELECT id, name, description, created_at_ms FROM roles ORDER BY created_at_ms ASC, id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var roles []Role
	byID := make(map[string]int)
	for rows.Next() {
		var r Role
		if err := rows.Scan(&r.ID, &r.Name, &r.Description, &r.CreatedAtMs); err != nil {
			return nil, err
		}
		byID[r.ID] = len(roles)
		roles = append(roles, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(roles) == 0 {
		return nil, nil
	}
	prows, err := s.query(ctx, `SELECT role_id, permission FROM role_permissions ORDER BY permission ASC`)
	if err != nil {
		return nil, err
	}
	defer prows.Close()
	for prows.Next() {
		var rid, perm string
		if err := prows.Scan(&rid, &perm); err != nil {
			return nil, err
		}
		if idx, ok := byID[rid]; ok {
			roles[idx].Permissions = append(roles[idx].Permissions, perm)
		}
	}
	return roles, prows.Err()
}

func (s *Store) SaveRole(ctx context.Context, id, name, description string, perms []string) (Role, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return Role{}, errors.New("role name is required")
	}
	var cleanPerms []string
	for _, p := range perms {
		p = strings.TrimSpace(p)
		if slices.Contains(AllPermissions, p) && !slices.Contains(cleanPerms, p) {
			cleanPerms = append(cleanPerms, p)
		}
	}
	slices.Sort(cleanPerms)

	now := time.Now().UnixMilli()
	var saved Role
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		if id == "" {
			id = newID()
			var exists int
			if err := tx.QueryRowContext(ctx, s.dialect.Rebind(`SELECT COUNT(1) FROM roles WHERE name = ?`), name).Scan(&exists); err != nil {
				return err
			}
			if exists > 0 {
				return ErrConflict
			}
			if _, err := s.execTx(ctx, tx,
				`INSERT INTO roles (id, name, description, created_at_ms) VALUES (?, ?, ?, ?)`,
				id, name, strings.TrimSpace(description), now,
			); err != nil {
				return err
			}
		} else {
			res, err := s.execTx(ctx, tx,
				`UPDATE roles SET name = ?, description = ? WHERE id = ?`,
				name, strings.TrimSpace(description), id,
			)
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n == 0 {
				return ErrNotFound
			}
			if _, err := s.execTx(ctx, tx, `DELETE FROM role_permissions WHERE role_id = ?`, id); err != nil {
				return err
			}
		}
		for _, p := range cleanPerms {
			if _, err := s.execTx(ctx, tx, `INSERT INTO role_permissions (role_id, permission) VALUES (?, ?)`, id, p); err != nil {
				return err
			}
		}
		saved = Role{ID: id, Name: name, Description: strings.TrimSpace(description), Permissions: cleanPerms, CreatedAtMs: now}
		return nil
	})
	return saved, err
}

func (s *Store) DeleteRole(ctx context.Context, roleID string) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		res, err := s.execTx(ctx, tx, `DELETE FROM roles WHERE id = ?`, roleID)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrNotFound
		}
		return nil
	})
}

func (s *Store) SetAccountRoles(ctx context.Context, accountID string, roleIDs []string) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		if _, err := s.execTx(ctx, tx, `DELETE FROM account_roles WHERE account_id = ?`, accountID); err != nil {
			return err
		}
		seen := make(map[string]struct{}, len(roleIDs))
		for _, rid := range roleIDs {
			rid = strings.TrimSpace(rid)
			if rid == "" {
				continue
			}
			if _, ok := seen[rid]; ok {
				continue
			}
			seen[rid] = struct{}{}
			if _, err := s.execTx(ctx, tx, `INSERT INTO account_roles (account_id, role_id) VALUES (?, ?)`, accountID, rid); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) AccountRoleMap(ctx context.Context) (map[string][]string, error) {
	rows, err := s.query(ctx, `SELECT account_id, role_id FROM account_roles`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string][]string)
	for rows.Next() {
		var aid, rid string
		if err := rows.Scan(&aid, &rid); err != nil {
			return nil, err
		}
		out[aid] = append(out[aid], rid)
	}
	return out, rows.Err()
}

// EffectivePermissions returns all permissions granted to account in a single query.
func (s *Store) EffectivePermissions(ctx context.Context, acc Account) (map[string]bool, error) {
	perms := make(map[string]bool, len(AllPermissions))
	if acc.IsAdmin() {
		for _, p := range AllPermissions {
			perms[p] = true
		}
		return perms, nil
	}
	rows, err := s.query(ctx, `
		SELECT DISTINCT rp.permission
		FROM account_roles ar
		JOIN role_permissions rp ON rp.role_id = ar.role_id
		WHERE ar.account_id = ?
	`, acc.ID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			return nil, err
		}
		perms[p] = true
	}
	return perms, rows.Err()
}

func (s *Store) HasPermission(ctx context.Context, acc Account, perm string) (bool, error) {
	if acc.IsAdmin() {
		return true, nil
	}
	var count int
	err := s.queryRow(ctx, `
		SELECT COUNT(1)
		FROM account_roles ar
		JOIN role_permissions rp ON rp.role_id = ar.role_id
		WHERE ar.account_id = ? AND rp.permission = ?
	`, acc.ID, perm).Scan(&count)
	return count > 0, err
}

func (s *Store) ShareComputer(ctx context.Context, computerID, accountID, role string) error {
	if role != "viewer" && role != "operator" {
		return fmt.Errorf("invalid share role %q", role)
	}
	now := time.Now().UnixMilli()
	return s.withTx(ctx, func(tx *sql.Tx) error {
		q := `
			INSERT INTO resource_shares (resource_type, resource_id, account_id, role, created_at_ms)
			VALUES ('computer', ?, ?, ?, ?)
			ON CONFLICT (resource_type, resource_id, account_id) DO UPDATE SET role = excluded.role
		`
		if s.dialect == DialectMySQL {
			q = `
				INSERT INTO resource_shares (resource_type, resource_id, account_id, role, created_at_ms)
				VALUES ('computer', ?, ?, ?, ?) AS new_row
				ON DUPLICATE KEY UPDATE role = new_row.role
			`
		}
		_, err := s.execTx(ctx, tx, q, computerID, accountID, role, now)
		return err
	})
}

func (s *Store) UnshareComputer(ctx context.Context, computerID, accountID string) error {
	return s.withTx(ctx, func(tx *sql.Tx) error {
		_, err := s.execTx(ctx, tx,
			`DELETE FROM resource_shares WHERE resource_type = 'computer' AND resource_id = ? AND account_id = ?`,
			computerID, accountID,
		)
		return err
	})
}

func (s *Store) ListComputerShares(ctx context.Context, computerID string) ([]ResourceShare, error) {
	rows, err := s.query(ctx, `
		SELECT rs.resource_type, rs.resource_id, rs.account_id, a.name, rs.role, rs.created_at_ms
		FROM resource_shares rs
		JOIN accounts a ON a.id = rs.account_id
		WHERE rs.resource_type = 'computer' AND rs.resource_id = ?
		ORDER BY a.name ASC
	`, computerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ResourceShare
	for rows.Next() {
		var sh ResourceShare
		if err := rows.Scan(&sh.ResourceType, &sh.ResourceID, &sh.AccountID, &sh.AccountName, &sh.Role, &sh.CreatedAtMs); err != nil {
			return nil, err
		}
		out = append(out, sh)
	}
	return out, rows.Err()
}
