package storage

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
)

// PluginKVStore implements host.KVStore on top of the fixed dialect-agnostic plugin_kv table.
type PluginKVStore struct {
	dbSrc DBSource
}

// NewPluginKVStore binds a host.KVStore adapter to a static *DB or dynamic DBSource.
func NewPluginKVStore(dbSrc DBSource) *PluginKVStore {
	return &PluginKVStore{dbSrc: dbSrc}
}

var _ host.KVStore = (*PluginKVStore)(nil)

func (s *PluginKVStore) Get(ctx context.Context, pluginID, instanceID, key string) (string, bool, error) {
	db, err := s.dbSrc.DB(ctx)
	if err != nil {
		return "", false, err
	}
	var val string
	var expiresAt int64
	err = db.QueryRowContext(ctx,
		`SELECT v, expires_at FROM plugin_kv WHERE plugin_id = ? AND instance_id = ? AND k = ?`,
		pluginID, instanceID, key,
	).Scan(&val, &expiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	if expiresAt > 0 && time.Now().UnixMilli() > expiresAt {
		// Guard cleanup against concurrent Set() refreshes by matching the exact observed expired timestamp.
		_, _ = db.ExecContext(ctx,
			`DELETE FROM plugin_kv WHERE plugin_id = ? AND instance_id = ? AND k = ? AND expires_at = ?`,
			pluginID, instanceID, key, expiresAt,
		)
		return "", false, nil
	}
	return val, true, nil
}

func (s *PluginKVStore) Set(ctx context.Context, pluginID, instanceID, key, value string, ttl time.Duration) error {
	db, err := s.dbSrc.DB(ctx)
	if err != nil {
		return err
	}
	var expiresAt int64
	if ttl > 0 {
		expiresAt = time.Now().Add(ttl).UnixMilli()
	}
	if db.Dialect == DialectMySQL {
		_, err = db.ExecContext(ctx,
			`INSERT INTO plugin_kv (plugin_id, instance_id, k, v, expires_at) VALUES (?, ?, ?, ?, ?)
			 ON DUPLICATE KEY UPDATE v = VALUES(v), expires_at = VALUES(expires_at)`,
			pluginID, instanceID, key, value, expiresAt,
		)
		return err
	}
	_, err = db.ExecContext(ctx,
		`INSERT INTO plugin_kv (plugin_id, instance_id, k, v, expires_at) VALUES (?, ?, ?, ?, ?)
		 ON CONFLICT(plugin_id, instance_id, k) DO UPDATE SET v = excluded.v, expires_at = excluded.expires_at`,
		pluginID, instanceID, key, value, expiresAt,
	)
	return err
}

func (s *PluginKVStore) Delete(ctx context.Context, pluginID, instanceID, key string) error {
	db, err := s.dbSrc.DB(ctx)
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx,
		`DELETE FROM plugin_kv WHERE plugin_id = ? AND instance_id = ? AND k = ?`,
		pluginID, instanceID, key,
	)
	return err
}

func (s *PluginKVStore) List(ctx context.Context, pluginID, instanceID, prefix string, limit int) ([]host.KVEntry, error) {
	db, err := s.dbSrc.DB(ctx)
	if err != nil {
		return nil, err
	}
	now := time.Now().UnixMilli()
	query := `SELECT k, v, expires_at FROM plugin_kv WHERE plugin_id = ? AND instance_id = ? ORDER BY k ASC`
	rows, err := db.QueryContext(ctx, query, pluginID, instanceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []host.KVEntry
	for rows.Next() {
		var k, v string
		var exp int64
		if err := rows.Scan(&k, &v, &exp); err != nil {
			return nil, err
		}
		if exp > 0 && now > exp {
			continue
		}
		if prefix != "" && !strings.HasPrefix(k, prefix) {
			continue
		}
		out = append(out, host.KVEntry{Key: k, Value: v})
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, rows.Err()
}

type docLockEntry struct {
	mu   sync.Mutex
	refs int
}

// PluginCollectionStore implements host.CollectionStore on top of fixed plugin_docs + plugin_doc_indexes tables.
type PluginCollectionStore struct {
	dbSrc   DBSource
	schemas map[string]map[string]string // collection -> field -> type

	docLocksMu sync.Mutex
	docLocks   map[string]*docLockEntry
}

// NewPluginCollectionStore creates a SQL-backed CollectionStore for a plugin's declared schemas.
func NewPluginCollectionStore(dbSrc DBSource, schemas map[string]map[string]string) *PluginCollectionStore {
	return &PluginCollectionStore{
		dbSrc:    dbSrc,
		schemas:  schemas,
		docLocks: make(map[string]*docLockEntry),
	}
}

func (s *PluginCollectionStore) lockDoc(pluginID, instanceID, collection, docID string) func() {
	key := pluginID + "\x00" + instanceID + "\x00" + collection + "\x00" + docID
	s.docLocksMu.Lock()
	entry, ok := s.docLocks[key]
	if !ok {
		entry = &docLockEntry{}
		s.docLocks[key] = entry
	}
	entry.refs++
	s.docLocksMu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		s.docLocksMu.Lock()
		entry.refs--
		if entry.refs == 0 && s.docLocks[key] == entry {
			delete(s.docLocks, key)
		}
		s.docLocksMu.Unlock()
	}
}

// activeDocLockCount reports the number of currently retained per-document locks (used by tests).
func (s *PluginCollectionStore) activeDocLockCount() int {
	s.docLocksMu.Lock()
	defer s.docLocksMu.Unlock()
	return len(s.docLocks)
}

var _ host.CollectionStore = (*PluginCollectionStore)(nil)

func (s *PluginCollectionStore) Put(ctx context.Context, pluginID, instanceID, collection, docID string, doc map[string]any) error {
	unlock := s.lockDoc(pluginID, instanceID, collection, docID)
	defer unlock()

	db, err := s.dbSrc.DB(ctx)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	now := time.Now().UnixMilli()

	tx, err := db.SQL.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if db.Dialect == DialectMySQL {
		if _, err := tx.ExecContext(ctx,
			db.Rebind(`INSERT INTO plugin_docs (plugin_id, instance_id, collection, doc_id, body, updated_at) VALUES (?, ?, ?, ?, ?, ?)
			           ON DUPLICATE KEY UPDATE body = VALUES(body), updated_at = VALUES(updated_at)`),
			pluginID, instanceID, collection, docID, string(raw), now,
		); err != nil {
			return err
		}
	} else {
		if _, err := tx.ExecContext(ctx,
			db.Rebind(`INSERT INTO plugin_docs (plugin_id, instance_id, collection, doc_id, body, updated_at) VALUES (?, ?, ?, ?, ?, ?)
			           ON CONFLICT(plugin_id, instance_id, collection, doc_id) DO UPDATE SET body = excluded.body, updated_at = excluded.updated_at`),
			pluginID, instanceID, collection, docID, string(raw), now,
		); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx,
		db.Rebind(`DELETE FROM plugin_doc_indexes WHERE plugin_id = ? AND instance_id = ? AND collection = ? AND doc_id = ?`),
		pluginID, instanceID, collection, docID,
	); err != nil {
		return err
	}

	indexes := s.schemas[collection]
	for field, typ := range indexes {
		val, ok := doc[field]
		if !ok || val == nil {
			continue
		}
		valText, valNum, err := encodeIndexValue(typ, val)
		if err != nil {
			return fmt.Errorf("storage: collection %q index field %q: %w", collection, field, err)
		}
		valHash := hashIndexText(valText)
		if db.Dialect == DialectMySQL {
			if _, err := tx.ExecContext(ctx,
				db.Rebind(`INSERT INTO plugin_doc_indexes (plugin_id, instance_id, collection, field, val_hash, val_text, val_num, doc_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
				           ON DUPLICATE KEY UPDATE val_hash = VALUES(val_hash), val_text = VALUES(val_text), val_num = VALUES(val_num)`),
				pluginID, instanceID, collection, field, valHash, valText, valNum, docID,
			); err != nil {
				return err
			}
		} else {
			if _, err := tx.ExecContext(ctx,
				db.Rebind(`INSERT INTO plugin_doc_indexes (plugin_id, instance_id, collection, field, val_hash, val_text, val_num, doc_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
				           ON CONFLICT(plugin_id, instance_id, collection, field, doc_id) DO UPDATE SET val_hash = excluded.val_hash, val_text = excluded.val_text, val_num = excluded.val_num`),
				pluginID, instanceID, collection, field, valHash, valText, valNum, docID,
			); err != nil {
				return err
			}
		}
	}

	return tx.Commit()
}

func (s *PluginCollectionStore) Get(ctx context.Context, pluginID, instanceID, collection, docID string) (map[string]any, bool, error) {
	db, err := s.dbSrc.DB(ctx)
	if err != nil {
		return nil, false, err
	}
	var body string
	err = db.QueryRowContext(ctx,
		`SELECT body FROM plugin_docs WHERE plugin_id = ? AND instance_id = ? AND collection = ? AND doc_id = ?`,
		pluginID, instanceID, collection, docID,
	).Scan(&body)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	doc, err := decodeJSONDoc([]byte(body))
	if err != nil {
		return nil, false, err
	}
	return doc, true, nil
}

func (s *PluginCollectionStore) Delete(ctx context.Context, pluginID, instanceID, collection, docID string) error {
	unlock := s.lockDoc(pluginID, instanceID, collection, docID)
	defer unlock()

	db, err := s.dbSrc.DB(ctx)
	if err != nil {
		return err
	}
	tx, err := db.SQL.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Delete the document row FIRST to match Put's row-lock order on plugin_docs across
	// concurrent PostgreSQL/MySQL transactions, then remove indexes only when a row was deleted
	// (preventing concurrent Put+Delete interleavings from leaving orphaned or missing indexes).
	res, err := tx.ExecContext(ctx,
		db.Rebind(`DELETE FROM plugin_docs WHERE plugin_id = ? AND instance_id = ? AND collection = ? AND doc_id = ?`),
		pluginID, instanceID, collection, docID,
	)
	if err != nil {
		return err
	}
	deletedRows, raErr := res.RowsAffected()
	if raErr != nil || deletedRows > 0 {
		if _, err := tx.ExecContext(ctx,
			db.Rebind(`DELETE FROM plugin_doc_indexes WHERE plugin_id = ? AND instance_id = ? AND collection = ? AND doc_id = ?`),
			pluginID, instanceID, collection, docID,
		); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *PluginCollectionStore) Query(ctx context.Context, pluginID, instanceID, collection string, q host.CollectionQuery) ([]map[string]any, error) {
	db, err := s.dbSrc.DB(ctx)
	if err != nil {
		return nil, err
	}
	indexes := s.schemas[collection]
	matchedIDs, filtered, err := s.filterDocIDs(ctx, db, pluginID, instanceID, collection, indexes, q.Where)
	if err != nil {
		return nil, err
	}
	if filtered && len(matchedIDs) == 0 {
		return []map[string]any{}, nil
	}

	type docEntry struct {
		id  string
		doc map[string]any
	}
	var entries []docEntry

	if filtered {
		const batchSize = 256
		for batch := range slices.Chunk(matchedIDs, batchSize) {
			placeholders := make([]string, len(batch))
			args := make([]any, 0, 3+len(batch))
			args = append(args, pluginID, instanceID, collection)
			for i, id := range batch {
				placeholders[i] = "?"
				args = append(args, id)
			}
			query := fmt.Sprintf(
				`SELECT doc_id, body FROM plugin_docs WHERE plugin_id = ? AND instance_id = ? AND collection = ? AND doc_id IN (%s)`,
				strings.Join(placeholders, ","),
			)
			rows, err := db.QueryContext(ctx, query, args...)
			if err != nil {
				return nil, err
			}
			for rows.Next() {
				var id, body string
				if err := rows.Scan(&id, &body); err != nil {
					_ = rows.Close()
					return nil, err
				}
				doc, err := decodeJSONDoc([]byte(body))
				if err != nil {
					_ = rows.Close()
					return nil, err
				}
				entries = append(entries, docEntry{id: id, doc: doc})
			}
			err = rows.Err()
			_ = rows.Close()
			if err != nil {
				return nil, err
			}
		}
	} else {
		rows, err := db.QueryContext(ctx,
			`SELECT doc_id, body FROM plugin_docs WHERE plugin_id = ? AND instance_id = ? AND collection = ?`,
			pluginID, instanceID, collection,
		)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		for rows.Next() {
			var id, body string
			if err := rows.Scan(&id, &body); err != nil {
				return nil, err
			}
			doc, err := decodeJSONDoc([]byte(body))
			if err != nil {
				return nil, err
			}
			entries = append(entries, docEntry{id: id, doc: doc})
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}

	slices.SortFunc(entries, func(a, b docEntry) int {
		cmp := 0
		if q.OrderBy != "" {
			cmp = compareJSONVal(a.doc[q.OrderBy], b.doc[q.OrderBy])
		}
		if cmp == 0 {
			cmp = strings.Compare(a.id, b.id)
		}
		if q.Desc {
			return -cmp
		}
		return cmp
	})

	start := max(q.Cursor, 0)
	if start >= len(entries) {
		return []map[string]any{}, nil
	}
	entries = entries[start:]
	if q.Limit > 0 && len(entries) > q.Limit {
		entries = entries[:q.Limit]
	}
	out := make([]map[string]any, len(entries))
	for i, e := range entries {
		out[i] = e.doc
	}
	return out, nil
}

func (s *PluginCollectionStore) Count(ctx context.Context, pluginID, instanceID, collection string, where map[string]any) (int64, error) {
	db, err := s.dbSrc.DB(ctx)
	if err != nil {
		return 0, err
	}
	if len(where) == 0 {
		var n int64
		err := db.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM plugin_docs WHERE plugin_id = ? AND instance_id = ? AND collection = ?`,
			pluginID, instanceID, collection,
		).Scan(&n)
		return n, err
	}
	ids, _, err := s.filterDocIDs(ctx, db, pluginID, instanceID, collection, s.schemas[collection], where)
	if err != nil {
		return 0, err
	}
	return int64(len(ids)), nil
}

func (s *PluginCollectionStore) filterDocIDs(
	ctx context.Context,
	db *DB,
	pluginID, instanceID, collection string,
	indexes map[string]string,
	where map[string]any,
) ([]string, bool, error) {
	if len(where) == 0 {
		return nil, false, nil
	}
	var current map[string]struct{}
	for field, val := range where {
		typ, ok := indexes[field]
		if !ok {
			return nil, true, fmt.Errorf("storage: field %q is not indexed in collection %q", field, collection)
		}
		valText, valNum, err := encodeIndexValue(typ, val)
		if err != nil {
			return nil, true, err
		}
		var rows *sql.Rows
		if typ == "number" {
			rows, err = db.QueryContext(ctx,
				`SELECT doc_id FROM plugin_doc_indexes WHERE plugin_id = ? AND instance_id = ? AND collection = ? AND field = ? AND val_hash = ? AND val_text = ? AND val_num = ?`,
				pluginID, instanceID, collection, field, hashIndexText(valText), valText, valNum.Float64,
			)
		} else {
			rows, err = db.QueryContext(ctx,
				`SELECT doc_id FROM plugin_doc_indexes WHERE plugin_id = ? AND instance_id = ? AND collection = ? AND field = ? AND val_hash = ? AND val_text = ?`,
				pluginID, instanceID, collection, field, hashIndexText(valText), valText,
			)
		}
		if err != nil {
			return nil, true, err
		}
		matched := make(map[string]struct{})
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				_ = rows.Close()
				return nil, true, err
			}
			matched[id] = struct{}{}
		}
		_ = rows.Close()
		if err := rows.Err(); err != nil {
			return nil, true, err
		}
		if current == nil {
			current = matched
		} else {
			for id := range current {
				if _, keep := matched[id]; !keep {
					delete(current, id)
				}
			}
		}
		if len(current) == 0 {
			return nil, true, nil
		}
	}

	return slices.Sorted(maps.Keys(current)), true, nil
}

func hashIndexText(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func encodeIndexValue(typ string, val any) (string, sql.NullFloat64, error) {
	switch typ {
	case "string":
		str, ok := val.(string)
		if !ok {
			return "", sql.NullFloat64{}, fmt.Errorf("expected string, got %T", val)
		}
		return str, sql.NullFloat64{}, nil
	case "boolean":
		b, ok := val.(bool)
		if !ok {
			return "", sql.NullFloat64{}, fmt.Errorf("expected boolean, got %T", val)
		}
		if b {
			return "true", sql.NullFloat64{}, nil
		}
		return "false", sql.NullFloat64{}, nil
	case "number":
		text, num, err := encodeNumericIndexValue(val)
		if err != nil {
			return "", sql.NullFloat64{}, err
		}
		return text, sql.NullFloat64{Float64: num, Valid: true}, nil
	default:
		return "", sql.NullFloat64{}, fmt.Errorf("unsupported index type %q", typ)
	}
}

func encodeNumericIndexValue(val any) (string, float64, error) {
	const (
		minInt64Float = -9223372036854775808.0 // -2^63 (exact in float64)
		maxInt64Bound = 9223372036854775808.0  // +2^63 (exact in float64)
		maxUintBound  = 18446744073709551616.0 // +2^64 (exact in float64)
	)
	encodeFloat := func(f float64) (string, float64, error) {
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return "", 0, fmt.Errorf("non-finite number %v is not supported", f)
		}
		if f == 0 {
			f = 0 // canonicalize -0.0
		}
		if math.Trunc(f) == f {
			if f >= minInt64Float && f < maxInt64Bound {
				return strconv.FormatInt(int64(f), 10), f, nil
			}
			if f >= maxInt64Bound && f < maxUintBound {
				return strconv.FormatUint(uint64(f), 10), f, nil
			}
		}
		return strconv.FormatFloat(f, 'g', -1, 64), f, nil
	}
	switch n := val.(type) {
	case int:
		return strconv.FormatInt(int64(n), 10), float64(n), nil
	case int64:
		return strconv.FormatInt(n, 10), float64(n), nil
	case uint64:
		return strconv.FormatUint(n, 10), float64(n), nil
	case float64:
		return encodeFloat(n)
	case json.Number:
		s := strings.TrimSpace(n.String())
		if !strings.ContainsAny(s, ".eE") {
			if i, err := strconv.ParseInt(s, 10, 64); err == nil {
				return strconv.FormatInt(i, 10), float64(i), nil
			}
			if u, err := strconv.ParseUint(s, 10, 64); err == nil {
				return strconv.FormatUint(u, 10), float64(u), nil
			}
		}
		f, err := n.Float64()
		if err != nil {
			return "", 0, err
		}
		return encodeFloat(f)
	default:
		return "", 0, fmt.Errorf("expected number, got %T", val)
	}
}

func decodeJSONDoc(raw []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var doc map[string]any
	if err := dec.Decode(&doc); err != nil {
		return nil, err
	}
	normalizeJSONNumbersInMap(doc)
	return doc, nil
}

func normalizeJSONNumbersInMap(m map[string]any) {
	for k, v := range m {
		m[k] = normalizeJSONValue(v)
	}
}

func normalizeJSONValue(v any) any {
	switch x := v.(type) {
	case json.Number:
		s := x.String()
		if !strings.ContainsAny(s, ".eE") {
			if i, err := x.Int64(); err == nil {
				return i
			}
		}
		if f, err := x.Float64(); err == nil {
			return f
		}
		return s
	case map[string]any:
		normalizeJSONNumbersInMap(x)
		return x
	case []any:
		for i, item := range x {
			x[i] = normalizeJSONValue(item)
		}
		return x
	default:
		return v
	}
}

func compareJSONVal(a, b any) int {
	ai, aInt := asInt64(a)
	bi, bInt := asInt64(b)
	if aInt && bInt {
		return cmp.Compare(ai, bi)
	}
	af, aOK := asFloat(a)
	bf, bOK := asFloat(b)
	if aInt && bOK {
		return compareInt64Float64(ai, bf)
	}
	if aOK && bInt {
		return -compareInt64Float64(bi, af)
	}
	if aOK && bOK {
		return cmp.Compare(af, bf)
	}
	return strings.Compare(fmt.Sprint(a), fmt.Sprint(b))
}

func compareInt64Float64(i int64, f float64) int {
	const (
		minInt64Float = -9223372036854775808.0
		maxInt64Bound = 9223372036854775808.0
	)
	if math.IsNaN(f) {
		return 0
	}
	if f < minInt64Float {
		return 1
	}
	if f >= maxInt64Bound {
		return -1
	}
	tf := math.Trunc(f)
	ti := int64(tf)
	if i < ti {
		return -1
	}
	if i > ti {
		return 1
	}
	switch {
	case f > tf:
		return -1
	case f < tf:
		return 1
	default:
		return 0
	}
}

func asInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int64:
		return n, true
	case int:
		return int64(n), true
	case json.Number:
		if !strings.ContainsAny(n.String(), ".eE") {
			if i, err := n.Int64(); err == nil {
				return i, true
			}
		}
	}
	return 0, false
}

func asFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case json.Number:
		if f, err := n.Float64(); err == nil {
			return f, true
		}
	}
	return 0, false
}
