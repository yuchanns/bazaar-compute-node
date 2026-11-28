package storage

import (
	"regexp"
	"strconv"
	"strings"
	"testing"
)

func TestMySQLMigrationsAvoidTextLiteralDefaults(t *testing.T) {
	stmts := coreStatements(dialectKindMySQL)
	for i, stmt := range stmts {
		upper := strings.ToUpper(stmt)
		if strings.Contains(upper, "TEXT NOT NULL DEFAULT") || strings.Contains(upper, "TEXT DEFAULT") {
			t.Fatalf("MySQL migration statement %d uses unsupported literal DEFAULT on TEXT column:\n%s", i+1, stmt)
		}
	}
	for _, upg := range coreColumnUpgrades {
		for j, stmt := range columnUpgradeStatements(dialectKindMySQL, upg) {
			upper := strings.ToUpper(stmt)
			if strings.Contains(upper, "TEXT NOT NULL DEFAULT") || strings.Contains(upper, "TEXT DEFAULT") {
				t.Fatalf("MySQL column upgrade %s.%s statement %d uses unsupported literal DEFAULT on TEXT column:\n%s", upg.table, upg.column, j+1, stmt)
			}
		}
	}
}

func TestMySQLCompositeKeysWithinInnoDBLimit(t *testing.T) {
	const maxInnoDBKeyBytes = 3072
	stmts := coreStatements(dialectKindMySQL)

	reTable := regexp.MustCompile(`(?is)CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+(\w+)\s*\((.*)\)`)
	reCol := regexp.MustCompile(`(?i)^\s*(\w+)\s+(VARCHAR\((\d+)\)|BIGINT|DOUBLE\s+PRECISION|TEXT)`)
	rePK := regexp.MustCompile(`(?i)PRIMARY\s+KEY\s*\(([^)]+)\)`)
	reIdx := regexp.MustCompile(`(?i)CREATE\s+INDEX\s+\w+\s+ON\s+(\w+)\s*\(([^)]+)\)`)

	tableColBytes := make(map[string]map[string]int)

	for _, stmt := range stmts {
		if m := reTable.FindStringSubmatch(stmt); m != nil {
			table := strings.ToLower(m[1])
			cols := make(map[string]int)
			for rawLine := range strings.SplitSeq(m[2], "\n") {
				line := strings.TrimSpace(rawLine)
				if line == "" || strings.HasPrefix(strings.ToUpper(line), "PRIMARY KEY") {
					continue
				}
				cm := reCol.FindStringSubmatch(line)
				if cm == nil {
					continue
				}
				colName := strings.ToLower(cm[1])
				typ := strings.ToUpper(cm[2])
				switch {
				case strings.HasPrefix(typ, "VARCHAR("):
					n, _ := strconv.Atoi(cm[3])
					// utf8mb4 uses up to 4 bytes per character plus 2-byte length prefix.
					cols[colName] = n*4 + 2
				case typ == "BIGINT" || strings.HasPrefix(typ, "DOUBLE"):
					cols[colName] = 8
				default:
					cols[colName] = 4096 // unbounded TEXT should never be in a key
				}
			}
			tableColBytes[table] = cols

			if pkm := rePK.FindStringSubmatch(m[2]); pkm != nil {
				total := 0
				for col := range strings.SplitSeq(pkm[1], ",") {
					c := strings.ToLower(strings.TrimSpace(col))
					w, ok := cols[c]
					if !ok {
						t.Fatalf("table %s PRIMARY KEY column %q not parsed", table, c)
					}
					total += w
				}
				if total > maxInnoDBKeyBytes {
					t.Fatalf("MySQL table %s PRIMARY KEY (%s) requires %d bytes under utf8mb4, exceeding InnoDB %d-byte limit",
						table, pkm[1], total, maxInnoDBKeyBytes)
				}
			}
		} else if im := reIdx.FindStringSubmatch(stmt); im != nil {
			table := strings.ToLower(im[1])
			cols := tableColBytes[table]
			total := 0
			for col := range strings.SplitSeq(im[2], ",") {
				c := strings.ToLower(strings.TrimSpace(col))
				w, ok := cols[c]
				if !ok {
					t.Fatalf("index on %s references unknown column %q", table, c)
				}
				total += w
			}
			if total > maxInnoDBKeyBytes {
				t.Fatalf("MySQL index on %s (%s) requires %d bytes under utf8mb4, exceeding InnoDB %d-byte limit",
					table, im[2], total, maxInnoDBKeyBytes)
			}
		}
	}
}

func TestMySQLIdentityColumnsUseCaseSensitiveCollation(t *testing.T) {
	stmts := coreStatements(dialectKindMySQL)
	reVarchar := regexp.MustCompile(`(?i)VARCHAR\(\d+\)(?:\s+CHARACTER\s+SET\s+utf8mb4\s+COLLATE\s+utf8mb4_bin)?`)
	matchedAny := false
	for i, stmt := range stmts {
		for _, m := range reVarchar.FindAllString(stmt, -1) {
			matchedAny = true
			if !strings.Contains(strings.ToLower(m), "collate utf8mb4_bin") {
				t.Fatalf("MySQL migration statement %d has VARCHAR column without case-sensitive utf8mb4_bin collation: %q\n%s", i+1, m, stmt)
			}
		}
	}
	if !matchedAny {
		t.Fatal("expected MySQL migrations to define VARCHAR identity columns")
	}
}

func TestMySQLDocIndexesPreserveUnboundedValTextWithHashLookup(t *testing.T) {
	stmts := coreStatements(dialectKindMySQL)
	foundTable := false
	foundIndex := false
	for _, stmt := range stmts {
		if strings.Contains(stmt, "CREATE TABLE IF NOT EXISTS plugin_doc_indexes") {
			foundTable = true
			if !strings.Contains(stmt, "val_text TEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL") {
				t.Fatalf("expected plugin_doc_indexes.val_text to use unbounded case-sensitive TEXT on MySQL:\n%s", stmt)
			}
			if !strings.Contains(stmt, "val_hash VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT ''") {
				t.Fatalf("expected plugin_doc_indexes.val_hash to use indexed VARCHAR(64) utf8mb4_bin on MySQL:\n%s", stmt)
			}
		}
		if strings.Contains(stmt, "idx_plugin_doc_idx_lookup") {
			foundIndex = true
			if !strings.Contains(stmt, "val_hash, val_num") {
				t.Fatalf("expected idx_plugin_doc_idx_lookup to index val_hash instead of truncated val_text:\n%s", stmt)
			}
		}
	}
	if !foundTable || !foundIndex {
		t.Fatalf("missing plugin_doc_indexes DDL (table=%v index=%v)", foundTable, foundIndex)
	}
}
