package v03

import (
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/BurntSushi/toml"
	_ "modernc.org/sqlite"

	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

// InstalledPlugin describes an installed 0.4 plugin in the destination home directory so
// migration can automatically map legacy short plugin kinds (e.g. "telegram" -> "channel-telegram")
// and prune obsolete 0.3 options rejected by strict plugin config schemas.
type InstalledPlugin struct {
	ID             string
	Kind           string
	AllowedOptions map[string]bool
	StrictOptions  bool
}

// Options controls an offline, read-only migration from a 0.2/0.3 BCN home directory into 0.4.
type Options struct {
	FromDir          string
	ToDir            string
	SourceDBPath     string            // optional explicit source sqlite3 path (defaults to sqlite.name from config.toml or <FromDir>/bcn.sqlite3)
	EnvFile          string            // optional 0.3 .env / runtime.env file; when non-empty, expands *_env credentials into 0.4 config.toml (otherwise *_env options are preserved)
	TargetConfigPath string            // optional explicit destination config.toml path
	AgentID          string            // optional owning agent ID for v0.2 databases when multiple agents are configured
	DryRun           bool              // inspect source and report counts without writing destination
	DBOnly           bool              // migrate database only; do not write config.toml
	ForceConfig      bool              // overwrite matching agents/bridges in destination config.toml
	CopyWorkspaces   bool              // opt-in: copy <FromDir>/workspaces and referenced attachment payloads into <ToDir>/workspaces when FromDir != ToDir
	PluginMap        map[string]string // optional legacy-name -> 0.4-plugin-id mapping
	ChannelMap       map[string]string // optional legacy-channel-name (or agentID:channel) -> 0.4-channel-instance-id mapping
	InstalledPlugins []InstalledPlugin // optional destination installed plugins for automatic ID & schema mapping
}

// Report summarizes the outcome of a migration run.
type Report struct {
	SourceSchema          string   `json:"sourceSchema"`
	SourceDBPath          string   `json:"sourceDBPath,omitempty"`
	ConfigPath            string   `json:"configPath,omitempty"`
	DryRun                bool     `json:"dryRun"`
	ConversationsCreated  int      `json:"conversationsCreated"`
	ConversationsUpdated  int      `json:"conversationsUpdated"`
	ConversationsSkipped  int      `json:"conversationsSkipped"`
	MessagesCreated       int      `json:"messagesCreated"`
	MessagesUpdated       int      `json:"messagesUpdated"`
	MessagesSkipped       int      `json:"messagesSkipped"`
	HandoffsDropped       int      `json:"handoffsDropped"`
	AttachmentsCreated    int      `json:"attachmentsCreated"`
	AttachmentsUpdated    int      `json:"attachmentsUpdated"`
	AttachmentsSkipped    int      `json:"attachmentsSkipped"`
	AttachmentFilesCopied int      `json:"attachmentFilesCopied"`
	RemindersCreated      int      `json:"remindersCreated"`
	RemindersUpdated      int      `json:"remindersUpdated"`
	RemindersSkipped      int      `json:"remindersSkipped"`
	AttemptsCreated       int      `json:"attemptsCreated"`
	AttemptsSkipped       int      `json:"attemptsSkipped"`
	SettingsCreated       int      `json:"settingsCreated"`
	SettingsUpdated       int      `json:"settingsUpdated"`
	SettingsSkipped       int      `json:"settingsSkipped"`
	AgentsMigrated        int      `json:"agentsMigrated"`
	AgentsSkipped         int      `json:"agentsSkipped"`
	BridgesMigrated       int      `json:"bridgesMigrated"`
	BridgesSkipped        int      `json:"bridgesSkipped"`
	WorkspaceFilesCopied  int      `json:"workspaceFilesCopied"`
	DatabaseCommitted     bool     `json:"databaseCommitted"`
	ConfigCommitted       bool     `json:"configCommitted"`
	WorkspacesCopied      bool     `json:"workspacesCopied"`
	FailedStage           string   `json:"failedStage,omitempty"`
	Warnings              []string `json:"warnings,omitempty"`
}

// Run executes an idempotent, source-read-only migration from 0.2/0.3 data into 0.4.
// Source files and databases are opened strictly read-only and are never modified.
func Run(ctx context.Context, opts Options) (*Report, error) {
	if strings.TrimSpace(opts.FromDir) == "" {
		return nil, errors.New("migrate-v03: FromDir is required")
	}
	if strings.TrimSpace(opts.ToDir) == "" {
		opts.ToDir = opts.FromDir
	}
	fromAbs, err := filepath.Abs(opts.FromDir)
	if err != nil {
		return nil, fmt.Errorf("migrate-v03: resolve source dir: %w", err)
	}
	toAbs, err := filepath.Abs(opts.ToDir)
	if err != nil {
		return nil, fmt.Errorf("migrate-v03: resolve destination dir: %w", err)
	}
	if _, err := os.Stat(fromAbs); err != nil {
		return nil, fmt.Errorf("migrate-v03: source dir %s: %w", fromAbs, err)
	}

	// Only expand *_env credentials when the caller explicitly provides --env-file;
	// otherwise preserve *_env options so 0.4 plugins with permissions.env read secrets from runtime env.
	var lookupEnv func(string) (string, bool)
	if strings.TrimSpace(opts.EnvFile) != "" {
		lookupEnv, err = loadEnvLookup(opts.EnvFile)
		if err != nil {
			return nil, err
		}
	}

	report := &Report{DryRun: opts.DryRun}
	reviewReplies := make(map[string]string) // agent_id -> review.reply from 0.3 settings table
	resolver := newPluginResolver(opts.PluginMap, opts.InstalledPlugins)

	// Pre-parse legacy config.toml (and any existing destination config.toml) read-only once so DB
	// migration and config migration share deterministic agent IDs, modes, harnesses, and channel instance mappings.
	var parsedLegacy []legacyAgentEntry
	var parsedBridges []config.PluginConfig
	var legacyDoc map[string]any
	srcCfgPath := filepath.Join(fromAbs, "config.toml")
	srcCfgExists := false
	if info, statErr := os.Stat(srcCfgPath); statErr == nil && !info.IsDir() {
		srcCfgExists = true
		raw, err := os.ReadFile(srcCfgPath)
		if err != nil {
			return report, fmt.Errorf("migrate-v03: read source config %s: %w", srcCfgPath, err)
		}
		if _, err := toml.Decode(string(raw), &legacyDoc); err != nil {
			return report, fmt.Errorf("migrate-v03: parse source config %s: %w", srcCfgPath, err)
		}
		parsedLegacy = extractLegacyAgents(legacyDoc, resolver, lookupEnv, nil, &report.Warnings)
		parsedBridges = extractLegacyBridges(legacyDoc, resolver, lookupEnv, &report.Warnings)
	}
	meta := buildMigrationMeta(toAbs, srcCfgPath, opts, resolver, parsedLegacy)

	// 1. Migrate SQLite database (strictly read-only on source).
	srcDBPath := strings.TrimSpace(opts.SourceDBPath)
	if srcDBPath == "" {
		if detected := detectLegacySQLitePath(fromAbs, legacyDoc); detected != "" {
			srcDBPath = detected
		} else {
			srcDBPath = filepath.Join(fromAbs, "bcn.sqlite3")
		}
	}
	report.SourceDBPath = srcDBPath
	if info, statErr := os.Stat(srcDBPath); statErr == nil && !info.IsDir() {
		if err := migrateDatabase(ctx, fromAbs, srcDBPath, toAbs, opts, meta, report, reviewReplies); err != nil {
			report.FailedStage = "database"
			return report, err
		}
		if !opts.DryRun {
			report.DatabaseCommitted = true
		}
	} else if opts.SourceDBPath != "" {
		report.FailedStage = "database"
		return report, fmt.Errorf("migrate-v03: source database %s: %w", srcDBPath, statErr)
	} else {
		report.Warnings = append(report.Warnings, fmt.Sprintf("source database %s not found; skipped DB migration", srcDBPath))
	}

	// 2. Migrate config.toml (unless DBOnly).
	if !opts.DBOnly {
		if srcCfgExists {
			if err := writeMigratedConfig(srcCfgPath, toAbs, parsedLegacy, parsedBridges, opts, reviewReplies, report); err != nil {
				report.FailedStage = "config"
				return report, err
			}
			if !opts.DryRun {
				report.ConfigCommitted = true
			}
		} else {
			report.Warnings = append(report.Warnings, fmt.Sprintf("source config %s not found; skipped config migration", srcCfgPath))
		}
	}

	// 3. Optionally copy workspaces when migrating into a separate directory (strictly opt-in via --copy-workspaces).
	if opts.CopyWorkspaces {
		sameDir := sameDirectory(fromAbs, toAbs)
		if !sameDir {
			srcWS := filepath.Join(fromAbs, "workspaces")
			dstWS := filepath.Join(toAbs, "workspaces")
			if info, statErr := os.Stat(srcWS); statErr == nil && info.IsDir() {
				copied, err := copyWorkspaces(srcWS, dstWS, opts.DryRun)
				if err != nil {
					report.FailedStage = "workspaces"
					return report, fmt.Errorf("migrate-v03: copy workspaces: %w", err)
				}
				report.WorkspaceFilesCopied = copied
				if !opts.DryRun {
					report.WorkspacesCopied = true
				}
			}
		}
	}

	return report, nil
}

func openReadOnlySQLite(path string) (*sql.DB, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	slashed := filepath.ToSlash(abs)
	if !strings.HasPrefix(slashed, "/") {
		slashed = "/" + slashed
	}
	dsn := "file:" + (&url.URL{Path: slashed}).EscapedPath() + "?mode=ro&_pragma=query_only(1)&_pragma=busy_timeout(3000)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("migrate-v03: open source sqlite %s: %w", abs, err)
	}
	db.SetMaxOpenConns(1)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrate-v03: ping source sqlite %s: %w", abs, err)
	}
	return db, nil
}

func migrateDatabase(
	ctx context.Context,
	fromDir, srcDBPath, toDir string,
	opts Options,
	meta *migrationMeta,
	report *Report,
	reviewReplies map[string]string,
) error {
	dstDSN := filepath.Join(toDir, "node.sqlite3")
	// Refuse any SQLite destination that aliases the migration source (including symlink aliases)
	// BEFORE opening read-write or running migrations, preserving guaranteed 0.3 rollback safety.
	if err := ensureDistinctSQLiteTarget(srcDBPath, dstDSN); err != nil {
		return err
	}

	src, err := openReadOnlySQLite(srcDBPath)
	if err != nil {
		return err
	}
	defer src.Close()

	tables, err := listTables(ctx, src)
	if err != nil {
		return fmt.Errorf("migrate-v03: inspect source tables: %w", err)
	}

	var data *extractedData
	switch {
	case tables["messages"]:
		report.SourceSchema = "v0.3"
		data, err = extractV03(ctx, src, tables, report)
	case tables["inbound_messages"] || tables["outbound_messages"]:
		report.SourceSchema = "v0.2"
		data, err = extractV02(ctx, src, tables, report)
	default:
		report.SourceSchema = "empty"
		report.Warnings = append(report.Warnings, "source sqlite database contains no recognized 0.2/0.3 message tables")
		return nil
	}
	if err != nil {
		return err
	}

	// Extract 0.3 settings (including review.reply) and any persisted provider_thread_id bindings.
	if err := extractSettingsAndThreads(ctx, src, tables, meta, data, reviewReplies); err != nil {
		return err
	}

	// For v0.2 schemas (which lack agent_id columns), resolve owning destination agent ID from config/metadata
	// and fail closed if ownership is ambiguous across multiple configured agents.
	if report.SourceSchema == "v0.2" {
		if err := assignV02Ownership(data, meta, opts.AgentID); err != nil {
			return err
		}
	}

	// Remap legacy channel names to configured 0.4 channel instance IDs while preserving exact
	// 0.3 provider_thread_id addresses in conversation_key and provider_target (zero address translation).
	// Also advance delivered_seq past trailing outbound-only messages to prevent phantom wakeups.
	convAgentByID := make(map[string]string, len(data.conversations))
	for i := range data.conversations {
		if meta != nil {
			data.conversations[i].channelID = meta.ResolveChannel(data.conversations[i].agentID, data.conversations[i].channelID)
		}
		convAgentByID[data.conversations[i].id] = data.conversations[i].agentID
	}

	maxInboundSeq := make(map[string]int64, len(data.conversations))
	for _, m := range data.messages {
		if m.isOutbound == 0 && m.seq > maxInboundSeq[m.conversationID] {
			maxInboundSeq[m.conversationID] = m.seq
		}
	}
	for i := range data.conversations {
		c := &data.conversations[i]
		if c.deliveredSeq >= maxInboundSeq[c.id] && c.latestSeq > c.deliveredSeq {
			c.deliveredSeq = c.latestSeq
		}
	}

	for i := range data.reminders {
		r := &data.reminders[i]
		if (r.agentID == "" || r.agentID == "default") && convAgentByID[r.conversationID] != "" {
			r.agentID = convAgentByID[r.conversationID]
		}
	}

	// Only copy attachment payload files into <ToDir>/workspaces when CopyWorkspaces is explicitly requested;
	// otherwise preserve existing relative/workspace attachment paths untouched without writing into <ToDir>/workspaces.
	if opts.CopyWorkspaces {
		if err := migrateAttachmentFiles(fromDir, toDir, data, convAgentByID, opts.DryRun, report); err != nil {
			return err
		}
	}

	if opts.DryRun {
		report.ConversationsCreated = len(data.conversations)
		report.MessagesCreated = len(data.messages)
		report.AttachmentsCreated = len(data.attachments)
		report.RemindersCreated = len(data.reminders)
		report.AttemptsCreated = len(data.attempts)
		report.SettingsCreated = len(data.settings)
		return nil
	}

	dst, err := OpenSQLite(ctx, dstDSN)
	if err != nil {
		return fmt.Errorf("migrate-v03: open destination db: %w", err)
	}
	defer dst.Close()

	return writeExtractedData(ctx, dst, data, report)
}

func extractSettingsAndThreads(
	ctx context.Context,
	src *sql.DB,
	tables map[string]bool,
	meta *migrationMeta,
	data *extractedData,
	reviewReplies map[string]string,
) error {
	seenIdx := make(map[string]int)
	addSetting := func(agentID, k, v string, updatedAt int64) {
		if agentID == "" || k == "" {
			return
		}
		slot := agentID + "\x00" + k
		if idx, ok := seenIdx[slot]; ok {
			if updatedAt > data.settings[idx].updatedAt {
				data.settings[idx].value = v
				data.settings[idx].updatedAt = updatedAt
			}
			return
		}
		seenIdx[slot] = len(data.settings)
		data.settings = append(data.settings, settingRow{
			agentID:   agentID,
			key:       k,
			value:     v,
			updatedAt: updatedAt,
		})
	}

	if tables["settings"] {
		cols, err := tableColumns(ctx, src, "settings")
		if err != nil {
			return fmt.Errorf("migrate-v03: inspect settings columns: %w", err)
		}
		selUpd := "0"
		if cols["updated_at_ms"] {
			selUpd = "COALESCE(updated_at_ms, 0)"
		} else if cols["updated_at"] {
			selUpd = "COALESCE(updated_at, 0)"
		}
		rows, err := src.QueryContext(ctx, fmt.Sprintf(`SELECT COALESCE(agent_id, ''), COALESCE(key, ''), COALESCE(value, ''), %s FROM settings`, selUpd))
		if err != nil {
			return fmt.Errorf("migrate-v03: query settings: %w", err)
		}
		for rows.Next() {
			var agID, k, v string
			var upd int64
			if err := rows.Scan(&agID, &k, &v, &upd); err != nil {
				rows.Close()
				return fmt.Errorf("migrate-v03: scan setting: %w", err)
			}
			if agID == "" || k == "" {
				continue
			}
			if k == "review.reply" {
				// F84: migrate review.reply exclusively into AgentConfig.ReviewReply (single authority)
				// instead of duplicating into 0.4 DB settings where it would shadow subsequent `bcn agent edit`.
				if v != "" {
					reviewReplies[agID] = v
				}
				continue
			}
			addSetting(agID, k, v, upd)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return fmt.Errorf("migrate-v03: iterate settings: %w", err)
		}
		rows.Close()
	}

	// Preserve runtime_sessions.provider_thread_id (if present in 0.2/0.3 DB) into 0.4 settings
	// as provider_thread:<actorID>:<harnessID> so resumed harness sessions survive migration.
	if tables["runtime_sessions"] {
		cols, err := tableColumns(ctx, src, "runtime_sessions")
		if err != nil {
			return fmt.Errorf("migrate-v03: inspect runtime_sessions columns: %w", err)
		}
		if cols["provider_thread_id"] && cols["runtime"] {
			selAgent := "'default'"
			if cols["agent_id"] {
				selAgent = "COALESCE(agent_id, 'default')"
			}
			selSession := "''"
			if cols["bcn_session_id"] {
				selSession = "COALESCE(bcn_session_id, '')"
			} else if cols["thread_id"] {
				selSession = "COALESCE(thread_id, '')"
			}
			selUpd := "0"
			if cols["updated_at_ms"] {
				selUpd = "COALESCE(updated_at_ms, 0)"
			}
			q := fmt.Sprintf(
				`SELECT %s, %s, COALESCE(runtime, ''), COALESCE(provider_thread_id, ''), %s
				 FROM runtime_sessions WHERE COALESCE(provider_thread_id, '') != ''
				 ORDER BY %s DESC`,
				selAgent, selSession, selUpd, selUpd,
			)
			rows, err := src.QueryContext(ctx, q)
			if err != nil {
				return fmt.Errorf("migrate-v03: query runtime_sessions: %w", err)
			}
			for rows.Next() {
				var agID, sessID, runtimeKind, provThreadID string
				var upd int64
				if err := rows.Scan(&agID, &sessID, &runtimeKind, &provThreadID, &upd); err != nil {
					rows.Close()
					return fmt.Errorf("migrate-v03: scan runtime_sessions: %w", err)
				}
				if provThreadID == "" {
					continue
				}
				actorID := sessID
				if meta != nil && meta.AgentMode(agID) == config.ModeDangerousIndividual {
					actorID = agID
				}
				if actorID == "" {
					actorID = agID
				}
				harnessID := runtimeKind
				if meta != nil {
					harnessID = meta.ResolveHarness(agID, runtimeKind)
				}
				if harnessID != "" {
					addSetting(agID, "provider_thread:"+actorID+":"+harnessID, provThreadID, upd)
				}
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return fmt.Errorf("migrate-v03: iterate runtime_sessions: %w", err)
			}
			rows.Close()
		}
	}

	// Preserve any provider_thread_id stored inside threads.metadata_json.
	if tables["threads"] {
		cols, err := tableColumns(ctx, src, "threads")
		if err != nil {
			return fmt.Errorf("migrate-v03: inspect threads columns: %w", err)
		}
		if cols["metadata_json"] {
			selAgent := "'default'"
			if cols["agent_id"] {
				selAgent = "COALESCE(agent_id, 'default')"
			}
			selUpd := "0"
			if cols["updated_at_ms"] {
				selUpd = "COALESCE(updated_at_ms, 0)"
			}
			q := fmt.Sprintf(`SELECT id, %s, COALESCE(metadata_json, ''), %s FROM threads WHERE COALESCE(metadata_json, '') != ''`, selAgent, selUpd)
			rows, err := src.QueryContext(ctx, q)
			if err != nil {
				return fmt.Errorf("migrate-v03: query threads metadata: %w", err)
			}
			for rows.Next() {
				var thID, agID, metaJSON string
				var upd int64
				if err := rows.Scan(&thID, &agID, &metaJSON, &upd); err != nil {
					rows.Close()
					return fmt.Errorf("migrate-v03: scan thread metadata: %w", err)
				}
				if thID == "" || metaJSON == "" {
					continue
				}
				var m map[string]any
				if json.Unmarshal([]byte(metaJSON), &m) != nil {
					continue
				}
				actorID := thID
				if meta != nil && meta.AgentMode(agID) == config.ModeDangerousIndividual {
					actorID = agID
				}
				if ptid, _ := m["provider_thread_id"].(string); strings.TrimSpace(ptid) != "" {
					rawRuntime, _ := m["runtime"].(string)
					harnessID := rawRuntime
					if meta != nil {
						harnessID = meta.ResolveHarness(agID, rawRuntime)
					}
					if harnessID != "" {
						addSetting(agID, "provider_thread:"+actorID+":"+harnessID, strings.TrimSpace(ptid), upd)
					}
				}
				if ptMap, ok := m["provider_threads"].(map[string]any); ok {
					for _, rawKey := range slices.Sorted(maps.Keys(ptMap)) {
						ptid, _ := ptMap[rawKey].(string)
						if strings.TrimSpace(ptid) == "" {
							continue
						}
						harnessID := rawKey
						if meta != nil {
							harnessID = meta.ResolveHarness(agID, rawKey)
						}
						if harnessID != "" {
							addSetting(agID, "provider_thread:"+actorID+":"+harnessID, strings.TrimSpace(ptid), upd)
						}
					}
				}
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return fmt.Errorf("migrate-v03: iterate threads metadata: %w", err)
			}
			rows.Close()
		}
	}
	return nil
}

func assignV02Ownership(data *extractedData, meta *migrationMeta, explicitAgentID string) error {
	explicitAgentID = strings.TrimSpace(explicitAgentID)
	convAgent := make(map[string]string, len(data.conversations))

	for i := range data.conversations {
		c := &data.conversations[i]
		resolved, err := meta.ResolveV02Agent(explicitAgentID, c.channelID)
		if err != nil {
			return fmt.Errorf("migrate-v03: conversation %q (%s): %w", c.id, c.target, err)
		}
		c.agentID = resolved
		convAgent[c.id] = resolved
	}
	for i := range data.messages {
		if ag, ok := convAgent[data.messages[i].conversationID]; ok && ag != "" {
			data.messages[i].agentID = ag
		} else if explicitAgentID != "" {
			data.messages[i].agentID = explicitAgentID
		}
	}
	for i := range data.reminders {
		if ag, ok := convAgent[data.reminders[i].conversationID]; ok && ag != "" {
			data.reminders[i].agentID = ag
		} else {
			resolved, err := meta.ResolveV02Agent(explicitAgentID, "")
			if err != nil {
				return fmt.Errorf("migrate-v03: reminder %q: %w", data.reminders[i].id, err)
			}
			data.reminders[i].agentID = resolved
		}
	}
	for i := range data.attempts {
		if ag, ok := convAgent[data.attempts[i].sessionID]; ok && ag != "" {
			data.attempts[i].agentID = ag
		} else if data.attempts[i].agentID == "" || data.attempts[i].agentID == "default" {
			if resolved, err := meta.ResolveV02Agent(explicitAgentID, ""); err == nil {
				data.attempts[i].agentID = resolved
			}
		}
	}
	for i := range data.settings {
		if data.settings[i].agentID == "" || data.settings[i].agentID == "default" {
			if resolved, err := meta.ResolveV02Agent(explicitAgentID, ""); err == nil {
				data.settings[i].agentID = resolved
			}
		}
	}
	return nil
}

func migrateAttachmentFiles(
	fromDir, toDir string,
	data *extractedData,
	convAgentByID map[string]string,
	dryRun bool,
	report *Report,
) error {
	for i := range data.attachments {
		a := &data.attachments[i]
		rawPath := strings.TrimSpace(a.localPath)
		if rawPath == "" {
			continue
		}
		agentID := convAgentByID[a.conversationID]
		if agentID == "" {
			agentID = "default"
		}
		srcFile, found := resolveLegacyAttachmentSource(fromDir, agentID, rawPath)
		if !found {
			a.localPath = ""
			if strings.EqualFold(a.status, "downloaded") || strings.EqualFold(a.status, "ready") {
				a.status = "missing"
				if a.errorReason == "" {
					a.errorReason = "legacy attachment file not found in source directory"
				}
			}
			continue
		}

		dstAttDir := filepath.Join(toDir, "workspaces", safePathSegment(agentID), "attachments")
		baseName := filepath.Base(srcFile)
		if a.filename != "" {
			baseName = filepath.Base(strings.ReplaceAll(a.filename, "\\", "/"))
		}
		dstFile := filepath.Join(dstAttDir, safePathSegment(a.id)+"-"+baseName)

		if sameFilePath(srcFile, dstFile) {
			a.localPath = dstFile
			continue
		}
		if _, err := os.Stat(dstFile); err == nil {
			a.localPath = dstFile
			continue
		}
		if dryRun {
			a.localPath = dstFile
			report.AttachmentFilesCopied++
			continue
		}
		if err := os.MkdirAll(dstAttDir, 0o700); err != nil {
			return fmt.Errorf("migrate-v03: create attachment dir %s: %w", dstAttDir, err)
		}
		if err := copyFileReadOnly(srcFile, dstFile); err != nil {
			return fmt.Errorf("migrate-v03: copy attachment %s -> %s: %w", srcFile, dstFile, err)
		}
		a.localPath = dstFile
		report.AttachmentFilesCopied++
	}
	return nil
}

func resolveLegacyAttachmentSource(fromDir, agentID, rawPath string) (string, bool) {
	fromReal, err := filepath.EvalSymlinks(fromDir)
	if err != nil {
		fromReal = filepath.Clean(fromDir)
	}
	norm := filepath.FromSlash(strings.ReplaceAll(rawPath, "\\", "/"))
	var candidates []string
	if filepath.IsAbs(norm) {
		candidates = append(candidates, norm)
	} else {
		cleanRel := filepath.Clean(norm)
		if !strings.HasPrefix(cleanRel, "..") && cleanRel != "." {
			if agentID != "" {
				candidates = append(candidates, filepath.Join(fromReal, "workspaces", safePathSegment(agentID), cleanRel))
			}
			candidates = append(candidates, filepath.Join(fromReal, cleanRel))
		}
	}
	for _, cand := range candidates {
		realPath, err := filepath.EvalSymlinks(cand)
		if err != nil {
			continue
		}
		// Never copy files outside the legacy source home directory.
		rel, err := filepath.Rel(fromReal, realPath)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			continue
		}
		fi, err := os.Stat(realPath)
		if err != nil || !fi.Mode().IsRegular() {
			continue
		}
		return realPath, true
	}
	return "", false
}

func safePathSegment(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "default"
	}
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	out := strings.Trim(b.String(), ".")
	if out == "" {
		return "default"
	}
	return out
}

func ensureDistinctSQLiteTarget(srcDBPath, dsn string) error {
	dsn = strings.TrimSpace(dsn)
	if dsn == "" || dsn == ":memory:" || strings.HasPrefix(dsn, "file::memory:") {
		return nil
	}
	dstPath := dsn
	if strings.HasPrefix(dsn, "file:") {
		u, err := url.Parse(dsn)
		if err == nil {
			if strings.EqualFold(u.Query().Get("mode"), "memory") {
				return nil
			}
			if u.Path != "" {
				dstPath = u.Path
			} else if u.Opaque != "" {
				dstPath = u.Opaque
			}
		} else {
			dstPath = strings.TrimPrefix(dsn, "file:")
			if q := strings.IndexByte(dstPath, '?'); q >= 0 {
				dstPath = dstPath[:q]
			}
		}
		if len(dstPath) >= 3 && dstPath[0] == '/' && dstPath[2] == ':' {
			dstPath = dstPath[1:]
		}
		dstPath = filepath.FromSlash(dstPath)
	}
	srcAbs, err := filepath.Abs(srcDBPath)
	if err != nil {
		return fmt.Errorf("migrate-v03: resolve source db path: %w", err)
	}
	dstAbs, err := filepath.Abs(dstPath)
	if err != nil {
		return fmt.Errorf("migrate-v03: resolve destination db path: %w", err)
	}
	if sameFilePath(srcAbs, dstAbs) {
		return fmt.Errorf("migrate-v03: destination SQLite database %s aliases source database %s (refusing to modify source)", dstAbs, srcAbs)
	}
	return nil
}

type convRow struct {
	id                   string
	agentID              string
	channelID            string
	target               string
	conversationKey      string
	providerTarget       string
	parentConversationID string
	kind                 string
	displayName          string
	targetHandle         string
	targetHandleKey      string
	channelIdentity      string
	reviewStatus         string
	following            int
	deliveredSeq         int64
	latestSeq            int64
	lastInboundAt        int64
	lastOutboundAt       int64
	createdAt            int64
	updatedAt            int64
}

type msgRow struct {
	id                    string
	conversationID        string
	agentID               string
	seq                   int64
	target                string
	providerMsgID         string
	providerMsgIDsJSON    string
	senderID              string
	senderHandle          string
	senderName            string
	senderType            string
	body                  string
	replyToID             string
	editOfID              string
	editVersion           string
	mentionsAgent         int
	notifiesRuntime       int
	isOutbound            int
	deliveryState         string
	errorMessage          string
	metadataJSON          string
	createdAt             int64
	providerTimeMs        *int64
	receivedAtMs          *int64
	providerAttemptedAtMs *int64
	completedAtMs         *int64
	providerReceiptRef    string
	errorKind             string
}

type attRow struct {
	id             string
	messageID      string
	conversationID string
	attachmentID   string
	ordinal        int
	kind           string
	filename       string
	contentType    string
	sizeBytes      int64
	sha256         string
	localPath      string
	status         string
	errorReason    string
	createdAt      int64
}

type remRow struct {
	id               string
	agentID          string
	conversationID   string
	target           string
	anchorMessageID  string
	anchorSenderID   string
	title            string
	status           string
	fireAt           int64
	repeatRule       string
	tz               string
	revision         int64
	lastOccurrenceNo int64
	firedAt          int64
	canceledAt       int64
	createdAt        int64
	updatedAt        int64
}

type attemptRow struct {
	turnID          string
	agentID         string
	sessionID       string
	clientMessageID string
	startedAt       int64
}

type settingRow struct {
	agentID   string
	key       string
	value     string
	updatedAt int64
}

type extractedData struct {
	conversations []convRow
	messages      []msgRow
	attachments   []attRow
	reminders     []remRow
	attempts      []attemptRow
	settings      []settingRow
}

func extractV03(ctx context.Context, src *sql.DB, tables map[string]bool, report *Report) (*extractedData, error) {
	out := &extractedData{}
	nowMs := time.Now().UTC().UnixMilli()

	// Load consumer_cursors keyed by thread_id (or session_id).
	cursors := make(map[string]int64)
	if tables["consumer_cursors"] {
		cols, err := tableColumns(ctx, src, "consumer_cursors")
		if err != nil {
			return nil, fmt.Errorf("migrate-v03: inspect consumer_cursors columns: %w", err)
		}
		keyCol := "thread_id"
		if !cols["thread_id"] && cols["session_id"] {
			keyCol = "session_id"
		}
		if cols[keyCol] && cols["delivered_through_seq"] {
			rows, err := src.QueryContext(ctx, fmt.Sprintf(`SELECT %s, COALESCE(delivered_through_seq, 0) FROM consumer_cursors`, keyCol))
			if err != nil {
				return nil, fmt.Errorf("migrate-v03: query consumer_cursors: %w", err)
			}
			for rows.Next() {
				var k string
				var seq int64
				if err := rows.Scan(&k, &seq); err != nil {
					rows.Close()
					return nil, fmt.Errorf("migrate-v03: scan consumer_cursor: %w", err)
				}
				if k != "" {
					cursors[k] = seq
				}
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return nil, fmt.Errorf("migrate-v03: iterate consumer_cursors: %w", err)
			}
			rows.Close()
		}
	}

	// Load channel_sessions metadata keyed by id.
	type chSess struct {
		channel         string
		providerKey     string
		targetKind      string
		following       int
		agentID         string
		displayName     string
		targetHandle    string
		targetHandleKey string
		channelIdentity string
		review          string
		lastInboundAt   int64
		lastOutboundAt  int64
		createdAtMs     int64
		updatedAtMs     int64
	}
	chSessions := make(map[string]chSess)
	if tables["channel_sessions"] {
		cols, err := tableColumns(ctx, src, "channel_sessions")
		if err != nil {
			return nil, fmt.Errorf("migrate-v03: inspect channel_sessions columns: %w", err)
		}
		optStr := func(name, def string) string {
			if cols[name] {
				return fmt.Sprintf("COALESCE(%s, %s)", name, def)
			}
			return def
		}
		optInt := func(name string) string {
			if cols[name] {
				return fmt.Sprintf("COALESCE(%s, 0)", name)
			}
			return "0"
		}
		selRev := "'approved'"
		if cols["review"] {
			selRev = "COALESCE(review, 'pending')"
		}
		q := fmt.Sprintf(
			`SELECT id, COALESCE(channel, ''), COALESCE(provider_thread_id, ''), COALESCE(target_kind, 'dm'),
			        COALESCE(following, 1), %s, %s, %s, %s, %s, %s, %s, %s, COALESCE(created_at_ms, 0), COALESCE(updated_at_ms, 0)
			 FROM channel_sessions`,
			optStr("agent_id", "''"),
			optStr("target_display_name", "''"),
			optStr("target_handle", "''"),
			optStr("target_handle_key", "''"),
			optStr("channel_identity", "''"),
			selRev,
			optInt("last_inbound_at_ms"),
			optInt("last_outbound_at_ms"),
		)
		rows, err := src.QueryContext(ctx, q)
		if err != nil {
			return nil, fmt.Errorf("migrate-v03: query channel_sessions: %w", err)
		}
		for rows.Next() {
			var id string
			var cs chSess
			if err := rows.Scan(
				&id, &cs.channel, &cs.providerKey, &cs.targetKind,
				&cs.following, &cs.agentID, &cs.displayName,
				&cs.targetHandle, &cs.targetHandleKey, &cs.channelIdentity,
				&cs.review, &cs.lastInboundAt, &cs.lastOutboundAt,
				&cs.createdAtMs, &cs.updatedAtMs,
			); err != nil {
				rows.Close()
				return nil, fmt.Errorf("migrate-v03: scan channel_session: %w", err)
			}
			chSessions[id] = cs
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, fmt.Errorf("migrate-v03: iterate channel_sessions: %w", err)
		}
		rows.Close()
	}

	// Build conversation map starting from threads table (if present).
	convsByID := make(map[string]*convRow)
	if tables["threads"] {
		cols, err := tableColumns(ctx, src, "threads")
		if err != nil {
			return nil, fmt.Errorf("migrate-v03: inspect threads columns: %w", err)
		}
		selAgent := "''"
		if cols["agent_id"] {
			selAgent = "COALESCE(agent_id, '')"
		}
		q := fmt.Sprintf(
			`SELECT id, COALESCE(channel_session_id, ''), %s, COALESCE(created_at_ms, 0), COALESCE(updated_at_ms, 0) FROM threads`,
			selAgent,
		)
		rows, err := src.QueryContext(ctx, q)
		if err != nil {
			return nil, fmt.Errorf("migrate-v03: query threads: %w", err)
		}
		for rows.Next() {
			var id, csID, agID string
			var created, updated int64
			if err := rows.Scan(&id, &csID, &agID, &created, &updated); err != nil {
				rows.Close()
				return nil, fmt.Errorf("migrate-v03: scan thread: %w", err)
			}
			if id == "" {
				continue
			}
			cs := chSessions[csID]
			if agID == "" {
				agID = cs.agentID
			}
			if agID == "" {
				agID = "default"
			}
			if created == 0 {
				created = cs.createdAtMs
			}
			updated = max(updated, cs.updatedAtMs)
			if updated == 0 {
				updated = created
			}
			kind := normalizeKind(cs.targetKind, cs.providerKey)
			target := cs.providerKey
			if cs.targetHandle != "" && kind == conversation.KindDM {
				target = "dm:" + cs.targetHandle
			}
			convsByID[id] = &convRow{
				id:              id,
				agentID:         agID,
				channelID:       cs.channel,
				target:          target,
				conversationKey: cs.providerKey,
				providerTarget:  cs.providerKey,
				kind:            kind,
				displayName:     cs.displayName,
				targetHandle:    cs.targetHandle,
				targetHandleKey: cs.targetHandleKey,
				channelIdentity: cs.channelIdentity,
				reviewStatus:    normalizeReview(cs.review),
				following:       cs.following,
				deliveredSeq:    cursors[id],
				lastInboundAt:   cs.lastInboundAt,
				lastOutboundAt:  cs.lastOutboundAt,
				createdAt:       created,
				updatedAt:       updated,
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, fmt.Errorf("migrate-v03: iterate threads: %w", err)
		}
		rows.Close()
	}

	// Extract messages table and backfill/enrich conversation metadata + latest_seq.
	msgCols, err := tableColumns(ctx, src, "messages")
	if err != nil {
		return nil, err
	}
	optStr := func(name, def string) string {
		if msgCols[name] {
			return fmt.Sprintf("COALESCE(%s, %s)", name, def)
		}
		return def
	}
	optNullInt := func(name string) string {
		if msgCols[name] {
			return name
		}
		return "NULL"
	}
	selNotifies := "-1"
	if msgCols["notifies_runtime"] {
		selNotifies = "COALESCE(notifies_runtime, -1)"
	}

	q := fmt.Sprintf(
		`SELECT message_id, seq, COALESCE(direction, 'inbound'), COALESCE(agent_id, 'default'),
		        COALESCE(thread_id, ''), COALESCE(channel_session_id, ''), COALESCE(channel, ''),
		        COALESCE(provider_thread_id, ''), COALESCE(provider_message_id, ''),
		        COALESCE(received_at_ms, created_at_ms, provider_time_ms, 0),
		        COALESCE(sender, ''), %s, %s, COALESCE(message_type, 'human'),
		        COALESCE(target, ''), COALESCE(target_kind, 'dm'),
		        COALESCE(reply_to_message_id, ''), COALESCE(body, ''),
		        COALESCE(mentions_agent, 0), %s, %s, %s, %s, %s, %s,
		        %s, %s, %s, %s, %s, %s, %s
		 FROM messages ORDER BY seq ASC`,
		optStr("sender_id", "''"),
		optStr("sender_display_name", "''"),
		selNotifies,
		optStr("delivery_state", "''"),
		optStr("error_message", "''"),
		optStr("edit_version", "''"),
		optStr("edit_of_message_id", "''"),
		optStr("metadata_json", "'{}'"),
		optStr("attachments_json", "'[]'"),
		optNullInt("provider_time_ms"),
		optNullInt("received_at_ms"),
		optNullInt("provider_attempted_at_ms"),
		optNullInt("completed_at_ms"),
		optStr("provider_receipt_ref", "''"),
		optStr("error_kind", "''"),
	)
	rows, err := src.QueryContext(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("migrate-v03: query messages: %w", err)
	}
	msgConvByID := make(map[string]string)
	msgSenderByID := make(map[string]string)
	msgTargetByID := make(map[string]string)
	for rows.Next() {
		var m msgRow
		var direction, csID, channelName, provThreadID, msgType, targetKind, editVerStr, attachmentsJSON string
		var notifiesRaw int
		if err := rows.Scan(
			&m.id, &m.seq, &direction, &m.agentID,
			&m.conversationID, &csID, &channelName,
			&provThreadID, &m.providerMsgID,
			&m.createdAt,
			&m.senderHandle, &m.senderID, &m.senderName, &msgType,
			&m.target, &targetKind,
			&m.replyToID, &m.body,
			&m.mentionsAgent, &notifiesRaw, &m.deliveryState, &m.errorMessage,
			&editVerStr, &m.editOfID, &m.metadataJSON,
			&attachmentsJSON, &m.providerTimeMs, &m.receivedAtMs, &m.providerAttemptedAtMs, &m.completedAtMs,
			&m.providerReceiptRef, &m.errorKind,
		); err != nil {
			rows.Close()
			return nil, fmt.Errorf("migrate-v03: scan message: %w", err)
		}
		if isHandoffMessage(msgType, m.metadataJSON) {
			report.HandoffsDropped++
			continue
		}
		if m.conversationID == "" {
			m.conversationID = firstNonEmpty(csID, m.target, "conv-default")
		}
		rawCreatedAt := m.createdAt
		if m.createdAt <= 0 {
			m.createdAt = nowMs
		}
		m.senderType = normalizeSenderType(direction, msgType)
		if strings.EqualFold(strings.TrimSpace(direction), "outbound") {
			m.isOutbound = 1
		}
		if notifiesRaw < 0 {
			if m.isOutbound == 1 {
				m.notifiesRuntime = 0
			} else {
				m.notifiesRuntime = 1
			}
		} else if notifiesRaw != 0 {
			m.notifiesRuntime = 1
		} else {
			m.notifiesRuntime = 0
		}
		if m.mentionsAgent != 0 {
			m.mentionsAgent = 1
		}
		if strings.TrimSpace(m.metadataJSON) == "" {
			m.metadataJSON = "{}"
		}
		m.providerMsgIDsJSON = "[]"
		if m.providerMsgID != "" {
			if b, err := json.Marshal([]string{m.providerMsgID}); err == nil {
				m.providerMsgIDsJSON = string(b)
			}
		}
		// F85: preserve edit_version as opaque string without integer truncation.
		m.editVersion = editVerStr

		// F83: import outbound messages.attachments_json metadata into message_attachments.
		if m.isOutbound == 1 && strings.TrimSpace(attachmentsJSON) != "" && strings.TrimSpace(attachmentsJSON) != "[]" {
			var outAtts []struct {
				Name         string `json:"name"`
				RelativePath string `json:"relative_path"`
				MediaType    string `json:"media_type"`
				SizeBytes    int64  `json:"size_bytes"`
				SHA256       string `json:"sha256"`
			}
			if err := json.Unmarshal([]byte(attachmentsJSON), &outAtts); err != nil {
				rows.Close()
				return nil, fmt.Errorf("migrate-v03: decode outbound attachments_json for message %s: %w", m.id, err)
			}
			for ord, item := range outAtts {
				out.attachments = append(out.attachments, attRow{
					id:             fmt.Sprintf("outatt:%s:%d", m.id, ord),
					messageID:      m.id,
					conversationID: m.conversationID,
					ordinal:        ord,
					kind:           "file",
					filename:       item.Name,
					contentType:    item.MediaType,
					sizeBytes:      item.SizeBytes,
					sha256:         item.SHA256,
					localPath:      item.RelativePath,
					status:         "ready",
					createdAt:      m.createdAt,
				})
			}
		}

		c, exists := convsByID[m.conversationID]
		if !exists {
			cs, hasCS := chSessions[csID]
			rev := cs.review
			if rev == "" {
				rev = conversation.ReviewApproved
			}
			following := 1
			if hasCS {
				following = cs.following
			}
			convKey := firstNonEmpty(provThreadID, cs.providerKey, m.target)
			c = &convRow{
				id:              m.conversationID,
				agentID:         firstNonEmpty(m.agentID, cs.agentID, "default"),
				channelID:       firstNonEmpty(channelName, cs.channel),
				target:          firstNonEmpty(m.target, cs.providerKey),
				conversationKey: convKey,
				providerTarget:  convKey,
				kind:            normalizeKind(firstNonEmpty(targetKind, cs.targetKind), convKey),
				displayName:     cs.displayName,
				targetHandle:    cs.targetHandle,
				targetHandleKey: cs.targetHandleKey,
				channelIdentity: cs.channelIdentity,
				reviewStatus:    normalizeReview(rev),
				following:       following,
				deliveredSeq:    cursors[m.conversationID],
				lastInboundAt:   cs.lastInboundAt,
				lastOutboundAt:  cs.lastOutboundAt,
				createdAt:       firstPositive(cs.createdAtMs, rawCreatedAt),
				updatedAt:       max(cs.updatedAtMs, rawCreatedAt),
			}
			convsByID[m.conversationID] = c
		} else {
			if m.target != "" {
				c.target = m.target
			}
			if c.channelID == "" && channelName != "" {
				c.channelID = channelName
			}
			if c.conversationKey == "" {
				c.conversationKey = firstNonEmpty(provThreadID, m.target)
			}
			if c.providerTarget == "" {
				c.providerTarget = firstNonEmpty(provThreadID, c.conversationKey)
			}
			if rawCreatedAt > c.updatedAt {
				c.updatedAt = rawCreatedAt
			}
		}
		if m.isOutbound == 0 && rawCreatedAt > c.lastInboundAt {
			c.lastInboundAt = rawCreatedAt
		}
		if m.isOutbound == 1 && rawCreatedAt > c.lastOutboundAt {
			c.lastOutboundAt = rawCreatedAt
		}
		if m.seq > c.latestSeq {
			c.latestSeq = m.seq
		}
		out.messages = append(out.messages, m)
		msgConvByID[m.id] = m.conversationID
		msgSenderByID[m.id] = firstNonEmpty(m.senderID, m.senderHandle)
		msgTargetByID[m.id] = m.target
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	// Ensure any channel_sessions without a threads/messages row (e.g. denied/pending chats with no retained messages)
	// are still imported so review decisions are never lost across cutover.
	seenProviderKeys := make(map[string]bool, len(convsByID))
	for _, c := range convsByID {
		if c.conversationKey != "" {
			seenProviderKeys[c.agentID+"\x00"+c.channelID+"\x00"+c.conversationKey] = true
		}
	}
	for csID, cs := range chSessions {
		if _, already := convsByID[csID]; already {
			continue
		}
		agID := firstNonEmpty(cs.agentID, "default")
		if cs.providerKey != "" && seenProviderKeys[agID+"\x00"+cs.channel+"\x00"+cs.providerKey] {
			continue
		}
		created := cs.createdAtMs
		updated := max(cs.updatedAtMs, created)
		kind := normalizeKind(cs.targetKind, cs.providerKey)
		target := cs.providerKey
		if cs.targetHandle != "" && kind == conversation.KindDM {
			target = "dm:" + cs.targetHandle
		}
		convsByID[csID] = &convRow{
			id:              csID,
			agentID:         agID,
			channelID:       cs.channel,
			target:          target,
			conversationKey: cs.providerKey,
			providerTarget:  cs.providerKey,
			kind:            kind,
			displayName:     cs.displayName,
			targetHandle:    cs.targetHandle,
			targetHandleKey: cs.targetHandleKey,
			channelIdentity: cs.channelIdentity,
			reviewStatus:    normalizeReview(cs.review),
			following:       cs.following,
			deliveredSeq:    cursors[csID],
			lastInboundAt:   cs.lastInboundAt,
			lastOutboundAt:  cs.lastOutboundAt,
			createdAt:       created,
			updatedAt:       updated,
		}
	}

	for _, cid := range slices.Sorted(maps.Keys(convsByID)) {
		c := convsByID[cid]
		if c.target == "" {
			c.target = c.conversationKey
		}
		if c.conversationKey == "" {
			c.conversationKey = c.target
		}
		if c.providerTarget == "" {
			c.providerTarget = c.conversationKey
		}
		if c.deliveredSeq > c.latestSeq {
			c.deliveredSeq = c.latestSeq
		}
		out.conversations = append(out.conversations, *c)
	}

	// Extract inbound_attachments preserving original ordinal and kind (F82, F86).
	if tables["inbound_attachments"] {
		attCols, err := tableColumns(ctx, src, "inbound_attachments")
		if err != nil {
			return nil, fmt.Errorf("migrate-v03: inspect inbound_attachments columns: %w", err)
		}
		selOrd := "-1"
		orderClause := "ORDER BY message_id ASC, attachment_id ASC"
		if attCols["ordinal"] {
			selOrd = "COALESCE(ordinal, 0)"
			orderClause = "ORDER BY message_id ASC, ordinal ASC, attachment_id ASC"
		}
		selKind := "'file'"
		if attCols["kind"] {
			selKind = "COALESCE(NULLIF(kind, ''), 'file')"
		}
		attRows, err := src.QueryContext(ctx, fmt.Sprintf(
			`SELECT attachment_id, COALESCE(message_id, ''), %s, %s, COALESCE(name, ''), COALESCE(media_type, ''),
			        COALESCE(size_bytes, 0), COALESCE(relative_path, ''), COALESCE(state, 'downloaded'), COALESCE(error, '')
			 FROM inbound_attachments %s`,
			selOrd, selKind, orderClause,
		))
		if err != nil {
			return nil, fmt.Errorf("migrate-v03: query inbound_attachments: %w", err)
		}
		nextOrdByMsg := make(map[string]int)
		for attRows.Next() {
			var a attRow
			if err := attRows.Scan(&a.id, &a.messageID, &a.ordinal, &a.kind, &a.filename, &a.contentType, &a.sizeBytes, &a.localPath, &a.status, &a.errorReason); err != nil {
				attRows.Close()
				return nil, fmt.Errorf("migrate-v03: scan inbound_attachment: %w", err)
			}
			if a.id == "" || a.messageID == "" {
				continue
			}
			convID := msgConvByID[a.messageID]
			if convID == "" {
				continue
			}
			if a.ordinal < 0 {
				a.ordinal = nextOrdByMsg[a.messageID]
				nextOrdByMsg[a.messageID] = a.ordinal + 1
			}
			a.conversationID = convID
			a.attachmentID = a.id
			a.createdAt = nowMs
			out.attachments = append(out.attachments, a)
		}
		if err := attRows.Err(); err != nil {
			attRows.Close()
			return nil, fmt.Errorf("migrate-v03: iterate inbound_attachments: %w", err)
		}
		attRows.Close()
	}

	// Extract reminders and runtime_attempts (propagating DB read errors, F82).
	reminders, err := extractReminders(ctx, src, tables, convsByID, msgSenderByID, msgTargetByID)
	if err != nil {
		return nil, err
	}
	out.reminders = reminders
	attempts, err := extractRuntimeAttempts(ctx, src, tables, convsByID)
	if err != nil {
		return nil, err
	}
	out.attempts = attempts

	return out, nil
}

func extractReminders(
	ctx context.Context,
	src *sql.DB,
	tables map[string]bool,
	convsByID map[string]*convRow,
	msgSenderByID map[string]string,
	msgTargetByID map[string]string,
) ([]remRow, error) {
	if !tables["reminders"] {
		return nil, nil
	}
	remCols, err := tableColumns(ctx, src, "reminders")
	if err != nil {
		return nil, fmt.Errorf("migrate-v03: inspect reminders columns: %w", err)
	}
	selAgent := "'default'"
	if remCols["agent_id"] {
		selAgent = "COALESCE(agent_id, 'default')"
	}
	ownerCol := "''"
	switch {
	case remCols["owner_thread_id"]:
		ownerCol = "COALESCE(owner_thread_id, '')"
	case remCols["thread_id"]:
		ownerCol = "COALESCE(thread_id, '')"
	case remCols["session_id"]:
		ownerCol = "COALESCE(session_id, '')"
	}
	anchorCol := "''"
	if remCols["anchor_message_id"] {
		anchorCol = "COALESCE(anchor_message_id, '')"
	}
	fireCol := "0"
	switch {
	case remCols["next_fire_at_ms"]:
		fireCol = "COALESCE(next_fire_at_ms, 0)"
	case remCols["fire_at_ms"]:
		fireCol = "COALESCE(fire_at_ms, 0)"
	}
	idCol := "reminder_id"
	if !remCols["reminder_id"] && remCols["id"] {
		idCol = "id"
	}
	optInt := func(col string, def int64) string {
		if remCols[col] {
			return fmt.Sprintf("COALESCE(%s, %d)", col, def)
		}
		return strconv.FormatInt(def, 10)
	}
	firedCol := optInt("last_fired_at_ms", 0)
	if !remCols["last_fired_at_ms"] && remCols["fired_at_ms"] {
		firedCol = optInt("fired_at_ms", 0)
	}
	rq := fmt.Sprintf(
		`SELECT %s, %s, %s, %s,
		        COALESCE(title, ''), COALESCE(state, 'scheduled'), %s,
		        COALESCE(repeat_rule, ''), COALESCE(timezone, 'UTC'),
		        %s, %s, %s, %s,
		        COALESCE(created_at_ms, 0), COALESCE(updated_at_ms, 0)
		 FROM reminders`,
		idCol, selAgent, ownerCol, anchorCol, fireCol,
		optInt("revision", 1),
		optInt("last_occurrence_no", 0),
		firedCol,
		optInt("canceled_at_ms", 0),
	)
	remRows, err := src.QueryContext(ctx, rq)
	if err != nil {
		return nil, fmt.Errorf("migrate-v03: query reminders: %w", err)
	}
	defer remRows.Close()

	var out []remRow
	for remRows.Next() {
		var r remRow
		if err := remRows.Scan(
			&r.id, &r.agentID, &r.conversationID, &r.anchorMessageID,
			&r.title, &r.status, &r.fireAt,
			&r.repeatRule, &r.tz,
			&r.revision, &r.lastOccurrenceNo, &r.firedAt, &r.canceledAt,
			&r.createdAt, &r.updatedAt,
		); err != nil {
			return nil, fmt.Errorf("migrate-v03: scan reminder: %w", err)
		}
		if r.id == "" {
			continue
		}
		if c, ok := convsByID[r.conversationID]; ok {
			r.target = c.target
			if r.agentID == "" || r.agentID == "default" {
				r.agentID = c.agentID
			}
		} else if tgt := msgTargetByID[r.anchorMessageID]; tgt != "" {
			r.target = tgt
		}
		r.anchorSenderID = msgSenderByID[r.anchorMessageID]
		r.status = normalizeReminderStatus(r.status)
		if r.tz == "" {
			r.tz = "UTC"
		}
		if r.revision <= 0 {
			r.revision = 1
		}
		if r.updatedAt <= 0 {
			r.updatedAt = r.createdAt
		}
		out = append(out, r)
	}
	if err := remRows.Err(); err != nil {
		return nil, fmt.Errorf("migrate-v03: iterate reminders: %w", err)
	}
	return out, nil
}

func extractRuntimeAttempts(ctx context.Context, src *sql.DB, tables map[string]bool, convsByID map[string]*convRow) ([]attemptRow, error) {
	if !tables["runtime_attempts"] {
		return nil, nil
	}
	cols, err := tableColumns(ctx, src, "runtime_attempts")
	if err != nil {
		return nil, fmt.Errorf("migrate-v03: inspect runtime_attempts columns: %w", err)
	}
	selAgent := "'default'"
	if cols["agent_id"] {
		selAgent = "COALESCE(agent_id, 'default')"
	}
	selClient := "''"
	if cols["client_user_message_id"] {
		selClient = "COALESCE(client_user_message_id, '')"
	} else if cols["client_message_id"] {
		selClient = "COALESCE(client_message_id, '')"
	}
	q := fmt.Sprintf(
		`SELECT COALESCE(turn_id, ''), %s, COALESCE(session_id, ''), %s, COALESCE(started_at_ms, 0) FROM runtime_attempts`,
		selAgent, selClient,
	)
	rows, err := src.QueryContext(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("migrate-v03: query runtime_attempts: %w", err)
	}
	defer rows.Close()
	var out []attemptRow
	for rows.Next() {
		var a attemptRow
		if err := rows.Scan(&a.turnID, &a.agentID, &a.sessionID, &a.clientMessageID, &a.startedAt); err != nil {
			return nil, fmt.Errorf("migrate-v03: scan runtime_attempt: %w", err)
		}
		if a.turnID == "" {
			continue
		}
		if (a.agentID == "" || a.agentID == "default") && convsByID[a.sessionID] != nil {
			a.agentID = convsByID[a.sessionID].agentID
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("migrate-v03: iterate runtime_attempts: %w", err)
	}
	return out, nil
}

func extractV02(ctx context.Context, src *sql.DB, tables map[string]bool, report *Report) (*extractedData, error) {
	out := &extractedData{}
	nowMs := time.Now().UTC().UnixMilli()
	convsByID := make(map[string]*convRow)
	msgConvByID := make(map[string]string)
	msgSenderByID := make(map[string]string)
	msgTargetByID := make(map[string]string)

	cursors := make(map[string]int64)
	if tables["consumer_cursors"] {
		cols, err := tableColumns(ctx, src, "consumer_cursors")
		if err != nil {
			return nil, fmt.Errorf("migrate-v03: inspect v0.2 consumer_cursors columns: %w", err)
		}
		keyCol := "session_id"
		if !cols["session_id"] && cols["thread_id"] {
			keyCol = "thread_id"
		}
		if cols[keyCol] && cols["delivered_through_seq"] {
			rows, err := src.QueryContext(ctx, fmt.Sprintf(`SELECT %s, COALESCE(delivered_through_seq, 0) FROM consumer_cursors`, keyCol))
			if err != nil {
				return nil, fmt.Errorf("migrate-v03: query v0.2 consumer_cursors: %w", err)
			}
			for rows.Next() {
				var sid string
				var seq int64
				if err := rows.Scan(&sid, &seq); err != nil {
					rows.Close()
					return nil, fmt.Errorf("migrate-v03: scan v0.2 consumer_cursor: %w", err)
				}
				if sid != "" {
					cursors[sid] = seq
				}
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return nil, fmt.Errorf("migrate-v03: iterate v0.2 consumer_cursors: %w", err)
			}
			rows.Close()
		}
	}

	type v02Entry struct {
		msg        msgRow
		isOutbound bool
		origSeq    int64
		order      int
	}
	entriesByConv := make(map[string][]v02Entry)
	orderCounter := 0

	if tables["inbound_messages"] {
		inCols, err := tableColumns(ctx, src, "inbound_messages")
		if err != nil {
			return nil, fmt.Errorf("migrate-v03: inspect v0.2 inbound_messages columns: %w", err)
		}
		notifiesExpr := "1"
		if inCols["notifies_runtime"] {
			notifiesExpr = "COALESCE(notifies_runtime, 1)"
		}
		rows, err := src.QueryContext(ctx,
			`SELECT message_id, COALESCE(seq, 0), COALESCE(session_id, channel_session_id, ''), COALESCE(channel, ''),
			        COALESCE(provider_thread_id, ''), COALESCE(provider_message_id, ''),
			        COALESCE(received_at_ms, provider_time_ms, 0), COALESCE(sender, ''),
			        COALESCE(message_type, 'human'), COALESCE(canonical_target, ''), COALESCE(target_kind, 'dm'),
			        COALESCE(reply_to_message_id, ''), COALESCE(body, ''), COALESCE(mentions_agent, 0), `+notifiesExpr+`, COALESCE(metadata_json, '{}')
			 FROM inbound_messages ORDER BY seq ASC`)
		if err != nil {
			return nil, fmt.Errorf("migrate-v03: query v0.2 inbound_messages: %w", err)
		}
		for rows.Next() {
			var m msgRow
			var channelName, provThread, msgType, targetKind string
			if err := rows.Scan(&m.id, &m.seq, &m.conversationID, &channelName, &provThread, &m.providerMsgID, &m.createdAt, &m.senderHandle, &msgType, &m.target, &targetKind, &m.replyToID, &m.body, &m.mentionsAgent, &m.notifiesRuntime, &m.metadataJSON); err != nil {
				rows.Close()
				return nil, err
			}
			if isHandoffMessage(msgType, m.metadataJSON) {
				report.HandoffsDropped++
				continue
			}
			m.agentID = "default"
			if m.notifiesRuntime != 0 {
				m.notifiesRuntime = 1
			} else {
				m.notifiesRuntime = 0
			}
			if strings.TrimSpace(m.metadataJSON) == "" {
				m.metadataJSON = "{}"
			}
			m.providerMsgIDsJSON = "[]"
			if m.providerMsgID != "" {
				if b, err := json.Marshal([]string{m.providerMsgID}); err == nil {
					m.providerMsgIDsJSON = string(b)
				}
			}
			if m.conversationID == "" {
				m.conversationID = firstNonEmpty(m.target, "conv-default")
			}
			rawCreatedAt := m.createdAt
			if m.createdAt <= 0 {
				m.createdAt = nowMs
			}
			m.senderType = normalizeSenderType("inbound", msgType)
			c, ok := convsByID[m.conversationID]
			if !ok {
				convKey := firstNonEmpty(provThread, m.target)
				c = &convRow{
					id:              m.conversationID,
					agentID:         "default",
					channelID:       channelName,
					target:          firstNonEmpty(m.target, provThread),
					conversationKey: convKey,
					providerTarget:  convKey,
					kind:            normalizeKind(targetKind, convKey),
					reviewStatus:    conversation.ReviewApproved,
					following:       1,
					lastInboundAt:   rawCreatedAt,
					createdAt:       rawCreatedAt,
					updatedAt:       rawCreatedAt,
				}
				convsByID[m.conversationID] = c
			} else {
				if c.channelID == "" && channelName != "" {
					c.channelID = channelName
				}
				if m.target != "" && c.target == "" {
					c.target = m.target
				}
				if rawCreatedAt > 0 && (c.createdAt == 0 || rawCreatedAt < c.createdAt) {
					c.createdAt = rawCreatedAt
				}
				if rawCreatedAt > c.updatedAt {
					c.updatedAt = rawCreatedAt
				}
				if rawCreatedAt > c.lastInboundAt {
					c.lastInboundAt = rawCreatedAt
				}
			}
			origSeq := m.seq
			orderCounter++
			entriesByConv[m.conversationID] = append(entriesByConv[m.conversationID], v02Entry{
				msg:        m,
				isOutbound: false,
				origSeq:    origSeq,
				order:      orderCounter,
			})
			msgConvByID[m.id] = m.conversationID
			msgSenderByID[m.id] = firstNonEmpty(m.senderID, m.senderHandle)
			msgTargetByID[m.id] = m.target
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, fmt.Errorf("migrate-v03: iterate v0.2 inbound_messages: %w", err)
		}
		rows.Close()
	}

	if tables["outbound_messages"] {
		rows, err := src.QueryContext(ctx,
			`SELECT outbound_message_id, COALESCE(session_id, channel_session_id, ''), COALESCE(target, ''),
			        COALESCE(reply_to_message_id, ''), COALESCE(body, ''), COALESCE(provider_message_id, ''),
			        COALESCE(state, 'sent'), COALESCE(created_at_ms, completed_at_ms, 0)
			 FROM outbound_messages WHERE COALESCE(state, 'sent') IN ('sent', 'partial') ORDER BY created_at_ms ASC`)
		if err != nil {
			return nil, fmt.Errorf("migrate-v03: query v0.2 outbound_messages: %w", err)
		}
		for rows.Next() {
			var m msgRow
			if err := rows.Scan(&m.id, &m.conversationID, &m.target, &m.replyToID, &m.body, &m.providerMsgID, &m.deliveryState, &m.createdAt); err != nil {
				rows.Close()
				return nil, fmt.Errorf("migrate-v03: scan v0.2 outbound_message: %w", err)
			}
			m.agentID = "default"
			m.senderType = "agent"
			m.senderHandle = "agent"
			m.isOutbound = 1
			m.notifiesRuntime = 0
			m.metadataJSON = "{}"
			m.providerMsgIDsJSON = "[]"
			if m.providerMsgID != "" {
				if b, err := json.Marshal([]string{m.providerMsgID}); err == nil {
					m.providerMsgIDsJSON = string(b)
				}
			}
			if m.conversationID == "" {
				m.conversationID = firstNonEmpty(m.target, "conv-default")
			}
			rawCreatedAt := m.createdAt
			if m.createdAt <= 0 {
				m.createdAt = nowMs
			}
			c, ok := convsByID[m.conversationID]
			if !ok {
				c = &convRow{
					id:              m.conversationID,
					agentID:         "default",
					target:          m.target,
					conversationKey: m.target,
					providerTarget:  m.target,
					kind:            normalizeKind("", m.target),
					reviewStatus:    conversation.ReviewApproved,
					following:       1,
					lastOutboundAt:  rawCreatedAt,
					createdAt:       rawCreatedAt,
					updatedAt:       rawCreatedAt,
				}
				convsByID[m.conversationID] = c
			} else {
				if rawCreatedAt > 0 && (c.createdAt == 0 || rawCreatedAt < c.createdAt) {
					c.createdAt = rawCreatedAt
				}
				if rawCreatedAt > c.updatedAt {
					c.updatedAt = rawCreatedAt
				}
				if rawCreatedAt > c.lastOutboundAt {
					c.lastOutboundAt = rawCreatedAt
				}
			}
			orderCounter++
			entriesByConv[m.conversationID] = append(entriesByConv[m.conversationID], v02Entry{
				msg:        m,
				isOutbound: true,
				order:      orderCounter,
			})
			msgConvByID[m.id] = m.conversationID
			msgTargetByID[m.id] = m.target
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, fmt.Errorf("migrate-v03: iterate v0.2 outbound_messages: %w", err)
		}
		rows.Close()
	}

	// Merge inbound and outbound streams across all conversations in chronological order so every
	// message gets a globally unique monotonic seq (F37/F65), translating each v0.2 inbound cursor.
	type v02GlobalEntry struct {
		cid   string
		entry v02Entry
	}
	var allEntries []v02GlobalEntry
	convIDs := slices.Sorted(maps.Keys(convsByID))
	for _, cid := range convIDs {
		for _, e := range entriesByConv[cid] {
			allEntries = append(allEntries, v02GlobalEntry{cid: cid, entry: e})
		}
	}
	slices.SortStableFunc(allEntries, func(a, b v02GlobalEntry) int {
		if a.entry.msg.createdAt != b.entry.msg.createdAt {
			if a.entry.msg.createdAt < b.entry.msg.createdAt {
				return -1
			}
			return 1
		}
		if a.entry.isOutbound != b.entry.isOutbound {
			if !a.entry.isOutbound {
				return -1 // inbound precedes outbound reply at identical millisecond
			}
			return 1
		}
		if a.cid == b.cid && !a.entry.isOutbound && !b.entry.isOutbound && a.entry.origSeq != b.entry.origSeq {
			if a.entry.origSeq < b.entry.origSeq {
				return -1
			}
			return 1
		}
		return a.entry.order - b.entry.order
	})
	translatedDelivered := make(map[string]int64, len(convsByID))
	seenUnreadInbound := make(map[string]bool, len(convsByID))
	for idx := range allEntries {
		newSeq := int64(idx + 1)
		cid := allEntries[idx].cid
		c := convsByID[cid]
		e := allEntries[idx].entry
		e.msg.seq = newSeq
		out.messages = append(out.messages, e.msg)
		c.latestSeq = newSeq

		origDelivered := cursors[cid]
		if origDelivered > 0 && !seenUnreadInbound[cid] {
			if e.isOutbound {
				if translatedDelivered[cid] > 0 {
					translatedDelivered[cid] = newSeq
				}
			} else if e.origSeq <= origDelivered {
				translatedDelivered[cid] = newSeq
			} else {
				seenUnreadInbound[cid] = true
			}
		}
	}
	for _, cid := range convIDs {
		c := convsByID[cid]
		c.deliveredSeq = min(translatedDelivered[cid], c.latestSeq)
		out.conversations = append(out.conversations, *c)
	}

	if tables["inbound_attachments"] {
		attCols, err := tableColumns(ctx, src, "inbound_attachments")
		if err != nil {
			return nil, fmt.Errorf("migrate-v03: inspect v0.2 inbound_attachments columns: %w", err)
		}
		selOrd := "-1"
		orderClause := "ORDER BY message_id ASC, attachment_id ASC"
		if attCols["ordinal"] {
			selOrd = "COALESCE(ordinal, 0)"
			orderClause = "ORDER BY message_id ASC, ordinal ASC, attachment_id ASC"
		}
		selKind := "'file'"
		if attCols["kind"] {
			selKind = "COALESCE(NULLIF(kind, ''), 'file')"
		}
		attRows, err := src.QueryContext(ctx, fmt.Sprintf(
			`SELECT attachment_id, COALESCE(message_id, ''), %s, %s, COALESCE(name, ''), COALESCE(media_type, ''),
			        COALESCE(size_bytes, 0), COALESCE(relative_path, ''), COALESCE(state, 'downloaded'), COALESCE(error, '')
			 FROM inbound_attachments %s`,
			selOrd, selKind, orderClause,
		))
		if err != nil {
			return nil, fmt.Errorf("migrate-v03: query v0.2 inbound_attachments: %w", err)
		}
		nextOrdByMsg := make(map[string]int)
		for attRows.Next() {
			var a attRow
			if err := attRows.Scan(&a.id, &a.messageID, &a.ordinal, &a.kind, &a.filename, &a.contentType, &a.sizeBytes, &a.localPath, &a.status, &a.errorReason); err != nil {
				attRows.Close()
				return nil, fmt.Errorf("migrate-v03: scan v0.2 inbound_attachment: %w", err)
			}
			convID := msgConvByID[a.messageID]
			if a.id == "" || convID == "" {
				continue
			}
			if a.ordinal < 0 {
				a.ordinal = nextOrdByMsg[a.messageID]
				nextOrdByMsg[a.messageID] = a.ordinal + 1
			}
			a.conversationID = convID
			a.attachmentID = a.id
			a.createdAt = nowMs
			out.attachments = append(out.attachments, a)
		}
		if err := attRows.Err(); err != nil {
			attRows.Close()
			return nil, fmt.Errorf("migrate-v03: iterate v0.2 inbound_attachments: %w", err)
		}
		attRows.Close()
	}

	reminders, err := extractReminders(ctx, src, tables, convsByID, msgSenderByID, msgTargetByID)
	if err != nil {
		return nil, err
	}
	out.reminders = reminders
	attempts, err := extractRuntimeAttempts(ctx, src, tables, convsByID)
	if err != nil {
		return nil, err
	}
	out.attempts = attempts

	return out, nil
}

func writeExtractedData(ctx context.Context, dst *storage.DB, data *extractedData, report *Report) error {
	nowMs := time.Now().UTC().UnixMilli()
	tx, err := dst.SQL.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	convSelStmt, err := tx.PrepareContext(ctx, dst.Rebind(
		`SELECT target, display_name, target_handle, target_handle_key, channel_identity,
		        review_status, following, delivered_seq, latest_seq,
		        last_inbound_at, last_outbound_at, updated_at
		 FROM conversations WHERE id = ?`))
	if err != nil {
		return err
	}
	defer convSelStmt.Close()

	convInsStmt, err := tx.PrepareContext(ctx, dst.Rebind(
		`INSERT INTO conversations (
			id, agent_id, channel_id, target, conversation_key, provider_target,
			parent_conversation_id, kind, display_name, target_handle, target_handle_key,
			channel_identity, review_status, following, delivered_seq, latest_seq,
			last_inbound_at, last_outbound_at, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`))
	if err != nil {
		return err
	}
	defer convInsStmt.Close()

	convUpdStmt, err := tx.PrepareContext(ctx, dst.Rebind(
		`UPDATE conversations
		 SET target = ?, display_name = ?, target_handle = ?, target_handle_key = ?,
		     channel_identity = ?, review_status = ?, following = ?,
		     delivered_seq = ?, latest_seq = ?, last_inbound_at = ?, last_outbound_at = ?,
		     updated_at = ?
		 WHERE id = ?`))
	if err != nil {
		return err
	}
	defer convUpdStmt.Close()

	for _, c := range data.conversations {
		var cur convRow
		qErr := convSelStmt.QueryRowContext(ctx, c.id).Scan(
			&cur.target, &cur.displayName, &cur.targetHandle, &cur.targetHandleKey,
			&cur.channelIdentity, &cur.reviewStatus, &cur.following,
			&cur.deliveredSeq, &cur.latestSeq, &cur.lastInboundAt, &cur.lastOutboundAt,
			&cur.updatedAt,
		)
		if qErr == nil {
			nextTarget := cur.target
			nextDisplayName := cur.displayName
			nextHandle := cur.targetHandle
			nextHandleKey := cur.targetHandleKey
			nextIdentity := cur.channelIdentity
			nextReview := cur.reviewStatus
			nextFollowing := cur.following

			if c.updatedAt > cur.updatedAt {
				nextTarget = firstNonEmpty(c.target, cur.target)
				nextDisplayName = firstNonEmpty(c.displayName, cur.displayName)
				nextHandle = firstNonEmpty(c.targetHandle, cur.targetHandle)
				nextHandleKey = firstNonEmpty(c.targetHandleKey, cur.targetHandleKey)
				nextIdentity = firstNonEmpty(c.channelIdentity, cur.channelIdentity)
				if c.reviewStatus != "" {
					nextReview = c.reviewStatus
				}
				nextFollowing = c.following
			}

			nextDelivered := max(cur.deliveredSeq, c.deliveredSeq)
			nextLatest := max(cur.latestSeq, c.latestSeq, nextDelivered)
			nextLastIn := max(cur.lastInboundAt, c.lastInboundAt)
			nextLastOut := max(cur.lastOutboundAt, c.lastOutboundAt)
			nextUpdated := max(cur.updatedAt, c.updatedAt)

			changed := nextTarget != cur.target ||
				nextDisplayName != cur.displayName ||
				nextHandle != cur.targetHandle ||
				nextHandleKey != cur.targetHandleKey ||
				nextIdentity != cur.channelIdentity ||
				nextReview != cur.reviewStatus ||
				nextFollowing != cur.following ||
				nextDelivered != cur.deliveredSeq ||
				nextLatest != cur.latestSeq ||
				nextLastIn != cur.lastInboundAt ||
				nextLastOut != cur.lastOutboundAt ||
				nextUpdated != cur.updatedAt

			if !changed {
				report.ConversationsSkipped++
				continue
			}
			if _, err := convUpdStmt.ExecContext(ctx,
				nextTarget, nextDisplayName, nextHandle, nextHandleKey,
				nextIdentity, nextReview, nextFollowing,
				nextDelivered, nextLatest, nextLastIn, nextLastOut,
				nextUpdated, c.id,
			); err != nil {
				return fmt.Errorf("migrate-v03: update conversation %s: %w", c.id, err)
			}
			report.ConversationsUpdated++
			continue
		}
		if !errors.Is(qErr, sql.ErrNoRows) {
			return qErr
		}
		insCreated := firstPositive(c.createdAt, nowMs)
		insUpdated := firstPositive(c.updatedAt, insCreated)
		if _, err := convInsStmt.ExecContext(ctx,
			c.id, c.agentID, c.channelID, c.target, c.conversationKey, c.providerTarget,
			c.parentConversationID, c.kind, c.displayName, c.targetHandle, c.targetHandleKey,
			c.channelIdentity, c.reviewStatus, c.following, c.deliveredSeq, c.latestSeq,
			c.lastInboundAt, c.lastOutboundAt, insCreated, insUpdated,
		); err != nil {
			return fmt.Errorf("migrate-v03: insert conversation %s: %w", c.id, err)
		}
		report.ConversationsCreated++
	}

	msgSelStmt, err := tx.PrepareContext(ctx, dst.Rebind(
		`SELECT is_outbound, delivery_state, provider_msg_id, provider_msg_ids_json, error_message
		 FROM messages WHERE id = ?`))
	if err != nil {
		return err
	}
	defer msgSelStmt.Close()

	msgInsStmt, err := tx.PrepareContext(ctx, dst.Rebind(
		`INSERT INTO messages (
			id, conversation_id, agent_id, seq, target, provider_msg_id, provider_msg_ids_json,
			sender_id, sender_handle, sender_name, sender_type, body, reply_to_id,
			edit_of_id, edit_version, mentions_agent, notifies_runtime, is_outbound,
			delivery_state, error_message, metadata_json, created_at,
			provider_time_ms, received_at_ms, provider_attempted_at_ms, completed_at_ms,
			provider_receipt_ref, error_kind
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`))
	if err != nil {
		return err
	}
	defer msgInsStmt.Close()

	msgUpdStmt, err := tx.PrepareContext(ctx, dst.Rebind(
		`UPDATE messages
		 SET delivery_state = ?, provider_msg_id = ?, provider_msg_ids_json = ?, error_message = ?
		 WHERE id = ?`))
	if err != nil {
		return err
	}
	defer msgUpdStmt.Close()

	for _, m := range data.messages {
		var curOutbound int
		var curState, curProvID, curProvIDs, curErrMsg string
		qErr := msgSelStmt.QueryRowContext(ctx, m.id).Scan(&curOutbound, &curState, &curProvID, &curProvIDs, &curErrMsg)
		if qErr == nil {
			if m.isOutbound == 1 && curOutbound == 1 && isPendingDeliveryState(curState) && m.deliveryState != "" && m.deliveryState != curState {
				nextProvID := firstNonEmpty(m.providerMsgID, curProvID)
				nextProvIDs := m.providerMsgIDsJSON
				if nextProvIDs == "" || nextProvIDs == "[]" {
					nextProvIDs = curProvIDs
				}
				nextErr := firstNonEmpty(m.errorMessage, curErrMsg)
				if _, err := msgUpdStmt.ExecContext(ctx, normalizeDeliveryState(m.deliveryState), nextProvID, nextProvIDs, nextErr, m.id); err != nil {
					return fmt.Errorf("migrate-v03: update message %s: %w", m.id, err)
				}
				report.MessagesUpdated++
				continue
			}
			report.MessagesSkipped++
			continue
		}
		if !errors.Is(qErr, sql.ErrNoRows) {
			return qErr
		}
		if _, err := msgInsStmt.ExecContext(ctx,
			m.id, m.conversationID, m.agentID, m.seq, m.target, m.providerMsgID, m.providerMsgIDsJSON,
			m.senderID, m.senderHandle, m.senderName, m.senderType, m.body, m.replyToID,
			m.editOfID, m.editVersion, m.mentionsAgent, m.notifiesRuntime, m.isOutbound,
			normalizeDeliveryState(m.deliveryState), m.errorMessage, m.metadataJSON, m.createdAt,
			m.providerTimeMs, m.receivedAtMs, m.providerAttemptedAtMs, m.completedAtMs,
			m.providerReceiptRef, m.errorKind,
		); err != nil {
			return fmt.Errorf("migrate-v03: insert message %s: %w", m.id, err)
		}
		report.MessagesCreated++
	}

	attSelStmt, err := tx.PrepareContext(ctx, dst.Rebind(
		`SELECT status, local_path, size_bytes, error_reason FROM message_attachments WHERE id = ?`))
	if err != nil {
		return err
	}
	defer attSelStmt.Close()

	attInsStmt, err := tx.PrepareContext(ctx, dst.Rebind(
		`INSERT INTO message_attachments (
			id, message_id, conversation_id, attachment_id, ordinal, kind, filename, content_type,
			size_bytes, sha256, local_path, status, error_reason, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`))
	if err != nil {
		return err
	}
	defer attInsStmt.Close()

	attUpdStmt, err := tx.PrepareContext(ctx, dst.Rebind(
		`UPDATE message_attachments
		 SET status = ?, local_path = ?, size_bytes = ?, error_reason = ?
		 WHERE id = ?`))
	if err != nil {
		return err
	}
	defer attUpdStmt.Close()

	for _, a := range data.attachments {
		normStatus := normalizeAttachmentStatus(a.status)
		kind := strings.TrimSpace(a.kind)
		if kind == "" {
			kind = "file"
		}
		var curStatus, curLocalPath, curErrReason string
		var curSize int64
		qErr := attSelStmt.QueryRowContext(ctx, a.id).Scan(&curStatus, &curLocalPath, &curSize, &curErrReason)
		if qErr == nil {
			if isPendingAttachmentStatus(curStatus) && normStatus != "" && normStatus != curStatus {
				nextPath := firstNonEmpty(a.localPath, curLocalPath)
				nextSize := max(curSize, a.sizeBytes)
				nextErr := firstNonEmpty(a.errorReason, curErrReason)
				if _, err := attUpdStmt.ExecContext(ctx, normStatus, nextPath, nextSize, nextErr, a.id); err != nil {
					return fmt.Errorf("migrate-v03: update attachment %s: %w", a.id, err)
				}
				report.AttachmentsUpdated++
				continue
			}
			report.AttachmentsSkipped++
			continue
		}
		if !errors.Is(qErr, sql.ErrNoRows) {
			return qErr
		}
		if _, err := attInsStmt.ExecContext(ctx,
			a.id, a.messageID, a.conversationID, a.attachmentID, a.ordinal, kind, a.filename, a.contentType,
			a.sizeBytes, a.sha256, a.localPath, normStatus, a.errorReason, a.createdAt,
		); err != nil {
			return fmt.Errorf("migrate-v03: insert attachment %s: %w", a.id, err)
		}
		report.AttachmentsCreated++
	}

	remSelStmt, err := tx.PrepareContext(ctx, dst.Rebind(
		`SELECT target, title, status, fire_at, repeat_rule, tz, revision,
		        last_occurrence_no, fired_at, canceled_at, updated_at
		 FROM reminders WHERE id = ?`))
	if err != nil {
		return err
	}
	defer remSelStmt.Close()

	remInsStmt, err := tx.PrepareContext(ctx, dst.Rebind(
		`INSERT INTO reminders (
			id, agent_id, conversation_id, target, anchor_message_id, anchor_sender_id,
			title, status, fire_at, repeat_rule, tz, revision, last_occurrence_no,
			fired_at, canceled_at, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`))
	if err != nil {
		return err
	}
	defer remInsStmt.Close()

	remUpdStmt, err := tx.PrepareContext(ctx, dst.Rebind(
		`UPDATE reminders
		 SET target = ?, title = ?, status = ?, fire_at = ?, repeat_rule = ?, tz = ?,
		     revision = ?, last_occurrence_no = ?, fired_at = ?, canceled_at = ?, updated_at = ?
		 WHERE id = ?`))
	if err != nil {
		return err
	}
	defer remUpdStmt.Close()

	for _, r := range data.reminders {
		var cur remRow
		qErr := remSelStmt.QueryRowContext(ctx, r.id).Scan(
			&cur.target, &cur.title, &cur.status, &cur.fireAt, &cur.repeatRule, &cur.tz,
			&cur.revision, &cur.lastOccurrenceNo, &cur.firedAt, &cur.canceledAt, &cur.updatedAt,
		)
		if qErr == nil {
			sourceNewer := r.revision > cur.revision ||
				(r.revision == cur.revision && (r.lastOccurrenceNo > cur.lastOccurrenceNo ||
					(r.lastOccurrenceNo == cur.lastOccurrenceNo && (r.updatedAt > cur.updatedAt ||
						(r.updatedAt == cur.updatedAt && cur.status == "scheduled" && r.status != "scheduled")))))
			if !sourceNewer {
				report.RemindersSkipped++
				continue
			}
			nextTarget := firstNonEmpty(r.target, cur.target)
			nextUpdated := max(cur.updatedAt, r.updatedAt)
			changed := nextTarget != cur.target ||
				r.title != cur.title ||
				r.status != cur.status ||
				r.fireAt != cur.fireAt ||
				r.repeatRule != cur.repeatRule ||
				r.tz != cur.tz ||
				r.revision != cur.revision ||
				r.lastOccurrenceNo != cur.lastOccurrenceNo ||
				r.firedAt != cur.firedAt ||
				r.canceledAt != cur.canceledAt ||
				nextUpdated != cur.updatedAt
			if !changed {
				report.RemindersSkipped++
				continue
			}
			if _, err := remUpdStmt.ExecContext(ctx,
				nextTarget, r.title, r.status, r.fireAt, r.repeatRule, r.tz,
				r.revision, r.lastOccurrenceNo, r.firedAt, r.canceledAt, nextUpdated, r.id,
			); err != nil {
				return fmt.Errorf("migrate-v03: update reminder %s: %w", r.id, err)
			}
			report.RemindersUpdated++
			continue
		}
		if !errors.Is(qErr, sql.ErrNoRows) {
			return qErr
		}
		insCreated := firstPositive(r.createdAt, nowMs)
		insUpdated := firstPositive(r.updatedAt, insCreated)
		if _, err := remInsStmt.ExecContext(ctx,
			r.id, r.agentID, r.conversationID, r.target, r.anchorMessageID, r.anchorSenderID,
			r.title, r.status, r.fireAt, r.repeatRule, r.tz, r.revision, r.lastOccurrenceNo,
			r.firedAt, r.canceledAt, insCreated, insUpdated,
		); err != nil {
			return fmt.Errorf("migrate-v03: insert reminder %s: %w", r.id, err)
		}
		report.RemindersCreated++
	}

	attpSelStmt, err := tx.PrepareContext(ctx, dst.Rebind(
		`SELECT 1 FROM runtime_attempts WHERE turn_id = ?`))
	if err != nil {
		return err
	}
	defer attpSelStmt.Close()

	attpInsStmt, err := tx.PrepareContext(ctx, dst.Rebind(
		`INSERT INTO runtime_attempts (turn_id, agent_id, session_id, client_message_id, started_at)
		 VALUES (?, ?, ?, ?, ?)`))
	if err != nil {
		return err
	}
	defer attpInsStmt.Close()

	for _, a := range data.attempts {
		var one int
		qErr := attpSelStmt.QueryRowContext(ctx, a.turnID).Scan(&one)
		if qErr == nil {
			report.AttemptsSkipped++
			continue
		}
		if !errors.Is(qErr, sql.ErrNoRows) {
			return qErr
		}
		if _, err := attpInsStmt.ExecContext(ctx, a.turnID, a.agentID, a.sessionID, a.clientMessageID, a.startedAt); err != nil {
			return fmt.Errorf("migrate-v03: insert runtime attempt %s: %w", a.turnID, err)
		}
		report.AttemptsCreated++
	}

	setSelStmt, err := tx.PrepareContext(ctx, dst.Rebind(
		`SELECT v, updated_at FROM settings WHERE agent_id = ? AND k = ?`))
	if err != nil {
		return err
	}
	defer setSelStmt.Close()

	setInsStmt, err := tx.PrepareContext(ctx, dst.Rebind(
		`INSERT INTO settings (agent_id, k, v, updated_at) VALUES (?, ?, ?, ?)`))
	if err != nil {
		return err
	}
	defer setInsStmt.Close()

	setUpdStmt, err := tx.PrepareContext(ctx, dst.Rebind(
		`UPDATE settings SET v = ?, updated_at = ? WHERE agent_id = ? AND k = ?`))
	if err != nil {
		return err
	}
	defer setUpdStmt.Close()

	for _, s := range data.settings {
		var curVal string
		var curUpd int64
		qErr := setSelStmt.QueryRowContext(ctx, s.agentID, s.key).Scan(&curVal, &curUpd)
		if qErr == nil {
			if s.updatedAt > curUpd && s.value != curVal {
				if _, err := setUpdStmt.ExecContext(ctx, s.value, s.updatedAt, s.agentID, s.key); err != nil {
					return fmt.Errorf("migrate-v03: update setting %s/%s: %w", s.agentID, s.key, err)
				}
				report.SettingsUpdated++
				continue
			}
			report.SettingsSkipped++
			continue
		}
		if !errors.Is(qErr, sql.ErrNoRows) {
			return qErr
		}
		insUpdated := firstPositive(s.updatedAt, nowMs)
		if _, err := setInsStmt.ExecContext(ctx, s.agentID, s.key, s.value, insUpdated); err != nil {
			return fmt.Errorf("migrate-v03: insert setting %s/%s: %w", s.agentID, s.key, err)
		}
		report.SettingsCreated++
	}

	return tx.Commit()
}

func isPendingDeliveryState(state string) bool {
	switch strings.ToLower(strings.TrimSpace(state)) {
	case "", "queued", "pending", "sending":
		return true
	default:
		return false
	}
}

func isPendingAttachmentStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "", "pending", "downloading":
		return true
	default:
		return false
	}
}

func normalizeAttachmentStatus(status string) string {
	norm := strings.ToLower(strings.TrimSpace(status))
	switch norm {
	case "downloaded", "ready":
		return "ready"
	case "", "pending", "downloading":
		return "downloading"
	case "failed", "missing":
		return "failed"
	default:
		return "failed"
	}
}

func normalizeDeliveryState(state string) string {
	norm := strings.ToLower(strings.TrimSpace(state))
	switch norm {
	case "", "queued", "sent", "partial", "failed", "unknown":
		return norm
	case "pending":
		return "queued"
	default:
		return "unknown"
	}
}

func resolveDestConfigPath(toDir, srcCfgPath, targetConfigPath string) (string, bool) {
	dstPath := strings.TrimSpace(targetConfigPath)
	if dstPath == "" {
		dstPath = filepath.Join(toDir, "config.toml")
	}
	if abs, err := filepath.Abs(dstPath); err == nil {
		dstPath = abs
	}
	if srcCfgPath != "" && sameFilePath(srcCfgPath, dstPath) {
		// Never overwrite the original 0.3 config.toml in place; write config.04.toml alongside it so rollback is safe.
		return filepath.Join(filepath.Dir(dstPath), "config.04.toml"), true
	}
	return dstPath, false
}

func writeMigratedConfig(srcPath, toDir string, parsedEntries []legacyAgentEntry, parsedBridges []config.PluginConfig, opts Options, reviewReplies map[string]string, report *Report) error {
	if len(parsedEntries) == 0 && len(parsedBridges) == 0 {
		report.Warnings = append(report.Warnings, "no legacy agent or bridge definitions detected in source config.toml")
		return nil
	}

	dstPath, redirected := resolveDestConfigPath(toDir, srcPath, opts.TargetConfigPath)
	report.ConfigPath = dstPath

	if opts.DryRun {
		report.AgentsMigrated = len(parsedEntries)
		report.BridgesMigrated = len(parsedBridges)
		if redirected {
			report.Warnings = append(report.Warnings, fmt.Sprintf("destination config aliases source; will write migrated 0.4 config to %s so original 0.3 config.toml remains untouched (run with --config %q or replace config.toml once verified)", dstPath, dstPath))
		}
		return nil
	}

	if err := os.MkdirAll(filepath.Dir(dstPath), 0o700); err != nil {
		return fmt.Errorf("migrate-v03: create destination config dir %s: %w", filepath.Dir(dstPath), err)
	}

	store := &config.FileStore{Path: dstPath}
	dstCfg, err := store.Load()
	if err != nil {
		return fmt.Errorf("migrate-v03: load destination config %s: %w", dstPath, err)
	}

	existingByID := make(map[string]int, len(dstCfg.Agents))
	existingByName := make(map[string]int, len(dstCfg.Agents))
	for i, a := range dstCfg.Agents {
		existingByID[a.ID] = i
		existingByName[strings.ToLower(strings.TrimSpace(a.Name))] = i
	}

	for _, entry := range parsedEntries {
		ag := entry.agent
		if ag.ReviewReply == "" && reviewReplies[ag.ID] != "" {
			ag.ReviewReply = reviewReplies[ag.ID]
		}
		if idx, ok := existingByID[ag.ID]; ok {
			if opts.ForceConfig {
				dstCfg.Agents[idx] = ag
				report.AgentsMigrated++
			} else {
				report.AgentsSkipped++
			}
			continue
		}
		if _, dupName := existingByName[strings.ToLower(strings.TrimSpace(ag.Name))]; dupName {
			report.AgentsSkipped++
			report.Warnings = append(report.Warnings, fmt.Sprintf("skipped legacy agent %q (%s): name already exists in destination config", ag.Name, ag.ID))
			continue
		}
		dstCfg.Agents = append(dstCfg.Agents, ag)
		existingByID[ag.ID] = len(dstCfg.Agents) - 1
		existingByName[strings.ToLower(strings.TrimSpace(ag.Name))] = len(dstCfg.Agents) - 1
		report.AgentsMigrated++
	}

	existingBridgeByID := make(map[string]int, len(dstCfg.Bridges))
	for i, b := range dstCfg.Bridges {
		existingBridgeByID[b.ID] = i
	}
	for _, b := range parsedBridges {
		if idx, ok := existingBridgeByID[b.ID]; ok {
			if opts.ForceConfig {
				dstCfg.Bridges[idx] = b
				report.BridgesMigrated++
			} else {
				report.BridgesSkipped++
			}
			continue
		}
		dstCfg.Bridges = append(dstCfg.Bridges, b)
		existingBridgeByID[b.ID] = len(dstCfg.Bridges) - 1
		report.BridgesMigrated++
	}

	wroteConfig := report.AgentsMigrated > 0 || report.BridgesMigrated > 0
	if wroteConfig {
		if _, err := store.Save(dstCfg, dstCfg.Revision); err != nil {
			return fmt.Errorf("migrate-v03: save destination config %s: %w", dstPath, err)
		}
		if len(opts.InstalledPlugins) == 0 {
			report.Warnings = append(report.Warnings, "plugins are not auto-migrated from 0.3; install required 0.4 plugins via `bcn plugin install` before starting `bcn run`")
		}
	}

	if redirected {
		if _, statErr := os.Stat(dstPath); statErr == nil {
			report.Warnings = append(report.Warnings, fmt.Sprintf("destination config aliases source; wrote migrated 0.4 config to %s so original 0.3 config.toml remains untouched (run with --config %q or replace config.toml once verified)", dstPath, dstPath))
		}
	}
	return nil
}

type legacyPluginMeta struct {
	instanceID string
	pluginID   string
	rawKind    string
	enabled    bool
	options    map[string]any
}

type legacyAgentEntry struct {
	agent     config.AgentConfig
	channels  []legacyPluginMeta
	harnesses []legacyPluginMeta
}

type migrationMeta struct {
	explicit         map[string]string // "agentID:legacy" or "legacy" -> instanceID
	byAgent          map[string][]legacyPluginMeta
	harnessesByAgent map[string][]legacyPluginMeta
	allChans         []legacyPluginMeta
	agentOrder       []string
	agentModes       map[string]string
	pluginMap        map[string]string
	resolver         *pluginResolver
	legacyIDToPlugin map[string]string // "agentID:legacyInstanceID" -> mapped pluginID
}

func buildMigrationMeta(toDir, srcCfgPath string, opts Options, resolver *pluginResolver, legacy []legacyAgentEntry) *migrationMeta {
	m := &migrationMeta{
		explicit:         make(map[string]string, len(opts.ChannelMap)),
		byAgent:          make(map[string][]legacyPluginMeta),
		harnessesByAgent: make(map[string][]legacyPluginMeta),
		agentModes:       make(map[string]string),
		pluginMap:        opts.PluginMap,
		resolver:         resolver,
		legacyIDToPlugin: make(map[string]string),
	}
	for k, v := range opts.ChannelMap {
		m.explicit[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	for _, entry := range legacy {
		for _, ch := range entry.channels {
			if ch.instanceID != "" && ch.pluginID != "" {
				m.legacyIDToPlugin[entry.agent.ID+":"+ch.instanceID] = ch.pluginID
			}
		}
	}

	seenAgent := make(map[string]bool)
	addAgent := func(id, mode string, chans, harms []legacyPluginMeta) {
		if !seenAgent[id] {
			seenAgent[id] = true
			m.agentOrder = append(m.agentOrder, id)
		}
		if _, hasMode := m.agentModes[id]; !hasMode && mode != "" {
			m.agentModes[id] = mode
		}
		if len(m.byAgent[id]) == 0 && len(chans) > 0 {
			m.byAgent[id] = append(m.byAgent[id], chans...)
			m.allChans = append(m.allChans, chans...)
		}
		if len(m.harnessesByAgent[id]) == 0 && len(harms) > 0 {
			m.harnessesByAgent[id] = append(m.harnessesByAgent[id], harms...)
		}
	}

	var dstEntries []legacyAgentEntry
	appendDestConfig := func(dstCfg config.Config) {
		for _, ag := range dstCfg.Agents {
			var chans, harms []legacyPluginMeta
			for _, ch := range ag.Channels {
				chans = append(chans, legacyPluginMeta{
					instanceID: ch.ID,
					pluginID:   ch.PluginID,
					enabled:    ch.IsEnabled(),
					options:    ch.Options,
				})
			}
			for _, h := range ag.Harnesses {
				harms = append(harms, legacyPluginMeta{
					instanceID: h.ID,
					pluginID:   h.PluginID,
					enabled:    h.IsEnabled(),
					options:    h.Options,
				})
			}
			dstEntries = append(dstEntries, legacyAgentEntry{
				agent:     ag,
				channels:  chans,
				harnesses: harms,
			})
		}
	}
	dstPath, _ := resolveDestConfigPath(toDir, srcCfgPath, opts.TargetConfigPath)
	if _, statErr := os.Stat(dstPath); statErr == nil {
		if dstCfg, err := (&config.FileStore{Path: dstPath}).Load(); err == nil {
			appendDestConfig(dstCfg)
		}
	}

	if !opts.DBOnly && opts.ForceConfig {
		for _, entry := range legacy {
			addAgent(entry.agent.ID, entry.agent.Mode, entry.channels, entry.harnesses)
		}
		for _, entry := range dstEntries {
			addAgent(entry.agent.ID, entry.agent.Mode, entry.channels, entry.harnesses)
		}
	} else {
		for _, entry := range dstEntries {
			addAgent(entry.agent.ID, entry.agent.Mode, entry.channels, entry.harnesses)
		}
		for _, entry := range legacy {
			addAgent(entry.agent.ID, entry.agent.Mode, entry.channels, entry.harnesses)
		}
	}
	return m
}

func (m *migrationMeta) AgentMode(agentID string) string {
	if m == nil {
		return config.ModeSession
	}
	if mode, ok := m.agentModes[agentID]; ok && mode != "" {
		return mode
	}
	return config.ModeSession
}

func (m *migrationMeta) ResolveHarness(agentID, legacyRuntime string) string {
	legacyRuntime = strings.TrimSpace(legacyRuntime)
	if m == nil {
		return legacyRuntime
	}
	cands := m.harnessesByAgent[agentID]
	if len(cands) == 0 {
		return legacyRuntime
	}
	if legacyRuntime == "" && len(cands) == 1 {
		return cands[0].instanceID
	}
	for _, h := range cands {
		if h.instanceID == legacyRuntime {
			return h.instanceID
		}
	}
	mapped := legacyRuntime
	if m.resolver != nil && legacyRuntime != "" {
		mapped = m.resolver.resolve("harness", legacyRuntime)
	}
	for _, h := range cands {
		if strings.EqualFold(h.rawKind, legacyRuntime) ||
			strings.EqualFold(h.pluginID, legacyRuntime) ||
			(mapped != "" && strings.EqualFold(h.pluginID, mapped)) {
			return h.instanceID
		}
	}
	if len(cands) == 1 {
		return cands[0].instanceID
	}
	return legacyRuntime
}

func (m *migrationMeta) ResolveV02Agent(explicitAgentID, legacyChannel string) (string, error) {
	if explicitAgentID != "" {
		return explicitAgentID, nil
	}
	if m == nil || len(m.agentOrder) == 0 {
		return "default", nil
	}
	if len(m.agentOrder) == 1 {
		return m.agentOrder[0], nil
	}
	legacyChannel = strings.TrimSpace(legacyChannel)
	if legacyChannel != "" {
		mappedPlugin := strings.TrimSpace(m.pluginMap[legacyChannel])
		var matchingAgents []string
		for _, agID := range m.agentOrder {
			if exp := m.explicit[agID+":"+legacyChannel]; exp != "" {
				matchingAgents = append(matchingAgents, agID)
				continue
			}
			for _, c := range m.byAgent[agID] {
				if c.instanceID == legacyChannel ||
					strings.EqualFold(c.rawKind, legacyChannel) ||
					strings.EqualFold(c.pluginID, legacyChannel) ||
					(mappedPlugin != "" && strings.EqualFold(c.pluginID, mappedPlugin)) {
					matchingAgents = append(matchingAgents, agID)
					break
				}
			}
		}
		if len(matchingAgents) == 1 {
			return matchingAgents[0], nil
		}
	}
	return "", fmt.Errorf("ambiguous v0.2 history ownership across configured agents %v; pass --agent-id to specify the owning destination agent", m.agentOrder)
}

func (m *migrationMeta) ResolveChannel(agentID, legacyChannel string) string {
	if m == nil {
		return legacyChannel
	}
	legacyChannel = strings.TrimSpace(legacyChannel)
	if v, ok := m.explicit[agentID+":"+legacyChannel]; ok && v != "" {
		return v
	}
	if v, ok := m.explicit[legacyChannel]; ok && v != "" {
		return v
	}
	cands := m.byAgent[agentID]
	if len(cands) == 0 && (agentID == "" || agentID == "default") {
		cands = m.allChans
	}
	if len(cands) == 0 {
		return legacyChannel
	}
	for _, c := range cands {
		if c.instanceID == legacyChannel {
			return c.instanceID
		}
	}
	mappedPlugin := ""
	if m.resolver != nil {
		mappedPlugin = m.resolver.resolve("channel", legacyChannel)
	} else {
		mappedPlugin = strings.TrimSpace(m.pluginMap[legacyChannel])
	}
	if mappedPlugin == "" {
		mappedPlugin = strings.TrimSpace(m.legacyIDToPlugin[agentID+":"+legacyChannel])
	}
	var matched, enabledMatched []string
	for _, c := range cands {
		if strings.EqualFold(c.rawKind, legacyChannel) ||
			strings.EqualFold(c.pluginID, legacyChannel) ||
			(mappedPlugin != "" && strings.EqualFold(c.pluginID, mappedPlugin)) {
			matched = append(matched, c.instanceID)
			if c.enabled {
				enabledMatched = append(enabledMatched, c.instanceID)
			}
		}
	}
	if len(matched) == 1 {
		return matched[0]
	}
	if len(enabledMatched) == 1 {
		return enabledMatched[0]
	}
	if len(cands) == 1 {
		return cands[0].instanceID
	}
	return legacyChannel
}

type pluginResolver struct {
	explicit  map[string]string
	installed map[string]InstalledPlugin // lowercase ID -> plugin
	byKind    map[string][]InstalledPlugin
}

func newPluginResolver(explicit map[string]string, installed []InstalledPlugin) *pluginResolver {
	r := &pluginResolver{
		explicit:  explicit,
		installed: make(map[string]InstalledPlugin, len(installed)),
		byKind:    make(map[string][]InstalledPlugin),
	}
	for _, p := range installed {
		id := strings.TrimSpace(p.ID)
		if id == "" {
			continue
		}
		p.ID = id
		p.Kind = strings.ToLower(strings.TrimSpace(p.Kind))
		r.installed[strings.ToLower(id)] = p
		if p.Kind != "" {
			r.byKind[p.Kind] = append(r.byKind[p.Kind], p)
		}
	}
	return r
}

var officialLegacyPluginIDs = map[string]map[string]string{
	"channel": {
		"telegram":    "channel-telegram",
		"lark":        "channel-lark",
		"feishu":      "channel-lark",
		"wecom":       "channel-wecom",
		"wecom-aibot": "channel-wecom",
		"wecom_aibot": "channel-wecom",
	},
	"harness": {
		"antigravity": "harness-antigravity",
		"codex":       "harness-codex",
		"claudecode":  "harness-claudecode",
		"claude-code": "harness-claudecode",
		"claude_code": "harness-claudecode",
		"claude":      "harness-claudecode",
	},
	"bridge": {
		"starlink": "bridge-starlink",
	},
}

func (r *pluginResolver) resolve(slotKind, rawKind string) string {
	rawKind = strings.TrimSpace(rawKind)
	if rawKind == "" {
		return ""
	}
	low := strings.ToLower(rawKind)
	slot := strings.ToLower(strings.TrimSpace(slotKind))
	if r != nil {
		if mapped, ok := r.explicit[rawKind]; ok && strings.TrimSpace(mapped) != "" {
			return strings.TrimSpace(mapped)
		}
		if p, ok := r.installed[low]; ok {
			return p.ID
		}
		if slot != "" {
			prefixed := slot + "-" + low
			if p, ok := r.installed[prefixed]; ok {
				return p.ID
			}
		}
	}
	if bySlot, ok := officialLegacyPluginIDs[slot]; ok {
		if officialID, ok := bySlot[low]; ok {
			return officialID
		}
	}
	return rawKind
}

func (r *pluginResolver) pruneOptions(pluginID string, opts map[string]any, warnings *[]string) map[string]any {
	if r == nil || len(opts) == 0 {
		return opts
	}
	p, ok := r.installed[strings.ToLower(strings.TrimSpace(pluginID))]
	if !ok || !p.StrictOptions {
		return opts
	}
	for _, k := range slices.Sorted(maps.Keys(opts)) {
		if !p.AllowedOptions[k] {
			delete(opts, k)
			if warnings != nil {
				*warnings = append(*warnings, fmt.Sprintf("dropped unsupported legacy option %q for plugin %s", k, p.ID))
			}
		}
	}
	if len(opts) == 0 {
		return nil
	}
	return opts
}

func detectLegacySQLitePath(fromAbs string, doc map[string]any) string {
	if doc == nil {
		return ""
	}
	for _, contrib := range asTableSlice(doc["contribs"]) {
		for _, enabled := range asTableSlice(contrib["enabled"]) {
			if !strings.EqualFold(stringField(enabled, "entry"), "sqlite") {
				continue
			}
			cfgMap, ok := enabled["config"].(map[string]any)
			if !ok {
				continue
			}
			name := stringField(cfgMap, "name")
			if name == "" {
				continue
			}
			cand := name
			if !filepath.IsAbs(cand) {
				cand = filepath.Join(fromAbs, filepath.Clean(cand))
			}
			if info, err := os.Stat(cand); err == nil && !info.IsDir() {
				return cand
			}
		}
	}
	// v0.2 fallback: [node].database_name or top-level database_name.
	for _, name := range []string{
		func() string {
			if nodeMap, ok := doc["node"].(map[string]any); ok {
				return stringField(nodeMap, "database_name")
			}
			return ""
		}(),
		stringField(doc, "database_name"),
	} {
		if name == "" {
			continue
		}
		if strings.ContainsAny(name, `/\`) || name == "." || name == ".." {
			continue
		}
		cand := filepath.Join(fromAbs, name)
		if info, err := os.Stat(cand); err == nil && !info.IsDir() {
			return cand
		}
	}
	return ""
}

func decodeEnvFileText(raw []byte) string {
	// Support UTF-16 LE/BE PowerShell env files (0.3 parity) alongside UTF-8 with optional BOM.
	if len(raw) >= 2 && raw[0] == 0xFF && raw[1] == 0xFE {
		u16 := make([]uint16, (len(raw)-2)/2)
		for i := range u16 {
			u16[i] = binary.LittleEndian.Uint16(raw[2+i*2:])
		}
		return string(utf16.Decode(u16))
	}
	if len(raw) >= 2 && raw[0] == 0xFE && raw[1] == 0xFF {
		u16 := make([]uint16, (len(raw)-2)/2)
		for i := range u16 {
			u16[i] = binary.BigEndian.Uint16(raw[2+i*2:])
		}
		return string(utf16.Decode(u16))
	}
	return strings.TrimPrefix(string(raw), "\uFEFF")
}

var (
	migratePSAssignRe = regexp.MustCompile(`(?i)^\$(?:\{env:([^}]+)\}|env:([A-Za-z_][A-Za-z0-9_]*))\s*=\s*(.+)$`)
	migratePSBlockRe  = regexp.MustCompile(`(?s)<#.*?#>`)
)

func loadEnvLookup(envFile string) (func(string) (string, bool), error) {
	fileVars := make(map[string]string)
	if p := strings.TrimSpace(envFile); p != "" {
		raw, err := os.ReadFile(p)
		if err != nil {
			return nil, fmt.Errorf("migrate-v03: read env file %s: %w", p, err)
		}
		text := decodeEnvFileText(raw)
		if strings.EqualFold(filepath.Ext(p), ".ps1") {
			cleaned := migratePSBlockRe.ReplaceAllString(text, "")
			for line := range strings.SplitSeq(cleaned, "\n") {
				s := strings.TrimSpace(strings.TrimSuffix(line, "\r"))
				if s == "" || strings.HasPrefix(s, "#") {
					continue
				}
				m := migratePSAssignRe.FindStringSubmatch(s)
				if m == nil {
					continue
				}
				k := strings.TrimSpace(m[1])
				if k == "" {
					k = strings.TrimSpace(m[2])
				}
				if k == "" {
					continue
				}
				rhs := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(m[3]), ";"))
				fileVars[k] = parsePowerShellEnvVal(rhs)
			}
		} else {
			for line := range strings.SplitSeq(text, "\n") {
				s := strings.TrimLeft(strings.TrimSuffix(line, "\r"), " \t")
				if s == "" || strings.HasPrefix(s, "#") {
					continue
				}
				if strings.HasPrefix(s, "export") && len(s) > len("export") && (s[6] == ' ' || s[6] == '\t') {
					s = strings.TrimLeft(s[6:], " \t")
				}
				k, v, ok := strings.Cut(s, "=")
				if !ok {
					continue
				}
				k = strings.TrimSpace(k)
				if k == "" {
					continue
				}
				fileVars[k] = parseEnvValue(strings.TrimLeft(v, " \t"))
			}
		}
	}
	return func(key string) (string, bool) {
		if v, ok := fileVars[key]; ok {
			return v, true
		}
		return os.LookupEnv(key)
	}, nil
}

func parsePowerShellEnvVal(v string) string {
	v = strings.TrimSpace(v)
	// Strip inline '#' comments outside single/double quotes before unquoting.
	inSingle := false
	inDouble := false
	for i := 0; i < len(v); i++ {
		ch := v[i]
		if inSingle {
			if ch == '\'' {
				if i+1 < len(v) && v[i+1] == '\'' {
					i++
					continue
				}
				inSingle = false
			}
			continue
		}
		if inDouble {
			if ch == '`' && i+1 < len(v) {
				i++
				continue
			}
			if ch == '"' {
				inDouble = false
			}
			continue
		}
		switch ch {
		case '\'':
			inSingle = true
		case '"':
			inDouble = true
		case '#':
			if i == 0 || v[i-1] == ' ' || v[i-1] == '\t' {
				v = strings.TrimSpace(v[:i])
				i = len(v)
			}
		}
	}
	if len(v) >= 2 && v[0] == '\'' && v[len(v)-1] == '\'' {
		return strings.ReplaceAll(v[1:len(v)-1], "''", "'")
	}
	if len(v) >= 2 && v[0] == '"' && v[len(v)-1] == '"' {
		inner := v[1 : len(v)-1]
		r := strings.NewReplacer("`\"", "\"", "``", "`", "`n", "\n", "`r", "\r", "`t", "\t", "`$", "$")
		return r.Replace(inner)
	}
	return v
}

func parseEnvValue(raw string) string {
	var b strings.Builder
	b.Grow(len(raw))
	const (
		stUnquoted = iota
		stSingle
		stDouble
	)
	st := stUnquoted
	lastKeepLen := 0
	atWordBoundary := true
	n := len(raw)
	for i := 0; i < n; i++ {
		ch := raw[i]
		switch st {
		case stUnquoted:
			switch ch {
			case '\'':
				st = stSingle
				atWordBoundary = false
			case '"':
				st = stDouble
				atWordBoundary = false
			case '\\':
				if i+1 < n {
					i++
					b.WriteByte(raw[i])
					lastKeepLen = b.Len()
				} else {
					b.WriteByte('\\')
					lastKeepLen = b.Len()
				}
				atWordBoundary = false
			case '#':
				if atWordBoundary {
					return b.String()[:lastKeepLen]
				}
				b.WriteByte(ch)
				lastKeepLen = b.Len()
				atWordBoundary = false
			case ' ', '\t':
				b.WriteByte(ch)
				atWordBoundary = true
			default:
				b.WriteByte(ch)
				lastKeepLen = b.Len()
				atWordBoundary = false
			}
		case stSingle:
			if ch == '\'' {
				st = stUnquoted
			} else {
				b.WriteByte(ch)
				lastKeepLen = b.Len()
			}
			atWordBoundary = false
		case stDouble:
			switch ch {
			case '"':
				st = stUnquoted
			case '\\':
				if i+1 < n {
					next := raw[i+1]
					switch next {
					case '"', '\\', '$', '`':
						b.WriteByte(next)
						i++
					default:
						b.WriteByte('\\')
					}
				} else {
					b.WriteByte('\\')
				}
				lastKeepLen = b.Len()
			default:
				b.WriteByte(ch)
				lastKeepLen = b.Len()
			}
			atWordBoundary = false
		}
	}
	res := b.String()
	if st == stUnquoted {
		return res[:lastKeepLen]
	}
	return res
}

// extractLegacyBridges extracts 0.3 bridge contribs (such as starlink) and top-level [[bridges]].
func extractLegacyBridges(doc map[string]any, resolver *pluginResolver, lookupEnv func(string) (string, bool), warnings *[]string) []config.PluginConfig {
	var out []config.PluginConfig
	idx := 0

	addBridge := func(rawKind string, cfgMap map[string]any) {
		pid := resolver.resolve("bridge", rawKind)
		if pid == "" {
			return
		}
		idx++
		id := firstNonEmpty(stringField(cfgMap, "id"), fmt.Sprintf("%s-%d", pid, idx))
		var enabledPtr *bool
		if b, ok := cfgMap["enabled"].(bool); ok {
			enabledPtr = new(b)
		}
		opts := extractLegacyOptionsWithEnv(cfgMap, lookupEnv, warnings)
		opts = resolver.pruneOptions(pid, opts, warnings)
		out = append(out, config.PluginConfig{
			ID:       id,
			PluginID: pid,
			Enabled:  enabledPtr,
			Options:  opts,
		})
	}

	for _, b := range asTableSlice(doc["bridges"]) {
		rawKind := firstNonEmpty(stringField(b, "plugin"), stringField(b, "kind"), stringField(b, "type"), stringField(b, "name"))
		addBridge(rawKind, b)
	}
	for _, contrib := range asTableSlice(doc["contribs"]) {
		for _, enabled := range asTableSlice(contrib["enabled"]) {
			entry := stringField(enabled, "entry")
			if !strings.EqualFold(entry, "starlink") {
				continue
			}
			cfgMap, _ := enabled["config"].(map[string]any)
			if cfgMap == nil {
				cfgMap = map[string]any{}
			}
			addBridge(entry, cfgMap)
		}
	}
	// v0.2 fallback: [node.server] table (gated on "server" in node.audit/node.control when present,
	// and renaming legacy "url" -> "server" per 0.3 converters.py:182-194).
	if len(out) == 0 {
		if nodeMap, ok := doc["node"].(map[string]any); ok {
			if srvMap, ok := nodeMap["server"].(map[string]any); ok && len(srvMap) > 0 {
				auditMode := stringField(nodeMap, "audit")
				controlMode := stringField(nodeMap, "control")
				serverEnabled := (auditMode == "" && controlMode == "") ||
					strings.EqualFold(auditMode, "server") ||
					strings.EqualFold(controlMode, "server")
				if serverEnabled {
					norm := make(map[string]any, len(srvMap))
					maps.Copy(norm, srvMap)
					if rawURL, hasURL := norm["url"]; hasURL {
						if _, hasServer := norm["server"]; !hasServer {
							norm["server"] = rawURL
						}
						delete(norm, "url")
					}
					addBridge("starlink", norm)
				}
			}
		}
	}
	return out
}

// extractLegacyAgents extracts agent definitions generically from 0.1/0.2/0.3 TOML layouts
// (v1 [node]+[channel.<k>]+[runtime], top-level [[agents]]/[agents.<id>], and nested [[contribs.enabled.config.agents]]).
func extractLegacyAgents(doc map[string]any, resolver *pluginResolver, lookupEnv func(string) (string, bool), reviewReplies map[string]string, warnings *[]string) []legacyAgentEntry {
	var rawList []map[string]any

	collectAgentsFromMap := func(container map[string]any) {
		for _, key := range []string{"agents", "agent"} {
			switch v := container[key].(type) {
			case []map[string]any:
				rawList = append(rawList, v...)
			case []any:
				for _, elem := range v {
					if m, ok := elem.(map[string]any); ok {
						rawList = append(rawList, m)
					}
				}
			case map[string]any:
				for _, subKey := range slices.Sorted(maps.Keys(v)) {
					if m, ok := v[subKey].(map[string]any); ok {
						cp := make(map[string]any, len(m)+1)
						maps.Copy(cp, m)
						if _, hasID := cp["id"]; !hasID {
							cp["id"] = subKey
						}
						rawList = append(rawList, cp)
					}
				}
			}
		}
	}

	collectAgentsFromMap(doc)
	for _, contrib := range asTableSlice(doc["contribs"]) {
		if applies, hasApplies := contrib["applies"].(bool); hasApplies && !applies {
			continue
		}
		for _, enabled := range asTableSlice(contrib["enabled"]) {
			if cfgMap, ok := enabled["config"].(map[string]any); ok {
				collectAgentsFromMap(cfgMap)
			}
		}
	}

	// v1 config fallback (0.3 legacy.py:76-173): [node].channel + [node].runtime + [channel.<k>] + [runtime].
	if len(rawList) == 0 {
		if nodeMap, ok := doc["node"].(map[string]any); ok {
			chKind := stringField(nodeMap, "channel")
			rtKind := stringField(nodeMap, "runtime")
			if chKind != "" && rtKind != "" {
				chEntry := map[string]any{"kind": chKind}
				if chTables, ok := doc["channel"].(map[string]any); ok {
					if sub, ok := chTables[chKind].(map[string]any); ok {
						maps.Copy(chEntry, sub)
						chEntry["kind"] = chKind
					}
				}
				rtEntry := map[string]any{"kind": rtKind}
				if rtTable, ok := doc["runtime"].(map[string]any); ok {
					maps.Copy(rtEntry, rtTable)
					rtEntry["kind"] = rtKind
				}
				v1Agent := map[string]any{
					"id":       stringField(nodeMap, "id"),
					"name":     firstNonEmpty(stringField(nodeMap, "name"), "agent-1"),
					"mode":     stringField(nodeMap, "mode"),
					"channels": []map[string]any{chEntry},
					"harnesses": []map[string]any{rtEntry},
				}
				if idle, ok := rtEntry["idle_timeout"]; ok {
					v1Agent["idle_timeout"] = idle
				}
				if sb, ok := rtEntry["sandbox_mode"]; ok {
					v1Agent["sandbox_mode"] = sb
				}
				rawList = append(rawList, v1Agent)
			}
		}
	}

	var out []legacyAgentEntry
	for i, m := range rawList {
		id := stringField(m, "id")
		if id == "" {
			id = config.NewAgentID()
		}
		name := stringField(m, "name")
		if name == "" {
			name = fmt.Sprintf("agent-%d", i+1)
		}
		mode := stringField(m, "mode")
		if mode != config.ModeSession && mode != config.ModeDangerousIndividual {
			mode = config.ModeSession
		}
		sandbox := extractLegacySandboxPolicy(m)
		if mode == config.ModeDangerousIndividual {
			sandbox = config.SandboxDangerFullAccess
		} else if sandbox != config.SandboxWorkspaceWrite && sandbox != config.SandboxDangerFullAccess {
			sandbox = config.SandboxWorkspaceWrite
		}
		// Strict 0.3 parity (F06): preserve finite non-negative float64 idle_timeout (default 0).
		// Check v0.2 nested [runtime].idle_timeout as fallback when top-level idle_timeout is absent.
		idleSec := floatField(m, "idle_timeout", 0)
		if _, hasTopIdle := m["idle_timeout"]; !hasTopIdle {
			if rtMap, ok := m["runtime"].(map[string]any); ok {
				idleSec = floatField(rtMap, "idle_timeout", 0)
			}
		}
		reviewReply := reviewReplies[id]
		if revMap, ok := m["review"].(map[string]any); ok {
			if r := stringField(revMap, "reply"); r != "" {
				reviewReply = r
			}
		}
		if r := stringField(m, "review_reply"); r != "" {
			reviewReply = r
		}

		channels, chMeta := extractLegacyPlugins(m, []string{"channels", "channel"}, "channel", resolver, lookupEnv, warnings)
		harnesses, hMeta := extractLegacyPlugins(m, []string{"harnesses", "harness", "runtimes", "runtime"}, "harness", resolver, lookupEnv, warnings)
		if len(channels) == 0 || len(harnesses) == 0 {
			if warnings != nil {
				*warnings = append(*warnings, fmt.Sprintf("skipped incomplete legacy agent %q (%s): channels=%d harnesses=%d", name, id, len(channels), len(harnesses)))
			}
			continue
		}
		out = append(out, legacyAgentEntry{
			agent: config.AgentConfig{
				ID:                 id,
				Name:               name,
				Mode:               mode,
				Sandbox:            sandbox,
				IdleTimeoutSeconds: idleSec,
				ReviewReply:        reviewReply,
				Channels:           channels,
				Harnesses:          harnesses,
			},
			channels:  chMeta,
			harnesses: hMeta,
		})
	}
	return out
}

// extractLegacySandboxPolicy reads an agent's sandbox policy from either top-level `sandbox`,
// 0.3 nested `session.config.sandbox.policy`, or v2/v3/v4 `runtime[0].sandbox_mode` (`converters.py:227-237`).
func extractLegacySandboxPolicy(m map[string]any) string {
	if s := stringField(m, "sandbox"); s != "" {
		return s
	}
	if s := stringField(m, "sandbox_mode"); s != "" {
		return s
	}
	if sb, ok := m["sandbox"].(map[string]any); ok {
		if s := stringField(sb, "policy"); s != "" {
			return s
		}
	}
	if sess, ok := m["session"].(map[string]any); ok {
		if cfgMap, ok := sess["config"].(map[string]any); ok {
			if s := stringField(cfgMap, "sandbox"); s != "" {
				return s
			}
			if sb, ok := cfgMap["sandbox"].(map[string]any); ok {
				if s := stringField(sb, "policy"); s != "" {
					return s
				}
			}
		}
		if s := stringField(sess, "sandbox"); s != "" {
			return s
		}
		if sb, ok := sess["sandbox"].(map[string]any); ok {
			if s := stringField(sb, "policy"); s != "" {
				return s
			}
		}
	}
	// Check v2/v3/v4 runtime/runtimes/harness/harnesses[0].sandbox_mode (0.3 converters.py:227-237).
	for _, key := range []string{"runtime", "runtimes", "harness", "harnesses"} {
		if rtMap, ok := m[key].(map[string]any); ok {
			if s := stringField(rtMap, "sandbox_mode"); s != "" {
				return s
			}
		}
		if list := asTableSlice(m[key]); len(list) > 0 {
			if s := stringField(list[0], "sandbox_mode"); s != "" {
				return s
			}
		}
	}
	return ""
}

func asTableSlice(v any) []map[string]any {
	switch typed := v.(type) {
	case []map[string]any:
		return typed
	case []any:
		out := make([]map[string]any, 0, len(typed))
		for _, elem := range typed {
			if m, ok := elem.(map[string]any); ok {
				out = append(out, m)
			}
		}
		return out
	default:
		return nil
	}
}

func extractLegacyPlugins(parent map[string]any, keys []string, slotKind string, resolver *pluginResolver, lookupEnv func(string) (string, bool), warnings *[]string) ([]config.PluginConfig, []legacyPluginMeta) {
	var out []config.PluginConfig
	var metas []legacyPluginMeta
	addItem := func(idx int, item map[string]any) {
		rawKind := firstNonEmpty(
			stringField(item, "plugin"),
			stringField(item, "kind"),
			stringField(item, "type"),
			stringField(item, "provider"),
			stringField(item, "name"),
		)
		pid := resolver.resolve(slotKind, rawKind)
		if pid == "" {
			return
		}
		id := firstNonEmpty(stringField(item, "id"), fmt.Sprintf("%s-%d", pid, idx+1))
		var enabledPtr *bool
		enabledVal := true
		if b, ok := item["enabled"].(bool); ok {
			enabledPtr = new(b)
			enabledVal = b
		}
		opts := extractLegacyOptionsWithEnv(item, lookupEnv, warnings)
		opts = resolver.pruneOptions(pid, opts, warnings)
		out = append(out, config.PluginConfig{ID: id, PluginID: pid, Enabled: enabledPtr, Options: opts})
		metas = append(metas, legacyPluginMeta{instanceID: id, pluginID: pid, rawKind: rawKind, enabled: enabledVal, options: opts})
	}
	for _, key := range keys {
		val, ok := parent[key]
		if !ok {
			continue
		}
		switch typed := val.(type) {
		case []map[string]any:
			for idx, item := range typed {
				addItem(idx, item)
			}
		case []any:
			for idx, elem := range typed {
				if item, ok := elem.(map[string]any); ok {
					addItem(idx, item)
				} else if s, ok := elem.(string); ok && strings.TrimSpace(s) != "" {
					pid := resolver.resolve(slotKind, s)
					id := fmt.Sprintf("%s-%d", pid, idx+1)
					out = append(out, config.PluginConfig{ID: id, PluginID: pid})
					metas = append(metas, legacyPluginMeta{instanceID: id, pluginID: pid, rawKind: strings.TrimSpace(s), enabled: true})
				}
			}
		case map[string]any:
			addItem(0, typed)
		}
		if len(out) > 0 {
			break
		}
	}
	return out, metas
}

func snakeToCamel(s string) string {
	if !strings.ContainsRune(s, '_') {
		return s
	}
	parts := strings.Split(s, "_")
	var b strings.Builder
	b.Grow(len(s))
	first := true
	for _, p := range parts {
		if p == "" {
			continue
		}
		if first {
			b.WriteString(p)
			first = false
			continue
		}
		if p[0] >= 'a' && p[0] <= 'z' {
			b.WriteByte(p[0] - ('a' - 'A'))
			b.WriteString(p[1:])
		} else {
			b.WriteString(p)
		}
	}
	if b.Len() == 0 {
		return s
	}
	return b.String()
}

func normalizeOptionKeys(src map[string]any) map[string]any {
	out := make(map[string]any, len(src))
	// Preserve explicitly camelCase keys first so snake_case aliases never clobber them.
	for k, v := range src {
		if !strings.ContainsRune(k, '_') {
			out[k] = v
		}
	}
	for k, v := range src {
		if strings.ContainsRune(k, '_') {
			camel := snakeToCamel(k)
			if _, exists := out[camel]; !exists {
				out[camel] = v
			}
		}
	}
	return out
}

func extractLegacyOptionsWithEnv(item map[string]any, lookupEnv func(string) (string, bool), warnings *[]string) map[string]any {
	var out map[string]any
	if explicit, ok := item["options"].(map[string]any); ok && len(explicit) > 0 {
		out = normalizeOptionKeys(explicit)
	} else {
		skip := map[string]bool{"id": true, "plugin": true, "kind": true, "type": true, "provider": true, "enabled": true}
		raw := make(map[string]any)
		for k, v := range item {
			if !skip[k] {
				raw[k] = v
			}
		}
		if len(raw) == 0 {
			return nil
		}
		out = normalizeOptionKeys(raw)
	}
	// Convert v2 runtime.env_include list -> env map (0.3 legacy.py:197-208).
	if rawInc, hasInc := out["envInclude"]; hasInc {
		var names []string
		switch list := rawInc.(type) {
		case []any:
			for _, elem := range list {
				if s, ok := elem.(string); ok && strings.TrimSpace(s) != "" {
					names = append(names, strings.TrimSpace(s))
				}
			}
		case []string:
			for _, s := range list {
				if strings.TrimSpace(s) != "" {
					names = append(names, strings.TrimSpace(s))
				}
			}
		}
		if len(names) > 0 && lookupEnv != nil {
			envMap, _ := out["env"].(map[string]any)
			if envMap == nil {
				envMap = make(map[string]any)
			}
			for _, name := range names {
				if _, exists := envMap[name]; exists {
					continue
				}
				if val, ok := lookupEnv(name); ok && val != "" {
					envMap[name] = val
				}
			}
			if len(envMap) > 0 {
				out["env"] = envMap
			}
		}
		delete(out, "envInclude")
	}
	if lookupEnv == nil {
		return out
	}
	for _, k := range slices.Sorted(maps.Keys(out)) {
		if !strings.HasSuffix(k, "Env") || len(k) <= len("Env") {
			continue
		}
		envName, ok := out[k].(string)
		if !ok || strings.TrimSpace(envName) == "" {
			continue
		}
		envName = strings.TrimSpace(envName)
		baseKey := strings.TrimSuffix(k, "Env")
		if existing, has := out[baseKey].(string); has && strings.TrimSpace(existing) != "" {
			delete(out, k)
			continue
		}
		if val, found := lookupEnv(envName); found && val != "" {
			out[baseKey] = val
			delete(out, k)
		} else if warnings != nil {
			*warnings = append(*warnings, fmt.Sprintf("env var %q referenced by %s was not found; kept %s for runtime env resolution", envName, k, k))
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func copyWorkspaces(srcRoot, dstRoot string, dryRun bool) (int, error) {
	srcReal, err := filepath.EvalSymlinks(srcRoot)
	if err != nil {
		return 0, err
	}
	copied := 0
	err = filepath.WalkDir(srcReal, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		rel, err := filepath.Rel(srcReal, path)
		if err != nil || rel == "." {
			return err
		}
		dstPath := filepath.Join(dstRoot, rel)
		if d.IsDir() {
			if !dryRun {
				return os.MkdirAll(dstPath, 0o700)
			}
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		if _, err := os.Stat(dstPath); err == nil {
			return nil
		}
		if dryRun {
			copied++
			return nil
		}
		if err := os.MkdirAll(filepath.Dir(dstPath), 0o700); err != nil {
			return err
		}
		mode := os.FileMode(0o600)
		if info, infoErr := d.Info(); infoErr == nil {
			perm := info.Mode().Perm()
			if perm&0o111 != 0 {
				mode = (perm & 0o755) | 0o600
			}
		}
		if err := copyFileWithMode(path, dstPath, mode); err != nil {
			return err
		}
		copied++
		return nil
	})
	return copied, err
}

func copyFileReadOnly(src, dst string) error {
	return copyFileWithMode(src, dst, 0o600)
}

func copyFileWithMode(src, dst string, mode os.FileMode) error {
	if cloned, err := tryCloneFile(src, dst, mode); cloned || err != nil {
		return err
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		_ = os.Remove(dst)
		return err
	}
	if err := out.Chmod(mode); err != nil {
		out.Close()
		_ = os.Remove(dst)
		return err
	}
	return out.Close()
}

func listTables(ctx context.Context, db *sql.DB) (map[string]bool, error) {
	rows, err := db.QueryContext(ctx, `SELECT name FROM sqlite_master WHERE type = 'table'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]bool)
	for rows.Next() {
		var name string
		if rows.Scan(&name) == nil {
			out[name] = true
		}
	}
	return out, rows.Err()
}

func tableColumns(ctx context.Context, db *sql.DB, table string) (map[string]bool, error) {
	rows, err := db.QueryContext(ctx, fmt.Sprintf(`PRAGMA table_info("%s")`, table))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]bool)
	for rows.Next() {
		var cid int
		var name, typ string
		var notnull, pk int
		var dflt any
		if rows.Scan(&cid, &name, &typ, &notnull, &dflt, &pk) == nil {
			out[name] = true
		}
	}
	return out, rows.Err()
}

func isHandoffMessage(msgType, metaJSON string) bool {
	if strings.EqualFold(strings.TrimSpace(msgType), "handoff") {
		return true
	}
	if strings.TrimSpace(metaJSON) != "" {
		var m map[string]any
		if json.Unmarshal([]byte(metaJSON), &m) == nil {
			if k, _ := m["system_message_kind"].(string); strings.EqualFold(k, "handoff") {
				return true
			}
		}
	}
	return false
}

func normalizeReview(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case conversation.ReviewApproved:
		return conversation.ReviewApproved
	case conversation.ReviewDenied, "rejected":
		return conversation.ReviewDenied
	default:
		return conversation.ReviewPending
	}
}

func normalizeKind(kind, providerKey string) string {
	k := strings.ToLower(strings.TrimSpace(kind))
	if k == conversation.KindDM || k == conversation.KindThread {
		return k
	}
	if k == conversation.KindGroup {
		if isThreadProviderKey(providerKey) {
			return conversation.KindThread
		}
		return conversation.KindGroup
	}
	if strings.HasPrefix(providerKey, "dm:") {
		return conversation.KindDM
	}
	if isThreadProviderKey(providerKey) {
		return conversation.KindThread
	}
	return conversation.KindGroup
}

func isThreadProviderKey(providerKey string) bool {
	key := strings.TrimSpace(providerKey)
	if strings.HasPrefix(key, "telegram:") {
		parts := strings.Split(key, ":")
		if len(parts) == 4 && parts[3] != "" && parts[3] != "0" {
			return true
		}
	}
	if strings.HasPrefix(key, "lark:bot:") {
		parts := strings.Split(key, ":")
		if len(parts) == 7 && parts[5] == "thread" && parts[6] != "" && parts[6] != "0" {
			return true
		}
	}
	if strings.HasPrefix(key, "wecom:") {
		parts := strings.Split(key, ":")
		if len(parts) == 6 && parts[1] != "" && parts[2] == "topic" && parts[3] != "" && parts[4] == "post" && parts[5] != "" {
			return true
		}
	}
	return false
}

func normalizeSenderType(direction, msgType string) string {
	if strings.EqualFold(direction, "outbound") {
		return "agent"
	}
	switch strings.ToLower(strings.TrimSpace(msgType)) {
	case "system":
		return "system"
	case "agent":
		return "agent"
	default:
		return "human"
	}
}

func normalizeReminderStatus(state string) string {
	switch strings.ToLower(strings.TrimSpace(state)) {
	case "scheduled", "pending", "active":
		return "scheduled"
	case "fired", "completed":
		return "fired"
	case "canceled", "cancelled":
		return "canceled"
	case "retired":
		return "retired"
	default:
		return "scheduled"
	}
}

func stringField(m map[string]any, key string) string {
	if v, ok := m[key].(string); ok {
		return strings.TrimSpace(v)
	}
	return ""
}

func floatField(m map[string]any, key string, fallback float64) float64 {
	switch v := m[key].(type) {
	case float64:
		if !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0 {
			return v
		}
	case int64:
		if v >= 0 {
			return float64(v)
		}
	case int:
		if v >= 0 {
			return float64(v)
		}
	}
	return fallback
}

func intField(m map[string]any, key string, fallback int) int {
	switch v := m[key].(type) {
	case int64:
		return int(v)
	case int:
		return v
	case float64:
		return int(v)
	default:
		return fallback
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func firstPositive(vals ...int64) int64 {
	for _, v := range vals {
		if v > 0 {
			return v
		}
	}
	return 0
}

func sameDirectory(a, b string) bool {
	ra, errA := filepath.EvalSymlinks(a)
	rb, errB := filepath.EvalSymlinks(b)
	if errA == nil && errB == nil {
		return ra == rb
	}
	return filepath.Clean(a) == filepath.Clean(b)
}

func sameFilePath(a, b string) bool {
	if ra, errA := filepath.EvalSymlinks(a); errA == nil {
		a = ra
	}
	if rb, errB := filepath.EvalSymlinks(b); errB == nil {
		b = rb
	}
	if fiA, errA := os.Stat(a); errA == nil {
		if fiB, errB := os.Stat(b); errB == nil && os.SameFile(fiA, fiB) {
			return true
		}
	}
	return sameDirectory(filepath.Dir(a), filepath.Dir(b)) && filepath.Base(a) == filepath.Base(b)
}
