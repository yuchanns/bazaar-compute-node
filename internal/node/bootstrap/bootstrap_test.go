package bootstrap_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/bootstrap"
	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/storage"
)

func installInfraPlugin(t *testing.T, store *plugin.PackageStore, dir, name, manifest, code string) {
	t.Helper()
	data, err := plugin.PackArchive(map[string][]byte{
		"plugin.toml": []byte(manifest),
		"index.lua":   []byte(code),
	})
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, data, 0o600); err != nil {
		t.Fatal(err)
	}
	insp, err := store.InspectArchive(context.Background(), p, "")
	if err != nil {
		t.Fatalf("inspect %s: %v", name, err)
	}
	if _, err := store.Install(context.Background(), plugin.InstallOptions{
		ArchivePath: p,
		Source:      "local:" + p,
		ApproveHash: insp.ApprovalHash,
	}); err != nil {
		t.Fatalf("install %s: %v", name, err)
	}
}

func TestPluginConfigSourceEncryptedFallbackAndWatch(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	zips := t.TempDir()
	store := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0")

	installInfraPlugin(t, store, zips, "cfg.zip", `
id = "mock-config-source"
name = "Mock Config Source"
kind = "config-source"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
cache = true
`, `
		local task = require("bazaar.task")
		local timers = require("bazaar.timers")
		local calls = 0
		local M = {}
		function M.load()
			calls = calls + 1
			if calls == 2 or calls == 3 then
				error("remote unreachable")
			end
			return {
				revision = 1,
				document = 'version = 1\nrevision = 1\ndiscovery_topic = "custom-topic-v1"\n'
			}
		end
		function M.save(_ctx, _opts, req)
			return {
				revision = (req.expectedRevision or 0) + 1,
				document = req.document
			}
		end
		function M.watch(_ctx, _opts, emit)
			task.fork(function()
				timers.sleep(30)
				emit({
					revision = 2,
					document = 'version = 1\nrevision = 2\ndiscovery_topic = "custom-topic-v2"\n'
				})
			end)
		end
		return M
	`)

	cache, err := bootstrap.NewEncryptedCache(home)
	if err != nil {
		t.Fatal(err)
	}
	src, err := bootstrap.NewPluginConfigSource(ctx, store, "mock-config-source", map[string]any{}, cache)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()

	// 1. First load succeeds and caches encrypted snapshot on disk.
	cfg1, err := src.Load(ctx)
	if err != nil || cfg1.DiscoveryTopic != "custom-topic-v1" {
		t.Fatalf("load 1 failed: cfg=%+v err=%v", cfg1, err)
	}

	// 2. Second load throws remote error -> transparently falls back to encrypted cache!
	cfgFallback, err := src.Load(ctx)
	if err != nil || cfgFallback.DiscoveryTopic != "custom-topic-v1" {
		t.Fatalf("encrypted cache fallback failed: cfg=%+v err=%v", cfgFallback, err)
	}

	// 2b. Save updates encrypted fallback cache immediately so an offline restart loads the saved snapshot & revision!
	cfgFallback.DiscoveryTopic = "saved-topic-v2"
	savedCfg, err := src.Save(ctx, cfgFallback, cfgFallback.Revision)
	if err != nil || savedCfg.Revision != 2 {
		t.Fatalf("Save failed: cfg=%+v err=%v", savedCfg, err)
	}
	cfgAfterSaveOffline, err := src.Load(ctx)
	if err != nil || cfgAfterSaveOffline.Revision != 2 || cfgAfterSaveOffline.DiscoveryTopic != "saved-topic-v2" {
		t.Fatalf("expected encrypted fallback cache to reflect saved config rev=2, got cfg=%+v err=%v", cfgAfterSaveOffline, err)
	}

	// 3. Watch emits revision 2 update!
	watched := make(chan string, 1)
	if err := src.Watch(ctx, func(updated config.Config) {
		if updated.DiscoveryTopic != "" {
			watched <- updated.DiscoveryTopic
		}
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-watched:
		if got != "custom-topic-v2" {
			t.Fatalf("unexpected watch discovery_topic: %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for config-source watch update")
	}
}

func TestPluginDBResolverDynamicRotationAndInvalidation(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	zips := t.TempDir()
	store := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0")

	db1Path := filepath.ToSlash(filepath.Join(home, "rot1.sqlite3"))
	db2Path := filepath.ToSlash(filepath.Join(home, "rot2.sqlite3"))

	installInfraPlugin(t, store, zips, "dbr.zip", `
id = "mock-db-resolver"
name = "Mock DB Resolver"
kind = "db-resolver"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`, `
		local task = require("bazaar.task")
		local timers = require("bazaar.timers")
		local rotated = false
		local emitRef = nil
		local calls = 0
		local M = {}
		function M.init(_ctx, opts, watchEmit)
			emitRef = watchEmit
		end
		function M.resolve(_ctx, req)
			calls = calls + 1
			local dsn = rotated and "`+db2Path+`" or "`+db1Path+`"
			if calls == 1 and emitRef then
				task.fork(function()
					timers.sleep(20)
					rotated = true
					emitRef({ invalidate = { "primary" } })
				end)
			end
			return {
				driver = "sqlite",
				dsn = dsn,
				cacheKey = "primary"
			}
		end
		return M
	`)

	var invalidated atomic.Bool
	var pm *storage.PoolManager
	res, err := bootstrap.NewPluginDBResolver(ctx, store, "mock-db-resolver", map[string]any{}, func(keys []string) {
		if pm != nil {
			pm.Invalidate(keys...)
		}
		invalidated.Store(true)
	})
	if err != nil {
		t.Fatal(err)
	}
	defer res.Close()

	pm = storage.NewPoolManager(res, 4)
	defer pm.Close()

	dbA, err := pm.DB(ctx, storage.ResolveRequest{Scope: "node"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(strings.ReplaceAll(db1Path, "/", string(filepath.Separator))); err != nil {
		t.Fatalf("expected initial sqlite file %s to exist: %v", db1Path, err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for !invalidated.Load() && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if !invalidated.Load() {
		t.Fatal("db-resolver did not emit invalidation")
	}

	dbB, err := pm.DB(ctx, storage.ResolveRequest{Scope: "node"})
	if err != nil {
		t.Fatal(err)
	}
	if dbA == dbB {
		t.Fatal("expected rotated pool after db-resolver invalidation")
	}
	if _, err := os.Stat(strings.ReplaceAll(db2Path, "/", string(filepath.Separator))); err != nil {
		t.Fatalf("expected rotated sqlite file %s to exist: %v", db2Path, err)
	}
}

func TestFileConfigSourceWatchesDiskMutations(t *testing.T) {
	ctx := t.Context()

	home := t.TempDir()
	store := config.NewFileStore(home)
	initial := config.Default()
	initial.DiscoveryTopic = "custom-topic-v1"
	saved1, err := store.Save(initial, 0)
	if err != nil {
		t.Fatal(err)
	}

	src := &bootstrap.FileConfigSource{
		Store:        store,
		PollInterval: 30 * time.Millisecond,
	}
	defer src.Close()
	if _, err := src.Load(ctx); err != nil {
		t.Fatal(err)
	}

	ch := make(chan config.Config, 1)
	if err := src.Watch(ctx, func(updated config.Config) {
		select {
		case ch <- updated:
		default:
		}
	}); err != nil {
		t.Fatal(err)
	}

	// Mutate config.toml externally as `bcn agent add/edit/remove` does.
	saved1.DiscoveryTopic = "custom-topic-v2"
	if _, err := store.Save(saved1, saved1.Revision); err != nil {
		t.Fatal(err)
	}

	select {
	case got := <-ch:
		if got.DiscoveryTopic != "custom-topic-v2" {
			t.Fatalf("unexpected watched config: %q", got.DiscoveryTopic)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("FileConfigSource.Watch did not detect config.toml mutation")
	}
}

func TestEncryptedCacheAtomicConcurrentReadWrite(t *testing.T) {
	home := t.TempDir()
	cache, err := bootstrap.NewEncryptedCache(home)
	if err != nil {
		t.Fatal(err)
	}

	shortSnap := []byte("version = 1\nrevision = 1\n")
	longSnap := append([]byte("version = 1\nrevision = 2\n# "), bytes.Repeat([]byte("A"), 64<<10)...)

	if err := cache.Write("config-source", longSnap); err != nil {
		t.Fatalf("initial write failed: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for w := range 4 {
		wg.Go(func() {
			for i := range 25 {
				snap := shortSnap
				if (w+i)%2 == 0 {
					snap = longSnap
				}
				if err := cache.Write("config-source", snap); err != nil {
					select {
					case errCh <- err:
					default:
					}
					return
				}
			}
		})
	}
	for range 4 {
		wg.Go(func() {
			for range 40 {
				got, err := cache.Read("config-source")
				if err != nil {
					select {
					case errCh <- err:
					default:
					}
					return
				}
				if !bytes.Equal(got, shortSnap) && !bytes.Equal(got, longSnap) {
					select {
					case errCh <- errors.New("corrupt or mixed snapshot returned"):
					default:
					}
					return
				}
			}
		})
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent EncryptedCache access failed: %v", err)
	}

	entries, err := os.ReadDir(filepath.Join(home, "cache"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tmp") {
			t.Fatalf("stray temp file left in cache dir: %s", e.Name())
		}
	}
}

func TestPluginConfigSourceWatchDoesNotDowngradeFallbackCacheRevision(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	zips := t.TempDir()
	store := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0")

	installInfraPlugin(t, store, zips, "cfg-stale.zip", `
id = "mock-config-stale"
name = "Mock Config Source Stale Watch"
kind = "config-source"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
cache = true
`, `
		local task = require("bazaar.task")
		local timers = require("bazaar.timers")
		local loads = 0
		local emitWatch = nil
		local M = {}
		function M.load()
			loads = loads + 1
			if loads >= 2 then
				error("remote unavailable")
			end
			return {
				revision = 1,
				document = 'version = 1\nrevision = 1\ndiscovery_topic = "topic-v1"\n'
			}
		end
		function M.save(_ctx, _opts, req)
			local nextRev = (req.expectedRevision or 0) + 1
			if emitWatch then
				task.fork(function()
					timers.sleep(15)
					emitWatch({
						revision = 1,
						document = 'version = 1\nrevision = 1\ndiscovery_topic = "stale-topic-v1"\n'
					})
				end)
			end
			return {
				revision = nextRev,
				document = req.document
			}
		end
		function M.watch(_ctx, _opts, emit)
			emitWatch = emit
		end
		return M
	`)

	cache, err := bootstrap.NewEncryptedCache(home)
	if err != nil {
		t.Fatal(err)
	}
	src, err := bootstrap.NewPluginConfigSource(ctx, store, "mock-config-stale", map[string]any{}, cache)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()

	cfg1, err := src.Load(ctx)
	if err != nil || cfg1.Revision != 1 {
		t.Fatalf("Load rev 1 failed: cfg=%+v err=%v", cfg1, err)
	}

	var staleCallbackFired atomic.Bool
	if err := src.Watch(ctx, func(updated config.Config) {
		if updated.Revision < 2 {
			staleCallbackFired.Store(true)
		}
	}); err != nil {
		t.Fatal(err)
	}

	cfg1.DiscoveryTopic = "saved-topic-v2"
	saved, err := src.Save(ctx, cfg1, cfg1.Revision)
	if err != nil || saved.Revision != 2 {
		t.Fatalf("Save rev 2 failed: saved=%+v err=%v", saved, err)
	}

	// Wait for delayed stale watch event to arrive and be rejected.
	time.Sleep(120 * time.Millisecond)

	if staleCallbackFired.Load() {
		t.Fatal("stale revision-1 watch event should not have been forwarded after revision-2 save")
	}

	// Offline Load must still restore revision 2 from encrypted fallback cache, never stale revision 1.
	offline, err := src.Load(ctx)
	if err != nil {
		t.Fatalf("offline fallback Load failed: %v", err)
	}
	if offline.Revision != 2 || offline.DiscoveryTopic != "saved-topic-v2" {
		t.Fatalf("fallback cache was overwritten by stale watch revision: got rev=%d topic=%q", offline.Revision, offline.DiscoveryTopic)
	}
}

func TestPluginConfigSourcePersistsEnvelopeRevisionAndValidatesBeforeSave(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	zips := t.TempDir()
	store := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0")

	installInfraPlugin(t, store, zips, "cfg-envrev.zip", `
id = "mock-config-envrev"
name = "Mock Config Source Envelope Revision"
kind = "config-source"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
cache = true
`, `
		local loads = 0
		local saveCalls = 0
		local M = {}
		function M.load()
			loads = loads + 1
			if loads == 1 then
				return {
					revision = 7,
					document = 'version = 1\ncatalogs = ["https://catalog.example/rev7.json"]\n'
				}
			end
			error("offline")
		end
		function M.save(_ctx, _opts, req)
			saveCalls = saveCalls + 1
			return {
				revision = (req.expectedRevision or 0) + 1,
				document = req.document,
				saveCalls = saveCalls
			}
		end
		function M.watch() end
		return M
	`)

	cache, err := bootstrap.NewEncryptedCache(home)
	if err != nil {
		t.Fatal(err)
	}
	src1, err := bootstrap.NewPluginConfigSource(ctx, store, "mock-config-envrev", map[string]any{}, cache)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Online Load gets envelope revision=7 (absent from raw TOML document) and caches normalized TOML.
	cfg1, err := src1.Load(ctx)
	if err != nil || cfg1.Revision != 7 {
		src1.Close()
		t.Fatalf("initial Load failed: rev=%d err=%v", cfg1.Revision, err)
	}

	// 2. Invalid config (agent missing channels & harnesses) must be rejected BEFORE calling remote save!
	// Note: the mock plugin's save() always succeeds, so a non-nil error proves validation blocked the call.
	badCfg := cfg1
	badCfg.Agents = []config.AgentConfig{{
		ID:   "broken",
		Name: "Broken Agent",
		Mode: config.ModeSession,
	}}
	if _, err := src1.Save(ctx, badCfg, cfg1.Revision); err == nil {
		src1.Close()
		t.Fatal("expected Save to reject invalid agent config before invoking plugin")
	}

	// 3. Offline fallback Load (and raw encrypted cache snapshot) must preserve envelope revision=7 (not 0).
	offlineCfg, err := src1.Load(ctx)
	src1.Close()
	if err != nil {
		t.Fatalf("offline fallback Load failed: %v", err)
	}
	if offlineCfg.Revision != 7 {
		t.Fatalf("expected offline fallback Load to restore envelope revision=7, got %d", offlineCfg.Revision)
	}
	cachedBytes, err := cache.Read("config-source")
	if err != nil {
		t.Fatalf("read encrypted cache: %v", err)
	}
	parsedCached, err := config.ParseTOML(cachedBytes)
	if err != nil {
		t.Fatalf("parse cached TOML: %v", err)
	}
	if parsedCached.Revision != 7 {
		t.Fatalf("expected cached fallback TOML to preserve envelope revision=7, got revision=%d\n%s", parsedCached.Revision, string(cachedBytes))
	}
}

func TestPluginConfigSourceWatchBurstDoesNotDeadlockOnCallbackLoad(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	home := t.TempDir()
	zips := t.TempDir()
	store := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0")
	cache, err := bootstrap.NewEncryptedCache(home)
	if err != nil {
		t.Fatal(err)
	}

	installInfraPlugin(t, store, zips, "cfg-burst.zip", `
id = "mock-config-burst"
name = "Burst Config Source"
kind = "config-source"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`, `
		local M = {}
		function M.load()
			return { revision = 1, document = "version = 1\nrevision = 1\n" }
		end
		function M.watch(_ctx, _opts, emit)
			-- Synchronous burst exceeding old 16-entry channel capacity.
			for i = 1, 32 do
				emit({ revision = i, document = "version = 1\nrevision = " .. i .. "\n" })
			end
		end
		return M
	`)

	src, err := bootstrap.NewPluginConfigSource(ctx, store, "mock-config-burst", map[string]any{}, cache)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()

	var received atomic.Int32
	doneCh := make(chan struct{})
	if err := src.Watch(ctx, func(cfg config.Config) {
		if cfg.Revision == 1 {
			if _, err := src.Load(ctx); err != nil {
				t.Errorf("re-entrant Load inside onChange failed: %v", err)
			}
		}
		if received.Add(1) == 32 {
			close(doneCh)
		}
	}); err != nil {
		t.Fatalf("Watch burst failed: %v", err)
	}

	select {
	case <-doneCh:
	case <-ctx.Done():
		t.Fatalf("timed out waiting for 32 burst watch deliveries (got %d)", received.Load())
	}
}

func TestPluginConfigSourceAdvancesRevisionWhenCacheWriteFails(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	zips := t.TempDir()
	store := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0")

	installInfraPlugin(t, store, zips, "cfg-failcache.zip", `
id = "mock-config-failcache"
name = "Fail Cache Config Source"
kind = "config-source"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
cache = true
`, `
		local task = require("bazaar.task")
		local timers = require("bazaar.timers")
		local emitWatch = nil
		local M = {}
		function M.load()
			return {
				revision = 1,
				document = 'version = 1\nrevision = 1\ndiscovery_topic = "topic-v1"\n'
			}
		end
		function M.save(_ctx, _opts, req)
			local nextRev = (req.expectedRevision or 0) + 1
			if emitWatch then
				task.fork(function()
					timers.sleep(15)
					emitWatch({
						revision = 1,
						document = 'version = 1\nrevision = 1\ndiscovery_topic = "reverted-v1"\n'
					})
				end)
			end
			return {
				revision = nextRev,
				document = req.document
			}
		end
		function M.watch(_ctx, _opts, emit)
			emitWatch = emit
		end
		return M
	`)

	cache, err := bootstrap.NewEncryptedCache(home)
	if err != nil {
		t.Fatal(err)
	}
	// Block config-source.enc with a non-empty directory so EncryptedCache.Write reliably fails on all OSes.
	blockerDir := filepath.Join(home, "cache", "config-source.enc")
	if err := os.MkdirAll(filepath.Join(blockerDir, "keep"), 0o700); err != nil {
		t.Fatal(err)
	}

	src, err := bootstrap.NewPluginConfigSource(ctx, store, "mock-config-failcache", map[string]any{}, cache)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()

	cfg1, err := src.Load(ctx)
	if err != nil || cfg1.Revision != 1 {
		t.Fatalf("Load rev 1 failed: cfg=%+v err=%v", cfg1, err)
	}

	var reverted atomic.Bool
	if err := src.Watch(ctx, func(updated config.Config) {
		if updated.Revision < 2 {
			reverted.Store(true)
		}
	}); err != nil {
		t.Fatal(err)
	}

	cfg1.DiscoveryTopic = "saved-v2"
	saved, err := src.Save(ctx, cfg1, cfg1.Revision)
	if err != nil || saved.Revision != 2 {
		t.Fatalf("Save rev 2 failed: saved=%+v err=%v", saved, err)
	}

	time.Sleep(120 * time.Millisecond)
	if reverted.Load() {
		t.Fatal("delayed revision-1 watch event bypassed revision guard when cache write failed")
	}
}

func TestBootstrapLoggingConfigDefaultsCustomAndValidation(t *testing.T) {
	home := t.TempDir()

	// Missing bootstrap.toml returns defaults.
	def, err := bootstrap.Load(home, "")
	if err != nil {
		t.Fatalf("Load default: %v", err)
	}
	if def.Logging.Dir != filepath.Join(home, "logs") {
		t.Fatalf("expected default log dir %s, got %s", filepath.Join(home, "logs"), def.Logging.Dir)
	}
	if def.Logging.Level != "info" || def.LogLevel != "info" || def.Logging.Format != "json" || def.Logging.RetentionDays != 7 {
		t.Fatalf("unexpected default logging config: %+v", def.Logging)
	}
	if maxB, err := def.Logging.MaxSizeBytes(); err != nil || maxB != 20*1024*1024 {
		t.Fatalf("expected default 20MiB, got %d (err=%v)", maxB, err)
	}

	// Custom [logging] with relative dir, size unit, retention, text format, and level precedence over legacy log_level.
	bootPath := filepath.Join(home, "bootstrap.toml")
	if err := os.WriteFile(bootPath, []byte(`
log_level = "error"

[logging]
dir = "custom-logs"
level = "debug"
format = "text"
max_size = "50MB"
retention_days = 14
`), 0o600); err != nil {
		t.Fatal(err)
	}
	custom, err := bootstrap.Load(home, "")
	if err != nil {
		t.Fatalf("Load custom: %v", err)
	}
	if custom.Logging.Dir != filepath.Join(home, "custom-logs") {
		t.Fatalf("expected relative dir resolved against homeDir, got %q", custom.Logging.Dir)
	}
	if custom.Logging.Level != "debug" || custom.LogLevel != "debug" {
		t.Fatalf("expected [logging].level to take precedence over log_level, got %+v", custom)
	}
	if lvl, err := custom.Logging.SlogLevel(); err != nil || lvl != slog.LevelDebug {
		t.Fatalf("expected slog.LevelDebug, got %v (err=%v)", lvl, err)
	}
	if custom.Logging.Format != "text" || custom.Logging.RetentionDays != 14 {
		t.Fatalf("unexpected custom logging fields: %+v", custom.Logging)
	}
	if maxB, err := custom.Logging.MaxSizeBytes(); err != nil || maxB != 50*1000*1000 {
		t.Fatalf("expected 50MB = 50000000, got %d (err=%v)", maxB, err)
	}

	// Legacy top-level log_level still works when [logging].level is omitted.
	if err := os.WriteFile(bootPath, []byte("log_level = \"warn\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	legacy, err := bootstrap.Load(home, "")
	if err != nil {
		t.Fatalf("Load legacy log_level: %v", err)
	}
	if legacy.Logging.Level != "warn" || legacy.LogLevel != "warn" {
		t.Fatalf("expected legacy log_level inherited, got %+v", legacy)
	}

	// Invalid values fail fast.
	for _, tc := range []struct {
		name string
		doc  string
	}{
		{"bad_level", "[logging]\nlevel = \"verbose\"\n"},
		{"bad_format", "[logging]\nformat = \"xml\"\n"},
		{"bad_max_size", "[logging]\nmax_size = \"-5MB\"\n"},
		{"zero_retention", "[logging]\nretention_days = 0\n"},
	} {
		if err := os.WriteFile(bootPath, []byte(tc.doc), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := bootstrap.Load(home, ""); err == nil {
			t.Fatalf("%s: expected validation error, got nil", tc.name)
		}
	}
}
