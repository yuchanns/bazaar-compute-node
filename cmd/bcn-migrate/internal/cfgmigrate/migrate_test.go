package cfgmigrate

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"

	"github.com/BurntSushi/toml"
	_ "modernc.org/sqlite"

	"github.com/yuchanns/bazaar-compute-node/internal/config"
)

func TestMigrateV1PreservesWorkspaceIDAndProviderSettings(t *testing.T) {
	home := t.TempDir()
	dbPath := filepath.Join(home, "bcn.sqlite3")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE node_state (singleton_key INTEGER PRIMARY KEY, workspace_id TEXT); INSERT INTO node_state VALUES (1, 'ws-legacy-123');`); err != nil {
		db.Close()
		t.Fatal(err)
	}
	db.Close()

	v1 := `
[node]
channel = "wecom"
runtime = "codex"
lang = "en-US"

[channel.wecom]
secret_env = "WECOM_SECRET"

[runtime]
model = "gpt-5.4"
effort = "high"
idle_timeout = 12.5
network_access = false
sandbox_mode = "danger-full-access"

[runtime.env]
include = ["CUSTOM_CA"]
`
	res, err := Migrate(context.Background(), []byte(v1), Options{HomeDir: home})
	if err != nil {
		t.Fatalf("Migrate(v1) err = %v", err)
	}
	if !res.Changed || res.FromVersion != "1" || res.ToVersion != "6" {
		t.Fatalf("unexpected result metadata: %+v", res)
	}
	if len(res.Steps) != 5 || strings.Join(res.Steps, ",") != "v1->v2,v2->v3,v3->v4,v4->v5,v5->v6" {
		t.Fatalf("steps = %v", res.Steps)
	}
	if res.SourceDBName != "bcn.sqlite3" {
		t.Fatalf("SourceDBName = %q, want bcn.sqlite3", res.SourceDBName)
	}
	cfg, err := config.Parse(res.Data)
	if err != nil {
		t.Fatalf("config.Parse(v6) err = %v\n%s", err, res.Data)
	}
	if len(cfg.Agents) != 1 {
		t.Fatalf("agents count = %d, want 1", len(cfg.Agents))
	}
	a := cfg.Agents[0]
	if a.ID != "ws-legacy-123" || a.Name != "default" || a.Mode != "session" || a.Sandbox != "danger-full-access" || a.IdleTimeout != 12.5 {
		t.Fatalf("migrated agent = %+v", a)
	}
	if a.Channel[0]["kind"] != "wecom" || a.Channel[0]["secret_env"] != "WECOM_SECRET" {
		t.Fatalf("migrated channel = %+v", a.Channel)
	}
	h := a.Harness[0]
	if h["kind"] != "codex" || h["model"] != "gpt-5.4" || h["effort"] != "high" {
		t.Fatalf("migrated harness = %+v", h)
	}
	for _, removed := range []string{"sandbox_mode", "network_access", "env"} {
		if _, exists := h[removed]; exists {
			t.Fatalf("harness retained v4 key %q: %+v", removed, h)
		}
	}
}

func TestMigrateV2V3V4AndStarlink(t *testing.T) {
	v2 := `
version = "2"

[node]
database_name = "custom.sqlite3"

[[agent]]
id = "agent-v2"
name = "Kana"

[agent.channel]
kind = "telegram"
token_env = "TG_TOKEN"

[agent.runtime]
kind = "claudecode"
model = "opus"
idle_timeout = 30
env_include = ["ANTHROPIC_API_KEY"]
`
	res2, err := Migrate(context.Background(), []byte(v2), Options{})
	if err != nil {
		t.Fatalf("Migrate(v2) err = %v", err)
	}
	if res2.FromVersion != "2" || res2.SourceDBName != "custom.sqlite3" {
		t.Fatalf("res2 = %+v", res2)
	}
	cfg2, err := config.Parse(res2.Data)
	if err != nil {
		t.Fatal(err)
	}
	if cfg2.Agents[0].IdleTimeout != 30 || cfg2.Agents[0].Sandbox != "workspace-write" {
		t.Fatalf("v2 agent = %+v", cfg2.Agents[0])
	}

	v4 := `
version = "4"

[node]
audit = "server"
control = "server"
database_name = "history.sqlite3"

[node.server]
url = "https://server.example.test"
token_env = "SERVER_TOKEN"

[[agent]]
id = "agent-v4"
name = "Cloud"
mode = "session"

[[agent.channel]]
kind = "telegram"
token_env = "TELEGRAM_TOKEN"

[[agent.channel]]
kind = "lark"
app_id = "lark-work"

[[agent.runtime]]
kind = "claudecode"
model = "opus"
sandbox_mode = "danger-full-access"

[[agent.runtime]]
kind = "codex"
custom_setting = "retained"
`
	res4, err := Migrate(context.Background(), []byte(v4), Options{})
	if err != nil {
		t.Fatalf("Migrate(v4) err = %v", err)
	}
	if res4.SourceDBName != "history.sqlite3" {
		t.Fatalf("SourceDBName = %q, want history.sqlite3", res4.SourceDBName)
	}
	cfg4, err := config.Parse(res4.Data)
	if err != nil {
		t.Fatal(err)
	}
	if cfg4.Starlink["kind"] != "starlink" || cfg4.Starlink["server"] != "https://server.example.test" || cfg4.Starlink["token_env"] != "SERVER_TOKEN" {
		t.Fatalf("starlink = %+v", cfg4.Starlink)
	}
	if cfg4.Agents[0].Sandbox != "danger-full-access" || len(cfg4.Agents[0].Channel) != 2 || cfg4.Agents[0].Harness[1]["custom_setting"] != "retained" {
		t.Fatalf("v4 agent = %+v", cfg4.Agents[0])
	}
}

func TestMigrateV5FullWithLoggingAndIdempotentV6(t *testing.T) {
	v5 := `
version = "5"

[[contribs]]
package = "bazaar-contrib-storage~=0.3.0rc1"
[[contribs.enabled]]
entry = "database"
[contribs.enabled.config]
backend = "sqlite"

[[contribs]]
package = "bazaar-contrib-sqlite~=0.3.0rc1"
[[contribs.enabled]]
entry = "sqlite"
[contribs.enabled.config]
name = "prod.sqlite3"

[[contribs]]
package = "bazaar-contrib-logging~=0.3.0rc1"
[[contribs.enabled]]
entry = "logging"
[contribs.enabled.config]
level = "INFO"
format = "json"
path = "/var/log/bcn.log"
retention_days = 14
max_size = "20MiB"
[contribs.enabled.config.paths]
error = "/var/log/bcn-error.log"

[[contribs]]
package = "bazaar-contrib-starlink~=0.3.0rc1"
[[contribs.enabled]]
entry = "starlink"
[contribs.enabled.config]
server = "https://bazaar.example.com"
token_env = "STARLINK_TOKEN"

[[contribs]]
package = "bazaar-contrib-agent~=0.3.0rc1"
[[contribs.enabled]]
entry = "agent"
[[contribs.enabled.config.agents]]
id = "a1"
name = "Alice"
mode = "session"
idle_timeout = 300
[contribs.enabled.config.agents.session.config.sandbox]
policy = "workspace-write"
[[contribs.enabled.config.agents.channel]]
kind = "telegram"
token_env = "TG_A1"
[[contribs.enabled.config.agents.harness]]
kind = "codex"
model = "gpt-5.4"

[[contribs.enabled.config.agents]]
id = "a2"
name = "Bob"
mode = "dangerous_individual"
[[contribs.enabled.config.agents.channel]]
kind = "lark"
app_id = "cli_123"
[[contribs.enabled.config.agents.harness]]
kind = "antigravity"
`
	res, err := Migrate(context.Background(), []byte(v5), Options{})
	if err != nil {
		t.Fatalf("Migrate(v5) err = %v", err)
	}
	if !res.Changed || res.SourceDBName != "prod.sqlite3" {
		t.Fatalf("res = %+v", res)
	}
	cfg, err := config.Parse(res.Data)
	if err != nil {
		t.Fatalf("config.Parse(v6) err = %v\n%s", err, res.Data)
	}
	if len(cfg.Agents) != 2 {
		t.Fatalf("agents = %+v", cfg.Agents)
	}
	if cfg.Agents[0].Sandbox != "workspace-write" || cfg.Agents[1].Sandbox != "" || cfg.Agents[1].Mode != "dangerous_individual" {
		t.Fatalf("agents = %+v", cfg.Agents)
	}
	var doc struct {
		Version string `toml:"version"`
		Logging struct {
			Level         string            `toml:"level"`
			Format        string            `toml:"format"`
			Path          string            `toml:"path"`
			Paths         map[string]string `toml:"paths"`
			RetentionDays int               `toml:"retention_days"`
			MaxSize       int64             `toml:"max_size"`
		} `toml:"logging"`
	}
	if _, err := toml.Decode(string(res.Data), &doc); err != nil {
		t.Fatal(err)
	}
	if doc.Version != "6" || doc.Logging.Level != "info" || doc.Logging.Format != "json" ||
		doc.Logging.RetentionDays != 14 || doc.Logging.MaxSize != 20<<20 || doc.Logging.Paths["error"] != "/var/log/bcn-error.log" {
		t.Fatalf("decoded v6 logging = %+v", doc.Logging)
	}

	// Re-running on v6 output is a pure no-op.
	again, err := Migrate(context.Background(), res.Data, Options{})
	if err != nil || again.Changed || again.FromVersion != "6" || again.ToVersion != "6" {
		t.Fatalf("idempotent v6 = %+v err=%v", again, err)
	}
}

func TestVersionlessCurrentV6PreservedAndAmbiguousRejected(t *testing.T) {
	versionlessV6 := `
[logging]
level = "info"

[[agents]]
id = "ag-1"
name = "alpha"
mode = "session"
sandbox = "workspace-write"
idle_timeout = 30.0

[[agents.channel]]
kind = "telegram"
token_env = "BCN_TELEGRAM_BOT_TOKEN"

[[agents.harness]]
kind = "codex"
`
	res, err := Migrate(context.Background(), []byte(versionlessV6), Options{})
	if err != nil {
		t.Fatalf("Migrate(versionless v6) err = %v", err)
	}
	if res.Changed || res.FromVersion != "6" || res.ToVersion != "6" {
		t.Fatalf("versionless v6 should be preserved unchanged, got %+v", res)
	}
	cfg, err := config.Parse(res.Data)
	if err != nil || len(cfg.Agents) != 1 || cfg.Agents[0].ID != "ag-1" {
		t.Fatalf("versionless v6 agents lost: cfg=%+v err=%v", cfg, err)
	}

	commentOnly := "# nothing configured yet\n"
	res, err = Migrate(context.Background(), []byte(commentOnly), Options{})
	if err != nil || res.Changed || string(res.Data) != commentOnly {
		t.Fatalf("comment-only config = %+v err=%v", res, err)
	}

	for name, bad := range map[string]string{
		"mixed v1 and v6":     "[node]\nstorage = \"sqlite\"\n[[agents]]\nid = \"a1\"\n",
		"versionless v2":      "[[agent]]\nid = \"a1\"\n",
		"versionless v5":      "[[contribs]]\npackage = \"bazaar-contrib-sqlite\"\n",
		"versionless unknown": "[custom]\nfoo = \"bar\"\n",
	} {
		if _, err := Migrate(context.Background(), []byte(bad), Options{}); err == nil {
			t.Errorf("%s: expected error for ambiguous versionless config, got nil", name)
		}
	}
}

func TestV5RespectsPackageEnvironmentMarkers(t *testing.T) {
	v5Conditional := `
version = "5"

[[contribs]]
package = "bazaar-contrib-sqlite~=0.3.0rc1; sys_platform != 'win32'"
[[contribs.enabled]]
entry = "sqlite"
[contribs.enabled.config]
name = "unix.sqlite3"

[[contribs]]
package = "bazaar-contrib-sqlite~=0.3.0rc1; sys_platform == 'win32'"
[[contribs.enabled]]
entry = "sqlite"
[contribs.enabled.config]
name = "windows.sqlite3"

[[contribs]]
package = "bazaar-contrib-agent~=0.3.0rc1; (os_name == 'posix' and 'lin' in sys_platform) or platform_system == 'Darwin'"
[[contribs.enabled]]
entry = "agent"
[[contribs.enabled.config.agents]]
id = "unix-agent"
name = "unix"
mode = "session"
[[contribs.enabled.config.agents.channel]]
kind = "telegram"
[[contribs.enabled.config.agents.harness]]
kind = "codex"

[[contribs]]
package = "bazaar-contrib-agent~=0.3.0rc1; os_name == 'nt' and platform_machine == 'AMD64'"
[[contribs.enabled]]
entry = "agent"
[[contribs.enabled.config.agents]]
id = "win-agent"
name = "win"
mode = "session"
[[contribs.enabled.config.agents.channel]]
kind = "wecom"
[[contribs.enabled.config.agents.harness]]
kind = "claudecode"
`
	linuxRes, err := Migrate(context.Background(), []byte(v5Conditional), Options{GOOS: "linux", GOARCH: "amd64"})
	if err != nil {
		t.Fatalf("linux migrate err = %v", err)
	}
	if linuxRes.SourceDBName != "unix.sqlite3" {
		t.Fatalf("linux SourceDBName = %q, want unix.sqlite3", linuxRes.SourceDBName)
	}
	linuxCfg, err := config.Parse(linuxRes.Data)
	if err != nil || len(linuxCfg.Agents) != 1 || linuxCfg.Agents[0].ID != "unix-agent" {
		t.Fatalf("linux agents = %+v err=%v", linuxCfg.Agents, err)
	}

	winRes, err := Migrate(context.Background(), []byte(v5Conditional), Options{GOOS: "windows", GOARCH: "amd64"})
	if err != nil {
		t.Fatalf("windows migrate err = %v", err)
	}
	if winRes.SourceDBName != "windows.sqlite3" {
		t.Fatalf("windows SourceDBName = %q, want windows.sqlite3", winRes.SourceDBName)
	}
	winCfg, err := config.Parse(winRes.Data)
	if err != nil || len(winCfg.Agents) != 1 || winCfg.Agents[0].ID != "win-agent" {
		t.Fatalf("windows agents = %+v err=%v", winCfg.Agents, err)
	}

	for name, badMarker := range map[string]string{
		"python_version": `version = "5"
[[contribs]]
package = "bazaar-contrib-sqlite~=0.3.0rc1; python_version >= '3.14'"
[[contribs.enabled]]
entry = "sqlite"
`,
		"malformed marker": `version = "5"
[[contribs]]
package = "bazaar-contrib-sqlite~=0.3.0rc1; sys_platform =="
[[contribs.enabled]]
entry = "sqlite"
`,
		"empty marker": `version = "5"
[[contribs]]
package = "bazaar-contrib-sqlite~=0.3.0rc1;"
[[contribs.enabled]]
entry = "sqlite"
`,
	} {
		if _, err := Migrate(context.Background(), []byte(badMarker), Options{GOOS: "linux", GOARCH: "amd64"}); err == nil {
			t.Errorf("%s: expected error for unsupported/malformed marker, got nil", name)
		}
	}
}

func TestMigrateErrors(t *testing.T) {
	cases := map[string]string{
		"unsupported version": `version = "99"`,
		"v1 partial pair":     `[node]` + "\nchannel = \"telegram\"\n",
		"bad db path":         `version = "4"` + "\n[node]\ndatabase_name = \"../bad.sqlite3\"\n",
		"non-sqlite backend": `version = "5"
[[contribs]]
package = "bazaar-contrib-storage"
[[contribs.enabled]]
entry = "database"
[contribs.enabled.config]
backend = "postgres"
`,
		"bad max_size": `version = "5"
[[contribs]]
package = "bazaar-contrib-logging"
[[contribs.enabled]]
entry = "logging"
[contribs.enabled.config]
max_size = "not-a-size"
`,
	}
	for name, input := range cases {
		if _, err := Migrate(context.Background(), []byte(input), Options{}); err == nil {
			t.Errorf("%s: expected error, got nil", name)
		}
	}
}
