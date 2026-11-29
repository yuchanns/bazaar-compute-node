package service_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/service"
)

// Independent audit verification test from @gobugobot (I20):
// POSIX shell single-quote concatenation `'alpha'\''beta'` must parse to `alpha'beta`.
func TestIndependent03EnvShellQuoting(t *testing.T) {
	path := filepath.Join(t.TempDir(), "runtime.env")
	if err := os.WriteFile(path, []byte("AUDIT_VALUE='alpha'\\''beta'\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	values, err := service.ParseEnvFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if values["AUDIT_VALUE"] != "alpha'beta" {
		t.Fatalf("POSIX quoted value changed: got %q, want %q", values["AUDIT_VALUE"], "alpha'beta")
	}
}

func TestParseEnvFilePOSIXShellWordEdgeCases(t *testing.T) {
	path := filepath.Join(t.TempDir(), "edge.env")
	raw := strings.Join([]string{
		"export\tTAB_KEY='one'\"two\"three # trailing comment",
		`ESCAPED="line1\"quoted\\slash"`,
		`PLAIN=hello\ world # unquoted comment`,
		`HASH_QUOTED="abc#not-a-comment"`,
	}, "\n") + "\n"
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	vals, err := service.ParseEnvFile(path)
	if err != nil {
		t.Fatalf("ParseEnvFile: %v", err)
	}
	if vals["TAB_KEY"] != "onetwothree" {
		t.Fatalf("TAB_KEY: got %q, want %q", vals["TAB_KEY"], "onetwothree")
	}
	if vals["ESCAPED"] != `line1"quoted\slash` {
		t.Fatalf("ESCAPED: got %q, want %q", vals["ESCAPED"], `line1"quoted\slash`)
	}
	if vals["PLAIN"] != "hello world" {
		t.Fatalf("PLAIN: got %q, want %q", vals["PLAIN"], "hello world")
	}
	if vals["HASH_QUOTED"] != "abc#not-a-comment" {
		t.Fatalf("HASH_QUOTED: got %q, want %q", vals["HASH_QUOTED"], "abc#not-a-comment")
	}
}

// Verifies I19: MigrateLegacyDarwinService unloads and removes the 0.3 launchd plist
// `io.github.yuchanns.bazaar-compute-node` on manual `bcn service install`.
func TestMigrateLegacyDarwinServiceRemovesV03LaunchdPlist(t *testing.T) {
	userHome := t.TempDir()
	agentsDir := filepath.Join(userHome, "Library", "LaunchAgents")
	if err := os.MkdirAll(agentsDir, 0o700); err != nil {
		t.Fatal(err)
	}
	v03Plist := filepath.Join(agentsDir, service.LegacyV03LaunchdLabel+".plist")
	content := `<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict>
  <key>Label</key><string>` + service.LegacyV03LaunchdLabel + `</string>
</dict></plist>
`
	if err := os.WriteFile(v03Plist, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	var cmds []string
	bootedOut := false
	migrated, err := service.MigrateLegacyDarwinService(userHome, func(name string, args ...string) (string, error) {
		cmdLine := name + " " + strings.Join(args, " ")
		cmds = append(cmds, cmdLine)
		if name == "launchctl" && len(args) > 0 && args[0] == "bootout" {
			bootedOut = true
			return "", nil
		}
		if name == "launchctl" && len(args) > 0 && args[0] == "print" && bootedOut {
			return "", os.ErrNotExist
		}
		return "", nil
	})
	if err != nil {
		t.Fatalf("MigrateLegacyDarwinService: %v", err)
	}
	if !migrated {
		t.Fatal("expected migrated=true for legacy 0.3 launchd plist")
	}
	if _, statErr := os.Stat(v03Plist); !os.IsNotExist(statErr) {
		t.Fatalf("expected 0.3 plist removed, stat err=%v", statErr)
	}
	joined := strings.Join(cmds, "\n")
	if !strings.Contains(joined, service.LegacyV03LaunchdLabel) {
		t.Fatalf("expected launchctl bootout/unload for %s, got:\n%s", service.LegacyV03LaunchdLabel, joined)
	}
}

// Independent audit verification tests from @gobugobot (R05 / I20):
// Verifies POSIX shell double-quote literal `\n` and preservation of quoted/escaped trailing spaces.
func TestIndependentPR212POSIXQuotedLiteralBackslashesAndWhitespace(t *testing.T) {
	for _, tc := range []struct{ name, assignment, want string }{
		{"backslash_n", `AUDIT_VALUE="alpha\nbeta"`, `alpha\nbeta`},
		{"quoted_trailing_space_comment", `AUDIT_VALUE='alpha ' # comment`, "alpha "},
		{"escaped_trailing_space", `AUDIT_VALUE=alpha\ `, "alpha "},
		{"escaped_space_before_hash", `AUDIT_VALUE=alpha\ #suffix`, "alpha #suffix"},
		{"escaped_space_then_unquoted_space_comment", `AUDIT_VALUE=alpha\  # comment`, "alpha "},
		{"quoted_space_adjacent_hash", `AUDIT_VALUE='alpha '#suffix`, "alpha #suffix"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "audit.env")
			if err := os.WriteFile(path, []byte(tc.assignment+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			got, err := service.ParseEnvFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if got["AUDIT_VALUE"] != tc.want {
				t.Fatalf("POSIX literal changed: got %q want %q", got["AUDIT_VALUE"], tc.want)
			}
		})
	}
}
