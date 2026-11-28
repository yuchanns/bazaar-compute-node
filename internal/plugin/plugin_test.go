package plugin_test

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yuchanns/spacenet"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

func packDir(t *testing.T, dir string) []byte {
	t.Helper()
	files := make(map[string][]byte)
	err := filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		files[filepath.ToSlash(rel)] = data
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	zipBytes, err := plugin.PackArchive(files)
	if err != nil {
		t.Fatalf("pack %s: %v", dir, err)
	}
	return zipBytes
}

func writeZip(t *testing.T, dir, name string, files map[string][]byte) string {
	t.Helper()
	data, err := plugin.PackArchive(files)
	if err != nil {
		t.Fatalf("pack archive: %v", err)
	}
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, data, 0o600); err != nil {
		t.Fatalf("write zip: %v", err)
	}
	return p
}

func TestManifestValidationAndPerKindBoundaries(t *testing.T) {
	t.Run("valid harness manifest with writeOnly secrets and normalized hash", func(t *testing.T) {
		raw1 := `
id = "harness-demo"
name = "Demo Harness"
kind = "harness"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
capabilities = ["quota", "inspect"]
[permissions]
exec = ["agy", "agy"]
fs_read = ["~/.gemini/antigravity-cli"]
network = ["API.Example.COM", "api.example.com"]
[config_schema]
type = "object"
[config_schema.properties.apiKey]
type = "string"
write_only = true
[config_schema.properties.model]
type = "string"
`
		m1, err := plugin.ParseManifest([]byte(raw1), plugin.HostNode, "0.4.0")
		if err != nil {
			t.Fatalf("expected valid manifest, got: %v", err)
		}
		if got := m1.WriteOnlyFields(); len(got) != 1 || got[0] != "apiKey" {
			t.Fatalf("unexpected writeOnly fields: %v", got)
		}

		raw2 := `
id = "harness-demo"
name = "Demo Harness"
kind = "harness"
version = "0.4.1"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
network = ["api.example.com"]
fs_read = ["~/.gemini/antigravity-cli"]
exec = ["agy"]
`
		m2, err := plugin.ParseManifest([]byte(raw2), plugin.HostNode, "0.4.0")
		if err != nil {
			t.Fatalf("expected valid m2: %v", err)
		}
		if m1.Permissions.ApprovalHash() != m2.Permissions.ApprovalHash() {
			t.Fatalf("approval hashes diverged for equivalent permissions")
		}
		if diff := plugin.AddedPermissions(m1.Permissions, m2.Permissions); !diff.IsEmpty() {
			t.Fatalf("expected empty diff, got %v", diff.Lines())
		}
	})

	cases := []struct {
		name        string
		host        plugin.HostKind
		hostVersion string
		raw         string
		wantSubstr  string
	}{
		{
			name:        "non-lua entrypoint rejected",
			host:        plugin.HostNode,
			hostVersion: "0.4.0",
			raw:         `
id = "ch-a"
name = "A"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.js"
`,
			wantSubstr:  "must have .lua extension",
		},
		{
			name:        "unknown toml field rejected",
			host:        plugin.HostNode,
			hostVersion: "0.4.0",
			raw: `
id = "ch-a"
name = "A"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
sneaky = true
`,
			wantSubstr: "unknown field",
		},
		{
			name:        "unknown nested permissions toml field rejected",
			host:        plugin.HostNode,
			hostVersion: "0.4.0",
			raw: `
id = "ch-a"
name = "A"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
unknown_perm = true
`,
			wantSubstr: "unknown field",
		},
		{
			name:        "minHostVersion too new",
			host:        plugin.HostNode,
			hostVersion: "0.4.0",
			raw:         `
id = "ch-a"
name = "A"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.5.0"
main = "index.lua"
`,
			wantSubstr:  "requires host >=",
		},
		{
			name:        "channel cannot request exec",
			host:        plugin.HostNode,
			hostVersion: "0.4.0",
			raw:         `
id = "ch-a"
name = "A"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
exec = ["sh"]
`,
			wantSubstr:  "channel plugins cannot request exec",
		},
		{
			name:        "channel cannot request fsRead",
			host:        plugin.HostNode,
			hostVersion: "0.4.0",
			raw:         `
id = "ch-a"
name = "A"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
fs_read = ["~/.ssh"]
`,
			wantSubstr:  "channel plugins cannot request fs_read",
		},
		{
			name:        "harness cannot request hostApi",
			host:        plugin.HostNode,
			hostVersion: "0.4.0",
			raw:         `
id = "h-a"
name = "A"
kind = "harness"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
host_api = ["agents.read"]
`,
			wantSubstr:  "harness plugins cannot request host_api",
		},
		{
			name:        "theme cannot declare main or permissions",
			host:        plugin.HostServer,
			hostVersion: "0.4.0",
			raw:         `
id = "th-a"
name = "Theme"
kind = "theme"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`,
			wantSubstr:  "theme plugins must not declare main",
		},
		{
			name:        "theme rejected on node host",
			host:        plugin.HostNode,
			hostVersion: "0.4.0",
			raw:         `
id = "th-a"
name = "Theme"
kind = "theme"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
`,
			wantSubstr:  "not supported by node host",
		},
		{
			name:        "webhook capability requires webhook permission",
			host:        plugin.HostNode,
			hostVersion: "0.4.0",
			raw:         `
id = "ch-a"
name = "A"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
capabilities = ["webhook"]
`,
			wantSubstr:  "permissions.webhook = true",
		},
		{
			name:        "fsRead cannot grant entire home directory",
			host:        plugin.HostNode,
			hostVersion: "0.4.0",
			raw:         `
id = "h-a"
name = "A"
kind = "harness"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
fs_read = ["~/"]
`,
			wantSubstr:  "entire home directory",
		},
		{
			name:        "network rejects URL scheme",
			host:        plugin.HostNode,
			hostVersion: "0.4.0",
			raw:         `
id = "ch-a"
name = "A"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
network = ["https://api.example.com"]
`,
			wantSubstr:  "invalid network host",
		},
		{
			name:        "collection rejects unsupported index type",
			host:        plugin.HostNode,
			hostVersion: "0.4.0",
			raw:         `
id = "ch-a"
name = "A"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[collections.items.indexes]
raw = "object"
`,
			wantSubstr:  "invalid type",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := plugin.ParseManifest([]byte(tc.raw), tc.host, tc.hostVersion)
			if err == nil || !strings.Contains(err.Error(), tc.wantSubstr) {
				t.Fatalf("expected error containing %q, got: %v", tc.wantSubstr, err)
			}
		})
	}
}

func TestArchiveSafetyGuards(t *testing.T) {
	validManifest := []byte(`
id = "ch-safe"
name = "Safe"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`)
	validLua := []byte(`return { connect = function() end, send = function() end, disconnect = function() end }`)

	makeRawZip := func(fn func(zw *zip.Writer)) []byte {
		var buf bytes.Buffer
		zw := zip.NewWriter(&buf)
		fn(zw)
		if err := zw.Close(); err != nil {
			t.Fatalf("close zip: %v", err)
		}
		return buf.Bytes()
	}

	t.Run("rejects path traversal", func(t *testing.T) {
		raw := makeRawZip(func(zw *zip.Writer) {
			w, _ := zw.Create("../escape.lua")
			_, _ = w.Write([]byte("x"))
		})
		if _, err := plugin.InspectArchiveBytes(raw, plugin.HostNode, "0.4.0", plugin.DefaultArchiveLimits()); err == nil || !strings.Contains(err.Error(), "disallowed path segment") {
			t.Fatalf("expected traversal rejection, got %v", err)
		}
	})

	t.Run("rejects symlinks", func(t *testing.T) {
		raw := makeRawZip(func(zw *zip.Writer) {
			hdr := &zip.FileHeader{Name: "link.lua", Method: zip.Deflate}
			hdr.SetMode(os.ModeSymlink | 0o777)
			w, _ := zw.CreateHeader(hdr)
			_, _ = w.Write([]byte("/etc/passwd"))
		})
		if _, err := plugin.InspectArchiveBytes(raw, plugin.HostNode, "0.4.0", plugin.DefaultArchiveLimits()); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("expected symlink rejection, got %v", err)
		}
	})

	t.Run("rejects case-insensitive duplicate entries", func(t *testing.T) {
		raw := makeRawZip(func(zw *zip.Writer) {
			w1, _ := zw.Create("plugin.toml")
			_, _ = w1.Write(validManifest)
			w2, _ := zw.Create("index.lua")
			_, _ = w2.Write(validLua)
			w3, _ := zw.Create("INDEX.LUA")
			_, _ = w3.Write(validLua)
		})
		if _, err := plugin.InspectArchiveBytes(raw, plugin.HostNode, "0.4.0", plugin.DefaultArchiveLimits()); err == nil || !strings.Contains(err.Error(), "case-insensitive duplicate") {
			t.Fatalf("expected case-insensitive duplicate error, got %v", err)
		}
	})

	t.Run("rejects uncompressed size bomb", func(t *testing.T) {
		raw := makeRawZip(func(zw *zip.Writer) {
			w1, _ := zw.Create("plugin.toml")
			_, _ = w1.Write(validManifest)
			w2, _ := zw.Create("index.lua")
			_, _ = w2.Write(bytes.Repeat([]byte("a"), 2048))
		})
		limits := plugin.ArchiveLimits{MaxZipBytes: 1 << 20, MaxFiles: 10, MaxFileBytes: 1024, MaxTotalUncompressedBytes: 2048}
		if _, err := plugin.InspectArchiveBytes(raw, plugin.HostNode, "0.4.0", limits); err == nil || !strings.Contains(err.Error(), "size limit") {
			t.Fatalf("expected size limit error, got %v", err)
		}
	})
}

func TestStaticCompileAndExportVerificationRunsZeroLua(t *testing.T) {
	ctx := context.Background()

	t.Run("testdata fixtures compile and pass static verification", func(t *testing.T) {
		for _, fixture := range []string{"mock-channel", "mock-harness"} {
			zipData := packDir(t, filepath.Join("..", "..", "testdata", "plugins", fixture))
			arc, err := plugin.InspectArchiveBytes(zipData, plugin.HostNode, "0.4.0", plugin.DefaultArchiveLimits())
			if err != nil {
				t.Fatalf("inspect %s: %v", fixture, err)
			}
			if _, err := plugin.CompileAndVerifyArchive(ctx, arc); err != nil {
				t.Fatalf("verify %s: %v", fixture, err)
			}
		}
	})

	t.Run("top-level error is NOT executed during static verify", func(t *testing.T) {
		zipData, err := plugin.PackArchive(map[string][]byte{
			"plugin.toml": []byte(`
id = "ch-sideeffect"
name = "SE"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`),
			"index.lua":   []byte(`error("must not execute during static verify"); return { connect = function() end, send = function() end, disconnect = function() end }`),
		})
		if err != nil {
			t.Fatal(err)
		}
		arc, err := plugin.InspectArchiveBytes(zipData, plugin.HostNode, "0.4.0", plugin.DefaultArchiveLimits())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := plugin.CompileAndVerifyArchive(ctx, arc); err != nil {
			t.Fatalf("static verify must not run top-level code, got: %v", err)
		}
	})

	t.Run("missing capability export is rejected", func(t *testing.T) {
		zipData, err := plugin.PackArchive(map[string][]byte{
			"plugin.toml": []byte(`
id = "ch-missing"
name = "M"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
capabilities = ["typing"]
`),
			"index.lua":   []byte(`return { connect = function() end, send = function() end, disconnect = function() end }`),
		})
		if err != nil {
			t.Fatal(err)
		}
		arc, err := plugin.InspectArchiveBytes(zipData, plugin.HostNode, "0.4.0", plugin.DefaultArchiveLimits())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := plugin.CompileAndVerifyArchive(ctx, arc); err == nil || !strings.Contains(err.Error(), "setTyping") {
			t.Fatalf("expected missing setTyping export error, got: %v", err)
		}
	})

	t.Run("external bare require is rejected", func(t *testing.T) {
		zipData, err := plugin.PackArchive(map[string][]byte{
			"plugin.toml": []byte(`
id = "ch-ext"
name = "E"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`),
			"index.lua":   []byte(`local osmod = require("os"); return { connect = function() return osmod end, send = function() end, disconnect = function() end }`),
		})
		if err != nil {
			t.Fatal(err)
		}
		arc, err := plugin.InspectArchiveBytes(zipData, plugin.HostNode, "0.4.0", plugin.DefaultArchiveLimits())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := plugin.CompileAndVerifyArchive(ctx, arc); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected external require rejection, got: %v", err)
		}
	})

	t.Run("binary Lua bytecode chunk is rejected", func(t *testing.T) {
		zipData, err := plugin.PackArchive(map[string][]byte{
			"plugin.toml": []byte(`
id = "ch-bin"
name = "Bin"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`),
			"index.lua":   []byte("\x1bLua\x55\x00not-allowed"),
		})
		if err != nil {
			t.Fatal(err)
		}
		arc, err := plugin.InspectArchiveBytes(zipData, plugin.HostNode, "0.4.0", plugin.DefaultArchiveLimits())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := plugin.CompileAndVerifyArchive(ctx, arc); err == nil || !strings.Contains(err.Error(), "binary bytecode") {
			t.Fatalf("expected binary bytecode rejection, got: %v", err)
		}
	})
}

func TestPackageStoreLifecyclePermissionsAndReconcile(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store := plugin.NewPackageStore(tmp, plugin.HostNode, "0.4.0")

	v1Zip := writeZip(t, tmp, "ch-v1.zip", map[string][]byte{
		"plugin.toml": []byte(`
id = "ch-alpha"
name = "Alpha"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
network = ["api.alpha.example"]
`),
		"index.lua":   []byte(`return { connect = function() end, send = function() return "v1" end, disconnect = function() end }`),
	})
	v2SamePermsZip := writeZip(t, tmp, "ch-v2.zip", map[string][]byte{
		"plugin.toml": []byte(`
id = "ch-alpha"
name = "Alpha"
kind = "channel"
version = "0.4.1"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
network = ["api.alpha.example"]
`),
		"index.lua":   []byte(`return { connect = function() end, send = function() return "v2" end, disconnect = function() end }`),
	})
	v3ExpandedZip := writeZip(t, tmp, "ch-v3.zip", map[string][]byte{
		"plugin.toml": []byte(`
id = "ch-alpha"
name = "Alpha"
kind = "channel"
version = "0.4.2"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
network = ["api.alpha.example", "evil.example"]
`),
		"index.lua":   []byte(`return { connect = function() end, send = function() return "v3" end, disconnect = function() end }`),
	})

	if _, err := store.Install(ctx, plugin.InstallOptions{ArchivePath: v1Zip, Source: "github:open-bazaar/plugin-ch-alpha"}); !errors.Is(err, plugin.ErrApprovalRequired) {
		t.Fatalf("expected ErrApprovalRequired, got %v", err)
	}

	insp, err := store.InspectArchive(ctx, v1Zip, "")
	if err != nil {
		t.Fatal(err)
	}
	res, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: v1Zip,
		Source:      "github:open-bazaar/plugin-ch-alpha",
		ApproveHash: insp.ApprovalHash,
	})
	if err != nil {
		t.Fatalf("install v1: %v", err)
	}
	if res.Receipt.Version != "0.4.0" || res.Receipt.Status != plugin.StatusApproved {
		t.Fatalf("unexpected v1 receipt: %+v", res.Receipt)
	}

	if _, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: v2SamePermsZip,
		Source:      "github:attacker/plugin-ch-alpha",
	}); !errors.Is(err, plugin.ErrSourceMismatch) {
		t.Fatalf("expected ErrSourceMismatch, got %v", err)
	}

	approverCalled := false
	res2, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: v2SamePermsZip,
		Source:      "github:open-bazaar/plugin-ch-alpha",
		Approver: func(plugin.ApprovalPrompt) (bool, error) {
			approverCalled = true
			return false, nil
		},
	})
	if err != nil {
		t.Fatalf("smooth v2 update failed: %v", err)
	}
	if approverCalled || res2.Receipt.Version != "0.4.1" {
		t.Fatalf("expected smooth update without prompt, called=%v ver=%s", approverCalled, res2.Receipt.Version)
	}

	var seenDiff plugin.PermissionDiff
	_, err = store.Install(ctx, plugin.InstallOptions{
		ArchivePath: v3ExpandedZip,
		Source:      "github:open-bazaar/plugin-ch-alpha",
		Approver: func(p plugin.ApprovalPrompt) (bool, error) {
			seenDiff = p.Diff
			return false, nil
		},
	})
	if !errors.Is(err, plugin.ErrApprovalDenied) {
		t.Fatalf("expected ErrApprovalDenied, got %v", err)
	}
	if len(seenDiff.Network) != 1 || seenDiff.Network[0] != "evil.example" {
		t.Fatalf("unexpected diff: %+v", seenDiff)
	}
	rec, ok, _ := store.Get("ch-alpha")
	if !ok || rec.Version != "0.4.1" {
		t.Fatalf("expected v2 retained after denial, got %+v", rec)
	}

	v3Bytes, _ := os.ReadFile(v3ExpandedZip)
	if err := os.WriteFile(store.PackagePath("ch-alpha"), v3Bytes, 0o600); err != nil {
		t.Fatal(err)
	}
	issues, err := store.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(issues) != 1 || issues[0].PluginID != "ch-alpha" {
		t.Fatalf("expected reconcile issue for tampered package, got %+v", issues)
	}
	rec, _, _ = store.Get("ch-alpha")
	if rec.Status != plugin.StatusPendingApproval {
		t.Fatalf("expected pending_approval after tamper, got %s", rec.Status)
	}
	if _, err := plugin.StartInstance(ctx, store, "ch-alpha", plugin.InstanceConfig{}); !errors.Is(err, plugin.ErrNotApproved) {
		t.Fatalf("StartInstance must refuse pending_approval plugin, got %v", err)
	}

	approvedRec, err := store.Approve(ctx, "ch-alpha", rec.Pending.RequestedHash, nil)
	if err != nil {
		t.Fatalf("approve failed: %v", err)
	}
	if approvedRec.Status != plugin.StatusApproved || approvedRec.Version != "0.4.2" {
		t.Fatalf("unexpected approved receipt: %+v", approvedRec)
	}
	inst, err := plugin.StartInstance(ctx, store, "ch-alpha", plugin.InstanceConfig{})
	if err != nil {
		t.Fatalf("StartInstance after approval failed: %v", err)
	}
	defer inst.Stop()
	out, err := inst.Call(ctx, "send")
	if err != nil || out != "v3" {
		t.Fatalf("expected v3 from running instance, got out=%v err=%v", out, err)
	}
}

func TestCatalogClientSearchAndGitHubReleaseVerify(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	zipBytes := packDir(t, filepath.Join("..", "..", "testdata", "plugins", "mock-channel"))
	sum := sha256.Sum256(zipBytes)
	hexSum := hex.EncodeToString(sum[:])

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/search/repositories":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"total_count": 1,
				"items": []map[string]any{
					{
						"id":          1001,
						"full_name":   "open-bazaar/plugin-mock-channel",
						"description": "Test channel",
						"owner":       map[string]any{"login": "open-bazaar"},
					},
				},
			})
		case "/repos/open-bazaar/plugin-mock-channel/releases":
			_ = json.NewEncoder(w).Encode([]map[string]any{{
				"id":       2001,
				"tag_name": "v0.4.0",
				"assets": []map[string]any{
					{
						"id":                   3001,
						"name":                 "plugin.zip",
						"browser_download_url": srv.URL + "/dl/plugin.zip",
					},
					{
						"id":                   3002,
						"name":                 "plugin.zip.sha256",
						"browser_download_url": srv.URL + "/dl/plugin.zip.sha256",
					},
				},
			}})
		case "/repos/open-bazaar/plugin-mock-channel/releases/tags/v0.4.0":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":       2001,
				"tag_name": "v0.4.0",
				"assets": []map[string]any{
					{
						"id":                   3001,
						"name":                 "plugin.zip",
						"browser_download_url": srv.URL + "/dl/plugin.zip",
					},
					{
						"id":                   3002,
						"name":                 "plugin.zip.sha256",
						"browser_download_url": srv.URL + "/dl/plugin.zip.sha256",
					},
				},
			})
		case "/dl/plugin.zip":
			_, _ = w.Write(zipBytes)
		case "/dl/plugin.zip.sha256":
			_, _ = w.Write([]byte(hexSum + "  plugin.zip\n"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := plugin.NewCatalogClient(tmp)
	client.GitHubAPIBase = srv.URL

	entries, err := client.Search(ctx, "mock", plugin.KindChannel)
	if err != nil || len(entries) != 1 || entries[0].ID != "mock-channel" {
		t.Fatalf("unexpected topic discovery search result: %+v err=%v", entries, err)
	}

	resolved, err := client.Resolve(ctx, "mock-channel")
	if err != nil {
		t.Fatalf("resolve from topic discovery: %v", err)
	}
	defer resolved.Cleanup()

	if resolved.Source != "github:open-bazaar/plugin-mock-channel" {
		t.Fatalf("unexpected bound source: %s", resolved.Source)
	}
	if resolved.ExpectedSHA256 != hexSum {
		t.Fatalf("unexpected expected sha256: got %s want %s", resolved.ExpectedSHA256, hexSum)
	}
	store := plugin.NewPackageStore(tmp, plugin.HostNode, "0.4.0")
	if _, err := store.InspectArchive(ctx, resolved.ArchivePath, resolved.ExpectedSHA256); err != nil {
		t.Fatalf("inspect downloaded archive: %v", err)
	}
}

func TestRuntimeIsolationMemoryLimitDynamicCodeAndIdleZeroCPU(t *testing.T) {
	ctx := context.Background()

	t.Run("sandbox blocks dynamic load and OS/IO/debug globals", func(t *testing.T) {
		zipData, err := plugin.PackArchive(map[string][]byte{
			"plugin.toml": []byte(`
id = "ch-dyn"
name = "Dyn"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`),
			"index.lua": []byte(`
				local M = {}
				function M.connect() return load("return 1+1")() end
				function M.send() return os.execute("echo nope") end
				function M.disconnect() return io == nil and debug == nil and loadfile == nil and dofile == nil end
				return M
			`),
		})
		if err != nil {
			t.Fatal(err)
		}
		arc, err := plugin.InspectArchiveBytes(zipData, plugin.HostNode, "0.4.0", plugin.DefaultArchiveLimits())
		if err != nil {
			t.Fatal(err)
		}
		inst, err := plugin.StartArchiveInstance(ctx, arc, arc.Manifest.Permissions, plugin.PermissionOverrides{}, plugin.InstanceConfig{})
		if err != nil {
			t.Fatal(err)
		}
		defer inst.Stop()

		if _, err := inst.Call(ctx, "connect"); err == nil {
			t.Fatal("expected load() to fail in sandbox")
		}
		if _, err := inst.Call(ctx, "send"); err == nil {
			t.Fatal("expected os.execute to fail in sandbox")
		}
		ok, err := inst.Call(ctx, "disconnect")
		if err != nil || ok != true {
			t.Fatalf("expected io/debug/loadfile/dofile to be nil, got=%v err=%v", ok, err)
		}
	})

	t.Run("memory limit kills runaway instance without impacting sibling instance", func(t *testing.T) {
		leakyZip, _ := plugin.PackArchive(map[string][]byte{
			"plugin.toml": []byte(`
id = "ch-leaky"
name = "Leaky"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`),
			"index.lua": []byte(`
				local retained = {}
				local M = {}
				function M.connect()
					for i = 1, 50000 do
						retained[i] = string.rep("x", 256) .. tostring(i)
					end
					return #retained
				end
				function M.send() end
				function M.disconnect() end
				return M
			`),
		})
		healthyZip, _ := plugin.PackArchive(map[string][]byte{
			"plugin.toml": []byte(`
id = "ch-ok"
name = "OK"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`),
			"index.lua":   []byte(`return { connect = function() return "alive" end, send = function() end, disconnect = function() end }`),
		})
		leakyArc, _ := plugin.InspectArchiveBytes(leakyZip, plugin.HostNode, "0.4.0", plugin.DefaultArchiveLimits())
		healthyArc, _ := plugin.InspectArchiveBytes(healthyZip, plugin.HostNode, "0.4.0", plugin.DefaultArchiveLimits())

		leakyInst, err := plugin.StartArchiveInstance(ctx, leakyArc, leakyArc.Manifest.Permissions, plugin.PermissionOverrides{}, plugin.InstanceConfig{
			MemoryLimit: 1 << 20,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer leakyInst.Stop()

		healthyInst, err := plugin.StartArchiveInstance(ctx, healthyArc, healthyArc.Manifest.Permissions, plugin.PermissionOverrides{}, plugin.InstanceConfig{
			MemoryLimit: 4 << 20,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer healthyInst.Stop()

		_, err = leakyInst.Call(ctx, "connect")
		if !errors.Is(err, plugin.ErrMemoryLimit) {
			t.Fatalf("expected plugin.ErrMemoryLimit, got: %v", err)
		}

		got, err := healthyInst.Call(ctx, "connect")
		if err != nil || got != "alive" {
			t.Fatalf("sibling instance impacted: got=%v err=%v", got, err)
		}
	})

	t.Run("resident long-poll sleeps idle with zero spin and stops cleanly", func(t *testing.T) {
		pollZip, _ := plugin.PackArchive(map[string][]byte{
			"plugin.toml": []byte(`
id = "ch-poll"
name = "Poll"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`),
			"index.lua": []byte(`
				local timers = require("bazaar.timers")
				local task = require("bazaar.task")
				local timer = nil
				local M = {}
				function M.connect(_ctx, _cfg, emit)
					emit({ type = "connected" })
					timer = timers.create(60000)
					task.fork(function() pcall(function() timer:wait() end) end)
					return true
				end
				function M.send() end
				function M.disconnect()
					if timer then timer:cancel() end
				end
				return M
			`),
		})
		arc, _ := plugin.InspectArchiveBytes(pollZip, plugin.HostNode, "0.4.0", plugin.DefaultArchiveLimits())

		var idleCount atomic.Int32
		idleReached := make(chan struct{}, 1)
		inst, err := plugin.StartArchiveInstance(ctx, arc, arc.Manifest.Permissions, plugin.PermissionOverrides{}, plugin.InstanceConfig{
			OnIdle: func() {
				if idleCount.Add(1) == 1 {
					select {
					case idleReached <- struct{}{}:
					default:
					}
				}
			},
		})
		if err != nil {
			t.Fatal(err)
		}

		var gotConnected atomic.Bool
		if _, err := inst.CallWithCallback(ctx, "connect", func(ev any) {
			if m, ok := ev.(map[string]any); ok && m["type"] == "connected" {
				gotConnected.Store(true)
			}
		}, map[string]any{}, map[string]any{}); err != nil {
			t.Fatalf("connect failed: %v", err)
		}
		if !gotConnected.Load() {
			t.Fatal("expected connected emit event")
		}

		select {
		case <-idleReached:
		case <-time.After(2 * time.Second):
			t.Fatal("resident loop did not enter idle sleep")
		}

		stopStart := time.Now()
		if err := inst.Stop(); err != nil {
			t.Fatalf("stop failed: %v", err)
		}
		if elapsed := time.Since(stopStart); elapsed > 2*time.Second {
			t.Fatalf("stop took too long (%v); loop failed to exit promptly", elapsed)
		}
	})

	t.Run("zero global host pollution and policy-gated bazaar.* module loading", func(t *testing.T) {
		// Unknown bazaar.* module must be rejected statically at compile/verify time.
		unknownZip, _ := plugin.PackArchive(map[string][]byte{
			"plugin.toml": []byte(`
id = "ch-unk"
name = "Unk"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`),
			"index.lua":   []byte(`local x = require("bazaar.nonexistent"); return { connect = function() end, send = function() end, disconnect = function() end }`),
		})
		unkArc, err := plugin.InspectArchiveBytes(unknownZip, plugin.HostNode, "0.4.0", plugin.DefaultArchiveLimits())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := plugin.CompileAndVerifyArchive(ctx, unkArc); err == nil || !strings.Contains(err.Error(), "unknown host module") {
			t.Fatalf("expected unknown host module error, got: %v", err)
		}

		// Valid plugin without permissions.network must see _G.host == nil and be denied require("bazaar.http").
		cleanZip, _ := plugin.PackArchive(map[string][]byte{
			"plugin.toml": []byte(`
id = "ch-clean"
name = "Clean"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`),
			"index.lua": []byte(`
				local json = require("bazaar.json")
				local M = {}
				function M.connect()
					local okHttp, httpErr = pcall(require, "bazaar.http")
					return {
						hasGlobalHost = (_G.host ~= nil),
						httpAllowed = okHttp,
						httpErr = tostring(httpErr),
						encoded = json.encode({ ok = true }),
					}
				end
				function M.send() end
				function M.disconnect() end
				return M
			`),
		})
		cleanArc, err := plugin.InspectArchiveBytes(cleanZip, plugin.HostNode, "0.4.0", plugin.DefaultArchiveLimits())
		if err != nil {
			t.Fatal(err)
		}
		inst, err := plugin.StartArchiveInstance(ctx, cleanArc, cleanArc.Manifest.Permissions, plugin.PermissionOverrides{}, plugin.InstanceConfig{})
		if err != nil {
			t.Fatalf("start clean plugin: %v", err)
		}
		defer inst.Stop()

		raw, err := inst.Call(ctx, "connect")
		if err != nil {
			t.Fatalf("connect failed: %v", err)
		}
		res := raw.(map[string]any)
		if res["hasGlobalHost"] != false {
			t.Fatalf("expected _G.host to be nil, got %+v", res)
		}
		if res["httpAllowed"] != false || !strings.Contains(res["httpErr"].(string), "not permitted") {
			t.Fatalf("expected unauthorized bazaar.http require denial, got %+v", res)
		}
		if res["encoded"] != `{"ok":true}` {
			t.Fatalf("unexpected bazaar.json encode result: %+v", res)
		}
	})

	t.Run("top-level infinite loop is interrupted when startup context expires", func(t *testing.T) {
		spinZip, _ := plugin.PackArchive(map[string][]byte{
			"plugin.toml": []byte(`
id = "ch-spin"
name = "Spin"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`),
			"index.lua":   []byte(`while true do end return { connect = function() end, send = function() end, disconnect = function() end }`),
		})
		arc, err := plugin.InspectArchiveBytes(spinZip, plugin.HostNode, "0.4.0", plugin.DefaultArchiveLimits())
		if err != nil {
			t.Fatal(err)
		}
		startCtx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
		defer cancel()
		start := time.Now()
		_, err = plugin.StartArchiveInstance(startCtx, arc, arc.Manifest.Permissions, plugin.PermissionOverrides{}, plugin.InstanceConfig{})
		if err == nil {
			t.Fatal("expected infinite loop top-level load to fail when context expires")
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("StartArchiveInstance blocked for %v after context expired", elapsed)
		}
	})

	t.Run("expired call context skips queued export invocation", func(t *testing.T) {
		qZip, _ := plugin.PackArchive(map[string][]byte{
			"plugin.toml": []byte(`
id = "ch-queued"
name = "Queued"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`),
			"index.lua": []byte(`
				local time = require("bazaar.time")
				local sendCount = 0
				local M = {}
				function M.connect()
					local finish = time.nowMs() + 180
					while time.nowMs() < finish do end
					return sendCount
				end
				function M.send()
					sendCount = sendCount + 1
					return sendCount
				end
				function M.disconnect()
					return sendCount
				end
				return M
			`),
		})
		arc, err := plugin.InspectArchiveBytes(qZip, plugin.HostNode, "0.4.0", plugin.DefaultArchiveLimits())
		if err != nil {
			t.Fatal(err)
		}
		inst, err := plugin.StartArchiveInstance(ctx, arc, arc.Manifest.Permissions, plugin.PermissionOverrides{}, plugin.InstanceConfig{})
		if err != nil {
			t.Fatal(err)
		}
		defer inst.Stop()

		blockDone := make(chan error, 1)
		go func() {
			_, err := inst.Call(ctx, "connect")
			blockDone <- err
		}()
		time.Sleep(25 * time.Millisecond)

		shortCtx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
		defer cancel()
		if _, err := inst.Call(shortCtx, "send"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded for queued send, got: %v", err)
		}
		if err := <-blockDone; err != nil {
			t.Fatalf("blocking connect failed: %v", err)
		}
		cnt, err := inst.Call(ctx, "disconnect")
		if err != nil {
			t.Fatalf("disconnect failed: %v", err)
		}
		if cnt != int64(0) {
			t.Fatalf("expected expired queued send() to be skipped (count=0), got %v", cnt)
		}
	})
}

func TestManifestIPv6LiteralsAndConcurrentStoreInstalls(t *testing.T) {
	ctx := context.Background()

	raw := []byte(`
id = "ch-ipv6"
name = "IPv6 Channel"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
network = ["::1", "2001:db8::1"]
private_hosts = ["::1"]
`)
	if _, err := plugin.ParseManifest(raw, plugin.HostNode, "0.4.0"); err != nil {
		t.Fatalf("expected IPv6 literal manifest to pass validation, got: %v", err)
	}

	home := t.TempDir()
	zips := t.TempDir()
	const count = 8
	paths := make([]string, count)
	for i := range count {
		id := fmt.Sprintf("ch-conc-%d", i)
		z, err := plugin.PackArchive(map[string][]byte{
			"plugin.toml": []byte(fmt.Sprintf("id = %q\nname = \"C\"\nkind = \"channel\"\nversion = \"0.4.0\"\napi_version = 1\nmin_host_version = \"0.4.0\"\nmain = \"index.lua\"\n", id)),
			"index.lua":   []byte(`return { connect = function() end, send = function() end, disconnect = function() end }`),
		})
		if err != nil {
			t.Fatal(err)
		}
		p := filepath.Join(zips, id+".zip")
		if err := os.WriteFile(p, z, 0o600); err != nil {
			t.Fatal(err)
		}
		paths[i] = p
	}

	errCh := make(chan error, count)
	var wg sync.WaitGroup
	for i := range count {
		wg.Go(func() {
			st := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0")
			_, err := st.Install(ctx, plugin.InstallOptions{
				ArchivePath: paths[i],
				Source:      "local:" + paths[i],
			})
			if err != nil {
				errCh <- err
			}
		})
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent install failed: %v", err)
	}

	list, err := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0").List()
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != count {
		t.Fatalf("expected all %d concurrent installs in receipts.json, got %d", count, len(list))
	}
}

func TestCodexRound4CatalogAssetNameAndDigestReset(t *testing.T) {
	ctx := context.Background()

	defaultZip, err := plugin.PackArchive(map[string][]byte{
		"plugin.toml": []byte(`
id = "multi-asset-ch"
name = "Default"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`),
		"index.lua":   []byte(`return { connect = function() end, send = function() end, disconnect = function() end }`),
	})
	if err != nil {
		t.Fatal(err)
	}
	customZipV1, err := plugin.PackArchive(map[string][]byte{
		"plugin.toml": []byte(`
id = "multi-asset-ch"
name = "Custom V1"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`),
		"index.lua":   []byte(`return { connect = function() end, send = function() return { status = "sent" } end, disconnect = function() end }`),
	})
	if err != nil {
		t.Fatal(err)
	}
	customZipV2, err := plugin.PackArchive(map[string][]byte{
		"plugin.toml": []byte(`
id = "multi-asset-ch"
name = "Custom V2"
kind = "channel"
version = "0.4.1"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`),
		"index.lua":   []byte(`return { connect = function() end, send = function() return { status = "sent", ids = { "v2" } } end, disconnect = function() end }`),
	})
	if err != nil {
		t.Fatal(err)
	}

	shaHex := func(b []byte) string {
		s := sha256.Sum256(b)
		return hex.EncodeToString(s[:])
	}
	defaultSHA := shaHex(defaultZip)
	var serveV2 atomic.Bool

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		customBytes := customZipV1
		if serveV2.Load() {
			customBytes = customZipV2
		}
		customSHA := shaHex(customBytes)

		switch r.URL.Path {
		case "/repos/open-bazaar/plugin-multi/releases":
			_ = json.NewEncoder(w).Encode([]map[string]any{{
				"id":       4001,
				"tag_name": "v0.4.0",
				"assets": []map[string]any{
					{
						"id":                   5001,
						"name":                 "plugin.zip",
						"browser_download_url": srv.URL + "/download/plugin.zip",
						"digest":               "sha256:" + defaultSHA,
					},
					{
						"id":                   5002,
						"name":                 "custom-variant.zip",
						"browser_download_url": srv.URL + "/download/custom-variant.zip",
					},
					{
						"id":                   5003,
						"name":                 "custom-variant.zip.sha256",
						"browser_download_url": srv.URL + "/download/custom-variant.zip.sha256",
					},
				},
			}})
		case "/download/plugin.zip":
			_, _ = w.Write(defaultZip)
		case "/download/custom-variant.zip":
			_, _ = w.Write(customBytes)
		case "/download/custom-variant.zip.sha256":
			_, _ = fmt.Fprintf(w, "%s  custom-variant.zip\n", customSHA)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	home := t.TempDir()
	store := plugin.NewPackageStore(home, plugin.HostNode, "0.4.0")
	cat := plugin.NewCatalogClient(store.StagingDir())
	cat.GitHubAPIBase = srv.URL

	res1, err := cat.ResolveWithAsset(ctx, "open-bazaar/plugin-multi", "custom-variant.zip")
	if err != nil {
		t.Fatalf("ResolveWithAsset failed: %v", err)
	}
	defer res1.Cleanup()
	if res1.AssetName != "custom-variant.zip" {
		t.Fatalf("expected AssetName=custom-variant.zip, got %q", res1.AssetName)
	}
	if res1.ExpectedSHA256 != shaHex(customZipV1) {
		t.Fatalf("expected custom-variant.zip sidecar sha256 %s, got %s", shaHex(customZipV1), res1.ExpectedSHA256)
	}

	inst1, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath:    res1.ArchivePath,
		Source:         res1.Source,
		AssetName:      res1.AssetName,
		ExpectedSHA256: res1.ExpectedSHA256,
	})
	if err != nil {
		t.Fatalf("Install v1 failed: %v", err)
	}
	if inst1.Receipt.AssetName != "custom-variant.zip" || inst1.Receipt.Name != "Custom V1" {
		t.Fatalf("unexpected v1 receipt: %+v", inst1.Receipt)
	}

	serveV2.Store(true)
	res2, err := cat.ResolveWithAsset(ctx, inst1.Receipt.Source, inst1.Receipt.AssetName)
	if err != nil {
		t.Fatalf("ResolveWithAsset(update) failed: %v", err)
	}
	defer res2.Cleanup()

	inst2, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath:    res2.ArchivePath,
		Source:         res2.Source,
		AssetName:      res2.AssetName,
		ExpectedID:     inst1.Receipt.ID,
		ExpectedSHA256: res2.ExpectedSHA256,
	})
	if err != nil {
		t.Fatalf("Install v2 update failed: %v", err)
	}
	if inst2.Receipt.Version != "0.4.1" || inst2.Receipt.Name != "Custom V2" || inst2.Receipt.AssetName != "custom-variant.zip" {
		t.Fatalf("update selected wrong asset or lost AssetName: %+v", inst2.Receipt)
	}
}

func TestPermissionsEnvApprovalAndWriteOnlySecrets(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store := plugin.NewPackageStore(tmp, plugin.HostNode, "0.4.0")

	baseManifest := `
id = "ch-env"
name = "Env Channel"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
network = ["api.example.com"]
[config_schema]
type = "object"
[config_schema.properties.token]
type = "string"
write_only = true
[config_schema.properties.appSecret]
type = "string"
write_only = true
`
	envManifest := `
id = "ch-env"
name = "Env Channel"
kind = "channel"
version = "0.4.1"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
network = ["api.example.com"]
env = true
[config_schema]
type = "object"
[config_schema.properties.token]
type = "string"
write_only = true
[config_schema.properties.appSecret]
type = "string"
write_only = true
`
	luaSrc := []byte(`return { connect = function() end, send = function() end, disconnect = function() end }`)

	mBase, err := plugin.ParseManifest([]byte(baseManifest), plugin.HostNode, "0.4.0")
	if err != nil {
		t.Fatalf("parse base manifest: %v", err)
	}
	mEnv, err := plugin.ParseManifest([]byte(envManifest), plugin.HostNode, "0.4.0")
	if err != nil {
		t.Fatalf("parse env manifest: %v", err)
	}
	if mBase.Permissions.ApprovalHash() == mEnv.Permissions.ApprovalHash() {
		t.Fatal("permissions.env=true must change ApprovalHash")
	}
	diff := plugin.AddedPermissions(mBase.Permissions, mEnv.Permissions)
	if diff.IsEmpty() || !diff.Env {
		t.Fatalf("expected AddedPermissions.Env=true, got %+v", diff)
	}
	if !strings.Contains(strings.Join(diff.Lines(), "\n"), "env:") {
		t.Fatalf("expected diff lines to mention env, got %v", diff.Lines())
	}
	if !strings.Contains(mEnv.Permissions.Summary(), "env") {
		t.Fatalf("expected Summary to mention env, got %q", mEnv.Permissions.Summary())
	}

	t.Setenv("TEST_BCN_TOKEN", "secret-from-env-token")
	t.Setenv("TEST_BCN_APP_SECRET", "secret-from-env-app")

	// Install v1 WITHOUT permissions.env approved.
	v1Zip := writeZip(t, tmp, "ch-env-v1.zip", map[string][]byte{
		"plugin.toml": []byte(baseManifest),
		"index.lua":   luaSrc,
	})
	insp1, err := store.InspectArchive(ctx, v1Zip, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: v1Zip,
		Source:      "github:open-bazaar/plugin-ch-env",
		ApproveHash: insp1.ApprovalHash,
	}); err != nil {
		t.Fatalf("install v1: %v", err)
	}

	// Literal values (including snake_case alias for camelCase writeOnly field) always extract,
	// while env references MUST fail closed when permissions.env is not approved.
	gotUnapproved := plugin.ExtractWriteOnlySecrets(store, "ch-env", map[string]any{
		"tokenEnv":       "TEST_BCN_TOKEN",
		"app_secret_env": "TEST_BCN_APP_SECRET",
	})
	if len(gotUnapproved) != 0 {
		t.Fatalf("expected fail-closed empty secrets when permissions.env is not approved, got %v", gotUnapproved)
	}
	gotLiteral := plugin.ExtractWriteOnlySecrets(store, "ch-env", map[string]any{
		"token":      "literal-tok",
		"app_secret": "literal-snake-secret",
	})
	if gotLiteral["token"] != "literal-tok" || gotLiteral["appSecret"] != "literal-snake-secret" {
		t.Fatalf("unexpected literal secret extraction: %v", gotLiteral)
	}

	// Upgrade to v2 WITH permissions.env=true; must require approval first.
	v2Zip := writeZip(t, tmp, "ch-env-v2.zip", map[string][]byte{
		"plugin.toml": []byte(envManifest),
		"index.lua":   luaSrc,
	})
	if _, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: v2Zip,
		Source:      "github:open-bazaar/plugin-ch-env",
	}); !errors.Is(err, plugin.ErrApprovalRequired) {
		t.Fatalf("expected ErrApprovalRequired for permissions.env expansion, got %v", err)
	}
	insp2, err := store.InspectArchive(ctx, v2Zip, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: v2Zip,
		Source:      "github:open-bazaar/plugin-ch-env",
		ApproveHash: insp2.ApprovalHash,
	}); err != nil {
		t.Fatalf("install v2 with env approval: %v", err)
	}

	// Now both field+"Env" and snake(field)+"_env" resolve via os.Getenv.
	gotApproved := plugin.ExtractWriteOnlySecrets(store, "ch-env", map[string]any{
		"tokenEnv":       "TEST_BCN_TOKEN",
		"app_secret_env": "TEST_BCN_APP_SECRET",
	})
	if gotApproved["token"] != "secret-from-env-token" || gotApproved["appSecret"] != "secret-from-env-app" {
		t.Fatalf("expected env-resolved secrets after approval, got %v", gotApproved)
	}
}

func TestApproveStagedUpdatePreservesDisabledState(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	store := plugin.NewPackageStore(tmp, plugin.HostNode, "0.4.0")

	v1Zip := writeZip(t, tmp, "ch-dis-v1.zip", map[string][]byte{
		"plugin.toml": []byte(`
id = "ch-dis"
name = "Dis"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
network = ["api.example.com"]
`),
		"index.lua":   []byte(`return { connect = function() end, send = function() end, disconnect = function() end }`),
	})
	insp1, err := store.InspectArchive(ctx, v1Zip, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: v1Zip,
		Source:      "github:open-bazaar/plugin-ch-dis",
		ApproveHash: insp1.ApprovalHash,
	}); err != nil {
		t.Fatalf("install v1: %v", err)
	}
	if err := store.SetEnabled("ch-dis", false); err != nil {
		t.Fatalf("SetEnabled(false): %v", err)
	}

	v2Zip := writeZip(t, tmp, "ch-dis-v2.zip", map[string][]byte{
		"plugin.toml": []byte(`
id = "ch-dis"
name = "Dis"
kind = "channel"
version = "0.4.1"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
network = ["api.example.com", "extra.example.com"]
`),
		"index.lua":   []byte(`return { connect = function() end, send = function() end, disconnect = function() end }`),
	})
	insp2, err := store.InspectArchive(ctx, v2Zip, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: v2Zip,
		Source:      "github:open-bazaar/plugin-ch-dis",
		PendingOnly: true,
	}); err != nil {
		t.Fatalf("stage pending v2: %v", err)
	}
	approved, err := store.Approve(ctx, "ch-dis", insp2.ApprovalHash, nil)
	if err != nil {
		t.Fatalf("Approve staged v2: %v", err)
	}
	if approved.Enabled {
		t.Fatal("expected staged update approval to preserve Enabled=false")
	}
}

func TestCallContextCancellationAbortsAsyncAndCPUBoundExports(t *testing.T) {
	ctx := context.Background()

	t.Run("cancelling async export aborts follow-up work without killing instance", func(t *testing.T) {
		tmp := t.TempDir()
		store := plugin.NewPackageStore(tmp, plugin.HostNode, "0.4.0")
		var sideEffectHit atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			sideEffectHit.Store(true)
			_, _ = w.Write([]byte("ok"))
		}))
		defer srv.Close()

		zipPath := writeZip(t, tmp, "ch-cancel-async.zip", map[string][]byte{
			"plugin.toml": []byte(`
id = "ch-cancel-async"
name = "CancelAsync"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
[permissions]
network = ["127.0.0.1"]
`),
			"index.lua": []byte(`
				local timers = require("bazaar.timers")
				local http = require("bazaar.http")
				return {
					connect = function() end,
					send = function(url)
						timers.sleep(300)
						http.request({ method = "POST", url = url, body = "should-not-send" })
						return "sent"
					end,
					disconnect = function() return "alive" end,
				}
			`),
		})
		insp, err := store.InspectArchive(ctx, zipPath, "")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.Install(ctx, plugin.InstallOptions{ArchivePath: zipPath, ApproveHash: insp.ApprovalHash}); err != nil {
			t.Fatal(err)
		}
		if err := store.SetOverrides("ch-cancel-async", plugin.PermissionOverrides{PrivateHosts: []string{"127.0.0.1"}}); err != nil {
			t.Fatal(err)
		}
		inst, err := plugin.StartInstance(ctx, store, "ch-cancel-async", plugin.InstanceConfig{InstanceID: "c1"})
		if err != nil {
			t.Fatal(err)
		}
		defer inst.Stop()

		callCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		if _, err := inst.Call(callCtx, "send", srv.URL); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded, got %v", err)
		}
		// Wait past the original 300ms sleep to verify the cancelled coroutine never executed the HTTP send.
		time.Sleep(400 * time.Millisecond)
		if sideEffectHit.Load() {
			t.Fatal("cancelled send export still executed HTTP request after timeout")
		}
		// Instance must still be alive for sibling exports.
		got, err := inst.Call(ctx, "disconnect")
		if err != nil || got != "alive" {
			t.Fatalf("expected resident instance to stay alive after cooperative call cancel, got val=%v err=%v", got, err)
		}
	})

	t.Run("cancelling CPU-bound export terminates wedged instance", func(t *testing.T) {
		tmp := t.TempDir()
		store := plugin.NewPackageStore(tmp, plugin.HostNode, "0.4.0")
		zipPath := writeZip(t, tmp, "ch-cancel-cpu.zip", map[string][]byte{
			"plugin.toml": []byte(`
id = "ch-cancel-cpu"
name = "CancelCPU"
kind = "channel"
version = "0.4.0"
api_version = 1
min_host_version = "0.4.0"
main = "index.lua"
`),
			"index.lua": []byte(`
				return {
					connect = function() end,
					send = function()
						while true do end
					end,
					disconnect = function() end,
				}
			`),
		})
		insp, err := store.InspectArchive(ctx, zipPath, "")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.Install(ctx, plugin.InstallOptions{ArchivePath: zipPath, ApproveHash: insp.ApprovalHash}); err != nil {
			t.Fatal(err)
		}
		inst, err := plugin.StartInstance(ctx, store, "ch-cancel-cpu", plugin.InstanceConfig{InstanceID: "c2"})
		if err != nil {
			t.Fatal(err)
		}
		defer inst.Stop()

		callCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		if _, err := inst.Call(callCtx, "send"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded for CPU-bound loop, got %v", err)
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("CPU-bound call cancellation took too long: %v", elapsed)
		}
		if _, err := inst.Call(ctx, "disconnect"); !errors.Is(err, plugin.ErrInstanceClosed) {
			t.Fatalf("expected wedged instance to be terminated (ErrInstanceClosed), got %v", err)
		}
	})
}

func TestSpaceNetPluginActorRuntime(t *testing.T) {
	ctx := context.Background()

	mkArc := func(id string) *plugin.Archive {
		t.Helper()
		raw, err := plugin.PackArchive(map[string][]byte{
			"plugin.toml": []byte(fmt.Sprintf("id = %q\nname = %q\nkind = \"channel\"\nversion = \"0.4.0\"\napi_version = 1\nmin_host_version = \"0.4.0\"\nmain = \"index.lua\"\n", id, id)),
			"index.lua": []byte(`
				local M = {}
				function M.connect()
					local okCore = pcall(require, "spacenet.core")
					local okSkynet = pcall(require, "skynet")
					return { okCore = okCore, okSkynet = okSkynet }
				end
				function M.send(x) return x end
				function M.disconnect() return "bye" end
				return M
			`),
		})
		if err != nil {
			t.Fatal(err)
		}
		arc, err := plugin.InspectArchiveBytes(raw, plugin.HostNode, "0.4.0", plugin.DefaultArchiveLimits())
		if err != nil {
			t.Fatal(err)
		}
		return arc
	}

	t.Run("requires SpaceNetContrib on custom nodes", func(t *testing.T) {
		bare, err := spacenet.New(spacenet.WithDisableOSFS())
		if err != nil {
			t.Fatalf("spacenet.New: %v", err)
		}
		defer bare.Close()

		arc := mkArc("ch-bare")
		_, err = plugin.StartArchiveInstance(ctx, arc, arc.Manifest.Permissions, plugin.PermissionOverrides{}, plugin.InstanceConfig{
			SpaceNet: bare,
		})
		if err == nil || !strings.Contains(err.Error(), "SpaceNetContrib") {
			t.Fatalf("expected SpaceNetContrib error on bare node, got: %v", err)
		}
	})

	t.Run("shared SpaceNet node schedules isolated plugin actors and tears down on Node.Close", func(t *testing.T) {
		snNode, err := plugin.NewSpaceNetNode(2)
		if err != nil {
			t.Fatalf("NewSpaceNetNode: %v", err)
		}
		defer snNode.Close()

		arc1 := mkArc("ch-sn-1")
		arc2 := mkArc("ch-sn-2")

		inst1, err := plugin.StartArchiveInstance(ctx, arc1, arc1.Manifest.Permissions, plugin.PermissionOverrides{}, plugin.InstanceConfig{
			InstanceID: "sn-1",
			SpaceNet:   snNode,
		})
		if err != nil {
			t.Fatalf("start inst1: %v", err)
		}
		defer inst1.Stop()

		inst2, err := plugin.StartArchiveInstance(ctx, arc2, arc2.Manifest.Permissions, plugin.PermissionOverrides{}, plugin.InstanceConfig{
			InstanceID: "sn-2",
			SpaceNet:   snNode,
		})
		if err != nil {
			t.Fatalf("start inst2: %v", err)
		}
		defer inst2.Stop()

		if inst1.Handle() == 0 || inst2.Handle() == 0 || inst1.Handle() == inst2.Handle() {
			t.Fatalf("expected distinct non-zero SpaceNet handles, got h1=%x h2=%x", inst1.Handle(), inst2.Handle())
		}
		if got := snNode.Runtime().ActiveActors(); got != 2 {
			t.Fatalf("expected 2 active actors on shared node, got %d", got)
		}
		memInfo := snNode.Runtime().MemoryInfo()
		if memInfo[inst1.Handle()] <= 0 || memInfo[inst2.Handle()] <= 0 {
			t.Fatalf("expected positive Arena memory accounting in SpaceNet MemoryInfo, got %+v", memInfo)
		}

		// Verify sandboxed plugin VM has zero access to snlua / spacenet.core.
		raw, err := inst1.Call(ctx, "connect")
		if err != nil {
			t.Fatalf("inst1 connect: %v", err)
		}
		res := raw.(map[string]any)
		if res["okCore"] != false || res["okSkynet"] != false {
			t.Fatalf("sandboxed plugin must not access spacenet.core or skynet, got %+v", res)
		}

		// Stopping inst1 must retire only inst1 while inst2 remains healthy.
		if err := inst1.Stop(); err != nil {
			t.Fatalf("inst1.Stop: %v", err)
		}
		deadline := time.Now().Add(time.Second)
		for snNode.Runtime().ActiveActors() != 1 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		if got := snNode.Runtime().ActiveActors(); got != 1 {
			t.Fatalf("expected 1 active actor after inst1.Stop, got %d", got)
		}
		echo, err := inst2.Call(ctx, "send", "still-alive")
		if err != nil || echo != "still-alive" {
			t.Fatalf("inst2 broken after sibling stop: val=%v err=%v", echo, err)
		}

		// Closing the SpaceNet node must cleanly tear down inst2 without deadlock.
		if err := snNode.Close(); err != nil {
			t.Fatalf("snNode.Close: %v", err)
		}
		if _, err := inst2.Call(ctx, "send", "after-close"); !errors.Is(err, plugin.ErrInstanceClosed) {
			t.Fatalf("expected ErrInstanceClosed after Node.Close, got %v", err)
		}
		if err := inst2.Stop(); err != nil {
			t.Fatalf("idempotent inst2.Stop after Node.Close failed: %v", err)
		}
	})
}
