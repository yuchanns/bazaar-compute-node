package main

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

func runCLI(home string, stdin string, isTTY bool, args ...string) (string, string, error) {
	var outBuf, errBuf bytes.Buffer
	env := CLIEnv{
		In:     strings.NewReader(stdin),
		Out:    &outBuf,
		ErrOut: &errBuf,
		IsTTY:  func() bool { return isTTY },
	}
	cmd := NewRootCmd(env)
	fullArgs := append([]string{"--home", home}, args...)
	cmd.SetArgs(fullArgs)
	err := cmd.Execute()
	return outBuf.String(), errBuf.String(), err
}

func makeCLIPluginZip(t *testing.T, dir, name, manifest, code string) string {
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
	return p
}

func TestCLIHeadlessPermissionApprovalFlow(t *testing.T) {
	home := t.TempDir()
	work := t.TempDir()

	v1 := makeCLIPluginZip(t, work, "demo-v1.zip",
		"id = \"ch-cli\"\nname = \"CLI Channel\"\nkind = \"channel\"\nversion = \"0.4.0\"\napi_version = 1\nmin_host_version = \""+HostVersion+"\"\nmain = \"index.lua\"\n[permissions]\nnetwork = [\"api.cli.example\"]\nenv = true\n",
		`return { connect = function() end, send = function() end, disconnect = function() end }`,
	)
	v2Same := makeCLIPluginZip(t, work, "demo-v2.zip",
		"id = \"ch-cli\"\nname = \"CLI Channel\"\nkind = \"channel\"\nversion = \"0.4.1\"\napi_version = 1\nmin_host_version = \""+HostVersion+"\"\nmain = \"index.lua\"\n[permissions]\nnetwork = [\"api.cli.example\"]\nenv = true\n",
		`return { connect = function() end, send = function() end, disconnect = function() end }`,
	)
	v3Expand := makeCLIPluginZip(t, work, "demo-v3.zip",
		"id = \"ch-cli\"\nname = \"CLI Channel\"\nkind = \"channel\"\nversion = \"0.4.2\"\napi_version = 1\nmin_host_version = \""+HostVersion+"\"\nmain = \"index.lua\"\n[permissions]\nnetwork = [\"api.cli.example\", \"extra.cli.example\"]\nenv = true\n",
		`return { connect = function() end, send = function() end, disconnect = function() end }`,
	)

	// 1. Pre-install inspect --dry-run outputs permission card (including env permission) and approval hash without installing.
	out, _, err := runCLI(home, "", false, "plugin", "inspect", "--dry-run", v1)
	if err != nil {
		t.Fatalf("inspect --dry-run failed: %v", err)
	}
	if !strings.Contains(out, "api.cli.example") || !strings.Contains(out, "env:") || !strings.Contains(out, "Approval Hash:") {
		t.Fatalf("unexpected inspect output:\n%s", out)
	}
	var approvalHash string
	for line := range strings.SplitSeq(out, "\n") {
		if strings.Contains(line, "Approval Hash:") {
			approvalHash = strings.TrimSpace(strings.SplitN(line, "Approval Hash:", 2)[1])
		}
	}
	if len(approvalHash) != 64 {
		t.Fatalf("failed to parse approval hash from inspect output: %q", approvalHash)
	}

	// 2. Non-TTY install WITHOUT --approve-hash MUST fail closed.
	_, errOut, err := runCLI(home, "", false, "plugin", "install", v1)
	if !errors.Is(err, plugin.ErrApprovalRequired) {
		t.Fatalf("expected ErrApprovalRequired in non-TTY, got %v (stderr=%s)", err, errOut)
	}

	// 3. Non-TTY install WITH wrong --approve-hash MUST fail.
	_, _, err = runCLI(home, "", false, "plugin", "install", "--approve-hash=deadbeef", v1)
	if !errors.Is(err, plugin.ErrApprovalHashMismatch) {
		t.Fatalf("expected ErrApprovalHashMismatch, got %v", err)
	}

	// 4. Non-TTY install WITH exact --approve-hash succeeds!
	stablePath := filepath.Join(work, "plugin.zip")
	v1Bytes, _ := os.ReadFile(v1)
	_ = os.WriteFile(stablePath, v1Bytes, 0o600)

	out, _, err = runCLI(home, "", false, "plugin", "install", "--approve-hash="+approvalHash, stablePath)
	if err != nil {
		t.Fatalf("install with --approve-hash failed: %v", err)
	}
	if !strings.Contains(out, "Installed ch-cli@0.4.0") {
		t.Fatalf("unexpected install output: %s", out)
	}

	// 5. Same-permission update in non-TTY works smoothly without requiring --approve-hash.
	v2Bytes, _ := os.ReadFile(v2Same)
	_ = os.WriteFile(stablePath, v2Bytes, 0o600)
	out, _, err = runCLI(home, "", false, "plugin", "update", "ch-cli")
	if err != nil {
		t.Fatalf("same-perm update failed: %v", err)
	}
	if !strings.Contains(out, "permissions unchanged") {
		t.Fatalf("expected permissions unchanged note, got: %s", out)
	}

	// 6. Expanded-permission update in non-TTY prints + diff and fails closed; TTY "y" approves it!
	v3Bytes, _ := os.ReadFile(v3Expand)
	_ = os.WriteFile(stablePath, v3Bytes, 0o600)
	out, _, err = runCLI(home, "", false, "plugin", "update", "ch-cli")
	if !errors.Is(err, plugin.ErrApprovalRequired) {
		t.Fatalf("expected ErrApprovalRequired on non-TTY permission expansion, got %v", err)
	}
	if !strings.Contains(out, "+ network: extra.cli.example") {
		t.Fatalf("expected added permission diff in output:\n%s", out)
	}

	// Approve interactively on a simulated TTY.
	out, _, err = runCLI(home, "y\n", true, "plugin", "update", "ch-cli")
	if err != nil {
		t.Fatalf("TTY update approval failed: %v", err)
	}
	if !strings.Contains(out, "expanded permissions approved") {
		t.Fatalf("unexpected TTY update output: %s", out)
	}

	// 7. Pending install + list + approve flow.
	pendingZip := makeCLIPluginZip(t, work, "pending.zip",
		"id = \"ch-pend\"\nname = \"Pending\"\nkind = \"channel\"\nversion = \"0.4.0\"\napi_version = 1\nmin_host_version = \""+HostVersion+"\"\nmain = \"index.lua\"\n[permissions]\nnetwork = [\"api.pend.example\"]\n",
		`return { connect = function() end, send = function() end, disconnect = function() end }`,
	)
	if _, _, err := runCLI(home, "", false, "plugin", "install", "--pending", pendingZip); err != nil {
		t.Fatalf("pending install failed: %v", err)
	}
	listOut, _, err := runCLI(home, "", false, "plugin", "list")
	if err != nil {
		t.Fatalf("plugin list failed: %v", err)
	}
	if !strings.Contains(listOut, "ch-pend") || !strings.Contains(listOut, "pending approval") {
		t.Fatalf("expected pending approval in list output:\n%s", listOut)
	}
	out, _, err = runCLI(home, "y\n", true, "plugin", "approve", "ch-pend")
	if err != nil {
		t.Fatalf("plugin approve failed: %v", err)
	}
	if !strings.Contains(out, "Approved and enabled ch-pend@0.4.0") {
		t.Fatalf("unexpected approve output: %s", out)
	}

	// 8. Updating ch-cli with an archive naming a different zero-permission plugin must fail BEFORE mutating the store.
	wrongIDZip := makeCLIPluginZip(t, work, "other.zip",
		"id = \"ch-other\"\nname = \"Other\"\nkind = \"channel\"\nversion = \"0.4.0\"\napi_version = 1\nmin_host_version = \""+HostVersion+"\"\nmain = \"index.lua\"\n",
		`return { connect = function() end, send = function() end, disconnect = function() end }`,
	)
	if _, _, err := runCLI(home, "", false, "plugin", "update", "ch-cli", wrongIDZip); err == nil || !strings.Contains(err.Error(), "does not match requested plugin") {
		t.Fatalf("expected mismatched plugin id error, got %v", err)
	}
	store := plugin.NewPackageStore(home, plugin.HostNode, HostVersion)
	if _, exists, _ := store.Get("ch-other"); exists {
		t.Fatal("mismatched plugin ch-other was unexpectedly installed during failed update!")
	}

	// 9. Direct URL install preserves query string for subsequent `bcn plugin update <id>`.
	var currentBytes []byte
	urlV1, _ := plugin.PackArchive(map[string][]byte{
		"plugin.toml": []byte("id = \"ch-url\"\nname = \"URL\"\nkind = \"channel\"\nversion = \"0.4.0\"\napi_version = 1\nmin_host_version = \"" + HostVersion + "\"\nmain = \"index.lua\"\n"),
		"index.lua":   []byte(`return { connect = function() end, send = function() end, disconnect = function() end }`),
	})
	urlV2, _ := plugin.PackArchive(map[string][]byte{
		"plugin.toml": []byte("id = \"ch-url\"\nname = \"URL\"\nkind = \"channel\"\nversion = \"0.4.1\"\napi_version = 1\nmin_host_version = \"" + HostVersion + "\"\nmain = \"index.lua\"\n"),
		"index.lua":   []byte(`return { connect = function() end, send = function() end, disconnect = function() end }`),
	})
	currentBytes = urlV1
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("token") != "secret-q" {
			http.Error(w, "missing query token", http.StatusForbidden)
			return
		}
		_, _ = w.Write(currentBytes)
	}))
	defer srv.Close()

	dlURL := srv.URL + "/plugin.zip?token=secret-q"
	if _, _, err := runCLI(home, "", false, "plugin", "install", dlURL); err != nil {
		t.Fatalf("URL install with query string failed: %v", err)
	}
	currentBytes = urlV2
	out, _, err = runCLI(home, "", false, "plugin", "update", "ch-url")
	if err != nil {
		t.Fatalf("URL update failed to preserve query string: %v", err)
	}
	if !strings.Contains(out, "Updated ch-url -> 0.4.1") {
		t.Fatalf("unexpected URL update output: %s", out)
	}
}
