package main

import (
	"archive/zip"
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

func buildLocalOutdatedZip(t *testing.T, id, version string) string {
	t.Helper()
	zipPath := filepath.Join(t.TempDir(), id+"-"+version+".zip")
	f, err := os.Create(zipPath)
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(f)
	w1, _ := zw.Create("plugin.toml")
	_, _ = w1.Write([]byte("id = \"" + id + "\"\nname = \"Demo\"\nkind = \"bridge\"\nversion = \"" + version + "\"\napi_version = 1\nmin_host_version = \"" + HostVersion + "\"\nmain = \"index.lua\"\n"))
	w2, _ := zw.Create("index.lua")
	_, _ = w2.Write([]byte(`return { start = function() end, stop = function() end }`))
	_ = zw.Close()
	_ = f.Close()
	return zipPath
}

func TestPluginOutdatedLocalPlugin(t *testing.T) {
	ctx := context.Background()
	zipPath := buildLocalOutdatedZip(t, "br-local", "0.4.0")

	home := t.TempDir()
	store := plugin.NewPackageStore(home, plugin.HostNode, HostVersion)
	if _, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: zipPath,
		Source:      "local:" + zipPath,
		Approver:    func(plugin.ApprovalPrompt) (bool, error) { return true, nil },
	}); err != nil {
		t.Fatal(err)
	}

	var out, errOut bytes.Buffer
	cmd := NewRootCmd(CLIEnv{
		In:     strings.NewReader(""),
		Out:    &out,
		ErrOut: &errOut,
		IsTTY:  func() bool { return false },
	})
	cmd.SetArgs([]string{"--home", home, "plugin", "outdated"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("plugin outdated (local) failed: %v (stderr=%s)", err, errOut.String())
	}
	if strings.Contains(out.String(), "up to date") || !strings.Contains(out.String(), "Could not determine update status") {
		t.Fatalf("expected unknown plugin summary rather than up-to-date claim, got:\n%s", out.String())
	}
}
