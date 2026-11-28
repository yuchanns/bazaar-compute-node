package main

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
)

func buildOutdatedZip(t *testing.T, id, version string) (string, []byte, string) {
	t.Helper()
	zipPath := filepath.Join(t.TempDir(), id+"-"+version+".zip")
	f, err := os.Create(zipPath)
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(f)
	w1, _ := zw.Create("plugin.toml")
	_, _ = w1.Write([]byte("id = \"" + id + "\"\nname = \"Demo\"\nkind = \"bridge\"\nversion = \"" + version + "\"\napi_version = 1\nmin_host_version = \"0.4.0\"\nmain = \"index.lua\"\n"))
	w2, _ := zw.Create("index.lua")
	_, _ = w2.Write([]byte(`return { start = function() end, stop = function() end }`))
	_ = zw.Close()
	_ = f.Close()
	raw, err := os.ReadFile(zipPath)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	return zipPath, raw, hex.EncodeToString(sum[:])
}

func TestPluginOutdatedCLI(t *testing.T) {
	ctx := context.Background()
	zipV0, _, _ := buildOutdatedZip(t, "br-demo", "0.4.0")
	zipV3, zipV3Bytes, zipV3SHA := buildOutdatedZip(t, "br-demo", "0.4.3")
	zipLocal, _, _ := buildOutdatedZip(t, "br-local", "0.4.0")

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/open-bazaar/plugin-demo/releases":
			_ = json.NewEncoder(w).Encode([]map[string]any{{
				"id": 10, "tag_name": "v0.4.3", "draft": false, "prerelease": false,
				"assets": []map[string]any{
					{"id": 20, "name": "plugin.zip", "browser_download_url": srv.URL + "/dl/demo-0.4.3.zip", "digest": "sha256:" + zipV3SHA},
				},
			}})
		case "/search/repositories":
			q := r.URL.Query().Get("q")
			if !strings.Contains(q, "topic:custom-org-plugin") {
				http.Error(w, "expected custom-org-plugin topic, got "+q, http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"total_count": 1,
				"items": []map[string]any{
					{"id": 1, "full_name": "open-bazaar/plugin-demo", "owner": map[string]any{"login": "open-bazaar"}},
				},
			})
		case "/dl/demo-0.4.3.zip":
			_, _ = w.Write(zipV3Bytes)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	home := t.TempDir()
	store := plugin.NewPackageStore(home, plugin.HostNode, HostVersion)
	if _, err := store.Install(ctx, plugin.InstallOptions{
		ArchivePath: zipV0,
		Source:      "github:open-bazaar/plugin-demo",
		Approver:    func(plugin.ApprovalPrompt) (bool, error) { return true, nil },
	}); err != nil {
		t.Fatal(err)
	}

	var out, errOut bytes.Buffer
	cmd := NewRootCmd(CLIEnv{
		In:            strings.NewReader(""),
		Out:           &out,
		ErrOut:        &errOut,
		IsTTY:         func() bool { return false },
		GitHubAPIBase: srv.URL,
	})
	cmd.SetArgs([]string{"--home", home, "plugin", "outdated"})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("plugin outdated failed: %v (stderr=%s)", err, errOut.String())
	}
	got := out.String()
	for _, want := range []string{"br-demo", "0.4.0", "0.4.3", "update_available", "bcn plugin update <id>"} {
		if !strings.Contains(got, want) {
			t.Fatalf("expected %q in output:\n%s", want, got)
		}
	}

	homeUnknown := t.TempDir()
	storeUnknown := plugin.NewPackageStore(homeUnknown, plugin.HostNode, HostVersion)
	if _, err := storeUnknown.Install(ctx, plugin.InstallOptions{
		ArchivePath: zipV0,
		Source:      "local:" + zipV0,
		Approver:    func(plugin.ApprovalPrompt) (bool, error) { return true, nil },
	}); err != nil {
		t.Fatal(err)
	}
	var outUnk, errUnk bytes.Buffer
	cmdUnk := NewRootCmd(CLIEnv{
		In:            strings.NewReader(""),
		Out:           &outUnk,
		ErrOut:        &errUnk,
		IsTTY:         func() bool { return false },
		GitHubAPIBase: srv.URL,
	})
	cmdUnk.SetArgs([]string{"--home", homeUnknown, "plugin", "outdated"})
	if err := cmdUnk.Execute(); err != nil {
		t.Fatalf("plugin outdated (unknown) failed: %v", err)
	}
	if strings.Contains(outUnk.String(), "up to date") || !strings.Contains(outUnk.String(), "Could not determine update status") {
		t.Fatalf("expected unknown plugin summary rather than up-to-date claim, got:\n%s", outUnk.String())
	}

	homeMixed := t.TempDir()
	storeMixed := plugin.NewPackageStore(homeMixed, plugin.HostNode, HostVersion)
	if _, err := storeMixed.Install(ctx, plugin.InstallOptions{
		ArchivePath: zipV3,
		Source:      "github:open-bazaar/plugin-demo",
		Approver:    func(plugin.ApprovalPrompt) (bool, error) { return true, nil },
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := storeMixed.Install(ctx, plugin.InstallOptions{
		ArchivePath: zipLocal,
		Source:      "local:" + zipLocal,
		Approver:    func(plugin.ApprovalPrompt) (bool, error) { return true, nil },
	}); err != nil {
		t.Fatal(err)
	}
	var outMix, errMix bytes.Buffer
	cmdMix := NewRootCmd(CLIEnv{
		In:            strings.NewReader(""),
		Out:           &outMix,
		ErrOut:        &errMix,
		IsTTY:         func() bool { return false },
		GitHubAPIBase: srv.URL,
	})
	cmdMix.SetArgs([]string{"--home", homeMixed, "plugin", "outdated"})
	if err := cmdMix.Execute(); err != nil {
		t.Fatalf("plugin outdated (mixed) failed: %v", err)
	}
	if !strings.Contains(outMix.String(), "1 installed plugin(s) are up to date; 1 could not be checked") {
		t.Fatalf("expected distinct up-to-date and unknown counts, got:\n%s", outMix.String())
	}

	homeBoot := t.TempDir()
	customCfgPath := filepath.Join(t.TempDir(), "custom-config.toml")
	if err := os.WriteFile(customCfgPath, []byte("version = 1\ndiscovery_topic = \"custom-org-plugin\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	bootContent := "[config_source]\ntype = \"file\"\npath = " + strconvQuote(customCfgPath) + "\n"
	if err := os.WriteFile(filepath.Join(homeBoot, "bootstrap.toml"), []byte(bootContent), 0o600); err != nil {
		t.Fatal(err)
	}
	var outBoot, errBoot bytes.Buffer
	cmdBoot := NewRootCmd(CLIEnv{
		In:            strings.NewReader(""),
		Out:           &outBoot,
		ErrOut:        &errBoot,
		IsTTY:         func() bool { return false },
		GitHubAPIBase: srv.URL,
	})
	cmdBoot.SetArgs([]string{"--home", homeBoot, "plugin", "search"})
	if err := cmdBoot.Execute(); err != nil {
		t.Fatalf("plugin search (bootstrap discovery_topic) failed: %v (stderr=%s)", err, errBoot.String())
	}
	if !strings.Contains(outBoot.String(), "br-demo") || !strings.Contains(outBoot.String(), "0.4.3") {
		t.Fatalf("expected custom discovery_topic search to find br-demo@0.4.3, got:\n%s", outBoot.String())
	}

	homePre := t.TempDir()
	storePre := plugin.NewPackageStore(homePre, plugin.HostNode, "0.4.0")
	_, stable100Bytes, stable100SHA := buildOutdatedZip(t, "br-pre", "1.0.0")
	zipRC1, _, _ := buildOutdatedZip(t, "br-pre", "1.1.0-rc.1")
	_, rc2Bytes, rc2SHA := buildOutdatedZip(t, "br-pre", "1.1.0-rc.2")

	var preSrv *httptest.Server
	preSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/open-bazaar/plugin-pre/releases/latest":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": 100, "tag_name": "v1.0.0", "draft": false, "prerelease": false,
				"assets": []map[string]any{
					{"id": 101, "name": "plugin.zip", "browser_download_url": preSrv.URL + "/dl/1.0.0.zip", "digest": "sha256:" + stable100SHA},
				},
			})
		case "/repos/open-bazaar/plugin-pre/releases":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"id": 110, "tag_name": "v1.1.0-rc.2", "draft": false, "prerelease": true,
					"assets": []map[string]any{
						{"id": 111, "name": "plugin.zip", "browser_download_url": preSrv.URL + "/dl/1.1.0-rc.2.zip", "digest": "sha256:" + rc2SHA},
					},
				},
				{
					"id": 100, "tag_name": "v1.0.0", "draft": false, "prerelease": false,
					"assets": []map[string]any{
						{"id": 101, "name": "plugin.zip", "browser_download_url": preSrv.URL + "/dl/1.0.0.zip", "digest": "sha256:" + stable100SHA},
					},
				},
			})
		case "/dl/1.0.0.zip":
			_, _ = w.Write(stable100Bytes)
		case "/dl/1.1.0-rc.2.zip":
			_, _ = w.Write(rc2Bytes)
		default:
			http.NotFound(w, r)
		}
	}))
	defer preSrv.Close()

	if _, err := storePre.Install(ctx, plugin.InstallOptions{
		ArchivePath: zipRC1,
		Source:      "github:open-bazaar/plugin-pre",
		Approver:    func(plugin.ApprovalPrompt) (bool, error) { return true, nil },
	}); err != nil {
		t.Fatal(err)
	}
	var outUpd, errUpd bytes.Buffer
	cmdUpd := NewRootCmd(CLIEnv{
		In:            strings.NewReader(""),
		Out:           &outUpd,
		ErrOut:        &errUpd,
		IsTTY:         func() bool { return false },
		GitHubAPIBase: preSrv.URL,
	})
	cmdUpd.SetArgs([]string{"--home", homePre, "plugin", "update", "br-pre"})
	if err := cmdUpd.Execute(); err != nil {
		t.Fatalf("plugin update (prerelease) failed: %v (stderr=%s)", err, errUpd.String())
	}
	recAfter, ok, err := storePre.Get("br-pre")
	if err != nil || !ok || recAfter.Version != "1.1.0-rc.2" {
		t.Fatalf("expected br-pre updated to 1.1.0-rc.2, got rec=%+v ok=%v err=%v", recAfter, ok, err)
	}
}

func strconvQuote(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}
