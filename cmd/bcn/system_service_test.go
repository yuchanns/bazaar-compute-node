package main

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	bcn "github.com/yuchanns/bazaar-compute-node"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/systemservice"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcn/internal/upgrade"
	"github.com/yuchanns/bazaar-compute-node/internal/ipc"
)

func packTestReleaseArchive(t *testing.T, goos, binName string, payload []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	if goos == "windows" {
		zw := zip.NewWriter(&buf)
		fw, err := zw.Create(binName)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fw.Write(payload); err != nil {
			t.Fatal(err)
		}
		if err := zw.Close(); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	if err := tw.WriteHeader(&tar.Header{
		Name:     binName,
		Mode:     0o755,
		Size:     int64(len(payload)),
		Typeflag: tar.TypeReg,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func newTestReleaseServer(t *testing.T, payload []byte) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	assetName := upgrade.AssetName(runtime.GOOS, runtime.GOARCH)
	binName := upgrade.BinaryName(runtime.GOOS)
	archiveBytes := packTestReleaseArchive(t, runtime.GOOS, binName, payload)
	sum := sha256.Sum256(archiveBytes)
	validSums := fmt.Sprintf("%s  %s\n", hex.EncodeToString(sum[:]), assetName)

	type apiAsset struct {
		ID   int64  `json:"id"`
		Name string `json:"name"`
	}
	type apiRelease struct {
		Tag        string     `json:"tag_name"`
		Prerelease bool       `json:"prerelease"`
		Assets     []apiAsset `json:"assets"`
	}

	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		switch r.URL.Path {
		case "/repos/yuchanns/bazaar-compute-node/releases":
			w.Header().Set("Content-Type", "application/json")
			_ = json.MarshalWrite(w, []apiRelease{{
				Tag:        "cmd/bcn/v0.4.0-rc.2",
				Prerelease: true,
				Assets:     []apiAsset{{ID: 21, Name: assetName}, {ID: 22, Name: "SHA256SUMS"}},
			}})
		case "/repos/yuchanns/bazaar-compute-node/releases/tags/cmd/bcn/v0.4.0-rc.2":
			w.Header().Set("Content-Type", "application/json")
			_ = json.MarshalWrite(w, apiRelease{
				Tag:        "cmd/bcn/v0.4.0-rc.2",
				Prerelease: true,
				Assets:     []apiAsset{{ID: 21, Name: assetName}, {ID: 22, Name: "SHA256SUMS"}},
			})
		case "/repos/yuchanns/bazaar-compute-node/releases/assets/21":
			_, _ = w.Write(archiveBytes)
		case "/repos/yuchanns/bazaar-compute-node/releases/assets/22":
			_, _ = w.Write([]byte(validSums))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

func TestSystemServiceCLIAndManagedRestart(t *testing.T) {
	var out bytes.Buffer
	cmd := command(&node{home: t.TempDir()})
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"system-service", "--help"})
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	for _, sub := range []string{"install", "start", "stop", "restart", "uninstall", "status"} {
		if !strings.Contains(out.String(), sub) {
			t.Fatalf("system-service --help missing %q", sub)
		}
	}

	out.Reset()
	cmd = command(&node{home: t.TempDir()})
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs([]string{"upgrade", "--help"})
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	for _, flag := range []string{"--check", "--version", "--prerelease", "--no-restart", "--message-id"} {
		if !strings.Contains(out.String(), flag) {
			t.Fatalf("upgrade --help missing %q", flag)
		}
	}

	base := ""
	if runtime.GOOS != "windows" {
		base = "/tmp"
	}

	srv, apiHits := newTestReleaseServer(t, []byte("upgraded-v0.4.0-rc.2"))
	makeTarget := func(t *testing.T) string {
		t.Helper()
		p := filepath.Join(t.TempDir(), upgrade.BinaryName(runtime.GOOS))
		if err := os.WriteFile(p, []byte("old-v0.4.0-rc.1"), 0o755); err != nil {
			t.Fatal(err)
		}
		return p
	}
	makeMgr := func(target string) *upgrade.Manager {
		return &upgrade.Manager{
			Running:    "0.4.0-rc.1",
			API:        srv.URL,
			Client:     srv.Client(),
			Executable: target,
		}
	}

	// Foreground run (BCN_SYSTEM_SERVICE unset) must refuse default `bcn upgrade`
	// BEFORE downloading or replacing the binary on all platforms, while allowing `--no-restart`.
	t.Setenv("BCN_SYSTEM_SERVICE", "")
	t.Setenv("BCN_RUNTIME_SESSION_ID", "")
	fgHome, err := os.MkdirTemp(base, "bcn-fg-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(fgHome) })
	fgDataDir, err := systemservice.ResolveDataDir(fgHome)
	if err != nil {
		t.Fatal(err)
	}
	fgCtx, cancelFG := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancelFG()
	fgDone := make(chan error, 1)
	go func() { fgDone <- run(fgCtx, &node{home: fgHome}) }()
	if got := systemservice.WaitUntilReady(fgCtx, fgDataDir); got != "ready" {
		cancelFG()
		t.Fatalf("foreground health = %q, want ready (runErr=%v)", got, <-fgDone)
	}
	var re *ipc.RemoteError
	if _, err := ipc.Call(fgCtx, ipc.Endpoint(fgDataDir), ipc.Request{Service: "system-service", Method: "status"}); !errors.As(err, &re) || re.Type != "LookupError" {
		cancelFG()
		t.Fatalf("foreground system-service.status err = %v, want LookupError", err)
	}
	if err := requestSystemServiceRestart(fgCtx, ipc.Endpoint(fgDataDir)); !errors.As(err, &re) || re.Type != "LookupError" {
		cancelFG()
		t.Fatalf("foreground requestSystemServiceRestart err = %v, want LookupError", err)
	}

	fgTarget := makeTarget(t)
	hitsBefore := apiHits.Load()
	out.Reset()
	if err := executeUpgrade(fgCtx, &out, ipc.Endpoint(fgDataDir), makeMgr(fgTarget), upgradeOptions{}); err == nil || !strings.Contains(err.Error(), "UPGRADE_UNSUPPORTED") {
		cancelFG()
		t.Fatalf("foreground executeUpgrade err = %v, want UPGRADE_UNSUPPORTED", err)
	}
	if apiHits.Load() != hitsBefore {
		cancelFG()
		t.Fatalf("foreground refusal hit release API (%d -> %d)", hitsBefore, apiHits.Load())
	}
	if data, err := os.ReadFile(fgTarget); err != nil || string(data) != "old-v0.4.0-rc.1" {
		cancelFG()
		t.Fatalf("foreground refusal modified target binary: %q err=%v", string(data), err)
	}

	// Explicit --no-restart upgrades the binary on disk without touching the running foreground node.
	out.Reset()
	if err := executeUpgrade(fgCtx, &out, ipc.Endpoint(fgDataDir), makeMgr(fgTarget), upgradeOptions{noRestart: true}); err != nil {
		cancelFG()
		t.Fatalf("foreground --no-restart err = %v", err)
	}
	if data, err := os.ReadFile(fgTarget); err != nil || string(data) != "upgraded-v0.4.0-rc.2" {
		cancelFG()
		t.Fatalf("foreground --no-restart binary = %q err=%v", string(data), err)
	}
	if got := systemservice.Health(fgCtx, fgDataDir); got != "ready" {
		cancelFG()
		t.Fatalf("foreground health after --no-restart = %q, want ready", got)
	}
	cancelFG()
	if err := <-fgDone; err != nil {
		t.Fatalf("foreground run returned error: %v", err)
	}

	// Offline upgrade (no running node): human CLI succeeds; agent invocation refuses before download.
	offlineEndpoint := ipc.Endpoint(filepath.Join(t.TempDir(), "offline"))
	offlineTarget := makeTarget(t)
	hitsBefore = apiHits.Load()
	if err := executeUpgrade(context.Background(), &out, offlineEndpoint, makeMgr(offlineTarget), upgradeOptions{messageID: "msg-1"}); !errors.Is(err, ipc.ErrUnavailable) {
		t.Fatalf("offline agent executeUpgrade err = %v, want ErrUnavailable", err)
	}
	if apiHits.Load() != hitsBefore {
		t.Fatalf("offline agent refusal hit release API (%d -> %d)", hitsBefore, apiHits.Load())
	}
	out.Reset()
	if err := executeUpgrade(context.Background(), &out, offlineEndpoint, makeMgr(offlineTarget), upgradeOptions{}); err != nil {
		t.Fatalf("offline human executeUpgrade err = %v", err)
	}
	if !strings.Contains(out.String(), "no running node found") {
		t.Fatalf("offline output = %q, want no running node found", out.String())
	}

	// Managed run (BCN_SYSTEM_SERVICE=1) exposes status+restart, installs, and exits cleanly.
	t.Setenv("BCN_SYSTEM_SERVICE", "1")
	svcHome, err := os.MkdirTemp(base, "bcn-svc-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(svcHome) })
	svcDataDir, err := systemservice.ResolveDataDir(svcHome)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if got := systemservice.Health(ctx, svcDataDir); got != "unreachable" {
		t.Fatalf("health before start = %q, want unreachable", got)
	}

	runErr := make(chan error, 1)
	go func() { runErr <- run(ctx, &node{home: svcHome}) }()

	waitCtx, cancelWait := context.WithTimeout(ctx, 15*time.Second)
	defer cancelWait()
	if got := systemservice.WaitUntilReady(waitCtx, svcDataDir); got != "ready" {
		cancel()
		t.Fatalf("health after start = %q, want ready (runErr=%v)", got, <-runErr)
	}

	if _, err := ipc.Call(ctx, ipc.Endpoint(svcDataDir), ipc.Request{Service: "system-service", Method: "nope"}); !errors.As(err, &re) || re.Type != "LookupError" {
		cancel()
		t.Fatalf("unknown method err = %v, want LookupError", err)
	}
	svcTarget := makeTarget(t)
	out.Reset()
	if err := executeUpgrade(ctx, &out, ipc.Endpoint(svcDataDir), makeMgr(svcTarget), upgradeOptions{}); err != nil {
		cancel()
		t.Fatalf("managed executeUpgrade err = %v", err)
	}
	if data, err := os.ReadFile(svcTarget); err != nil || string(data) != "upgraded-v0.4.0-rc.2" {
		cancel()
		t.Fatalf("managed upgraded binary = %q err=%v", string(data), err)
	}
	select {
	case err := <-runErr:
		if err != nil {
			t.Fatalf("run returned error after restart: %v", err)
		}
	case <-time.After(15 * time.Second):
		cancel()
		t.Fatal("managed bcn run did not exit after system-service.restart")
	}
}

func TestUpgradeReminderOrderingAndRestartFailure(t *testing.T) {
	base := ""
	if runtime.GOOS != "windows" {
		base = "/tmp"
	}
	home, err := os.MkdirTemp(base, "bcn-rem-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(home) })

	var mu sync.Mutex
	var events []string
	var lastReminderReq map[string]any
	var failReminder atomic.Bool
	var failRestart atomic.Bool

	srv, _ := newTestReleaseServer(t, []byte("upgraded-v0.4.0-rc.2"))
	node, err := bcn.New(
		bcn.WithHome(home),
		bcn.WithRemote("system-service", func(_ context.Context, r bcn.Request) (any, error) {
			mu.Lock()
			events = append(events, "system-service."+r.Method)
			mu.Unlock()
			switch r.Method {
			case "status":
				return true, nil
			case "restart":
				if failRestart.Load() {
					return nil, &bcn.RemoteError{Type: "RuntimeError", Message: "supervisor busy"}
				}
				return nil, nil
			default:
				return nil, &bcn.RemoteError{Type: "LookupError", Message: "unknown"}
			}
		}),
		bcn.WithRemote("reminder", func(_ context.Context, r bcn.Request) (any, error) {
			mu.Lock()
			events = append(events, "reminder."+r.Method)
			if len(r.Args) > 0 {
				if reqMap, ok := r.Args[0].(map[string]any); ok {
					lastReminderReq = reqMap
				}
			}
			mu.Unlock()
			if failReminder.Load() {
				return map[string]any{"ok": false, "code": "REMINDER_FAILED", "error": "anchor not found"}, nil
			}
			return map[string]any{
				"ok": true,
				"result": map[string]any{
					"reminder": map[string]any{"reminder_id": "rem-42"},
				},
			}, nil
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancelRun := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- node.Run(runCtx) }()
	t.Cleanup(func() {
		cancelRun()
		<-runDone
		_ = node.Close()
	})

	ep := ipc.Endpoint(home)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := ipc.Call(runCtx, ep, ipc.Request{Service: "system-service", Method: "status"}); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	t.Setenv("BCN_AGENT_ID", "agent-1")
	t.Setenv("BCN_ACTOR_ID", "thread-1")
	t.Setenv("BCN_RUNTIME_SESSION_ID", "sess-1")
	t.Setenv("BCN_COMMAND_CAPABILITY", "cap-1")

	makeMgr := func(t *testing.T) *upgrade.Manager {
		t.Helper()
		p := filepath.Join(t.TempDir(), upgrade.BinaryName(runtime.GOOS))
		if err := os.WriteFile(p, []byte("old-v0.4.0-rc.1"), 0o755); err != nil {
			t.Fatal(err)
		}
		return &upgrade.Manager{Running: "0.4.0-rc.1", API: srv.URL, Client: srv.Client(), Executable: p}
	}

	// 1. Install failure must NOT schedule a reminder or restart.
	mu.Lock()
	events = nil
	mu.Unlock()
	var out bytes.Buffer
	if err := executeUpgrade(runCtx, &out, ep, makeMgr(t), upgradeOptions{targetVersion: "9.9.9", messageID: "msg-anchor"}); err == nil {
		t.Fatal("expected install error for missing version 9.9.9")
	}
	mu.Lock()
	gotEvents := append([]string(nil), events...)
	mu.Unlock()
	if len(gotEvents) != 1 || gotEvents[0] != "system-service.status" {
		t.Fatalf("events after failed install = %v, want [system-service.status]", gotEvents)
	}

	// 2. Successful install schedules 60s reminder AFTER install and BEFORE restart.
	mu.Lock()
	events = nil
	lastReminderReq = nil
	mu.Unlock()
	out.Reset()
	if err := executeUpgrade(runCtx, &out, ep, makeMgr(t), upgradeOptions{messageID: "msg-anchor"}); err != nil {
		t.Fatalf("executeUpgrade with reminder err = %v", err)
	}
	mu.Lock()
	gotEvents = append([]string(nil), events...)
	req := lastReminderReq
	mu.Unlock()
	wantEvents := []string{"system-service.status", "reminder.request", "system-service.restart"}
	if strings.Join(gotEvents, ",") != strings.Join(wantEvents, ",") {
		t.Fatalf("events = %v, want %v", gotEvents, wantEvents)
	}
	if req["command"] != "schedule" || req["message_id"] != "msg-anchor" || req["delay_seconds"] != int64(60) ||
		req["title"] != "Report the outcome of upgrading to 0.4.0-rc.2" {
		t.Fatalf("unexpected reminder request payload: %+v", req)
	}
	if !strings.Contains(out.String(), "Reminder #rem-42 wakes you afterwards.") || !strings.Contains(out.String(), "`bcc version`") {
		t.Fatalf("stdout missing reminder/bcc version guidance: %q", out.String())
	}

	// 3. Reminder scheduling failure is best-effort and must NOT block restart.
	failReminder.Store(true)
	out.Reset()
	if err := executeUpgrade(runCtx, &out, ep, makeMgr(t), upgradeOptions{messageID: "msg-anchor"}); err != nil {
		t.Fatalf("executeUpgrade with failed reminder err = %v", err)
	}
	if !strings.Contains(out.String(), "No follow-up reminder could be scheduled") {
		t.Fatalf("stdout missing best-effort reminder fallback note: %q", out.String())
	}
	failReminder.Store(false)

	// 4. Restart RPC failure must return a non-zero error preserving the underlying cause.
	failRestart.Store(true)
	out.Reset()
	err = executeUpgrade(runCtx, &out, ep, makeMgr(t), upgradeOptions{messageID: "msg-anchor"})
	if err == nil || !strings.Contains(err.Error(), "UPGRADE_RESTART_UNAVAILABLE") || !strings.Contains(err.Error(), "supervisor busy") {
		t.Fatalf("restart failure err = %v, want UPGRADE_RESTART_UNAVAILABLE with cause", err)
	}
}
