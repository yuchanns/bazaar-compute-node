package orchestrator_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yuchanns/bazaar-compute-node/internal/node/config"
	"github.com/yuchanns/bazaar-compute-node/internal/node/conversation"
	"github.com/yuchanns/bazaar-compute-node/internal/node/orchestrator"
)

func TestBCCShimSubprocessE2E(t *testing.T) {
	chSrv := newTestChannelHost(t)
	harnSrv := newWorkbenchHarnessHost(t)

	var (
		mu          sync.Mutex
		capturedEnv map[string]string
		capturedWS  string
	)
	turnStarted := make(chan struct{}, 1)
	releaseTurn := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseTurn) }) }
	defer release()

	harnSrv.nextAction = func(turn map[string]any) map[string]any {
		rawEnv, _ := turn["env"].(map[string]any)
		env := make(map[string]string, len(rawEnv))
		for k, v := range rawEnv {
			if s, ok := v.(string); ok {
				env[k] = s
			}
		}
		mu.Lock()
		capturedEnv = env
		capturedWS, _ = turn["workspace"].(string)
		mu.Unlock()
		select {
		case turnStarted <- struct{}{}:
		default:
		}
		<-releaseTurn
		return map[string]any{"events": []map[string]any{{"type": "turn_completed"}}}
	}

	var homeDir string
	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:      "ag-shim",
			Name:    "ShimBot",
			Mode:    config.ModeSession,
			Sandbox: config.SandboxWorkspaceWrite,
			Channels: []config.PluginConfig{{
				ID:       "ch-1",
				PluginID: "test-channel",
				Options:  map[string]any{"baseUrl": chSrv.srv.URL},
			}},
			Harnesses: []config.PluginConfig{{
				ID:       "h-1",
				PluginID: "test-workbench",
				Options:  map[string]any{"baseUrl": harnSrv.srv.URL},
			}},
		}},
	}
	orch, _ := newTestOrchestrator(t, cfg, func(opts *orchestrator.Options) {
		homeDir = opts.HomeDir
		// Allow ample headroom for repeated PowerShell subprocess invocations on Windows CI.
		opts.TurnTimeout = 60 * time.Second
	})

	chSrv.push(map[string]any{
		"type":            "message",
		"target":          "dm:shim-user",
		"conversationKey": "test:dm:shim-user",
		"kind":            "dm",
		"providerMsgId":   "pm-shim-1",
		"senderId":        "u-shim",
		"senderHandle":    "shim_user",
		"senderName":      "Shim User",
		"senderType":      "human",
		"body":            "你好 bcc 垫片!",
	})

	var convID string
	waitUntil(t, 4*time.Second, func() bool {
		convs, err := orch.ConversationStore().ListConversations(t.Context(), "ag-shim", conversation.ReviewPending)
		if err != nil || len(convs) != 1 {
			return false
		}
		convID = convs[0].ID
		return true
	}, "pending shim conversation")

	if _, _, _, err := orch.ConversationStore().SetReviewStatus(t.Context(), "ag-shim", convID, conversation.ReviewApproved); err != nil {
		t.Fatalf("approve conversation: %v", err)
	}
	if _, err := orch.HandleControl(t.Context(), "reviews.decide", map[string]any{
		"agentId":        "ag-shim",
		"conversationId": convID,
		"decision":       "approved",
	}); err != nil {
		t.Fatalf("reviews.decide: %v", err)
	}

	// Push a second message so the already-approved conversation wakes a turn immediately.
	chSrv.push(map[string]any{
		"type":            "message",
		"target":          "dm:shim-user",
		"conversationKey": "test:dm:shim-user",
		"kind":            "dm",
		"providerMsgId":   "pm-shim-2",
		"senderId":        "u-shim",
		"senderHandle":    "shim_user",
		"senderName":      "Shim User",
		"senderType":      "human",
		"body":            "请通过纯脚本 bcc 回复",
	})

	select {
	case <-turnStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for turn with bcc env")
	}

	mu.Lock()
	env := capturedEnv
	wsDir := capturedWS
	mu.Unlock()
	if wsDir == "" {
		wsDir = filepath.Join(homeDir, "workspaces", "ag-shim")
	}

	shimDir := filepath.Join(wsDir, ".bcn", "bin")
	shimBin := filepath.Join(shimDir, "bcc")
	if runtime.GOOS == "windows" {
		shimBin = filepath.Join(shimDir, "bcc.cmd")
	}
	if _, err := os.Stat(shimBin); err != nil {
		t.Fatalf("generated per-agent bcc wrapper missing at %s: %v", shimBin, err)
	}
	if _, err := os.Stat(filepath.Join(homeDir, "runtime", "bin")); !os.IsNotExist(err) {
		t.Fatalf("shared runtime/bin directory should not be created, stat err=%v", err)
	}
	if !strings.HasPrefix(env["PATH"], shimDir) {
		t.Fatalf("expected session PATH to start with %q, got %q", shimDir, env["PATH"])
	}

	runBCC := func(workDir string, overrideEnv map[string]string, stdin string, args ...string) (int, string, string) {
		t.Helper()
		var cmd *exec.Cmd
		if runtime.GOOS == "windows" {
			cmdArgs := append([]string{"/c", shimBin}, args...)
			cmd = exec.CommandContext(t.Context(), "cmd.exe", cmdArgs...)
		} else {
			cmd = exec.CommandContext(t.Context(), shimBin, args...)
		}
		cmd.Dir = workDir
		merged := append([]string(nil), os.Environ()...)
		for k, v := range env {
			merged = append(merged, k+"="+v)
		}
		for k, v := range overrideEnv {
			merged = append(merged, k+"="+v)
		}
		cmd.Env = merged
		if stdin != "" {
			cmd.Stdin = strings.NewReader(stdin)
		}
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		err := cmd.Run()
		code := 0
		if err != nil {
			var exitErr *exec.ExitError
			if errors.As(err, &exitErr) {
				code = exitErr.ExitCode()
			} else {
				t.Fatalf("exec bcc %v: %v (stderr=%q)", args, err, stderr.String())
			}
		}
		return code, stdout.String(), stderr.String()
	}

	// 1. `bcc message check` returns unread messages over Unix socket / loopback HTTP without bcn binary.
	code, out, errOut := runBCC(wsDir, nil, "", "message", "check")
	if code != 0 || !strings.Contains(out, "你好 bcc 垫片!") {
		t.Fatalf("bcc message check failed: code=%d stdout=%q stderr=%q", code, out, errOut)
	}

	// 2. `bcc message send` preserves multiline UTF-8, quotes, backticks, $vars, and resolves relative --attachment via CWD.
	if err := os.WriteFile(filepath.Join(wsDir, "note.txt"), []byte("attachment payload"), 0o600); err != nil {
		t.Fatal(err)
	}
	wantBody := "回复成功：\n\"双引号\" '单引号' `反引号` $HOME"
	code, out, errOut = runBCC(wsDir, nil, wantBody, "message", "send", "--target", "dm:@shim_user", "--attachment", "./note.txt")
	if code != 0 || !strings.Contains(out, "Message sent to dm:@shim_user") {
		t.Fatalf("bcc message send failed: code=%d stdout=%q stderr=%q", code, out, errOut)
	}
	sent := chSrv.sentList()
	if len(sent) == 0 || sent[len(sent)-1]["body"] != wantBody {
		t.Fatalf("expected outbound body %q, got sent=%#v", wantBody, sent)
	}

	// 3. `bcc reminder list` works via in-process extra subcommands.
	code, out, errOut = runBCC(wsDir, nil, "", "reminder", "list")
	if code != 0 || strings.TrimSpace(out) == "" {
		t.Fatalf("bcc reminder list failed: code=%d stdout=%q stderr=%q", code, out, errOut)
	}

	// 4. Missing required flag exits with code 2 and structured stderr error.
	code, _, errOut = runBCC(wsDir, nil, "", "message", "send")
	if code != 2 || !strings.Contains(errOut, "Code: TARGET_REQUIRED") {
		t.Fatalf("expected exit 2 + TARGET_REQUIRED on stderr, got code=%d stderr=%q", code, errOut)
	}

	// 5. Invalid session token is rejected with UNAUTHORIZED.
	code, _, errOut = runBCC(wsDir, map[string]string{"BCN_SESSION_TOKEN": "bad-token"}, "", "message", "check")
	if code == 0 || !strings.Contains(errOut, "Code: UNAUTHORIZED") {
		t.Fatalf("expected non-zero + UNAUTHORIZED for bad token, got code=%d stderr=%q", code, errOut)
	}

	// 6. Comma-folded X-BCN-Arg-B64 header (RFC 9110 §5.3, produced by .NET HttpClient on Windows)
	// must decode cleanly into separate argv elements.
	endpoint := env["BCN_IPC_ENDPOINT"]
	var httpClient *http.Client
	targetURL := "http://" + strings.TrimPrefix(endpoint, "tcp://") + "/bcc"
	if runtime.GOOS != "windows" {
		sockPath := strings.TrimPrefix(endpoint, "unix://")
		httpClient = &http.Client{
			Transport: &http.Transport{
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return (&net.Dialer{}).DialContext(ctx, "unix", sockPath)
				},
			},
		}
		targetURL = "http://localhost/bcc"
	} else {
		httpClient = &http.Client{}
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, targetURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-BCN-Token-B64", base64.StdEncoding.EncodeToString([]byte(env["BCN_SESSION_TOKEN"])))
	req.Header.Set("X-BCN-CWD-B64", base64.StdEncoding.EncodeToString([]byte(wsDir)))
	folded := base64.StdEncoding.EncodeToString([]byte("node")) + ", " + base64.StdEncoding.EncodeToString([]byte("version"))
	req.Header.Set("X-BCN-Arg-B64", folded)
	resp, err := httpClient.Do(req)
	if err != nil {
		t.Fatalf("folded POST /bcc: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.Header.Get("X-BCN-Exit-Code") != "0" || strings.TrimSpace(string(body)) != "This node is running bazaar-compute 0.4.0." {
		t.Fatalf("comma-folded X-BCN-Arg-B64 failed: status=%d exit=%q body=%q", resp.StatusCode, resp.Header.Get("X-BCN-Exit-Code"), string(body))
	}

	// 7. Mismatched X-BCN-Agent-ID-B64 must be rejected with AGENT_BINDING_MISMATCH.
	mismatchReq, err := http.NewRequestWithContext(t.Context(), http.MethodPost, targetURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	mismatchReq.Header.Set("X-BCN-Token-B64", base64.StdEncoding.EncodeToString([]byte(env["BCN_SESSION_TOKEN"])))
	mismatchReq.Header.Set("X-BCN-Agent-ID-B64", base64.StdEncoding.EncodeToString([]byte("other-agent")))
	mismatchReq.Header.Set("X-BCN-Arg-B64", folded)
	mismatchResp, err := httpClient.Do(mismatchReq)
	if err != nil {
		t.Fatalf("mismatch POST /bcc: %v", err)
	}
	mismatchBody, _ := io.ReadAll(mismatchResp.Body)
	mismatchResp.Body.Close()
	if mismatchResp.StatusCode != http.StatusForbidden || !strings.Contains(string(mismatchBody), "AGENT_BINDING_MISMATCH") {
		t.Fatalf("expected 403 AGENT_BINDING_MISMATCH, got status=%d body=%q", mismatchResp.StatusCode, string(mismatchBody))
	}

	// 8. Stopping the agent removes its workspace-owned bcc wrapper (0.3 wrapper.remove parity).
	release()
	if err := orch.Stop(t.Context()); err != nil {
		t.Fatalf("orch.Stop: %v", err)
	}
	if _, err := os.Stat(shimBin); !os.IsNotExist(err) {
		t.Fatalf("expected bcc wrapper %s to be removed on agent stop, stat err=%v", shimBin, err)
	}
	if runtime.GOOS == "windows" {
		ps1Path := filepath.Join(shimDir, "bcc.ps1")
		if _, err := os.Stat(ps1Path); !os.IsNotExist(err) {
			t.Fatalf("expected Windows companion %s to be removed on agent stop, stat err=%v", ps1Path, err)
		}
	}
}

func TestBCCWrapperRemovalErrorPropagatesOnAgentRemoval(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("chmod 0o500 directory unlink restriction is non-root Unix only")
	}
	chSrv := newTestChannelHost(t)
	harnSrv := newWorkbenchHarnessHost(t)

	var homeDir string
	cfg := config.Config{
		Version: config.CurrentVersion,
		Agents: []config.AgentConfig{{
			ID:      "ag-rm-err",
			Name:    "RemoveErrBot",
			Mode:    config.ModeSession,
			Sandbox: config.SandboxWorkspaceWrite,
			Channels: []config.PluginConfig{{
				ID:       "ch-1",
				PluginID: "test-channel",
				Options:  map[string]any{"baseUrl": chSrv.srv.URL},
			}},
			Harnesses: []config.PluginConfig{{
				ID:       "h-1",
				PluginID: "test-workbench",
				Options:  map[string]any{"baseUrl": harnSrv.srv.URL},
			}},
		}},
	}
	orch, _ := newTestOrchestrator(t, cfg, func(opts *orchestrator.Options) {
		homeDir = opts.HomeDir
		// Allow ample headroom for repeated PowerShell subprocess invocations on Windows CI.
		opts.TurnTimeout = 60 * time.Second
	})

	shimDir := filepath.Join(homeDir, "workspaces", "ag-rm-err", ".bcn", "bin")
	shimBin := filepath.Join(shimDir, "bcc")
	if _, err := os.Stat(shimBin); err != nil {
		t.Fatalf("expected per-agent bcc wrapper at %s: %v", shimBin, err)
	}

	// Make .bcn/bin read-only so unlinking bcc fails with permission error.
	if err := os.Chmod(shimDir, 0o500); err != nil {
		t.Fatalf("chmod shimDir 0500: %v", err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(shimDir, 0o700)
	})

	beforeEvs, err := orch.EventBus().Since(t.Context(), 0, 500)
	if err != nil {
		t.Fatalf("EventBus.Since: %v", err)
	}
	var beforeSeq int64
	for _, ev := range beforeEvs {
		if ev.Seq > beforeSeq {
			beforeSeq = ev.Seq
		}
	}
	emptyCfg := config.Config{Version: config.CurrentVersion}
	if err := orch.ApplyConfig(t.Context(), emptyCfg); err == nil {
		t.Fatal("expected ApplyConfig to fail when removing agent bcc wrapper fails")
	}
	// config.applied must NOT be emitted when agent removal fails.
	afterEvs, err := orch.EventBus().Since(t.Context(), beforeSeq, 50)
	if err != nil {
		t.Fatalf("EventBus.Since after: %v", err)
	}
	for _, ev := range afterEvs {
		if ev.Type == "config.applied" {
			t.Fatalf("unexpected config.applied event emitted after failed agent removal: %#v", ev)
		}
	}

	// Restore permissions so Stop/cleanup succeeds cleanly.
	if err := os.Chmod(shimDir, 0o700); err != nil {
		t.Fatalf("restore shimDir 0700: %v", err)
	}
	if err := orch.Stop(t.Context()); err != nil {
		t.Fatalf("orch.Stop: %v", err)
	}
}
