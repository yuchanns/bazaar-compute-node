//go:build linux && harness_e2e

package harness_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"uuid"

	"github.com/yuchanns/bazaar-compute-node/internal/node/harness"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin"
	"github.com/yuchanns/bazaar-compute-node/internal/plugin/host"
	"github.com/yuchanns/bazaar-compute-node/internal/timerwheel"
)

type e2eHarnessEnv struct {
	pluginDir         string
	workspace         string
	artifactsDir      string
	steeringInput     string
	processMatch      []string
	processEnvKey     string
	exitClosesSource  bool
	options           map[string]any
	providerKind      string
}

func loadE2EHarnessEnv(t *testing.T) e2eHarnessEnv {
	t.Helper()
	pluginDir := strings.TrimSpace(os.Getenv("BCN_E2E_PLUGIN_DIR"))
	workspace := strings.TrimSpace(os.Getenv("BCN_E2E_WORKSPACE"))
	if pluginDir == "" || workspace == "" {
		t.Fatalf("BCN_E2E_PLUGIN_DIR and BCN_E2E_WORKSPACE are required")
	}
	var opts map[string]any
	if raw := strings.TrimSpace(os.Getenv("BCN_E2E_OPTIONS_JSON")); raw != "" {
		if err := json.Unmarshal([]byte(raw), &opts); err != nil {
			t.Fatalf("parse BCN_E2E_OPTIONS_JSON: %v", err)
		}
	}
	if opts == nil {
		opts = map[string]any{}
	}
	var procMatch []string
	for _, tok := range strings.Split(os.Getenv("BCN_E2E_PROCESS_MATCH"), ",") {
		if s := strings.TrimSpace(tok); s != "" {
			procMatch = append(procMatch, s)
		}
	}
	steering := strings.TrimSpace(os.Getenv("BCN_E2E_STEERING_INPUT"))
	if steering == "" {
		steering = "Reply with one short sentence."
	}
	return e2eHarnessEnv{
		pluginDir:        pluginDir,
		workspace:        workspace,
		artifactsDir:     strings.TrimSpace(os.Getenv("BCN_E2E_ARTIFACTS_DIR")),
		steeringInput:    steering,
		processMatch:     procMatch,
		processEnvKey:    strings.TrimSpace(os.Getenv("BCN_E2E_PROCESS_ENV_KEY")),
		exitClosesSource: strings.EqualFold(strings.TrimSpace(os.Getenv("BCN_E2E_EXIT_CLOSES_SOURCE")), "true"),
		options:          opts,
		providerKind:     strings.ToLower(strings.TrimSpace(os.Getenv("BCN_E2E_PROVIDER"))),
	}
}

func packPluginDirectory(t *testing.T, dir string) []byte {
	t.Helper()
	files := make(map[string][]byte)
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if rel == "." {
			return nil
		}
		top := strings.SplitN(rel, "/", 2)[0]
		if d.IsDir() {
			switch top {
			case ".git", ".github", "tests", ".artifacts", "node_modules":
				return filepath.SkipDir
			}
			return nil
		}
		switch top {
		case ".git", ".github", "tests", ".artifacts", "node_modules":
			return nil
		}
		if strings.HasSuffix(rel, ".zip") || strings.HasSuffix(rel, ".pyc") || rel == ".gitignore" || rel == "LICENSE" || rel == "README.md" {
			return nil
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		files[rel] = data
		return nil
	})
	if err != nil {
		t.Fatalf("walk plugin dir %s: %v", dir, err)
	}
	raw, err := plugin.PackArchive(files)
	if err != nil {
		t.Fatalf("PackArchive: %v", err)
	}
	return raw
}

type recordedAudit struct {
	mu      sync.Mutex
	entries []host.AuditEntry
	logFile *os.File
}

func (r *recordedAudit) record(entry host.AuditEntry) {
	r.mu.Lock()
	r.entries = append(r.entries, entry)
	if r.logFile != nil {
		if b, err := json.Marshal(entry); err == nil {
			_, _ = r.logFile.Write(append(b, '\n'))
		}
	}
	r.mu.Unlock()
}

func (r *recordedAudit) snapshot() []host.AuditEntry {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]host.AuditEntry, len(r.entries))
	copy(out, r.entries)
	return out
}

func (r *recordedAudit) close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.logFile != nil {
		_ = r.logFile.Close()
		r.logFile = nil
	}
}

func startRealHarnessAdapter(t *testing.T, env e2eHarnessEnv, appName string, hold host.AuditHold) (*harness.Adapter, *recordedAudit, func()) {
	t.Helper()
	tmp := t.TempDir()
	zipBytes := packPluginDirectory(t, env.pluginDir)
	zipPath := filepath.Join(tmp, "plugin.zip")
	if err := os.WriteFile(zipPath, zipBytes, 0o600); err != nil {
		t.Fatalf("write plugin zip: %v", err)
	}
	store := plugin.NewPackageStore(tmp, plugin.HostNode, "0.4.0")
	res, err := store.Install(context.Background(), plugin.InstallOptions{
		ArchivePath: zipPath,
		Approver:    func(plugin.ApprovalPrompt) (bool, error) { return true, nil },
	})
	if err != nil {
		t.Fatalf("install plugin: %v", err)
	}
	pluginID := res.Receipt.ID

	sn, err := plugin.NewSpaceNetNode(0)
	if err != nil {
		t.Fatalf("plugin.NewSpaceNetNode: %v", err)
	}
	wheel := timerwheel.StartNew(timerwheel.Options{Tick: 10 * time.Millisecond})
	auditRec := &recordedAudit{}
	if env.artifactsDir != "" {
		_ = os.MkdirAll(env.artifactsDir, 0o755)
		if f, err := os.Create(filepath.Join(env.artifactsDir, appName+"-audit.jsonl")); err == nil {
			auditRec.logFile = f
		}
	}

	inst, err := plugin.StartInstance(context.Background(), store, pluginID, plugin.InstanceConfig{
		InstanceID:       pluginID + "-" + appName,
		HostVersion:      "0.4.0",
		LifecycleContext: context.Background(),
		WorkspaceDir:     env.workspace,
		TimerWheel:       wheel,
		SpaceNet:         sn,
		AuditSink:        auditRec.record,
		AuditHold:        hold,
		LogSink: func(e host.LogEntry) {
			t.Logf("[plugin %s %s] %s %v", pluginID, e.Level, e.Message, e.Fields)
		},
	})
	if err != nil {
		auditRec.close()
		wheel.Close()
		_ = sn.Close()
		t.Fatalf("plugin.StartInstance(%s): %v", pluginID, err)
	}
	adapter, err := harness.NewAdapter(pluginID+"-"+appName, inst, env.options)
	if err != nil {
		_ = inst.Stop()
		auditRec.close()
		wheel.Close()
		_ = sn.Close()
		t.Fatalf("harness.NewAdapter: %v", err)
	}
	var cleanupOnce sync.Once
	cleanup := func() {
		cleanupOnce.Do(func() {
			_ = adapter.Stop()
			wheel.Close()
			_ = sn.Close()
			auditRec.close()
		})
	}
	return adapter, auditRec, cleanup
}

type procInfo struct {
	pid     int
	ppid    int
	cmdline string
	env     map[string]string
	state   string
}

func linuxDescendants(rootPID int) []procInfo {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil
	}
	children := make(map[int][]procInfo)
	for _, ent := range entries {
		if !ent.IsDir() {
			continue
		}
		pid, err := strconv.Atoi(ent.Name())
		if err != nil || pid <= 0 {
			continue
		}
		statBytes, err := os.ReadFile(filepath.Join("/proc", ent.Name(), "stat"))
		if err != nil {
			continue
		}
		statStr := string(statBytes)
		rparen := strings.LastIndex(statStr, ")")
		if rparen < 0 || rparen+2 >= len(statStr) {
			continue
		}
		rest := strings.Fields(statStr[rparen+2:])
		if len(rest) < 2 {
			continue
		}
		state := rest[0]
		ppid, err := strconv.Atoi(rest[1])
		if err != nil {
			continue
		}
		cmdBytes, _ := os.ReadFile(filepath.Join("/proc", ent.Name(), "cmdline"))
		cmdline := strings.TrimSpace(strings.ReplaceAll(string(cmdBytes), "\x00", " "))
		envMap := map[string]string{}
		if envBytes, err := os.ReadFile(filepath.Join("/proc", ent.Name(), "environ")); err == nil {
			for _, kv := range strings.Split(string(envBytes), "\x00") {
				if k, v, ok := strings.Cut(kv, "="); ok {
					envMap[k] = v
				}
			}
		}
		children[ppid] = append(children[ppid], procInfo{
			pid:     pid,
			ppid:    ppid,
			cmdline: cmdline,
			env:     envMap,
			state:   state,
		})
	}
	var out []procInfo
	queue := []int{rootPID}
	seen := map[int]bool{rootPID: true}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, ch := range children[cur] {
			if seen[ch.pid] {
				continue
			}
			seen[ch.pid] = true
			if ch.state != "Z" {
				out = append(out, ch)
			}
			queue = append(queue, ch.pid)
		}
	}
	return out
}

func matchingSessionPIDs(env e2eHarnessEnv) []int {
	var pids []int
	wantEnv := ""
	if env.processEnvKey != "" {
		wantEnv = os.Getenv(env.processEnvKey)
	}
	for _, p := range linuxDescendants(os.Getpid()) {
		if wantEnv != "" && p.env[env.processEnvKey] != wantEnv {
			continue
		}
		if len(env.processMatch) == 0 {
			pids = append(pids, p.pid)
			continue
		}
		for _, pat := range env.processMatch {
			if strings.Contains(p.cmdline, pat) {
				pids = append(pids, p.pid)
				break
			}
		}
	}
	return pids
}

func buildRuntimeEnvMap() map[string]string {
	out := make(map[string]string)
	for _, kv := range os.Environ() {
		if k, v, ok := strings.Cut(kv, "="); ok {
			out[k] = v
		}
	}
	return out
}

// TestHarnessE2ELifecycle mirrors 0.3 lifecycle_application.py against the real CLI:
// 1. OpenSession + CloseSession(timeout=0)
// 2. OpenSession + external SIGTERM + hold harness.source.closed + CloseSession(timeout=0)
// 3. OpenSession + CloseSession(timeout=600s) cancelled immediately via 0s context
// 4. Verify 3 harness.source.closed events matching contiguous 1..sequence sent/received frames and 0 leaked children.
func TestHarnessE2ELifecycle(t *testing.T) {
	env := loadE2EHarnessEnv(t)

	var (
		holdMu         sync.Mutex
		raceSessionID  string
		closeEntered   = make(chan struct{})
		closeEnteredOK bool
		closeReleased  = make(chan struct{})
		closeCancelled bool
	)

	hold := func(ctx context.Context, entry host.AuditEntry) <-chan struct{} {
		if entry.Type != "harness.source.closed" {
			return nil
		}
		holdMu.Lock()
		target := raceSessionID
		holdMu.Unlock()
		sid := fmt.Sprint(entry.Context["session_id"])
		if target == "" || sid != target {
			return nil
		}
		holdMu.Lock()
		if !closeEnteredOK {
			closeEnteredOK = true
			close(closeEntered)
		}
		holdMu.Unlock()
		ch := make(chan struct{})
		go func() {
			defer close(ch)
			select {
			case <-closeReleased:
			case <-ctx.Done():
				holdMu.Lock()
				closeCancelled = true
				holdMu.Unlock()
			}
		}()
		return ch
	}

	adapter, auditRec, cleanup := startRealHarnessAdapter(t, env, "lifecycle", hold)
	defer func() {
		select {
		case <-closeReleased:
		default:
			close(closeReleased)
		}
		cleanup()
	}()

	ctx := context.Background()
	rtEnv := buildRuntimeEnvMap()

	// 1) Open session and stop immediately with zero shutdown budget.
	s1ID := uuid.NewV7().String()
	openCtx1, cancel1 := context.WithTimeout(ctx, 60*time.Second)
	res1, err := adapter.OpenSession(openCtx1, harness.OpenSessionInput{
		SessionID:         s1ID,
		Workspace:         env.workspace,
		SandboxPolicy:     "workspace-write",
		Env:               rtEnv,
		StartupTimeoutMs:  30000,
		ShutdownTimeoutMs: 0,
	}, func(harness.Event) {})
	cancel1()
	if err != nil {
		t.Fatalf("lifecycle session 1 OpenSession: %v", err)
	}
	closeCtx1, closeCancel1 := context.WithTimeout(ctx, 15*time.Second)
	if err := adapter.CloseSession(closeCtx1, res1.SessionID); err != nil {
		t.Logf("lifecycle session 1 zero-budget CloseSession returned: %v", err)
	}
	closeCancel1()

	// 2) Open session, externally SIGTERM the real CLI process, and race CloseSession while holding source.closed.
	existing := make(map[int]bool)
	for _, pid := range matchingSessionPIDs(env) {
		existing[pid] = true
	}
	s2ID := uuid.NewV7().String()
	holdMu.Lock()
	raceSessionID = s2ID
	holdMu.Unlock()

	openCtx2, cancel2 := context.WithTimeout(ctx, 60*time.Second)
	res2, err := adapter.OpenSession(openCtx2, harness.OpenSessionInput{
		SessionID:         s2ID,
		Workspace:         env.workspace,
		SandboxPolicy:     "workspace-write",
		Env:               rtEnv,
		StartupTimeoutMs:  30000,
		ShutdownTimeoutMs: 0,
	}, func(harness.Event) {})
	cancel2()
	if err != nil {
		t.Fatalf("lifecycle session 2 OpenSession: %v", err)
	}

	var newPIDs []int
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		newPIDs = nil
		for _, pid := range matchingSessionPIDs(env) {
			if !existing[pid] {
				newPIDs = append(newPIDs, pid)
			}
		}
		if len(newPIDs) > 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if len(newPIDs) != 1 {
		t.Fatalf("lifecycle session 2: expected 1 new CLI process, found %v", newPIDs)
	}
	_ = syscall.Kill(newPIDs[0], syscall.SIGTERM)

	if env.exitClosesSource {
		select {
		case <-closeEntered:
		case <-time.After(15 * time.Second):
			t.Fatalf("lifecycle session 2: timed out waiting for watcher source.closed hold")
		}
		c2, cc2 := context.WithTimeout(ctx, 15*time.Second)
		_ = adapter.CloseSession(c2, res2.SessionID)
		cc2()
	} else {
		c2, cc2 := context.WithTimeout(ctx, 15*time.Second)
		go func() {
			defer cc2()
			_ = adapter.CloseSession(c2, res2.SessionID)
		}()
		select {
		case <-closeEntered:
		case <-time.After(15 * time.Second):
			t.Fatalf("lifecycle session 2: timed out waiting for closeSession source.closed hold")
		}
	}
	close(closeReleased)
	time.Sleep(500 * time.Millisecond)

	// 3) Open session and cancel CloseSession(timeout=600s) immediately via 0s context.
	s3ID := uuid.NewV7().String()
	openCtx3, cancel3 := context.WithTimeout(ctx, 60*time.Second)
	res3, err := adapter.OpenSession(openCtx3, harness.OpenSessionInput{
		SessionID:         s3ID,
		Workspace:         env.workspace,
		SandboxPolicy:     "workspace-write",
		Env:               rtEnv,
		StartupTimeoutMs:  30000,
		ShutdownTimeoutMs: 600000,
	}, func(harness.Event) {})
	cancel3()
	if err != nil {
		t.Fatalf("lifecycle session 3 OpenSession: %v", err)
	}
	zeroCtx, zeroCancel := context.WithTimeout(ctx, 0)
	stopErr := adapter.CloseSession(zeroCtx, res3.SessionID)
	zeroCancel()
	if stopErr == nil {
		t.Fatalf("lifecycle session 3: expected error on 0s-timeout CloseSession, got nil")
	}

	// Shut down adapter cleanly so all final source.closed audits flush and all processes exit.
	cleanup()
	time.Sleep(500 * time.Millisecond)

	// Verify audit continuity across all 3 sessions and zero leaked children.
	asInt64 := func(v any) int64 {
		switch n := v.(type) {
		case int64:
			return n
		case int:
			return int64(n)
		case float64:
			return int64(n)
		default:
			return 0
		}
	}
	entries := auditRec.snapshot()
	bySource := map[string][]int64{}
	closed := map[string]int64{}
	for _, ev := range entries {
		switch ev.Type {
		case "harness.source.sent", "harness.source.received":
			sid := fmt.Sprint(ev.Payload["source_id"])
			bySource[sid] = append(bySource[sid], asInt64(ev.Payload["sequence"]))
		case "harness.source.closed":
			sid := fmt.Sprint(ev.Payload["source_id"])
			closed[sid] = asInt64(ev.Payload["sequence"])
		}
	}
	holdMu.Lock()
	wasCancelled := closeCancelled
	holdMu.Unlock()
	if wasCancelled {
		t.Fatalf("lifecycle: harness.source.closed audit was cancelled during race stop")
	}
	if len(bySource) == 0 || len(closed) < 3 {
		t.Fatalf("lifecycle: expected >=3 closed sources with sent/received messages, got sources=%d closed=%d", len(bySource), len(closed))
	}
	for sid, cseq := range closed {
		seqs := bySource[sid]
		sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
		if int64(len(seqs)) != cseq {
			t.Fatalf("lifecycle: source %s closed sequence=%d != observed messages=%d", sid, cseq, len(seqs))
		}
		for i, s := range seqs {
			if s != int64(i+1) {
				t.Fatalf("lifecycle: source %s non-contiguous sequence at %d: got %d", sid, i, s)
			}
		}
	}
	// Verify zero leaked CLI children.
	leakedDeadline := time.Now().Add(5 * time.Second)
	var live []int
	for time.Now().Before(leakedDeadline) {
		live = matchingSessionPIDs(env)
		if len(live) == 0 {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	if len(live) > 0 {
		t.Fatalf("lifecycle: leaked owned CLI children after cleanup: %v", live)
	}
	t.Logf("PASS lifecycle: %d sources verified contiguous, 0 leaked children", len(closed))
}

func extractSteeringMarkers(provider, direction string, packet map[string]any) (sentID, settledID string, isResult bool) {
	switch provider {
	case "codex":
		if direction == "sent" {
			m, _ := packet["method"].(string)
			if m == "turn/start" || m == "turn/steer" {
				sentID = fmt.Sprint(packet["id"])
			}
		} else if direction == "received" {
			if _, hasMethod := packet["method"]; !hasMethod {
				if _, hasRes := packet["result"]; hasRes {
					settledID = fmt.Sprint(packet["id"])
				}
			}
			if packet["method"] == "turn/completed" {
				isResult = true
			}
		}
	case "claudecode":
		if direction == "sent" && packet["type"] == "user" {
			sentID = fmt.Sprint(packet["uuid"])
		}
		if packet["type"] == "command_lifecycle" {
			switch fmt.Sprint(packet["state"]) {
			case "completed", "cancelled", "discarded", "refused":
				settledID = fmt.Sprint(packet["command_uuid"])
			}
		}
		if packet["type"] == "result" {
			isResult = true
		}
	case "antigravity":
		if direction == "sent" && packet["method"] == "session/prompt" {
			sentID = fmt.Sprint(packet["id"])
		}
		if direction == "received" {
			if _, hasMethod := packet["method"]; !hasMethod {
				if idVal, ok := packet["id"]; ok && idVal != nil {
					settledID = fmt.Sprint(idVal)
				}
				if res, ok := packet["result"].(map[string]any); ok {
					if _, hasStop := res["stopReason"]; hasStop {
						isResult = true
					}
				}
			}
		}
	}
	return
}

// TestHarnessE2ESteering mirrors 0.3 steering_application.py against the real CLI + gateway:
// 1. StartTurn(burst) + 16 rapid SteerTurn calls (all 16 must return true)
// 2. Verify exactly 1 turn_completed, 0 failed/cancelled, all 17 inputs sent & settled before completion
// 3. Verify post-turn SteerTurn returns false
// 4. Continued turn on same session completes cleanly with 1 input.
func TestHarnessE2ESteering(t *testing.T) {
	env := loadE2EHarnessEnv(t)
	adapter, auditRec, cleanup := startRealHarnessAdapter(t, env, "steering", nil)
	defer cleanup()

	ctx := context.Background()
	rtEnv := buildRuntimeEnvMap()

	var (
		evMu       sync.Mutex
		turnEvs    = map[string][]harness.Event{}
		startedChs = map[string]chan struct{}{}
		doneChans  = map[string]chan struct{}{}
	)
	getStartedCh := func(tid string) chan struct{} {
		evMu.Lock()
		defer evMu.Unlock()
		ch := startedChs[tid]
		if ch == nil {
			ch = make(chan struct{})
			startedChs[tid] = ch
		}
		return ch
	}
	getDoneCh := func(tid string) chan struct{} {
		evMu.Lock()
		defer evMu.Unlock()
		ch := doneChans[tid]
		if ch == nil {
			ch = make(chan struct{})
			doneChans[tid] = ch
		}
		return ch
	}

	sid := uuid.NewV7().String()
	openCtx, openCancel := context.WithTimeout(ctx, 60*time.Second)
	res, err := adapter.OpenSession(openCtx, harness.OpenSessionInput{
		SessionID:        sid,
		Workspace:        env.workspace,
		SandboxPolicy:    "workspace-write",
		Env:              rtEnv,
		StartupTimeoutMs: 30000,
	}, func(ev harness.Event) {
		if ev.Type == "approval_requested" && ev.RequestID != "" {
			go func(reqID string) {
				ac, acc := context.WithTimeout(ctx, 15*time.Second)
				defer acc()
				_ = adapter.RespondApproval(ac, sid, reqID, "approve:once", "")
			}(ev.RequestID)
		}
		if ev.TurnID != "" {
			evMu.Lock()
			turnEvs[ev.TurnID] = append(turnEvs[ev.TurnID], ev)
			if ev.Type == "turn_started" {
				if ch := startedChs[ev.TurnID]; ch != nil {
					select {
					case <-ch:
					default:
						close(ch)
					}
				}
			}
			if ev.Type == "turn_completed" || ev.Type == "turn_failed" || ev.Type == "turn_cancelled" {
				if ch := doneChans[ev.TurnID]; ch != nil {
					select {
					case <-ch:
					default:
						close(ch)
					}
				}
			}
			evMu.Unlock()
		}
	})
	openCancel()
	if err != nil {
		t.Fatalf("steering OpenSession: %v", err)
	}
	defer func() {
		cc, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		_ = adapter.CloseSession(cc, res.SessionID)
	}()

	verifyTurn := func(turnID string, expectedInputs int) {
		evMu.Lock()
		evs := append([]harness.Event(nil), turnEvs[turnID]...)
		evMu.Unlock()
		completedCount := 0
		for _, ev := range evs {
			if ev.Type == "turn_completed" {
				completedCount++
			}
			if ev.Type == "turn_failed" || ev.Type == "turn_cancelled" {
				t.Fatalf("steering turn %s unexpected terminal event: %+v", turnID, ev)
			}
		}
		if completedCount != 1 {
			t.Fatalf("steering turn %s completed count = %d, want 1 (events=%+v)", turnID, completedCount, evs)
		}
		sent := []string{}
		sentSet := map[string]bool{}
		settled := map[string]bool{}
		results := 0
		for _, ae := range auditRec.snapshot() {
			if fmt.Sprint(ae.Context["turn_id"]) != turnID {
				continue
			}
			if ae.Type != "harness.source.sent" && ae.Type != "harness.source.received" {
				continue
			}
			rawData, _ := ae.Payload["data"].(string)
			var pkt map[string]any
			if err := json.Unmarshal([]byte(rawData), &pkt); err != nil {
				continue
			}
			dir := strings.TrimPrefix(ae.Type, "harness.source.")
			sID, setID, isRes := extractSteeringMarkers(env.providerKind, dir, pkt)
			if sID != "" {
				sent = append(sent, sID)
				sentSet[sID] = true
			}
			if setID != "" {
				settled[setID] = true
			}
			if isRes {
				results++
			}
		}
		if len(sent) != expectedInputs || len(sentSet) != expectedInputs {
			t.Fatalf("steering turn %s sent=%d (unique=%d), want %d (sent=%v)", turnID, len(sent), len(sentSet), expectedInputs, sent)
		}
		for _, id := range sent {
			if !settled[id] {
				t.Fatalf("steering turn %s input %s was not settled before completion (settled=%v)", turnID, id, settled)
			}
		}
		if results == 0 {
			t.Fatalf("steering turn %s observed 0 provider results", turnID)
		}
		t.Logf("verified steering turn %s: inputs=%d settled=%d results=%d", turnID, len(sent), len(settled), results)
	}

	// Burst turn: 1 startTurn + 16 rapid steerTurn calls.
	burstID := uuid.NewV7().String()
	burstStarted := getStartedCh(burstID)
	burstDone := getDoneCh(burstID)
	burstErrCh := make(chan error, 1)
	go func() {
		_, err := adapter.StartTurn(ctx, res.SessionID, harness.TurnInput{
			TurnID:    burstID,
			InputText: env.steeringInput,
		})
		burstErrCh <- err
	}()
	select {
	case <-burstStarted:
	case err := <-burstErrCh:
		t.Fatalf("steering burst StartTurn exited before turn_started: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatalf("steering burst timed out waiting for turn_started")
	}
	for i := range 16 {
		sc, scc := context.WithTimeout(ctx, 30*time.Second)
		accepted, err := adapter.SteerTurn(sc, res.SessionID, burstID, env.steeringInput)
		scc()
		if err != nil || !accepted {
			t.Fatalf("steering burst call #%d failed: accepted=%v err=%v", i+1, accepted, err)
		}
	}
	if err := <-burstErrCh; err != nil {
		t.Fatalf("steering burst StartTurn failed: %v", err)
	}
	select {
	case <-burstDone:
	case <-time.After(10 * time.Second):
		t.Fatalf("steering burst turn_completed event did not arrive")
	}
	verifyTurn(burstID, 17)

	// Post-turn steer MUST be rejected (returns false).
	postCtx, postCancel := context.WithTimeout(ctx, 30*time.Second)
	postAccepted, postErr := adapter.SteerTurn(postCtx, res.SessionID, burstID, env.steeringInput)
	postCancel()
	if postErr != nil {
		t.Fatalf("post-turn SteerTurn returned error: %v", postErr)
	}
	if postAccepted {
		t.Fatalf("post-turn SteerTurn was unexpectedly accepted after turn completion")
	}

	// Continued turn on the same session must succeed with 1 input.
	contID := uuid.NewV7().String()
	contDone := getDoneCh(contID)
	if _, err := adapter.StartTurn(ctx, res.SessionID, harness.TurnInput{
		TurnID:    contID,
		InputText: env.steeringInput,
	}); err != nil {
		t.Fatalf("continued StartTurn failed: %v", err)
	}
	select {
	case <-contDone:
	case <-time.After(10 * time.Second):
		t.Fatalf("continued turn_completed event did not arrive")
	}
	verifyTurn(contID, 1)
}

// TestHarnessE2EBoundary mirrors 0.3 contrib-claudecode/tests/boundary_application.py:
// Holds harness.source.received on Claude Code's first `result` packet before routing,
// fires 3 SteerTurn("/cost") calls right across the boundary, releases, and verifies all 4
// distinct user UUIDs settle cleanly with >=2 results and queued_turn_count == 0 on the first.
func TestHarnessE2EBoundary(t *testing.T) {
	env := loadE2EHarnessEnv(t)
	if env.providerKind != "claudecode" {
		t.Fatalf("TestHarnessE2EBoundary is ClaudeCode-specific (got BCN_E2E_PROVIDER=%q)", env.providerKind)
	}

	var (
		gateMu       sync.Mutex
		gateTurnID   string
		gateEntered  = make(chan struct{})
		gateReleased = make(chan struct{})
	)
	hold := func(_ context.Context, entry host.AuditEntry) <-chan struct{} {
		if entry.Type != "harness.source.received" {
			return nil
		}
		gateMu.Lock()
		target := gateTurnID
		gateMu.Unlock()
		if target == "" || fmt.Sprint(entry.Context["turn_id"]) != target {
			return nil
		}
		raw, _ := entry.Payload["data"].(string)
		var pkt map[string]any
		if err := json.Unmarshal([]byte(raw), &pkt); err != nil || pkt["type"] != "result" {
			return nil
		}
		gateMu.Lock()
		if gateTurnID != "" {
			gateTurnID = ""
			close(gateEntered)
		}
		gateMu.Unlock()
		return gateReleased
	}

	adapter, auditRec, cleanup := startRealHarnessAdapter(t, env, "boundary", hold)
	defer func() {
		select {
		case <-gateReleased:
		default:
			close(gateReleased)
		}
		cleanup()
	}()

	ctx := context.Background()
	rtEnv := buildRuntimeEnvMap()
	sid := uuid.NewV7().String()

	var (
		evMu    sync.Mutex
		turnEvs []harness.Event
		doneCh  = make(chan struct{})
	)
	openCtx, openCancel := context.WithTimeout(ctx, 60*time.Second)
	res, err := adapter.OpenSession(openCtx, harness.OpenSessionInput{
		SessionID:        sid,
		Workspace:        env.workspace,
		SandboxPolicy:    "workspace-write",
		Env:              rtEnv,
		StartupTimeoutMs: 30000,
	}, func(ev harness.Event) {
		if ev.Type == "approval_requested" && ev.RequestID != "" {
			go func(reqID string) {
				ac, acc := context.WithTimeout(ctx, 15*time.Second)
				defer acc()
				_ = adapter.RespondApproval(ac, sid, reqID, "approve:once", "")
			}(ev.RequestID)
		}
		evMu.Lock()
		turnEvs = append(turnEvs, ev)
		if ev.Type == "turn_completed" || ev.Type == "turn_failed" || ev.Type == "turn_cancelled" {
			select {
			case <-doneCh:
			default:
				close(doneCh)
			}
		}
		evMu.Unlock()
	})
	openCancel()
	if err != nil {
		t.Fatalf("boundary OpenSession: %v", err)
	}
	defer func() {
		cc, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		_ = adapter.CloseSession(cc, res.SessionID)
	}()

	boundaryID := uuid.NewV7().String()
	gateMu.Lock()
	gateTurnID = boundaryID
	gateMu.Unlock()

	turnErrCh := make(chan error, 1)
	go func() {
		_, err := adapter.StartTurn(ctx, res.SessionID, harness.TurnInput{
			TurnID:    boundaryID,
			InputText: "/cost",
		})
		turnErrCh <- err
	}()

	select {
	case <-gateEntered:
	case err := <-turnErrCh:
		t.Fatalf("boundary StartTurn exited before result gate triggered: err=%v", err)
	case <-time.After(90 * time.Second):
		t.Fatalf("boundary timed out waiting for result gate")
	}

	for i := range 3 {
		sc, scc := context.WithTimeout(ctx, 30*time.Second)
		accepted, err := adapter.SteerTurn(sc, res.SessionID, boundaryID, "/cost")
		scc()
		if err != nil || !accepted {
			close(gateReleased)
			t.Fatalf("boundary steer #%d failed: accepted=%v err=%v", i+1, accepted, err)
		}
	}
	close(gateReleased)

	if err := <-turnErrCh; err != nil {
		t.Fatalf("boundary StartTurn failed: %v", err)
	}
	select {
	case <-doneCh:
	case <-time.After(10 * time.Second):
		t.Fatalf("boundary turn_completed did not arrive")
	}

	evMu.Lock()
	evs := append([]harness.Event(nil), turnEvs...)
	evMu.Unlock()
	completedCount := 0
	for _, ev := range evs {
		if ev.Type == "turn_completed" {
			completedCount++
		}
		if ev.Type == "turn_failed" || ev.Type == "turn_cancelled" {
			t.Fatalf("boundary unexpected terminal event: %+v", ev)
		}
	}
	if completedCount != 1 {
		t.Fatalf("boundary completedCount=%d, want 1", completedCount)
	}

	sent := []string{}
	sentSet := map[string]bool{}
	settled := map[string]bool{}
	var results []map[string]any
	for _, ae := range auditRec.snapshot() {
		if fmt.Sprint(ae.Context["turn_id"]) != boundaryID {
			continue
		}
		if ae.Type != "harness.source.sent" && ae.Type != "harness.source.received" {
			continue
		}
		raw, _ := ae.Payload["data"].(string)
		var pkt map[string]any
		if err := json.Unmarshal([]byte(raw), &pkt); err != nil {
			continue
		}
		if ae.Type == "harness.source.sent" && pkt["type"] == "user" {
			uid := fmt.Sprint(pkt["uuid"])
			sent = append(sent, uid)
			sentSet[uid] = true
		}
		if pkt["type"] == "command_lifecycle" {
			switch fmt.Sprint(pkt["state"]) {
			case "completed", "cancelled", "discarded", "refused":
				settled[fmt.Sprint(pkt["command_uuid"])] = true
			}
		}
		if pkt["type"] == "result" {
			results = append(results, pkt)
		}
	}
	if len(sent) != 4 || len(sentSet) != 4 {
		t.Fatalf("boundary sent=%d unique=%d, want 4 (%v)", len(sent), len(sentSet), sent)
	}
	for _, uid := range sent {
		if !settled[uid] {
			t.Fatalf("boundary command %s not settled before turn_completed (settled=%v)", uid, settled)
		}
	}
	if len(results) < 2 {
		t.Fatalf("boundary expected >=2 result packets, got %d (%+v)", len(results), results)
	}
	if q, _ := results[0]["queued_turn_count"].(float64); q != 0 {
		t.Fatalf("boundary first result queued_turn_count=%v, want 0 (%+v)", results[0]["queued_turn_count"], results[0])
	}
	t.Logf("PASS boundary: 4 user commands settled across %d results (first queued_turn_count=0)", len(results))
}

var _ = errors.New
