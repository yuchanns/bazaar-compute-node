package server

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/starlink"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/store"
)

func newClient(t *testing.T, baseURL string) *http.Client {
	t.Helper()
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatalf("cookiejar: %v", err)
	}
	return &http.Client{
		Jar: jar,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func postForm(t *testing.T, client *http.Client, baseURL, reqPath string, vals url.Values) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, baseURL+reqPath, strings.NewReader(vals.Encode()))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Origin", baseURL)
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", reqPath, err)
	}
	return resp
}

func TestEndToEndServerUIAuthRBACShareSSEAndWorkspaceDownload(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()

	srv, adminPass, err := Open(ctx, Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("server.Open: %v", err)
	}
	if adminPass == "" {
		t.Fatal("expected initial generated admin password")
	}
	t.Cleanup(func() { _ = srv.Close(context.Background()) })

	ts := httptest.NewServer(srv.Web)
	t.Cleanup(ts.Close)

	// 1. Verify /healthz and /theme.css tokens (day & night).
	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz: resp=%v err=%v", resp, err)
	}
	resp.Body.Close()

	resp, err = http.Get(ts.URL + "/theme.css")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /theme.css: resp=%v err=%v", resp, err)
	}
	cssRaw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(cssRaw), `:root[data-theme="day"]`) ||
		!strings.Contains(string(cssRaw), `:root[data-theme="night"]`) ||
		!strings.Contains(string(cssRaw), `--saffron: #e39a1c;`) {
		t.Fatalf("theme.css missing expected 0.3 tokens:\n%s", string(cssRaw[:min(400, len(cssRaw))]))
	}

	// 2. Unauthenticated GET /computers redirects to /login; bare POST /login fails CSRF.
	adminClient := newClient(t, ts.URL)
	resp, err = adminClient.Get(ts.URL + "/computers")
	if err != nil || resp.StatusCode != http.StatusSeeOther || !strings.HasPrefix(resp.Header.Get("Location"), "/login") {
		t.Fatalf("expected redirect to /login, got %d loc=%q", resp.StatusCode, resp.Header.Get("Location"))
	}
	resp.Body.Close()

	bareReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/login", strings.NewReader("username=admin&password="+adminPass))
	bareReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	bareResp, err := adminClient.Do(bareReq)
	if err != nil || bareResp.StatusCode != http.StatusForbidden {
		t.Fatalf("bare POST without CSRF headers should return 403, got %d err=%v", bareResp.StatusCode, err)
	}
	bareResp.Body.Close()

	// 3. Sign in as admin.
	resp = postForm(t, adminClient, ts.URL, "/login", url.Values{
		"username": {"admin"},
		"password": {adminPass},
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther || resp.Header.Get("Location") != "/computers" {
		t.Fatalf("login failed: status=%d loc=%q", resp.StatusCode, resp.Header.Get("Location"))
	}

	// 4. Verify single-document /computers page (ZERO iframes, allowEval=false).
	resp, err = adminClient.Get(ts.URL + "/computers")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /computers: %v", err)
	}
	compPage, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	pageStr := string(compPage)
	if strings.Contains(strings.ToLower(pageStr), "<iframe") {
		t.Fatal("core BCS 0.5 page must contain ZERO iframes")
	}
	if !strings.Contains(pageStr, `"allowEval":false`) || !strings.Contains(pageStr, `"allowScriptTags":false`) {
		t.Fatal("missing HTMX allowEval/allowScriptTags hardening meta tag")
	}

	// 4b. Verify HTMX 4 target header ("main#main-view") returns fragment only (no duplicated shell/sidebar).
	hxReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/computers", nil)
	hxReq.Header.Set("HX-Request", "true")
	hxReq.Header.Set("HX-Target", "main#main-view")
	hxResp, err := adminClient.Do(hxReq)
	if err != nil || hxResp.StatusCode != http.StatusOK {
		t.Fatalf("HTMX GET /computers: %v", err)
	}
	hxBody, _ := io.ReadAll(hxResp.Body)
	hxResp.Body.Close()
	if strings.Contains(strings.ToLower(string(hxBody)), "<!doctype html>") || strings.Contains(string(hxBody), `<aside class="side">`) {
		t.Fatal("HTMX main#main-view navigation must return fragment only without full shell")
	}

	// 5. Enrol a computer through the UI and extract the one-time token.
	resp = postForm(t, adminClient, ts.URL, "/computers", url.Values{"name": {"studio-mac"}})
	enrolBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /computers failed: %d %s", resp.StatusCode, string(enrolBody))
	}
	tokenRe := regexp.MustCompile(`([0-9a-f-]{36}:[A-Za-z0-9_-]{32,})`)
	match := tokenRe.FindStringSubmatch(string(enrolBody))
	if len(match) < 2 {
		t.Fatalf("could not find one-time token in enrol response:\n%s", string(enrolBody))
	}
	token := match[1]
	compID := strings.SplitN(token, ":", 2)[0]

	// 6. Open SSE /events stream as admin BEFORE peer connects.
	sseCtx, sseCancel := context.WithCancel(ctx)
	defer sseCancel()
	sseReq, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, ts.URL+"/events", nil)
	sseResp, err := adminClient.Do(sseReq)
	if err != nil || sseResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /events: status=%v err=%v", sseResp, err)
	}
	defer sseResp.Body.Close()

	sseEvents := make(chan string, 16)
	go func() {
		sc := bufio.NewScanner(sseResp.Body)
		for sc.Scan() {
			line := sc.Text()
			if strings.HasPrefix(line, "event: ") {
				sseEvents <- strings.TrimPrefix(line, "event: ")
			}
		}
	}()

	// 7. Connect a Starlink v2 peer implementing agent sync + workspace list/read.
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/starlink/v2/ws"
	wsConn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{
		HTTPHeader:   http.Header{"Authorization": {"Bearer " + token}},
		Subprotocols: []string{starlink.Subprotocol},
	})
	if err != nil {
		t.Fatalf("dial starlink v2: %v", err)
	}
	defer wsConn.CloseNow()
	wsConn.SetReadLimit(starlink.MaxMessageBytes)

	_ = wsConn.Write(ctx, websocket.MessageBinary, starlink.EncodeFrame(&starlink.Frame{
		Version:  starlink.ProtocolVersion,
		Kind:     starlink.KindHello,
		Gen:      1,
		MetaJSON: `{"protocol":"starlink.v2","plugin":"starlink","version":"0.5.0-alpha.1"}`,
	}))
	_, rawAck, err := wsConn.Read(ctx)
	if err != nil {
		t.Fatalf("read HELLO_ACK: %v", err)
	}
	if ack, _ := starlink.DecodeFrame(rawAck); ack == nil || ack.Kind != starlink.KindHelloAck {
		t.Fatalf("expected HELLO_ACK, got %+v", ack)
	}

	rawPNG := append([]byte{0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A}, bytes.Repeat([]byte{0x42, 0x00, 0xFF}, 4096)...)
	peerClosed := make(chan error, 1)
	go func() {
		for {
			_, raw, err := wsConn.Read(context.Background())
			if err != nil {
				peerClosed <- err
				return
			}
			f, err := starlink.DecodeFrame(raw)
			if err != nil || f.Kind != starlink.KindRPCRequest {
				continue
			}
			var out *starlink.Frame
			switch f.Service + "." + f.Method {
			case "agent-configuration.list":
				out = &starlink.Frame{
					Kind: starlink.KindRPCResponse, ID: f.ID, Gen: 1, EOF: true,
					Payload: []byte(`{"kind":"result","value":[{"id":"kana","name":"Arima Kana","workspace":"/srv/ws/kana","channel":[{"kind":"lark"}],"harness":[{"kind":"codex"}]}]}`),
				}
			case "agent-activity.agents":
				out = &starlink.Frame{
					Kind: starlink.KindRPCResponse, ID: f.ID, Gen: 1, EOF: true,
					Payload: []byte(`{"kind":"result","value":{"kana":{"state":"running","working":true,"turns":[{"id":"t1"}]}}}`),
				}
			case "starlink-file.list":
				out = &starlink.Frame{
					Kind: starlink.KindRPCResponse, ID: f.ID, Gen: 1, EOF: true,
					Payload: []byte(`{"kind":"result","value":[{"name":"avatar.png","dir":false,"size":12296,"mod_time":1700000000}]}`),
				}
			case "starlink-file.read":
				out = &starlink.Frame{
					Kind: starlink.KindStreamChunk, ID: f.ID, Gen: 1, ChunkIndex: 0, EOF: true,
					ContentType: "image/png", TotalBytes: uint64(len(rawPNG)), Payload: rawPNG,
				}
			}
			if out != nil {
				_ = wsConn.Write(context.Background(), websocket.MessageBinary, starlink.EncodeFrame(out))
			}
		}
	}()

	// Wait for SSE events (computer.status + agents.updated).
	gotStatus, gotAgents := false, false
	deadline := time.After(4 * time.Second)
	for !(gotStatus && gotAgents) {
		select {
		case ev := <-sseEvents:
			if ev == "computer.status" {
				gotStatus = true
			}
			if ev == "agents.updated" {
				gotAgents = true
			}
		case <-deadline:
			t.Fatalf("timed out waiting for SSE events: status=%v agents=%v", gotStatus, gotAgents)
		}
	}

	// 8. Verify /agents page lists Arima Kana from local SQLite index.
	resp, err = adminClient.Get(ts.URL + "/agents")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /agents: %v", err)
	}
	agBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(agBody), "Arima Kana") || !strings.Contains(string(agBody), "lantern work") {
		t.Fatalf("agents page missing synced agent/lantern:\n%s", string(agBody))
	}

	// 9. Verify workspace directory browser + raw binary STREAM_CHUNK download + traversal rejection!
	resp, err = adminClient.Get(ts.URL + "/computers/" + compID + "/files?path=/srv/ws/kana")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET files: %v", err)
	}
	filesHTML, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	filesStr := string(filesHTML)
	wantDLHref := "/computers/" + compID + "/files/download?path=%2fsrv%2fws%2fkana%2favatar.png"
	if !strings.Contains(filesStr, "avatar.png") || !strings.Contains(filesStr, wantDLHref) || strings.Contains(filesStr, "%252") {
		t.Fatalf("files listing missing single-escaped download link %q:\n%s", wantDLHref, filesStr)
	}
	if !strings.Contains(filesStr, "hx-history-elt") || !strings.Contains(filesStr, "__bcsSSE") {
		t.Fatal("shell missing hx-history-elt or singleton SSE guard")
	}

	resp, err = adminClient.Get(ts.URL + wantDLHref)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET download: status=%v err=%v", resp, err)
	}
	dlBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.Header.Get("Content-Type") != "image/png" || !bytes.Equal(dlBytes, rawPNG) {
		t.Fatalf("download mismatch: ct=%q len=%d", resp.Header.Get("Content-Type"), len(dlBytes))
	}

	resp, err = adminClient.Get(ts.URL + "/computers/" + compID + "/files/download?path=/srv/ws/kana/../../etc/passwd")
	if err != nil || resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("path traversal should be rejected with 400, got %d", resp.StatusCode)
	}
	resp.Body.Close()

	// 10. Create a non-admin account, verify RBAC isolation, then share computer as viewer.
	resp = postForm(t, adminClient, ts.URL, "/settings/accounts", url.Values{
		"name":         {"viewer1"},
		"display_name": {"Viewer One"},
		"password":     {"viewer-pass-123"},
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("create viewer account failed: %d", resp.StatusCode)
	}
	viewerAcc, err := srv.Store.GetAccountByName(ctx, "viewer1")
	if err != nil {
		t.Fatalf("GetAccountByName viewer1: %v", err)
	}

	viewerClient := newClient(t, ts.URL)
	resp = postForm(t, viewerClient, ts.URL, "/login", url.Values{
		"username": {"viewer1"},
		"password": {"viewer-pass-123"},
	})
	resp.Body.Close()

	// Before sharing: viewer gets 403 on computer detail, computer enrol, and /settings/accounts.
	resp, _ = viewerClient.Get(ts.URL + "/computers/" + compID)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("unshared viewer should get 403, got %d", resp.StatusCode)
	}
	resp = postForm(t, viewerClient, ts.URL, "/computers", url.Values{"name": {"rogue-node"}})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("unprivileged viewer enrol should get 403, got %d", resp.StatusCode)
	}
	resp, _ = viewerClient.Get(ts.URL + "/settings/accounts")
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("non-admin should get 403 on /settings/accounts, got %d", resp.StatusCode)
	}

	// Grant viewer1 an agents.view-only role and verify /agents/{cid}/{aid} returns 200
	// even while /computers/{cid} remains 403.
	agentViewerRole, err := srv.Store.SaveRole(ctx, "", "agent-observer", "View agents only", []string{"agents.view"})
	if err != nil {
		t.Fatalf("SaveRole agent-observer: %v", err)
	}
	if err := srv.Store.SetAccountRoles(ctx, viewerAcc.ID, []string{agentViewerRole.ID}); err != nil {
		t.Fatalf("SetAccountRoles: %v", err)
	}
	resp, _ = viewerClient.Get(ts.URL + "/agents/" + compID + "/kana")
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("agents.view role should open agent detail (200), got %d", resp.StatusCode)
	}
	resp, _ = viewerClient.Get(ts.URL + "/computers/" + compID)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("agents.view-only role should still get 403 on computer detail, got %d", resp.StatusCode)
	}
	// Verify agents.view-only account receives agents.updated SSE invalidations (while not receiving computer.status).
	agSSECtx, agSSECancel := context.WithCancel(ctx)
	agSSEReq, _ := http.NewRequestWithContext(agSSECtx, http.MethodGet, ts.URL+"/events", nil)
	agSSEResp, err := viewerClient.Do(agSSEReq)
	if err != nil || agSSEResp.StatusCode != http.StatusOK {
		t.Fatalf("viewer GET /events: %v", err)
	}
	agSSECh := make(chan string, 8)
	go func() {
		sc := bufio.NewScanner(agSSEResp.Body)
		for sc.Scan() {
			if strings.HasPrefix(sc.Text(), "event: ") {
				agSSECh <- strings.TrimPrefix(sc.Text(), "event: ")
			}
		}
	}()
	// Publish both computer.status (must be filtered out) and agents.updated (must be delivered).
	time.Sleep(50 * time.Millisecond)
	srv.Hub.Bus().Publish(starlink.Event{Topic: "computer.status", ComputerID: compID})
	srv.Hub.Bus().Publish(starlink.Event{Topic: "agents.updated", ComputerID: compID})
	select {
	case ev := <-agSSECh:
		if ev != "agents.updated" {
			t.Fatalf("agents.view SSE got unexpected event %q, want agents.updated", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("agents.view SSE did not receive agents.updated")
	}
	agSSECancel()
	agSSEResp.Body.Close()
	if err := srv.Store.SetAccountRoles(ctx, viewerAcc.ID, nil); err != nil {
		t.Fatalf("clear viewer roles: %v", err)
	}

	// Admin shares computer as viewer.
	resp = postForm(t, adminClient, ts.URL, "/computers/"+compID+"/share", url.Values{
		"account_id": {viewerAcc.ID},
		"role":       {"viewer"},
	})
	resp.Body.Close()

	// After sharing as viewer: viewer can view detail (200), but CANNOT rename/rotate/delete (403).
	resp, _ = viewerClient.Get(ts.URL + "/computers/" + compID)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("shared viewer should get 200, got %d", resp.StatusCode)
	}
	resp = postForm(t, viewerClient, ts.URL, "/computers/"+compID+"/rename", url.Values{"name": {"hacked"}})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("viewer rename should get 403, got %d", resp.StatusCode)
	}

	// Upgrade share to operator: can rename (303), but still CANNOT rotate-token or delete (403).
	resp = postForm(t, adminClient, ts.URL, "/computers/"+compID+"/share", url.Values{
		"account_id": {viewerAcc.ID},
		"role":       {"operator"},
	})
	resp.Body.Close()
	resp = postForm(t, viewerClient, ts.URL, "/computers/"+compID+"/rename", url.Values{"name": {"studio-mac-v2"}})
	resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("operator rename should get 303, got %d", resp.StatusCode)
	}
	resp = postForm(t, viewerClient, ts.URL, "/computers/"+compID+"/rotate-token", url.Values{})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("operator rotate-token should get 403, got %d", resp.StatusCode)
	}
	resp = postForm(t, viewerClient, ts.URL, "/computers/"+compID+"/delete", url.Values{})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("operator delete should get 403, got %d", resp.StatusCode)
	}

	// 11. Admin rotates token -> kicks active WS with 4001.
	resp = postForm(t, adminClient, ts.URL, "/computers/"+compID+"/rotate-token", url.Values{})
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("rotate token failed: %d", resp.StatusCode)
	}
	select {
	case err := <-peerClosed:
		if websocket.CloseStatus(err) != 4001 {
			t.Fatalf("expected WS 4001 close on rotate, got %d (%v)", websocket.CloseStatus(err), err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("peer was not closed after token rotation")
	}

	// 12. Verify multi-batch audit retention sweeper drains >1 batch cleanly.
	records := make([]store.AuditRecordInput, 7)
	for i := range records {
		records[i] = store.AuditRecordInput{Seq: int64(100 + i), EventName: "test.ev", OccurredAtMs: 1, PayloadJSON: "{}"}
	}
	if _, err := srv.Store.IngestAuditBatch(ctx, compID, "run-sweep", 100, 106, 0, records); err != nil {
		t.Fatalf("IngestAuditBatch: %v", err)
	}
	swept := srv.sweepExpiredAudit(ctx, time.Now().UnixMilli()+60_000, 3)
	if swept != 7 {
		t.Fatalf("sweepExpiredAudit drained %d rows, want 7", swept)
	}

	// 13. Deleting an account that owns an online computer tears down its live WS session (4001) and OnlineCount.
	ownedComp, ownedTok, err := srv.Store.EnrolComputer(ctx, "viewer-owned-node", viewerAcc.ID)
	if err != nil {
		t.Fatalf("EnrolComputer viewer-owned: %v", err)
	}
	ownedWS, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{
		HTTPHeader:   http.Header{"Authorization": {"Bearer " + ownedTok}},
		Subprotocols: []string{starlink.Subprotocol},
	})
	if err != nil {
		t.Fatalf("dial ownedWS: %v", err)
	}
	defer ownedWS.CloseNow()
	_ = ownedWS.Write(ctx, websocket.MessageBinary, starlink.EncodeFrame(&starlink.Frame{
		Version: starlink.ProtocolVersion, Kind: starlink.KindHello, Gen: 1,
	}))
	_, _, _ = ownedWS.Read(ctx) // HELLO_ACK
	if !srv.Hub.IsOnline(ownedComp.ID) {
		t.Fatal("expected viewer-owned computer online")
	}
	ownedClosed := make(chan error, 1)
	go func() {
		for {
			if _, _, err := ownedWS.Read(context.Background()); err != nil {
				ownedClosed <- err
				return
			}
		}
	}()
	resp = postForm(t, adminClient, ts.URL, "/settings/accounts/"+viewerAcc.ID+"/delete", url.Values{})
	resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("delete viewer account failed: %d", resp.StatusCode)
	}
	select {
	case err := <-ownedClosed:
		if websocket.CloseStatus(err) != 4001 {
			t.Fatalf("owned computer expected WS 4001 on owner delete, got %d (%v)", websocket.CloseStatus(err), err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("owned computer session was not torn down when owner account was deleted")
	}
	if srv.Hub.IsOnline(ownedComp.ID) {
		t.Fatal("deleted owner's computer still marked online")
	}

	// 14. Settings directory exposes a reachable sign-out form for narrow screens where .side .me is hidden.
	resp, err = adminClient.Get(ts.URL + "/settings/appearance")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /settings/appearance: %v %d", err, resp.StatusCode)
	}
	settingsRaw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	settingsBody := string(settingsRaw)
	if !strings.Contains(settingsBody, `class="leave"`) || !strings.Contains(settingsBody, `action="/logout"`) {
		t.Fatal("expected /settings/appearance to expose sign-out form for narrow screens")
	}
}
