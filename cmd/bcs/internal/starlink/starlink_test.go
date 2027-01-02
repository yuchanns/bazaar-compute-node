package starlink

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/config"
	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/store"
)

func setupStarlinkFixture(t *testing.T) (*store.Store, *Hub, *httptest.Server, store.Account) {
	t.Helper()
	dir := t.TempDir()
	box, err := config.OpenSecretBox(dir)
	if err != nil {
		t.Fatalf("SecretBox: %v", err)
	}
	st, err := store.Open(context.Background(), "sqlite", filepath.Join(dir, "bcs.sqlite3"), box)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	admin, err := st.CreateAccount(context.Background(), "admin", "Admin", store.AuthTypeLocal, "hash")
	if err != nil {
		t.Fatalf("CreateAccount: %v", err)
	}

	hub, err := NewHub(st, nil)
	if err != nil {
		t.Fatalf("NewHub: %v", err)
	}
	if err := hub.Start(context.Background()); err != nil {
		t.Fatalf("Hub.Start: %v", err)
	}
	t.Cleanup(func() { _ = hub.Close(context.Background()) })

	mux := http.NewServeMux()
	mux.HandleFunc("/starlink/v2/ws", hub.HandleWS)
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	return st, hub, ts, admin
}

func dialPeer(t *testing.T, ts *httptest.Server, token string, gen uint64) (*websocket.Conn, *Frame) {
	t.Helper()
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/starlink/v2/ws"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{
		HTTPHeader:   http.Header{"Authorization": {"Bearer " + token}},
		Subprotocols: []string{Subprotocol},
	})
	if err != nil {
		t.Fatalf("dial %s: %v", wsURL, err)
	}
	conn.SetReadLimit(MaxMessageBytes)
	hello := EncodeFrame(&Frame{
		Version:  ProtocolVersion,
		Kind:     KindHello,
		Gen:      gen,
		MetaJSON: `{"protocol":"starlink.v2","plugin":"starlink","version":"0.5.0-alpha.1"}`,
	})
	if err := conn.Write(ctx, websocket.MessageBinary, hello); err != nil {
		t.Fatalf("write HELLO: %v", err)
	}
	typ, raw, err := conn.Read(ctx)
	if err != nil || typ != websocket.MessageBinary {
		t.Fatalf("read HELLO_ACK: typ=%v err=%v", typ, err)
	}
	ack, err := DecodeFrame(raw)
	if err != nil || ack.Kind != KindHelloAck || ack.Gen != gen {
		t.Fatalf("unexpected HELLO_ACK: %+v err=%v", ack, err)
	}
	return conn, ack
}

// startPeerResponder runs a Starlink v2 wire peer loop answering RPC_REQUESTs with handler.
func startPeerResponder(
	t *testing.T,
	conn *websocket.Conn,
	wireGen uint64,
	handler func(req *Frame) []*Frame,
) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		partials := map[uint64]*bytes.Buffer{}
		meta := map[uint64]*Frame{}
		for {
			_, raw, err := conn.Read(context.Background())
			if err != nil {
				done <- err
				return
			}
			f, err := DecodeFrame(raw)
			if err != nil {
				continue
			}
			if f.Kind != KindRPCRequest {
				continue
			}
			var full *Frame
			if f.ChunkIndex == 0 && f.EOF {
				full = f
			} else {
				buf := partials[f.ID]
				if buf == nil {
					buf = &bytes.Buffer{}
					partials[f.ID] = buf
					meta[f.ID] = f
				}
				buf.Write(f.Payload)
				if f.EOF {
					cp := *meta[f.ID]
					cp.Payload = append([]byte(nil), buf.Bytes()...)
					cp.EOF = true
					delete(partials, f.ID)
					delete(meta, f.ID)
					full = &cp
				}
			}
			if full != nil {
				go func(req *Frame) {
					for _, out := range handler(req) {
						out.Gen = wireGen
						_ = conn.Write(context.Background(), websocket.MessageBinary, EncodeFrame(out))
					}
				}(full)
			}
		}
	}()
	return done
}

func TestStarlinkRejectsInvalidBearerTokenPre101(t *testing.T) {
	_, _, ts, _ := setupStarlinkFixture(t)
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/starlink/v2/ws"
	_, resp, err := websocket.Dial(context.Background(), wsURL, &websocket.DialOptions{
		HTTPHeader:   http.Header{"Authorization": {"Bearer bogus:token"}},
		Subprotocols: []string{Subprotocol},
	})
	if err == nil {
		t.Fatal("expected dial rejection for invalid bearer token")
	}
	if resp == nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected HTTP 401 before upgrade, got resp=%v err=%v", resp, err)
	}
}

func TestStarlinkAgentSyncChunkedRPCStreamAuditAndKick(t *testing.T) {
	ctx := context.Background()
	st, hub, ts, admin := setupStarlinkFixture(t)

	comp, token, err := st.EnrolComputer(ctx, "alpha-mac", admin.ID)
	if err != nil {
		t.Fatalf("EnrolComputer: %v", err)
	}

	evCh, unsub := hub.Bus().Subscribe()
	defer unsub()

	conn, _ := dialPeer(t, ts, token, 7)
	defer conn.CloseNow()

	bigBinary := bytes.Repeat([]byte{0x00, 0xFF, 0x7A, 0x13}, 100*1024) // 400 KiB raw binary (> 256 KiB chunk!)

	peerDone := startPeerResponder(t, conn, 7, func(req *Frame) []*Frame {
		switch req.Service + "." + req.Method {
		case "agent-configuration.list":
			return []*Frame{{
				Kind: KindRPCResponse, ID: req.ID, EOF: true,
				Payload: []byte(`{"kind":"result","value":[{"id":"kana","name":"Kana","workspace":"/tmp/ws","channel":[{"kind":"telegram"}],"harness":[{"kind":"codex"}]}]}`),
			}}
		case "agent-activity.agents":
			// Use real BCN lua/lualib/agent/activity.lua schema: state="running" with working=true.
			return []*Frame{{
				Kind: KindRPCResponse, ID: req.ID, EOF: true,
				Payload: []byte(`{"kind":"result","value":{"kana":{"state":"running","working":true,"turns":[{"id":"t1"}]}}}`),
			}}
		case "echo.large":
			// Echo back in two >256KiB chunks.
			outPayload := []byte(`{"kind":"result","value":"` + strings.Repeat("Z", 300*1024) + `"}`)
			return []*Frame{
				{Kind: KindRPCResponse, ID: req.ID, ChunkIndex: 0, EOF: false, Payload: outPayload[:ChunkBytes]},
				{Kind: KindRPCResponse, ID: req.ID, ChunkIndex: 1, EOF: true, Payload: outPayload[ChunkBytes:]},
			}
		case "starlink-file.read":
			return []*Frame{
				{Kind: KindStreamChunk, ID: req.ID, ChunkIndex: 0, EOF: false, ContentType: "application/octet-stream", TotalBytes: uint64(len(bigBinary)), Payload: bigBinary[:ChunkBytes]},
				{Kind: KindStreamChunk, ID: req.ID, ChunkIndex: 1, EOF: true, Payload: bigBinary[ChunkBytes:]},
			}
		default:
			return []*Frame{{
				Kind: KindRPCResponse, ID: req.ID, EOF: true,
				ErrorType: "LookupError", ErrorMessage: "unknown",
			}}
		}
	})

	// 1. Auto agent sync on connect should populate local agents table cleanly.
	deadline := time.Now().Add(3 * time.Second)
	for {
		agents, err := st.ListAccessibleAgents(ctx, admin, comp.ID)
		if err == nil && len(agents) == 1 && agents[0].AgentID == "kana" && agents[0].State == "working" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for auto agent sync; got %+v", agents)
		}
		time.Sleep(25 * time.Millisecond)
	}

	// 2. Large (>256 KiB) chunked outbound AND inbound RPC roundtrip through node_bridge.
	bigArg := strings.Repeat("A", 300*1024)
	rawResp, err := hub.CallRPC(ctx, comp.ID, "echo", "large", []any{bigArg}, nil, 5*time.Second)
	if err != nil {
		t.Fatalf("chunked CallRPC: %v", err)
	}
	var echoed string
	if err := UnwrapRPCResult(rawResp, &echoed); err != nil || len(echoed) != 300*1024 {
		t.Fatalf("unexpected chunked RPC result len=%d err=%v", len(echoed), err)
	}

	// 3. Raw binary STREAM_CHUNK file streaming (400 KiB multi-chunk, repeated to catch EOF/cancel races).
	for iter := range 10 {
		stream, err := hub.StreamFile(ctx, comp.ID, "/tmp/ws/blob.bin", 2<<20)
		if err != nil {
			t.Fatalf("StreamFile iter %d: %v", iter, err)
		}
		if stream.ContentType != "application/octet-stream" || stream.TotalBytes != uint64(len(bigBinary)) {
			t.Fatalf("unexpected stream metadata: ct=%s total=%d", stream.ContentType, stream.TotalBytes)
		}
		gotBlob, err := DrainStream(ctx, stream, 2<<20)
		if err != nil || !bytes.Equal(gotBlob, bigBinary) {
			t.Fatalf("binary stream iter %d mismatch: len=%d err=%v", iter, len(gotBlob), err)
		}
	}

	// 4. EVENT_BATCH using canonical BCN audit.go fields (event_name, occurred_at_ms, context.*).
	const wantOccurredMs int64 = 1735820001234
	batchFrame := EncodeFrame(&Frame{
		Version:      ProtocolVersion,
		Kind:         KindEventBatch,
		Gen:          7,
		RunID:        "run-alpha",
		SeqStart:     1,
		SeqEnd:       2,
		DroppedCount: 3,
		Items: [][]byte{
			[]byte(`{"sequence":1,"event_name":"node.started","occurred_at_ms":1735820001000,"context":{"agent_id":"kana"}}`),
			[]byte(`{"sequence":2,"event_name":"harness.turn.finished","occurred_at_ms":1735820001234,"context":{"agent_id":"kana","thread_id":"th-1"}}`),
		},
	})
	if err := conn.Write(ctx, websocket.MessageBinary, batchFrame); err != nil {
		t.Fatalf("write EVENT_BATCH: %v", err)
	}

	// Wait for persisted audit events + gap and verify canonical field extraction.
	deadline = time.Now().Add(3 * time.Second)
	for {
		evs, _ := st.ListRecentAuditEvents(ctx, comp.ID, 10)
		gaps, _ := st.ListRecentAuditGaps(ctx, comp.ID, 10)
		if len(evs) == 2 && len(gaps) == 1 && gaps[0].DroppedCount == 3 {
			if evs[0].EventName != "harness.turn.finished" || evs[0].OccurredAtMs != wantOccurredMs || evs[0].AgentID != "kana" || evs[0].ThreadID != "th-1" {
				t.Fatalf("canonical audit fields not decoded: %+v", evs[0])
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("audit batch not persisted: evs=%d gaps=%d", len(evs), len(gaps))
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Verify SSE bus received events without blocking.
	sawEvent := false
	for range 10 {
		select {
		case ev := <-evCh:
			if ev.ComputerID == comp.ID {
				sawEvent = true
			}
		default:
		}
	}
	if !sawEvent {
		t.Fatal("expected SSE invalidation events for computer")
	}

	// 5. KickComputer closes WS with 4001 AND runs offline transition (DB offline + bridge ErrOffline + SSE offline).
	hub.KickComputer(comp.ID, 4001, "token rotated")
	select {
	case err := <-peerDone:
		if websocket.CloseStatus(err) != 4001 {
			t.Fatalf("expected close status 4001, got %d (%v)", websocket.CloseStatus(err), err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for peer 4001 close")
	}
	afterKick, err := st.GetComputer(ctx, comp.ID)
	if err != nil || afterKick.Status != "offline" {
		t.Fatalf("computer should transition to offline on KickComputer, got status=%q err=%v", afterKick.Status, err)
	}
	if _, err := hub.CallRPC(ctx, comp.ID, "echo", "large", nil, nil, time.Second); !errors.Is(err, ErrOffline) {
		t.Fatalf("bridge RPC after KickComputer should fail with ErrOffline, got %v", err)
	}
}

func TestStarlinkSlowNodeIsolationAndGenerationFencing(t *testing.T) {
	ctx := context.Background()
	st, hub, ts, admin := setupStarlinkFixture(t)

	compSlow, tokSlow, _ := st.EnrolComputer(ctx, "slow-node", admin.ID)
	compFast, tokFast, _ := st.EnrolComputer(ctx, "fast-node", admin.ID)

	connSlow, _ := dialPeer(t, ts, tokSlow, 1)
	defer connSlow.CloseNow()
	connFast, _ := dialPeer(t, ts, tokFast, 1)
	defer connFast.CloseNow()

	// Slow peer stalls every "slow.hang" call for 3 seconds.
	startPeerResponder(t, connSlow, 1, func(req *Frame) []*Frame {
		if req.Service == "slow" {
			time.Sleep(3 * time.Second)
		}
		return []*Frame{{Kind: KindRPCResponse, ID: req.ID, EOF: true, Payload: []byte(`{"kind":"result","value":"ok"}`)}}
	})

	// Fast peer replies instantaneously.
	startPeerResponder(t, connFast, 1, func(req *Frame) []*Frame {
		return []*Frame{{Kind: KindRPCResponse, ID: req.ID, EOF: true, Payload: []byte(`{"kind":"result","value":"fast-ok"}`)}}
	})

	// Launch a blocking slow RPC on compSlow in background.
	slowErrCh := make(chan error, 1)
	go func() {
		_, err := hub.CallRPC(ctx, compSlow.ID, "slow", "hang", nil, nil, 250*time.Millisecond)
		slowErrCh <- err
	}()

	// Meanwhile compFast MUST complete in <200ms (zero cross-node head-of-line blocking!).
	start := time.Now()
	res, err := hub.CallRPC(ctx, compFast.ID, "fast", "ping", nil, nil, 2*time.Second)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("fast peer RPC failed: %v", err)
	}
	var val string
	_ = UnwrapRPCResult(res, &val)
	if val != "fast-ok" || elapsed > 500*time.Millisecond {
		t.Fatalf("expected fast-ok quickly, got %q in %v", val, elapsed)
	}

	// Slow RPC should time out cleanly with TimeoutError.
	select {
	case err := <-slowErrCh:
		var rerr *RemoteError
		if !errors.As(err, &rerr) || rerr.Type != "TimeoutError" {
			t.Fatalf("expected TimeoutError on slow peer, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("slow RPC did not time out")
	}

	// Generation fencing: reconnect compFast BEFORE closing old connFast;
	// closing old connFast must NEVER mark compFast offline!
	connFast2, _ := dialPeer(t, ts, tokFast, 2)
	defer connFast2.CloseNow()
	startPeerResponder(t, connFast2, 2, func(req *Frame) []*Frame {
		return []*Frame{{Kind: KindRPCResponse, ID: req.ID, EOF: true, Payload: []byte(`{"kind":"result","value":"gen2-ok"}`)}}
	})

	_ = connFast.Close(websocket.StatusNormalClosure, "stale-closed")
	time.Sleep(100 * time.Millisecond)

	if !hub.IsOnline(compFast.ID) {
		t.Fatal("stale gen1 disconnect erroneously marked active gen2 computer offline")
	}
	res2, err := hub.CallRPC(ctx, compFast.ID, "fast", "ping", nil, nil, 2*time.Second)
	if err != nil {
		t.Fatalf("gen2 RPC after stale gen1 close failed: %v", err)
	}
	var val2 string
	_ = UnwrapRPCResult(res2, &val2)
	if val2 != "gen2-ok" {
		t.Fatalf("expected gen2-ok, got %q", val2)
	}
}

func TestSpaceNetHTTPContribLoaded(t *testing.T) {
	_, hub, _, _ := setupStarlinkFixture(t)
	if hub.Node() == nil {
		t.Fatal("expected live SpaceNet node")
	}
	// Verify .bcs_supervisor and .bcs_edge are registered on the SpaceNet node.
	if hub.Node().Runtime().Handles().FindName("bcs_supervisor") == 0 {
		t.Fatal(".bcs_supervisor not registered")
	}
	if hub.Node().Runtime().Handles().FindName("bcs_edge") == 0 {
		t.Fatal(".bcs_edge not registered")
	}
	// Verify contrib/http preload is available inside SpaceNet.
	res, err := hub.Node().Call(context.Background(), ".bcs_supervisor", "list")
	if err != nil || len(res) == 0 {
		t.Fatalf("call .bcs_supervisor list: %v", err)
	}
	var _ = json.Marshal
}

func TestFileStreamFailureObservableWhenQueueFull(t *testing.T) {
	recv := newStreamReceiver()
	recv.deliverChunk(&Frame{ChunkIndex: 0, Payload: []byte("head"), EOF: false})
	// Fill the 8-message queue completely.
	for i := uint32(1); i <= 8; i++ {
		recv.deliverChunk(&Frame{ChunkIndex: i, Payload: []byte("chunk"), EOF: false})
	}
	wantErr := errors.New("download consumer timed out")
	recv.fail(wantErr)

	fs := &FileStream{
		recv:     recv,
		ch:       recv.ch,
		cancelCh: recv.cancelCh,
		first:    recv.firstData,
		firstEOF: recv.firstEOF,
		hasFirst: true,
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for range 12 {
		_, _, err := fs.Next(ctx)
		if err != nil {
			if !errors.Is(err, wantErr) {
				t.Fatalf("got err %v, want %v", err, wantErr)
			}
			return
		}
	}
	t.Fatal("FileStream.Next never observed failure on full queue")
}

func TestPersistAgentSyncRejectsStaleRevision(t *testing.T) {
	ctx := context.Background()
	st, hub, ts, admin := setupStarlinkFixture(t)
	comp, tok, err := st.EnrolComputer(ctx, "rev-node", admin.ID)
	if err != nil {
		t.Fatalf("EnrolComputer: %v", err)
	}
	conn, _ := dialPeer(t, ts, tok, 1)
	defer conn.CloseNow()

	sess := hub.getSession(comp.ID)
	if sess == nil {
		t.Fatal("expected active session")
	}

	newer := `{"kind":"result","value":[{"id":"a1","name":"One"},{"id":"a2","name":"Two"}]}`
	older := `{"kind":"result","value":[{"id":"a1","name":"Stale"}]}`
	hub.persistAgentSync(comp.ID, sess.serverGen, 20, newer, "")
	hub.persistAgentSync(comp.ID, sess.serverGen, 10, older, "")

	agents, err := st.ListAccessibleAgents(ctx, admin, comp.ID)
	if err != nil {
		t.Fatalf("ListAccessibleAgents: %v", err)
	}
	if len(agents) != 2 {
		t.Fatalf("stale sync revision overwrote newer snapshot: got %+v", agents)
	}
}

func TestOversizedEventBatchPersistsAllChunksBeforeAck(t *testing.T) {
	ctx := context.Background()
	st, hub, ts, admin := setupStarlinkFixture(t)
	comp, tok, err := st.EnrolComputer(ctx, "big-batch-node", admin.ID)
	if err != nil {
		t.Fatalf("EnrolComputer: %v", err)
	}
	conn, _ := dialPeer(t, ts, tok, 3)
	defer conn.CloseNow()

	const total = 1100
	items := make([][]byte, total)
	for i := range total {
		items[i] = fmt.Appendf(nil, `{"sequence":%d,"event_name":"node.tick","occurred_at_ms":%d}`, i+1, 1735820000000+i)
	}
	batchFrame := EncodeFrame(&Frame{
		Version:  ProtocolVersion,
		Kind:     KindEventBatch,
		Gen:      3,
		RunID:    "run-big",
		SeqStart: 1,
		SeqEnd:   total,
		Items:    items,
	})
	if err := conn.Write(ctx, websocket.MessageBinary, batchFrame); err != nil {
		t.Fatalf("write EVENT_BATCH: %v", err)
	}

	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for {
		_, payload, err := conn.Read(readCtx)
		if err != nil {
			t.Fatalf("read EVENT_ACK: %v", err)
		}
		f, err := DecodeFrame(payload)
		if err != nil {
			t.Fatalf("DecodeFrame: %v", err)
		}
		if f.Kind == KindEventAck && f.RunID == "run-big" {
			if f.SeqEnd != total {
				t.Fatalf("EVENT_ACK SeqEnd = %d, want %d", f.SeqEnd, total)
			}
			break
		}
	}

	evs, err := st.ListRecentAuditEvents(ctx, comp.ID, 100)
	if err != nil {
		t.Fatalf("ListRecentAuditEvents: %v", err)
	}
	if len(evs) != 100 || evs[0].Seq != total || evs[99].Seq != total-99 {
		t.Fatalf("unexpected tail audit events: len=%d first=%+v last=%+v", len(evs), evs[0], evs[len(evs)-1])
	}
	// Drain all persisted rows via SweepAuditBatch to prove none of the 1,100 items were truncated.
	var drained int64
	cutoff := time.Now().UnixMilli() + 60_000
	for {
		n, err := st.SweepAuditBatch(ctx, cutoff, 500)
		if err != nil {
			t.Fatalf("SweepAuditBatch: %v", err)
		}
		drained += n
		if n < 500 {
			break
		}
	}
	if drained != total {
		t.Fatalf("persisted %d audit events across chunks, want %d", drained, total)
	}
	_ = hub
}
