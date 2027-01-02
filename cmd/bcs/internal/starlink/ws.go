package starlink

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/yuchanns/bazaar-compute-node/cmd/bcs/internal/store"
)

const (
	wsHelloTimeout = 15 * time.Second
	wsWriteTimeout = 15 * time.Second
	wsOutQueueCap  = 128
	partialRespTTL = 60 * time.Second
	maxPartialCnt  = 64
)

type streamMsg struct {
	data []byte
	eof  bool
	err  error
}

// FileStream streams raw binary STREAM_CHUNK payloads directly from the WebSocket edge
// to an HTTP response writer with zero SpaceNet/Lua serialization overhead.
type FileStream struct {
	ContentType string
	TotalBytes  uint64

	recv     *streamReceiver
	ch       chan streamMsg
	cancelCh <-chan struct{}
	first    []byte
	firstEOF bool
	hasFirst bool
	done     bool

	cancelFn func()
	once     sync.Once
}

func (s *FileStream) Next(ctx context.Context) ([]byte, bool, error) {
	if s.done {
		return nil, true, nil
	}
	if s.hasFirst {
		s.hasFirst = false
		if s.firstEOF {
			s.done = true
		}
		return s.first, s.firstEOF, nil
	}
	select {
	case msg, ok := <-s.ch:
		if !ok {
			s.done = true
			return nil, true, ErrStreamAborted
		}
		if msg.err != nil {
			s.done = true
			return nil, true, msg.err
		}
		if msg.eof {
			s.done = true
		}
		return msg.data, msg.eof, nil
	case <-s.cancelCh:
		s.done = true
		if s.recv != nil {
			if err := s.recv.failureErr(); err != nil {
				return nil, true, err
			}
		}
		return nil, true, ErrStreamAborted
	case <-ctx.Done():
		s.Close()
		return nil, true, ctx.Err()
	}
}

func (s *FileStream) Close() {
	s.once.Do(func() {
		if s.cancelFn != nil {
			s.cancelFn()
		}
	})
}

type streamReceiver struct {
	nextIdx     uint32
	totalBytes  uint64
	contentType string
	readyOnce   sync.Once
	readyCh     chan error
	cancelCh    chan struct{}
	ch          chan streamMsg
	firstData   []byte
	firstEOF    bool
	mu          sync.Mutex
	closed      bool
	cancelled   bool
	err         error
}

func newStreamReceiver() *streamReceiver {
	return &streamReceiver{
		readyCh:  make(chan error, 1),
		cancelCh: make(chan struct{}),
		ch:       make(chan streamMsg, 8),
	}
}

func (r *streamReceiver) deliverChunk(f *Frame) (done bool, timedOut bool) {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return true, false
	}
	if f.ChunkIndex != r.nextIdx {
		r.closed = true
		if !r.cancelled {
			r.cancelled = true
			close(r.cancelCh)
		}
		r.mu.Unlock()
		r.failUnlocked(errors.New("out-of-order stream chunk"))
		return true, false
	}
	if f.ChunkIndex == 0 {
		r.contentType = f.ContentType
		r.totalBytes = f.TotalBytes
		r.firstData = f.Payload
		r.firstEOF = f.EOF
		r.nextIdx = 1
		if f.EOF {
			r.closed = true
		}
		r.mu.Unlock()
		r.readyOnce.Do(func() { r.readyCh <- nil })
		return f.EOF, false
	}
	r.nextIdx++
	if f.EOF {
		// Mark closed so no further chunks are accepted, but do NOT close cancelCh:
		// normal EOF must deliver its final payload into ch rather than racing with abort.
		r.closed = true
	}
	ch := r.ch
	cancelCh := r.cancelCh
	r.mu.Unlock()

	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	select {
	case ch <- streamMsg{data: f.Payload, eof: f.EOF}:
		return f.EOF, false
	case <-cancelCh:
		return true, false
	case <-timer.C:
		r.fail(errors.New("download consumer timed out"))
		return true, true
	}
}

func (r *streamReceiver) fail(err error) {
	r.mu.Lock()
	if r.cancelled {
		r.mu.Unlock()
		return
	}
	r.closed = true
	r.cancelled = true
	r.err = err
	close(r.cancelCh)
	r.mu.Unlock()
	r.failUnlocked(err)
}

func (r *streamReceiver) failureErr() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

func (r *streamReceiver) failUnlocked(err error) {
	signaled := false
	r.readyOnce.Do(func() {
		r.readyCh <- err
		signaled = true
	})
	if !signaled {
		select {
		case r.ch <- streamMsg{err: err, eof: true}:
		default:
		}
	}
}

type partialResponse struct {
	buf       bytes.Buffer
	nextIdx   uint32
	startedAt time.Time
}

type wsSession struct {
	hub        *Hub
	computerID string
	bridgeAddr string
	serverGen  uint64
	wireGen    uint64
	conn       *websocket.Conn
	ctx        context.Context
	cancel     context.CancelFunc

	outCh      chan []byte
	goawayCh   chan string
	writerDone chan struct{}
	closeOnce  sync.Once

	streamMu sync.Mutex
	streams  map[uint64]*streamReceiver

	partials map[uint64]*partialResponse
}

func (s *wsSession) enqueueFrame(f *Frame) error {
	raw := EncodeFrame(f)
	if len(raw) > MaxMessageBytes {
		return errors.New("outbound starlink frame exceeds 2 MiB limit")
	}
	select {
	case s.outCh <- raw:
		return nil
	case <-s.ctx.Done():
		return ErrOffline
	default:
		timer := time.NewTimer(2 * time.Second)
		defer timer.Stop()
		select {
		case s.outCh <- raw:
			return nil
		case <-s.ctx.Done():
			return ErrOffline
		case <-timer.C:
			return errors.New("starlink outbound queue full")
		}
	}
}

func (s *wsSession) sendRPCRequest(reqID uint64, service, method string, argsJSON, kwargsJSON []byte, timeoutMs uint32) error {
	total := len(argsJSON)
	if total <= ChunkBytes {
		return s.enqueueFrame(&Frame{
			Version:    ProtocolVersion,
			Kind:       KindRPCRequest,
			ID:         reqID,
			Gen:        s.wireGen,
			ChunkIndex: 0,
			EOF:        true,
			Service:    service,
			Method:     method,
			Payload:    argsJSON,
			KwargsJSON: kwargsJSON,
			TimeoutMs:  timeoutMs,
			TotalBytes: uint64(total),
		})
	}
	for idx, offset := uint32(0), 0; offset < total; idx++ {
		end := min(offset+ChunkBytes, total)
		isLast := end >= total
		f := &Frame{
			Version:    ProtocolVersion,
			Kind:       KindRPCRequest,
			ID:         reqID,
			Gen:        s.wireGen,
			ChunkIndex: idx,
			EOF:        isLast,
			Payload:    argsJSON[offset:end],
		}
		if idx == 0 {
			f.Service = service
			f.Method = method
			f.KwargsJSON = kwargsJSON
			f.TimeoutMs = timeoutMs
			f.TotalBytes = uint64(total)
		}
		if err := s.enqueueFrame(f); err != nil {
			if idx > 0 {
				_ = s.enqueueFrame(&Frame{
					Version: ProtocolVersion,
					Kind:    KindRPCCancel,
					ID:      reqID,
					Gen:     s.wireGen,
				})
			}
			return err
		}
		offset = end
	}
	return nil
}

func (s *wsSession) runWriter() {
	defer close(s.writerDone)
	for {
		select {
		case reason := <-s.goawayCh:
			meta, _ := json.Marshal(map[string]string{"reason": reason})
			raw := EncodeFrame(&Frame{
				Version:  ProtocolVersion,
				Kind:     KindGoAway,
				Gen:      s.wireGen,
				MetaJSON: string(meta),
			})
			wctx, cancel := context.WithTimeout(context.Background(), time.Second)
			_ = s.conn.Write(wctx, websocket.MessageBinary, raw)
			cancel()
			s.cancel()
			_ = s.conn.Close(websocket.StatusNormalClosure, reason)
			return
		case raw := <-s.outCh:
			wctx, cancel := context.WithTimeout(s.ctx, wsWriteTimeout)
			err := s.conn.Write(wctx, websocket.MessageBinary, raw)
			cancel()
			if err != nil {
				s.cancel()
				return
			}
		case <-s.ctx.Done():
			return
		}
	}
}

func (s *wsSession) closeWithCode(code websocket.StatusCode, reason string) {
	s.closeOnce.Do(func() {
		s.failAllStreams(ErrOffline)
		// Transmit the RFC 6455 close frame BEFORE canceling s.ctx so the reader
		// goroutine cannot exit and drop the TCP socket before the status code is written.
		_ = s.conn.Close(code, reason)
		s.cancel()
	})
}

func (s *wsSession) gracefulGoAway(reason string) {
	s.closeOnce.Do(func() {
		s.failAllStreams(ErrOffline)
		select {
		case s.goawayCh <- reason:
			select {
			case <-s.writerDone:
			case <-time.After(1500 * time.Millisecond):
				s.cancel()
				_ = s.conn.Close(websocket.StatusNormalClosure, reason)
			}
		default:
			s.cancel()
			_ = s.conn.Close(websocket.StatusNormalClosure, reason)
		}
	})
}

func (s *wsSession) failAllStreams(err error) {
	s.streamMu.Lock()
	list := make([]*streamReceiver, 0, len(s.streams))
	for _, r := range s.streams {
		list = append(list, r)
	}
	clear(s.streams)
	s.streamMu.Unlock()
	for _, r := range list {
		r.fail(err)
	}
}

// StreamFile opens a zero-copy raw binary stream via starlink-file.read directly through
// the computer's active WebSocket session.
func (h *Hub) StreamFile(ctx context.Context, computerID, path string, maxBytes int) (*FileStream, error) {
	sess := h.getSession(computerID)
	if sess == nil {
		return nil, ErrOffline
	}
	reqID := h.allocReqID()
	recv := newStreamReceiver()

	sess.streamMu.Lock()
	sess.streams[reqID] = recv
	sess.streamMu.Unlock()

	cleanup := func(sendCancel bool) {
		sess.streamMu.Lock()
		_, existed := sess.streams[reqID]
		delete(sess.streams, reqID)
		sess.streamMu.Unlock()
		if sendCancel && existed {
			_ = sess.enqueueFrame(&Frame{
				Version: ProtocolVersion,
				Kind:    KindRPCCancel,
				ID:      reqID,
				Gen:     sess.wireGen,
			})
		}
	}

	args := []any{path}
	if maxBytes > 0 {
		args = append(args, maxBytes)
	}
	argsJSON, _ := json.Marshal(args)
	if err := sess.sendRPCRequest(reqID, "starlink-file", "read", argsJSON, nil, 30000); err != nil {
		cleanup(false)
		return nil, err
	}

	waitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	select {
	case err := <-recv.readyCh:
		if err != nil {
			cleanup(false)
			return nil, err
		}
	case <-waitCtx.Done():
		cleanup(true)
		return nil, waitCtx.Err()
	}

	ct := recv.contentType
	if ct == "" {
		ct = "application/octet-stream"
	}
	fs := &FileStream{
		ContentType: ct,
		TotalBytes:  recv.totalBytes,
		recv:        recv,
		ch:          recv.ch,
		cancelCh:    recv.cancelCh,
		first:       recv.firstData,
		firstEOF:    recv.firstEOF,
		hasFirst:    true,
		cancelFn: func() {
			cleanup(true)
			recv.fail(ErrStreamAborted)
		},
	}
	return fs, nil
}

// HandleWS upgrades and serves /starlink/v2/ws connections from BCN plugin-bridge-starlink.
func (h *Hub) HandleWS(w http.ResponseWriter, r *http.Request) {
	authHdr := strings.TrimSpace(r.Header.Get("Authorization"))
	token, ok := strings.CutPrefix(authHdr, "Bearer ")
	if !ok || strings.TrimSpace(token) == "" {
		http.Error(w, "missing bearer token", http.StatusUnauthorized)
		return
	}
	comp, err := h.store.AuthenticateComputer(r.Context(), token)
	if err != nil {
		http.Error(w, "invalid computer token", http.StatusUnauthorized)
		return
	}

	h.mu.RLock()
	closed := h.closed
	h.mu.RUnlock()
	if closed {
		http.Error(w, "server shutting down", http.StatusServiceUnavailable)
		return
	}

	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		Subprotocols: []string{Subprotocol},
	})
	if err != nil {
		return
	}
	conn.SetReadLimit(MaxMessageBytes)

	// Read HELLO within bounded handshake deadline.
	helloCtx, helloCancel := context.WithTimeout(r.Context(), wsHelloTimeout)
	typ, raw, err := conn.Read(helloCtx)
	helloCancel()
	if err != nil {
		_ = conn.Close(websocket.StatusPolicyViolation, "hello read failed")
		return
	}
	if typ != websocket.MessageBinary {
		_ = conn.Close(websocket.StatusUnsupportedData, "binary protobuf frame required")
		return
	}
	hello, err := DecodeFrame(raw)
	if err != nil || hello.Version != ProtocolVersion || hello.Kind != KindHello || hello.Gen == 0 {
		_ = conn.Close(websocket.StatusPolicyViolation, "invalid starlink v2 hello")
		return
	}

	var helloMeta struct {
		Plugin  string `json:"plugin"`
		Version string `json:"version"`
	}
	if hello.MetaJSON != "" {
		_ = json.Unmarshal([]byte(hello.MetaJSON), &helloMeta)
	}

	bridgeAddr, err := h.ensureBridge(r.Context(), comp.ID)
	if err != nil {
		_ = conn.Close(websocket.StatusInternalError, "bridge unavailable")
		return
	}

	sessCtx, sessCancel := context.WithCancel(context.Background())
	sess := &wsSession{
		hub:        h,
		computerID: comp.ID,
		bridgeAddr: bridgeAddr,
		wireGen:    hello.Gen,
		conn:       conn,
		ctx:        sessCtx,
		cancel:     sessCancel,
		outCh:      make(chan []byte, wsOutQueueCap),
		goawayCh:   make(chan string, 1),
		writerDone: make(chan struct{}),
		streams:    make(map[uint64]*streamReceiver),
		partials:   make(map[uint64]*partialResponse),
	}

	// Enqueue HELLO_ACK BEFORE exposing sess in h.sessions or starting runWriter so:
	// 1. HELLO_ACK is guaranteed to be frame #1 on the wire (ahead of sync_agents RPCs).
	// 2. Peer does not receive HELLO_ACK until node_bridge has already processed "connect".
	ackMeta, _ := json.Marshal(map[string]any{
		"protocol":         Subprotocol,
		"max_inflight_rpc": DefaultMaxInflight,
	})
	if err := sess.enqueueFrame(&Frame{
		Version:  ProtocolVersion,
		Kind:     KindHelloAck,
		Gen:      sess.wireGen,
		MetaJSON: string(ackMeta),
	}); err != nil {
		sessCancel()
		_ = conn.Close(websocket.StatusInternalError, "hello_ack failed")
		return
	}

	// Serialize generation allocation, session install, and DB online state per computer so
	// concurrent handshakes always present strictly increasing serverGen to node_bridge and
	// stale teardowns can never overwrite a newer online reconnect.
	compLock := h.computerStateLock(comp.ID)
	compLock.Lock()
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		compLock.Unlock()
		sessCancel()
		_ = conn.Close(websocket.StatusGoingAway, "server shutting down")
		return
	}
	serverGen := h.nextServerGen.Add(1)
	sess.serverGen = serverGen
	prev := h.sessions[comp.ID]
	h.sessions[comp.ID] = sess
	h.mu.Unlock()

	// Synchronously transition the computer's node_bridge actor to online BEFORE
	// flushing HELLO_ACK onto the socket so callers reacting to HELLO_ACK never race.
	connectRes, err := h.node.Call(sessCtx, bridgeAddr, "connect", int64(serverGen), helloMeta.Version)
	connectOK := err == nil && len(connectRes) > 0
	if connectOK {
		ok, _ := connectRes[0].(bool)
		connectOK = ok
	}
	if !connectOK {
		h.mu.Lock()
		if h.sessions[comp.ID] == sess {
			if prev != nil {
				h.sessions[comp.ID] = prev
			} else {
				delete(h.sessions, comp.ID)
			}
		}
		h.mu.Unlock()
		compLock.Unlock()
		sessCancel()
		_ = conn.Close(websocket.StatusInternalError, "bridge connect failed")
		return
	}
	_ = h.store.SetComputerConnectionState(context.Background(), comp.ID, "online", helloMeta.Version)
	compLock.Unlock()
	if prev != nil {
		prev.closeWithCode(websocket.StatusGoingAway, "superseded by newer connection")
	}

	// Start single writer goroutine now that HELLO_ACK is queued first and bridge is ready.
	go sess.runWriter()

	h.bus.Publish(Event{
		Topic:      "computer.status",
		ComputerID: comp.ID,
		Data:       map[string]any{"status": "online", "plugin_version": helloMeta.Version},
	})

	// Read loop owns inbound framing until peer disconnects, sends GOAWAY, or server kicks.
	for {
		mtype, payload, err := conn.Read(sessCtx)
		if err != nil {
			break
		}
		if mtype != websocket.MessageBinary {
			continue
		}
		frame, decErr := DecodeFrame(payload)
		if decErr != nil {
			h.logger.Warn("starlink: bad frame", "computer_id", comp.ID, "err", decErr)
			continue
		}
		if frame.Gen != sess.wireGen {
			continue
		}
		if stop := sess.handleInbound(frame); stop {
			break
		}
	}

	sess.closeWithCode(websocket.StatusNormalClosure, "closed")
	<-sess.writerDone

	// Generation-fenced teardown: mark offline if this session is still active.
	h.detachSession(sess)
}

func (s *wsSession) handleInbound(f *Frame) (stop bool) {
	switch f.Kind {
	case KindRPCResponse:
		s.handleRPCResponse(f)
	case KindStreamChunk:
		s.handleStreamChunk(f)
	case KindEventBatch:
		s.handleEventBatch(f)
	case KindLiveEvent:
		s.hub.bus.Publish(Event{
			Topic:      "live.event",
			ComputerID: s.computerID,
			Data:       map[string]any{"raw": string(f.Payload)},
		})
	case KindGoAway:
		return true
	}
	return false
}

func (s *wsSession) handleStreamChunk(f *Frame) {
	s.streamMu.Lock()
	recv := s.streams[f.ID]
	s.streamMu.Unlock()
	if recv == nil {
		return
	}
	if done, timedOut := recv.deliverChunk(f); done {
		s.streamMu.Lock()
		if s.streams[f.ID] == recv {
			delete(s.streams, f.ID)
		}
		s.streamMu.Unlock()
		if timedOut {
			_ = s.enqueueFrame(&Frame{
				Version: ProtocolVersion,
				Kind:    KindRPCCancel,
				ID:      f.ID,
				Gen:     s.wireGen,
			})
		}
	}
}

func (s *wsSession) handleRPCResponse(f *Frame) {
	// If this request ID belongs to a Go-native FileStream (e.g. error from starlink-file.read),
	// route the error straight to the stream receiver.
	s.streamMu.Lock()
	recv := s.streams[f.ID]
	if recv != nil {
		delete(s.streams, f.ID)
	}
	s.streamMu.Unlock()
	if recv != nil {
		errType := f.ErrorType
		errMsg := f.ErrorMessage
		if errType == "" && errMsg == "" {
			errType = "ProtocolError"
			errMsg = "unexpected rpc response for binary stream"
		}
		recv.fail(&RemoteError{Type: errType, Message: errMsg})
		return
	}

	if f.ErrorType != "" || f.ErrorMessage != "" {
		delete(s.partials, f.ID)
		_ = s.hub.node.Send(s.bridgeAddr, "rpc_result", int64(s.serverGen), int64(f.ID), false, "", f.ErrorType, f.ErrorMessage)
		return
	}

	if f.ChunkIndex == 0 && f.EOF {
		delete(s.partials, f.ID)
		_ = s.hub.node.Send(s.bridgeAddr, "rpc_result", int64(s.serverGen), int64(f.ID), true, string(f.Payload), "", "")
		return
	}

	s.gcPartials()
	if f.ChunkIndex == 0 {
		if len(f.Payload) > MaxAssembledBytes || len(s.partials) >= maxPartialCnt {
			_ = s.hub.node.Send(s.bridgeAddr, "rpc_result", int64(s.serverGen), int64(f.ID), false, "", "ResultTooLarge", "response exceeded limit")
			return
		}
		p := &partialResponse{nextIdx: 1, startedAt: time.Now()}
		_, _ = p.buf.Write(f.Payload)
		s.partials[f.ID] = p
		return
	}

	p := s.partials[f.ID]
	if p == nil {
		return
	}
	if f.ChunkIndex != p.nextIdx {
		delete(s.partials, f.ID)
		_ = s.hub.node.Send(s.bridgeAddr, "rpc_result", int64(s.serverGen), int64(f.ID), false, "", "ProtocolError", "out-of-order response chunk")
		return
	}
	if p.buf.Len()+len(f.Payload) > MaxAssembledBytes {
		delete(s.partials, f.ID)
		_ = s.hub.node.Send(s.bridgeAddr, "rpc_result", int64(s.serverGen), int64(f.ID), false, "", "ResultTooLarge", "assembled response exceeds 12 MiB")
		return
	}
	_, _ = p.buf.Write(f.Payload)
	p.nextIdx++
	if f.EOF {
		delete(s.partials, f.ID)
		_ = s.hub.node.Send(s.bridgeAddr, "rpc_result", int64(s.serverGen), int64(f.ID), true, p.buf.String(), "", "")
	}
}

func (s *wsSession) gcPartials() {
	now := time.Now()
	for id, p := range s.partials {
		if now.Sub(p.startedAt) > partialRespTTL {
			delete(s.partials, id)
		}
	}
}

func (s *wsSession) handleEventBatch(f *Frame) {
	const maxBatchItems = 1024
	baseSeqStart := clampInt64(f.SeqStart)
	finalSeqEnd := clampInt64(f.SeqEnd)
	droppedCount := clampInt64(f.DroppedCount)

	totalInserted := 0
	needAgentSync := false

	// Process all items admitted under maxWSReadBytes in bounded DB transactions so
	// no trailing records are silently discarded while still acknowledging f.SeqEnd.
	if len(f.Items) == 0 {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		inserted, err := s.hub.store.IngestAuditBatch(ctx, s.computerID, f.RunID, baseSeqStart, finalSeqEnd, droppedCount, nil)
		cancel()
		if err != nil {
			s.hub.logger.Warn("starlink: ingest audit batch failed", "computer_id", s.computerID, "err", err)
			return
		}
		totalInserted = inserted
	} else {
		for offset := 0; offset < len(f.Items); offset += maxBatchItems {
			end := min(offset+maxBatchItems, len(f.Items))
			chunkItems := f.Items[offset:end]
			records := make([]store.AuditRecordInput, 0, len(chunkItems))
			for idx, raw := range chunkItems {
				rec := parseAuditItem(raw, baseSeqStart+int64(offset+idx))
				records = append(records, rec)
				if shouldSyncAgentsForEvent(rec.EventName) {
					needAgentSync = true
				}
			}
			chunkStart := records[0].Seq
			chunkDropped := int64(0)
			if offset == 0 {
				chunkStart = baseSeqStart
				chunkDropped = droppedCount
			}
			chunkEnd := records[len(records)-1].Seq
			if end == len(f.Items) {
				chunkEnd = finalSeqEnd
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			inserted, err := s.hub.store.IngestAuditBatch(
				ctx,
				s.computerID,
				f.RunID,
				chunkStart,
				chunkEnd,
				chunkDropped,
				records,
			)
			cancel()
			if err != nil {
				s.hub.logger.Warn("starlink: ingest audit batch failed", "computer_id", s.computerID, "err", err)
				return
			}
			totalInserted += inserted
		}
	}

	_ = s.enqueueFrame(&Frame{
		Version: ProtocolVersion,
		Kind:    KindEventAck,
		Gen:     s.wireGen,
		RunID:   f.RunID,
		SeqEnd:  f.SeqEnd,
	})

	if totalInserted > 0 || f.DroppedCount > 0 {
		s.hub.bus.Publish(Event{
			Topic:      "audit.batch",
			ComputerID: s.computerID,
			Data: map[string]any{
				"inserted":      totalInserted,
				"dropped_count": f.DroppedCount,
				"seq_end":       f.SeqEnd,
			},
		})
	}
	if needAgentSync {
		s.hub.TriggerSync(s.computerID)
	}
}

func shouldSyncAgentsForEvent(name string) bool {
	return strings.HasPrefix(name, "agent.") ||
		strings.HasPrefix(name, "turn.") ||
		strings.Contains(name, ".turn.") ||
		strings.HasPrefix(name, "channel.connection.")
}

func parseAuditItem(raw []byte, fallbackSeq int64) store.AuditRecordInput {
	rec := store.AuditRecordInput{
		Seq:          fallbackSeq,
		EventName:    "unknown",
		OccurredAtMs: time.Now().UnixMilli(),
		PayloadJSON:  string(raw),
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return rec
	}
	if v, ok := m["event_name"].(string); ok && v != "" {
		rec.EventName = v
	} else if v, ok := m["event"].(string); ok && v != "" {
		rec.EventName = v
	} else if v, ok := m["kind"].(string); ok && v != "" {
		rec.EventName = v
	}
	if seq := asInt64(m["sequence"]); seq > 0 {
		rec.Seq = seq
	} else if seq := asInt64(m["seq"]); seq > 0 {
		rec.Seq = seq
	}
	if v, ok := m["agent_id"].(string); ok {
		rec.AgentID = v
	}
	if v, ok := m["thread_id"].(string); ok {
		rec.ThreadID = v
	}
	if ctxMap, ok := m["context"].(map[string]any); ok {
		if rec.AgentID == "" {
			if v, ok := ctxMap["agent_id"].(string); ok {
				rec.AgentID = v
			}
		}
		if rec.ThreadID == "" {
			if v, ok := ctxMap["thread_id"].(string); ok {
				rec.ThreadID = v
			}
		}
	}
	if ts := asInt64(m["occurred_at_ms"]); ts > 0 {
		rec.OccurredAtMs = ts
	} else if ts := asInt64(m["observed_at_ms"]); ts > 0 {
		rec.OccurredAtMs = ts
	} else if ts := asInt64(m["timestamp_ms"]); ts > 0 {
		rec.OccurredAtMs = ts
	} else if ts := asInt64(m["ts"]); ts > 0 {
		rec.OccurredAtMs = ts
	} else if tsStr, ok := m["time"].(string); ok {
		if t, err := time.Parse(time.RFC3339Nano, tsStr); err == nil {
			rec.OccurredAtMs = t.UnixMilli()
		}
	}
	return rec
}

func clampInt64(v uint64) int64 {
	const maxI64 = uint64(1<<63 - 1)
	if v > maxI64 {
		return int64(maxI64)
	}
	return int64(v)
}

func asInt64(v any) int64 {
	switch x := v.(type) {
	case float64:
		return int64(x)
	case int64:
		return x
	case int:
		return int64(x)
	default:
		return 0
	}
}

// DrainStream reads all bytes from stream up to maxBytes (utility for callers/tests).
func DrainStream(ctx context.Context, s *FileStream, maxBytes int) ([]byte, error) {
	defer s.Close()
	var buf bytes.Buffer
	for {
		chunk, eof, err := s.Next(ctx)
		if err != nil {
			return nil, err
		}
		if maxBytes > 0 && buf.Len()+len(chunk) > maxBytes {
			return nil, fmt.Errorf("stream exceeds %d bytes", maxBytes)
		}
		_, _ = buf.Write(chunk)
		if eof {
			return buf.Bytes(), nil
		}
	}
}

// CopyStream streams all chunks from s directly into w, flushing if w supports http.Flusher.
func CopyStream(ctx context.Context, w io.Writer, s *FileStream) (int64, error) {
	defer s.Close()
	var total int64
	flusher, _ := w.(http.Flusher)
	for {
		chunk, eof, err := s.Next(ctx)
		if err != nil {
			return total, err
		}
		if len(chunk) > 0 {
			n, werr := w.Write(chunk)
			total += int64(n)
			if werr != nil {
				return total, werr
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		if eof {
			return total, nil
		}
	}
}
