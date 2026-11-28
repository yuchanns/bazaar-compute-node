package host

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/yuchanns/moelua"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin/luatask"
)

// DefaultMaxAttachmentBytes caps streaming attachment transfers (64 MiB).
const DefaultMaxAttachmentBytes int64 = 64 << 20

// AttachmentMeta describes an opaque host-managed attachment stored outside the Lua Arena.
type AttachmentMeta struct {
	ID          string `json:"attachmentId"`
	Filename    string `json:"filename"`
	ContentType string `json:"contentType"`
	Size        int64  `json:"size"`
	SHA256      string `json:"sha256"`
}

// MarshalLua converts AttachmentMeta directly into a Lua table without reflection.
func (m AttachmentMeta) MarshalLua(s *moelua.State) (moelua.Value, error) {
	tbl, err := s.TryNewTable(0, 5)
	if err != nil {
		return moelua.Nil(), err
	}
	pin := s.Pin(tbl.Value())
	defer pin.Release()
	for _, pair := range [4][2]string{
		{"attachmentId", m.ID},
		{"filename", m.Filename},
		{"contentType", m.ContentType},
		{"sha256", m.SHA256},
	} {
		sv, err := s.TryString(pair[1])
		if err != nil {
			return moelua.Nil(), err
		}
		if err := tbl.SetString(pair[0], sv); err != nil {
			return moelua.Nil(), err
		}
	}
	if err := tbl.SetString("size", moelua.Int(m.Size)); err != nil {
		return moelua.Nil(), err
	}
	return tbl.Value(), nil
}

type attachmentDownloadSpec struct {
	URL         string
	Headers     map[string]string
	Filename    string
	ContentType string
	MaxBytes    int64
	TimeoutMs   int64
}

func (spec *attachmentDownloadSpec) UnmarshalLua(s *moelua.State, v moelua.Value) error {
	if !v.IsTable() {
		return errors.New("expected options table")
	}
	tbl := s.TableOf(v)
	var err error
	if spec.URL, err = luatask.TableString(s, tbl, "url"); err != nil {
		return err
	}
	if spec.Headers, err = luatask.TableStringMap(s, tbl, "headers"); err != nil {
		return err
	}
	if spec.Filename, err = luatask.TableString(s, tbl, "filename"); err != nil {
		return err
	}
	if spec.ContentType, err = luatask.TableString(s, tbl, "contentType"); err != nil {
		return err
	}
	if spec.MaxBytes, err = luatask.TableInt64(tbl, "maxBytes"); err != nil {
		return err
	}
	if spec.TimeoutMs, err = luatask.TableInt64(tbl, "timeoutMs"); err != nil {
		return err
	}
	return nil
}

type attachmentUploadSpec struct {
	AttachmentID string
	URL          string
	Method       string
	Headers      map[string]string
	FieldName    string
	Fields       map[string]string
	Filename     string
	ContentType  string
	TimeoutMs    int64
}

func (spec *attachmentUploadSpec) UnmarshalLua(s *moelua.State, v moelua.Value) error {
	if !v.IsTable() {
		return errors.New("expected options table")
	}
	tbl := s.TableOf(v)
	var err error
	if spec.AttachmentID, err = luatask.TableString(s, tbl, "attachmentId"); err != nil {
		return err
	}
	if spec.URL, err = luatask.TableString(s, tbl, "url"); err != nil {
		return err
	}
	if spec.Method, err = luatask.TableString(s, tbl, "method"); err != nil {
		return err
	}
	if spec.Headers, err = luatask.TableStringMap(s, tbl, "headers"); err != nil {
		return err
	}
	if spec.FieldName, err = luatask.TableString(s, tbl, "fieldName"); err != nil {
		return err
	}
	if spec.Fields, err = luatask.TableStringMap(s, tbl, "fields"); err != nil {
		return err
	}
	if spec.Filename, err = luatask.TableString(s, tbl, "filename"); err != nil {
		return err
	}
	if spec.ContentType, err = luatask.TableString(s, tbl, "contentType"); err != nil {
		return err
	}
	if spec.TimeoutMs, err = luatask.TableInt64(tbl, "timeoutMs"); err != nil {
		return err
	}
	return nil
}

// AttachmentStore persists binary attachments on disk behind opaque attachment IDs.
type AttachmentStore interface {
	PutStream(ctx context.Context, filename, contentType string, r io.Reader, maxBytes int64) (AttachmentMeta, error)
	Open(id string) (io.ReadCloser, AttachmentMeta, error)
	Stat(id string) (AttachmentMeta, error)
}

// DiskAttachmentStore stores opaque attachments in a local directory.
type DiskAttachmentStore struct {
	Dir string

	mu   sync.RWMutex
	meta map[string]AttachmentMeta
}

// NewDiskAttachmentStore creates a DiskAttachmentStore backed by dir and reloads
// any persisted attachment metadata so previously issued IDs remain usable across restarts.
func NewDiskAttachmentStore(dir string) (*DiskAttachmentStore, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	s := &DiskAttachmentStore{
		Dir:  dir,
		meta: make(map[string]AttachmentMeta),
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".meta.json") {
			continue
		}
		meta, err := s.readMetaFile(filepath.Join(dir, entry.Name()))
		if err != nil || !isSafeAttachmentID(meta.ID) {
			continue
		}
		if _, err := os.Stat(filepath.Join(dir, meta.ID+".bin")); err != nil {
			continue
		}
		s.meta[meta.ID] = meta
	}
	return s, nil
}

// PutStream writes r to disk without loading the stream into memory, enforcing maxBytes.
func (s *DiskAttachmentStore) PutStream(_ context.Context, filename, contentType string, r io.Reader, maxBytes int64) (AttachmentMeta, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxAttachmentBytes
	}
	id := randomID("att_")
	dstPath := filepath.Join(s.Dir, id+".bin")
	f, err := os.OpenFile(dstPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return AttachmentMeta{}, err
	}

	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, h), io.LimitReader(r, maxBytes+1))
	closeErr := f.Close()
	if err != nil {
		_ = os.Remove(dstPath)
		return AttachmentMeta{}, err
	}
	if closeErr != nil {
		_ = os.Remove(dstPath)
		return AttachmentMeta{}, closeErr
	}
	if n > maxBytes {
		_ = os.Remove(dstPath)
		return AttachmentMeta{}, fmt.Errorf("host.attachments: stream exceeds limit (%d bytes)", maxBytes)
	}

	cleanName := filepath.Base(strings.TrimSpace(filename))
	if cleanName == "." || cleanName == "/" || cleanName == "" {
		cleanName = id
	}
	meta := AttachmentMeta{
		ID:          id,
		Filename:    cleanName,
		ContentType: contentType,
		Size:        n,
		SHA256:      hex.EncodeToString(h.Sum(nil)),
	}
	if err := s.writeMetaFile(meta); err != nil {
		_ = os.Remove(dstPath)
		return AttachmentMeta{}, fmt.Errorf("host.attachments: persist metadata: %w", err)
	}
	s.mu.Lock()
	s.meta[id] = meta
	s.mu.Unlock()
	return meta, nil
}

// Open returns a streaming reader for attachment id.
func (s *DiskAttachmentStore) Open(id string) (io.ReadCloser, AttachmentMeta, error) {
	meta, err := s.Stat(id)
	if err != nil {
		return nil, AttachmentMeta{}, err
	}
	f, err := os.Open(filepath.Join(s.Dir, meta.ID+".bin"))
	if err != nil {
		return nil, AttachmentMeta{}, err
	}
	return f, meta, nil
}

// Stat returns metadata for attachment id.
func (s *DiskAttachmentStore) Stat(id string) (AttachmentMeta, error) {
	if !isSafeAttachmentID(id) {
		return AttachmentMeta{}, fmt.Errorf("host.attachments: unknown attachmentId %q", id)
	}
	s.mu.RLock()
	meta, ok := s.meta[id]
	s.mu.RUnlock()
	if ok {
		return meta, nil
	}
	meta, err := s.readMetaFile(filepath.Join(s.Dir, id+".meta.json"))
	if err != nil || meta.ID != id {
		return AttachmentMeta{}, fmt.Errorf("host.attachments: unknown attachmentId %q", id)
	}
	if _, err := os.Stat(filepath.Join(s.Dir, id+".bin")); err != nil {
		return AttachmentMeta{}, fmt.Errorf("host.attachments: unknown attachmentId %q", id)
	}
	s.mu.Lock()
	s.meta[id] = meta
	s.mu.Unlock()
	return meta, nil
}

func (s *DiskAttachmentStore) writeMetaFile(meta AttachmentMeta) error {
	raw, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(s.Dir, meta.ID+".meta.*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, filepath.Join(s.Dir, meta.ID+".meta.json")); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

func (s *DiskAttachmentStore) readMetaFile(path string) (AttachmentMeta, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return AttachmentMeta{}, err
	}
	var meta AttachmentMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return AttachmentMeta{}, err
	}
	return meta, nil
}

func isSafeAttachmentID(id string) bool {
	if !strings.HasPrefix(id, "att_") || len(id) < 8 || len(id) > 64 {
		return false
	}
	for i := 4; i < len(id); i++ {
		c := id[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// AttachmentBridge exposes host.attachments (streaming download/upload/stat) to Lua without
// putting raw file bytes into the moelua Arena.
type AttachmentBridge struct {
	loop     *luatask.Loop
	ctx      context.Context
	guard    *NetworkGuard
	store    AttachmentStore
	maxBytes int64
}

// NewAttachmentBridge creates a streaming AttachmentBridge.
func NewAttachmentBridge(loop *luatask.Loop, ctx context.Context, guard *NetworkGuard, store AttachmentStore, maxBytes int64) *AttachmentBridge {
	if ctx == nil {
		ctx = context.Background()
	}
	if maxBytes <= 0 {
		maxBytes = DefaultMaxAttachmentBytes
	}
	return &AttachmentBridge{
		loop:     loop,
		ctx:      ctx,
		guard:    guard,
		store:    store,
		maxBytes: maxBytes,
	}
}

// RegisterModule registers the lazy "bazaar.attachments" module into package.preload.
func (b *AttachmentBridge) RegisterModule() error {
	return luatask.WrapError(b.loop.State().Preload("bazaar.attachments", func(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		tbl, err := s.TryNewTable(0, 3)
		if err != nil {
			return nil, luatask.WrapError(err)
		}
		pin := s.Pin(tbl.Value())
		defer pin.Release()

		if err := b.loop.SetSimpleAsyncMethod(tbl, "download", "bazaar.attachments.download", b.luaDownloadStart); err != nil {
			return nil, err
		}
		if err := b.loop.SetSimpleAsyncMethod(tbl, "upload", "bazaar.attachments.upload", b.luaUploadStart); err != nil {
			return nil, err
		}
		statFn, err := s.TryNewFunc1("bazaar.attachments.stat", b.luaStat)
		if err != nil {
			return nil, luatask.WrapError(err)
		}
		if err := tbl.SetString("stat", statFn); err != nil {
			return nil, luatask.WrapError(err)
		}
		return []moelua.Value{tbl.Value()}, nil
	}))
}

func (b *AttachmentBridge) luaDownloadStart(s *moelua.State, args []moelua.Value) (int64, error) {
	if b.store == nil {
		return 0, errors.New("host.attachments: store unavailable")
	}
	if b.guard == nil || !b.guard.Enabled() {
		return 0, errors.New("host.attachments: network access is not permitted")
	}
	var reqSpec attachmentDownloadSpec
	if err := luatask.UnmarshalLua(s, luatask.Arg(args, 0), &reqSpec); err != nil {
		return 0, fmt.Errorf("host.attachments.download: %w", err)
	}
	if reqSpec.URL == "" {
		return 0, errors.New("host.attachments.download: url is required")
	}
	limit := b.maxBytes
	if reqSpec.MaxBytes > 0 && reqSpec.MaxBytes < limit {
		limit = reqSpec.MaxBytes
	}
	timeout := 5 * time.Minute
	if reqSpec.TimeoutMs > 0 {
		timeout = min(time.Duration(reqSpec.TimeoutMs)*time.Millisecond, 10*time.Minute)
	}

	callCtx := b.loop.CurrentCallContext()
	opID, resolve := b.loop.NewAsyncOp()
	go func() {
		client := b.guard.NewHTTPClient(timeout)
		httpReq, err := http.NewRequestWithContext(callCtx, http.MethodGet, reqSpec.URL, nil)
		if err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		for k, v := range reqSpec.Headers {
			httpReq.Header.Set(k, v)
		}
		if err := b.guard.AllowRequest(httpReq); err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		resp, err := client.Do(httpReq)
		if err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			luatask.ResolveErr(resolve, fmt.Errorf("host.attachments.download: HTTP %d", resp.StatusCode))
			return
		}
		filename := strings.TrimSpace(reqSpec.Filename)
		if filename == "" {
			if cd := resp.Header.Get("Content-Disposition"); cd != "" {
				if _, params, parseErr := mime.ParseMediaType(cd); parseErr == nil {
					if fn := strings.TrimSpace(params["filename"]); fn != "" {
						filename = filepath.Base(fn)
					}
				}
			}
		}
		contentType := strings.TrimSpace(resp.Header.Get("Content-Type"))
		if idx := strings.IndexByte(contentType, ';'); idx >= 0 {
			contentType = strings.TrimSpace(contentType[:idx])
		}
		if (contentType == "" || strings.EqualFold(contentType, "application/octet-stream")) && strings.TrimSpace(reqSpec.ContentType) != "" {
			contentType = strings.TrimSpace(reqSpec.ContentType)
		}
		meta, err := b.store.PutStream(callCtx, filename, contentType, resp.Body, limit)
		if err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
			return luatask.FromGo(s, meta)
		})
	}()
	return opID, nil
}

var quoteEscaper = strings.NewReplacer("\\", "\\\\", `"`, "\\\"")

func createFormFileWithType(mw *multipart.Writer, fieldName, filename, contentType string) (io.Writer, error) {
	if strings.TrimSpace(contentType) == "" {
		contentType = "application/octet-stream"
	}
	h := make(textproto.MIMEHeader)
	h.Set("Content-Disposition", fmt.Sprintf(`form-data; name="%s"; filename="%s"`, quoteEscaper.Replace(fieldName), quoteEscaper.Replace(filename)))
	h.Set("Content-Type", contentType)
	return mw.CreatePart(h)
}

func (b *AttachmentBridge) luaUploadStart(s *moelua.State, args []moelua.Value) (int64, error) {
	if b.store == nil {
		return 0, errors.New("host.attachments: store unavailable")
	}
	if b.guard == nil || !b.guard.Enabled() {
		return 0, errors.New("host.attachments: network access is not permitted")
	}
	var reqSpec attachmentUploadSpec
	if err := luatask.UnmarshalLua(s, luatask.Arg(args, 0), &reqSpec); err != nil {
		return 0, fmt.Errorf("host.attachments.upload: %w", err)
	}
	if reqSpec.AttachmentID == "" || reqSpec.URL == "" {
		return 0, errors.New("host.attachments.upload: attachmentId and url are required")
	}
	if reqSpec.Method == "" {
		reqSpec.Method = http.MethodPost
	}
	timeout := 5 * time.Minute
	if reqSpec.TimeoutMs > 0 {
		timeout = min(time.Duration(reqSpec.TimeoutMs)*time.Millisecond, 10*time.Minute)
	}

	callCtx := b.loop.CurrentCallContext()
	opID, resolve := b.loop.NewAsyncOp()
	go func() {
		if err := callCtx.Err(); err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		rc, meta, err := b.store.Open(reqSpec.AttachmentID)
		if err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		defer rc.Close()

		filename := reqSpec.Filename
		if filename == "" {
			filename = meta.Filename
		}
		partContentType := strings.TrimSpace(reqSpec.ContentType)
		if partContentType == "" {
			partContentType = meta.ContentType
		}

		// Validate method, URL, and network policy before spawning any multipart writer goroutine.
		probeReq, err := http.NewRequestWithContext(callCtx, reqSpec.Method, reqSpec.URL, nil)
		if err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		for k, v := range reqSpec.Headers {
			probeReq.Header.Set(k, v)
		}
		if err := b.guard.AllowRequest(probeReq); err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}

		var bodyReader io.Reader
		var pipeReader *io.PipeReader
		contentType := partContentType
		if reqSpec.FieldName != "" {
			pr, pw := io.Pipe()
			pipeReader = pr
			defer pipeReader.Close()
			stopPipeCancel := context.AfterFunc(callCtx, func() {
				_ = pw.CloseWithError(callCtx.Err())
				_ = pr.CloseWithError(callCtx.Err())
			})
			defer stopPipeCancel()
			mw := multipart.NewWriter(pw)
			contentType = mw.FormDataContentType()
			go func() {
				for k, v := range reqSpec.Fields {
					if err := mw.WriteField(k, v); err != nil {
						_ = pw.CloseWithError(err)
						return
					}
				}
				part, err := createFormFileWithType(mw, reqSpec.FieldName, filename, partContentType)
				if err != nil {
					_ = pw.CloseWithError(err)
					return
				}
				if _, err := io.Copy(part, rc); err != nil {
					_ = pw.CloseWithError(err)
					return
				}
				_ = pw.CloseWithError(mw.Close())
			}()
			bodyReader = pr
		} else {
			bodyReader = rc
		}

		httpReq, err := http.NewRequestWithContext(callCtx, reqSpec.Method, reqSpec.URL, bodyReader)
		if err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		if contentType != "" {
			httpReq.Header.Set("Content-Type", contentType)
		}
		for k, v := range reqSpec.Headers {
			httpReq.Header.Set(k, v)
		}
		if err := b.guard.AllowRequest(httpReq); err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}

		client := b.guard.NewHTTPClient(timeout)
		resp, err := client.Do(httpReq)
		if err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		defer resp.Body.Close()

		respBody, err := readLimited(resp.Body, 2<<20)
		if err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		hdrs := make(map[string]string, len(resp.Header))
		for k, vals := range resp.Header {
			if len(vals) > 0 {
				hdrs[strings.ToLower(k)] = strings.Join(vals, ", ")
			}
		}
		luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
			return luatask.FromGo(s, map[string]any{
				"status":  resp.StatusCode,
				"headers": hdrs,
				"body":    string(respBody),
			})
		})
	}()
	return opID, nil
}

func (b *AttachmentBridge) luaStat(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	if b.store == nil {
		return moelua.Nil(), errors.New("host.attachments: store unavailable")
	}
	id, err := luatask.ArgString(s, args, 0)
	if err != nil || id == "" {
		return moelua.Nil(), errors.New("host.attachments.stat: attachmentId is required")
	}
	meta, err := b.store.Stat(id)
	if err != nil {
		return moelua.Nil(), err
	}
	return luatask.FromGo(s, meta)
}

func randomID(prefix string) string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return prefix + hex.EncodeToString(b[:])
}

func readLimited(r io.Reader, maxBytes int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("body exceeds %d byte limit", maxBytes)
	}
	return data, nil
}
