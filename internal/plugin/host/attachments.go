package host

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/yuchanns/moelua"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin/luatask"
)

const (
	// DefaultMaxAttachmentBytes caps streaming attachment transfers (64 MiB).
	DefaultMaxAttachmentBytes int64 = 64 << 20
	// maxAttachmentReadChunkBytes caps one host.attachments.readChunk call to protect Lua Arena memory.
	maxAttachmentReadChunkBytes int64 = 2 << 20
)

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

type attachmentDecryptSpec struct {
	Algorithm        string
	Key              []byte
	IV               []byte
	PaddingBlockSize int
}

func (d *attachmentDecryptSpec) UnmarshalLua(s *moelua.State, v moelua.Value) error {
	if !v.IsTable() {
		return errors.New("decrypt must be a table")
	}
	tbl := s.TableOf(v)
	var err error
	if d.Algorithm, err = luatask.TableString(s, tbl, "algorithm"); err != nil {
		return err
	}
	d.Algorithm = strings.ToLower(strings.TrimSpace(d.Algorithm))
	if d.Algorithm != "aes-cbc" {
		return fmt.Errorf("decrypt.algorithm %q is unsupported (expected aes-cbc)", d.Algorithm)
	}
	kv := tbl.GetString("key")
	if !kv.IsString() {
		return errors.New("decrypt.key must be a binary string")
	}
	keyStr, _ := s.ToString(kv)
	d.Key = []byte(keyStr)
	if len(d.Key) != 16 && len(d.Key) != 24 && len(d.Key) != 32 {
		return errors.New("decrypt.key must be 16, 24, or 32 bytes")
	}
	ivv := tbl.GetString("iv")
	if !ivv.IsString() {
		return errors.New("decrypt.iv must be a binary string")
	}
	ivStr, _ := s.ToString(ivv)
	d.IV = []byte(ivStr)
	if len(d.IV) != aes.BlockSize {
		return errors.New("decrypt.iv must be 16 bytes")
	}
	padSize, err := luatask.TableInt64(tbl, "paddingBlockSize")
	if err != nil {
		return err
	}
	switch padSize {
	case 0:
		d.PaddingBlockSize = aes.BlockSize
	case 16, 32:
		d.PaddingBlockSize = int(padSize)
	default:
		return errors.New("decrypt.paddingBlockSize must be 16 or 32")
	}
	return nil
}

type attachmentDownloadSpec struct {
	URL            string
	Headers        map[string]string
	Filename       string
	ContentType    string
	MaxBytes       int64
	TimeoutMs      int64
	AllowRedirects *bool
	Decrypt        *attachmentDecryptSpec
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
	if arv := tbl.GetString("allowRedirects"); !arv.IsNil() {
		if !arv.IsBool() {
			return errors.New("allowRedirects must be a boolean")
		}
		b := arv.IsTrue()
		spec.AllowRedirects = &b
	}
	if dv := tbl.GetString("decrypt"); !dv.IsNil() {
		var dec attachmentDecryptSpec
		if err := dec.UnmarshalLua(s, dv); err != nil {
			return err
		}
		spec.Decrypt = &dec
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

// PutStream writes r to disk without loading the stream into memory.
// When maxBytes > 0, streams exceeding maxBytes are rejected; maxBytes <= 0 is unlimited (0.3 parity, F19).
func (s *DiskAttachmentStore) PutStream(_ context.Context, filename, contentType string, r io.Reader, maxBytes int64) (AttachmentMeta, error) {
	id := randomID("att_")
	dstPath := filepath.Join(s.Dir, id+".bin")
	f, err := os.OpenFile(dstPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return AttachmentMeta{}, err
	}

	h := sha256.New()
	src := r
	if maxBytes > 0 {
		src = io.LimitReader(r, maxBytes+1)
	}
	n, err := io.Copy(io.MultiWriter(f, h), src)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		_ = os.Remove(dstPath)
		return AttachmentMeta{}, err
	}
	if closeErr != nil {
		_ = os.Remove(dstPath)
		return AttachmentMeta{}, closeErr
	}
	if maxBytes > 0 && n > maxBytes {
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

// Delete removes attachment id and its metadata from disk and memory.
func (s *DiskAttachmentStore) Delete(id string) error {
	if !isSafeAttachmentID(id) {
		return nil
	}
	s.mu.Lock()
	delete(s.meta, id)
	s.mu.Unlock()
	errBin := os.Remove(filepath.Join(s.Dir, id+".bin"))
	if errors.Is(errBin, os.ErrNotExist) {
		errBin = nil
	}
	errMeta := os.Remove(filepath.Join(s.Dir, id+".meta.json"))
	if errors.Is(errMeta, os.ErrNotExist) {
		errMeta = nil
	}
	if errBin != nil {
		return errBin
	}
	return errMeta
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
// maxBytes <= 0 leaves streaming attachment size unlimited (0.3 parity, F19).
func NewAttachmentBridge(loop *luatask.Loop, ctx context.Context, guard *NetworkGuard, store AttachmentStore, maxBytes int64) *AttachmentBridge {
	if ctx == nil {
		ctx = context.Background()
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
		tbl, err := s.TryNewTable(0, 5)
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
		if err := b.loop.SetSimpleAsyncMethod(tbl, "readChunk", "bazaar.attachments.readChunk", b.luaReadChunkStart); err != nil {
			return nil, err
		}
		if err := b.loop.SetSimpleAsyncMethod(tbl, "hash", "bazaar.attachments.hash", b.luaHashStart); err != nil {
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
	if reqSpec.MaxBytes > 0 && (limit <= 0 || reqSpec.MaxBytes < limit) {
		limit = reqSpec.MaxBytes
	}
	timeout := 5 * time.Minute
	if reqSpec.TimeoutMs > 0 {
		timeout = min(time.Duration(reqSpec.TimeoutMs)*time.Millisecond, 10*time.Minute)
	}

	callCtx := b.loop.CurrentCallContext()
	opID, resolve := b.loop.NewAsyncOp()
	go func() {
		client := b.guard.NewHTTPClient(0)
		if reqSpec.AllowRedirects != nil && !*reqSpec.AllowRedirects {
			client.CheckRedirect = func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			}
		}
		dlCtx, dlCancel := context.WithCancel(callCtx)
		defer dlCancel()
		idleTimer := time.AfterFunc(timeout, dlCancel)
		defer idleTimer.Stop()

		httpReq, err := http.NewRequestWithContext(dlCtx, http.MethodGet, reqSpec.URL, nil)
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
		// Reset inactivity deadline once headers arrive, and on every body read chunk so
		// large healthy transfers succeed while stalled streams time out cleanly (0.3 parity).
		idleTimer.Reset(timeout)
		filename := strings.TrimSpace(reqSpec.Filename)
		if filename == "" || filepath.Ext(filename) == "" {
			if cd := resp.Header.Get("Content-Disposition"); cd != "" {
				if _, params, parseErr := mime.ParseMediaType(cd); parseErr == nil {
					if fn := strings.TrimSpace(params["filename"]); fn != "" {
						if strings.Contains(fn, "%") && !strings.Contains(strings.ToLower(cd), "filename*=") {
							if unescaped, uerr := url.PathUnescape(fn); uerr == nil && strings.TrimSpace(unescaped) != "" {
								fn = unescaped
							}
						}
						fn = strings.ReplaceAll(fn, "\\", "/")
						if base := filepath.Base(fn); base != "" && base != "." && base != ".." && base != "/" {
							if filename == "" || filepath.Ext(base) != "" {
								filename = base
							}
						}
					}
				}
			}
		}
		contentType := strings.TrimSpace(resp.Header.Get("Content-Type"))
		if idx := strings.IndexByte(contentType, ';'); idx >= 0 {
			contentType = strings.TrimSpace(contentType[:idx])
		}
		guessByFilename := func(name string) string {
			if name == "" {
				return ""
			}
			g := strings.TrimSpace(mime.TypeByExtension(filepath.Ext(name)))
			if idx := strings.IndexByte(g, ';'); idx >= 0 {
				g = strings.TrimSpace(g[:idx])
			}
			return g
		}
		if reqSpec.Decrypt != nil {
			// An encrypted download's Content-Type describes the ciphertext, not the plaintext.
			contentType = strings.TrimSpace(reqSpec.ContentType)
			if contentType == "" {
				contentType = guessByFilename(filename)
			}
		} else if contentType == "" || strings.EqualFold(contentType, "application/octet-stream") {
			if ct := strings.TrimSpace(reqSpec.ContentType); ct != "" {
				contentType = ct
			} else if guessed := guessByFilename(filename); guessed != "" {
				contentType = guessed
			}
		}
		var bodyReader io.Reader = &idleResetReader{r: resp.Body, timer: idleTimer, timeout: timeout}
		if reqSpec.Decrypt != nil {
			padSize := reqSpec.Decrypt.PaddingBlockSize
			cipherSrc := bodyReader
			if limit > 0 {
				cipherCap := limit + int64(padSize)*2 + aes.BlockSize
				cipherSrc = io.LimitReader(bodyReader, cipherCap)
			}
			dec, decErr := newAESCBCDecryptReader(cipherSrc, reqSpec.Decrypt.Key, reqSpec.Decrypt.IV, padSize)
			if decErr != nil {
				luatask.ResolveErr(resolve, fmt.Errorf("host.attachments.download: %w", decErr))
				return
			}
			bodyReader = dec
		}
		meta, err := b.store.PutStream(dlCtx, filename, contentType, bodyReader, limit)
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

type idleResetReader struct {
	r       io.Reader
	timer   *time.Timer
	timeout time.Duration
}

func (ir *idleResetReader) Read(p []byte) (int, error) {
	n, err := ir.r.Read(p)
	if n > 0 && ir.timer != nil {
		ir.timer.Reset(ir.timeout)
	}
	return n, err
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
		TouchOperationActivity(callCtx)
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
		TouchOperationActivity(callCtx)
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

func (b *AttachmentBridge) luaReadChunkStart(s *moelua.State, args []moelua.Value) (int64, error) {
	if b.store == nil {
		return 0, errors.New("host.attachments: store unavailable")
	}
	id, err := luatask.ArgString(s, args, 0)
	if err != nil || id == "" {
		return 0, errors.New("host.attachments.readChunk: attachmentId is required")
	}
	var offset int64
	if ov := luatask.Arg(args, 1); !ov.IsNil() {
		if ov.IsInt() {
			offset = ov.Int()
		} else if ov.IsFloat() {
			f := ov.Float()
			if math.IsNaN(f) || math.IsInf(f, 0) || f < 0 || f > float64(math.MaxInt64-1024) || math.Trunc(f) != f {
				return 0, errors.New("host.attachments.readChunk: offset must be a non-negative integer")
			}
			offset = int64(f)
		} else {
			return 0, errors.New("host.attachments.readChunk: offset must be a non-negative integer")
		}
		if offset < 0 {
			return 0, errors.New("host.attachments.readChunk: offset must be a non-negative integer")
		}
	}
	var length int64 = 512 * 1024
	if lv := luatask.Arg(args, 2); !lv.IsNil() {
		if lv.IsInt() {
			length = lv.Int()
		} else if lv.IsFloat() {
			f := lv.Float()
			if math.IsNaN(f) || math.IsInf(f, 0) || f <= 0 || f > float64(math.MaxInt64-1024) || math.Trunc(f) != f {
				return 0, errors.New("host.attachments.readChunk: length must be a positive integer")
			}
			length = int64(f)
		} else {
			return 0, errors.New("host.attachments.readChunk: length must be a positive integer")
		}
		if length <= 0 {
			return 0, errors.New("host.attachments.readChunk: length must be a positive integer")
		}
	}
	if length > maxAttachmentReadChunkBytes {
		length = maxAttachmentReadChunkBytes
	}

	callCtx := b.loop.CurrentCallContext()
	opID, resolve := b.loop.NewAsyncOp()
	go func() {
		if err := callCtx.Err(); err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		TouchOperationActivity(callCtx)
		rc, meta, err := b.store.Open(id)
		if err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		defer rc.Close()

		if offset >= meta.Size {
			luatask.ResolveNil(resolve)
			return
		}
		if offset > 0 {
			if seeker, ok := rc.(io.ReadSeeker); ok {
				if _, err := seeker.Seek(offset, io.SeekStart); err != nil {
					luatask.ResolveErr(resolve, fmt.Errorf("host.attachments.readChunk: seek: %w", err))
					return
				}
			} else if _, err := io.CopyN(io.Discard, rc, offset); err != nil {
				if errors.Is(err, io.EOF) {
					luatask.ResolveNil(resolve)
					return
				}
				luatask.ResolveErr(resolve, fmt.Errorf("host.attachments.readChunk: skip: %w", err))
				return
			}
		}
		want := min(length, meta.Size-offset)
		buf := make([]byte, want)
		n, rerr := io.ReadFull(rc, buf)
		if rerr != nil && !errors.Is(rerr, io.EOF) && !errors.Is(rerr, io.ErrUnexpectedEOF) {
			luatask.ResolveErr(resolve, fmt.Errorf("host.attachments.readChunk: read: %w", rerr))
			return
		}
		if n == 0 {
			luatask.ResolveNil(resolve)
			return
		}
		data := string(buf[:n])
		luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
			return s.TryString(data)
		})
	}()
	return opID, nil
}

func (b *AttachmentBridge) luaHashStart(s *moelua.State, args []moelua.Value) (int64, error) {
	if b.store == nil {
		return 0, errors.New("host.attachments: store unavailable")
	}
	id, err := luatask.ArgString(s, args, 0)
	if err != nil || id == "" {
		return 0, errors.New("host.attachments.hash: attachmentId is required")
	}
	alg, err := luatask.ArgString(s, args, 1)
	if err != nil {
		return 0, errors.New("host.attachments.hash: algorithm is required (md5 or sha256)")
	}
	alg = strings.ToLower(strings.TrimSpace(alg))
	if alg != "md5" && alg != "sha256" {
		return 0, fmt.Errorf("host.attachments.hash: unsupported algorithm %q (expected md5 or sha256)", alg)
	}

	callCtx := b.loop.CurrentCallContext()
	opID, resolve := b.loop.NewAsyncOp()
	go func() {
		if err := callCtx.Err(); err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		TouchOperationActivity(callCtx)
		if alg == "sha256" {
			if meta, statErr := b.store.Stat(id); statErr == nil && meta.SHA256 != "" {
				digest := meta.SHA256
				luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
					return s.TryString(digest)
				})
				return
			}
		}
		rc, _, err := b.store.Open(id)
		if err != nil {
			luatask.ResolveErr(resolve, err)
			return
		}
		defer rc.Close()

		var h interface {
			io.Writer
			Sum([]byte) []byte
		}
		if alg == "md5" {
			h = md5.New()
		} else {
			h = sha256.New()
		}
		buf := make([]byte, 64*1024)
		for {
			if err := callCtx.Err(); err != nil {
				luatask.ResolveErr(resolve, err)
				return
			}
			n, rerr := rc.Read(buf)
			if n > 0 {
				_, _ = h.Write(buf[:n])
			}
			if errors.Is(rerr, io.EOF) {
				break
			}
			if rerr != nil {
				luatask.ResolveErr(resolve, fmt.Errorf("host.attachments.hash: read: %w", rerr))
				return
			}
		}
		digest := hex.EncodeToString(h.Sum(nil))
		luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
			return s.TryString(digest)
		})
	}()
	return opID, nil
}

type aesCBCDecryptReader struct {
	r            io.Reader
	mode         cipher.BlockMode
	padBlockSize int
	inBuf        []byte
	rawBuf       [32 * 1024]byte
	plain        []byte
	totalCipher  int64
	eof          bool
	err          error
}

func newAESCBCDecryptReader(r io.Reader, key, iv []byte, padBlockSize int) (*aesCBCDecryptReader, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	if len(iv) != aes.BlockSize {
		return nil, errors.New("aes-cbc iv must be 16 bytes")
	}
	if padBlockSize != 16 && padBlockSize != 32 {
		return nil, errors.New("aes-cbc paddingBlockSize must be 16 or 32")
	}
	return &aesCBCDecryptReader{
		r:            r,
		mode:         cipher.NewCBCDecrypter(block, iv),
		padBlockSize: padBlockSize,
	}, nil
}

func (d *aesCBCDecryptReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for {
		if !d.eof {
			avail := len(d.plain) - d.padBlockSize
			if avail > 0 {
				n := copy(p, d.plain[:avail])
				copy(d.plain, d.plain[n:])
				d.plain = d.plain[:len(d.plain)-n]
				return n, nil
			}
		} else {
			if len(d.plain) > 0 {
				n := copy(p, d.plain)
				copy(d.plain, d.plain[n:])
				d.plain = d.plain[:len(d.plain)-n]
				return n, nil
			}
			if d.err != nil {
				return 0, d.err
			}
			return 0, io.EOF
		}

		nr, rerr := d.r.Read(d.rawBuf[:])
		if nr > 0 {
			d.totalCipher += int64(nr)
			d.inBuf = append(d.inBuf, d.rawBuf[:nr]...)
			full := (len(d.inBuf) / aes.BlockSize) * aes.BlockSize
			if full > 0 {
				start := len(d.plain)
				d.plain = append(d.plain, d.inBuf[:full]...)
				d.mode.CryptBlocks(d.plain[start:], d.plain[start:])
				rem := len(d.inBuf) - full
				copy(d.inBuf, d.inBuf[full:])
				d.inBuf = d.inBuf[:rem]
			}
		}
		if errors.Is(rerr, io.EOF) {
			d.eof = true
			if d.totalCipher == 0 || len(d.inBuf) != 0 {
				d.plain = nil
				d.err = errors.New("invalid encrypted media")
				return 0, d.err
			}
			unpadded, uerr := pkcs7Unpad(d.plain, d.padBlockSize)
			if uerr != nil {
				d.plain = nil
				d.err = fmt.Errorf("invalid encrypted media padding: %w", uerr)
				return 0, d.err
			}
			d.plain = unpadded
			continue
		}
		if rerr != nil {
			d.eof = true
			d.plain = nil
			d.err = rerr
			return 0, d.err
		}
	}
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
