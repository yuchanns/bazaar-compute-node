package host

import (
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yuchanns/moelua"

	"github.com/yuchanns/bazaar-compute-node/internal/plugin/luatask"
)

const defaultMaxDecompressBytes int64 = 16 << 20

// LogEntry is a structured log record emitted by a plugin via host.log.
type LogEntry struct {
	PluginID   string         `json:"pluginId"`
	InstanceID string         `json:"instanceId"`
	Level      string         `json:"level"`
	Message    string         `json:"message"`
	Fields     map[string]any `json:"fields,omitempty"`
	Timestamp  time.Time      `json:"timestamp"`
}

// LogSink receives redacted structured logs from plugin instances.
type LogSink func(entry LogEntry)

// AuditEntry is a structured audit event emitted by a plugin via bazaar.audit.emit.
type AuditEntry struct {
	PluginID     string         `json:"pluginId"`
	InstanceID   string         `json:"instanceId"`
	Type         string         `json:"type"`
	Level        string         `json:"level,omitempty"`
	OccurredAtMs int64          `json:"occurredAtMs,omitempty"`
	MonotonicNs  int64          `json:"monotonicNs,omitempty"`
	Context      map[string]any `json:"context,omitempty"`
	Payload      map[string]any `json:"payload,omitempty"`
	Error        map[string]any `json:"error,omitempty"`
}

// AuditSink receives redacted structured audit events from plugin instances.
type AuditSink func(entry AuditEntry)

// AuditHold is an optional hook that can suspend the emitting Lua coroutine on specific
// audit events (returning a non-nil channel that closes when execution may continue, matching
// 0.3 audit_hold.py for real E2E boundary/lifecycle verification). When nil or returning nil,
// bazaar.audit.emit returns synchronously with zero coroutine yield.
type AuditHold func(ctx context.Context, entry AuditEntry) <-chan struct{}

var monotonicOrigin = time.Now()

func monotonicNowNs() int64 {
	return time.Since(monotonicOrigin).Nanoseconds()
}

// Redactor replaces known secret strings with "[REDACTED]" before logging.
type Redactor struct {
	secrets atomic.Pointer[[]string]
}

// NewRedactor creates a Redactor initialized with any known secrets.
func NewRedactor(initial ...string) *Redactor {
	r := &Redactor{}
	for _, s := range initial {
		r.Add(s)
	}
	return r
}

// Add registers a non-empty secret value for redaction using lock-free copy-on-write CAS
// so concurrent RedactString callers iterate immutable snapshots without taking any lock.
func (r *Redactor) Add(secret string) {
	if r == nil || len(secret) < 4 {
		return
	}
	for {
		curPtr := r.secrets.Load()
		var cur []string
		if curPtr != nil {
			cur = *curPtr
		}
		if slices.Contains(cur, secret) {
			return
		}
		next := make([]string, len(cur)+1)
		copy(next, cur)
		next[len(cur)] = secret
		slices.SortFunc(next, func(a, b string) int {
			return len(b) - len(a) // Longest secrets first.
		})
		if r.secrets.CompareAndSwap(curPtr, &next) {
			return
		}
	}
}

// RedactString masks all registered secrets in s.
func (r *Redactor) RedactString(s string) string {
	if r == nil || s == "" {
		return s
	}
	curPtr := r.secrets.Load()
	if curPtr == nil {
		return s
	}
	out := s
	for _, sec := range *curPtr {
		out = strings.ReplaceAll(out, sec, "[REDACTED]")
	}
	return out
}

// RedactValue recursively masks registered secrets inside strings, maps, and slices.
func (r *Redactor) RedactValue(v any) any {
	switch x := v.(type) {
	case string:
		return r.RedactString(x)
	case map[string]any:
		cp := make(map[string]any, len(x))
		for k, val := range x {
			cp[k] = r.RedactValue(val)
		}
		return cp
	case []any:
		cp := make([]any, len(x))
		for i, val := range x {
			cp[i] = r.RedactValue(val)
		}
		return cp
	default:
		return v
	}
}

// NewLogNamespace creates host.log with automatic secret redaction.
func NewLogNamespace(_ *moelua.State, pluginID, instanceID string, redactor *Redactor, sink LogSink) map[string]any {
	emit := func(level string) moelua.GoFunc1 {
		return func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			if sink == nil {
				return moelua.Nil(), nil
			}
			msg := ""
			if v := luatask.Arg(args, 0); !v.IsNil() {
				msg = redactor.RedactString(s.FormatValue(v))
			}
			var fields map[string]any
			if fv := luatask.Arg(args, 1); fv.IsTable() {
				if raw, err := luatask.ToGo(s, fv); err == nil {
					if m, ok := raw.(map[string]any); ok {
						if redacted, ok := redactor.RedactValue(m).(map[string]any); ok {
							fields = redacted
						}
					}
				}
			}
			sink(LogEntry{
				PluginID:   pluginID,
				InstanceID: instanceID,
				Level:      level,
				Message:    msg,
				Fields:     fields,
				Timestamp:  time.Now().UTC(),
			})
			return moelua.Nil(), nil
		}
	}
	return map[string]any{
		"debug": emit("debug"),
		"info":  emit("info"),
		"warn":  emit("warn"),
		"error": emit("error"),
	}
}

func parseAuditEntry(s *moelua.State, args []moelua.Value, pluginID, instanceID string, redactor *Redactor) (AuditEntry, error) {
	eventType, err := luatask.ArgString(s, args, 0)
	if err != nil || strings.TrimSpace(eventType) == "" {
		return AuditEntry{}, errors.New("bazaar.audit.emit: event type is required")
	}
	entry := AuditEntry{
		PluginID:     pluginID,
		InstanceID:   instanceID,
		Type:         strings.TrimSpace(eventType),
		OccurredAtMs: time.Now().UnixMilli(),
		MonotonicNs:  monotonicNowNs(),
	}
	if pv := luatask.Arg(args, 1); pv.IsTable() {
		if raw, err := luatask.ToGo(s, pv); err == nil {
			if m, ok := raw.(map[string]any); ok {
				if redacted, ok := redactor.RedactValue(m).(map[string]any); ok {
					entry.Payload = redacted
				}
			}
		}
	}
	if ov := luatask.Arg(args, 2); ov.IsTable() {
		if raw, err := luatask.ToGo(s, ov); err == nil {
			if opts, ok := raw.(map[string]any); ok {
				if lvl, ok := opts["level"].(string); ok && strings.TrimSpace(lvl) != "" {
					entry.Level = strings.TrimSpace(lvl)
				}
				if v, ok := opts["occurredAtMs"]; ok {
					if ms, ok := toFloat(v); ok && ms > 0 {
						entry.OccurredAtMs = int64(ms)
					}
				} else if v, ok := opts["occurred_at_ms"]; ok {
					if ms, ok := toFloat(v); ok && ms > 0 {
						entry.OccurredAtMs = int64(ms)
					}
				}
				if v, ok := opts["monotonicNs"]; ok {
					if ns, ok := toFloat(v); ok && ns > 0 {
						entry.MonotonicNs = int64(ns)
					}
				} else if v, ok := opts["monotonic_ns"]; ok {
					if ns, ok := toFloat(v); ok && ns > 0 {
						entry.MonotonicNs = int64(ns)
					}
				}
				if ctxMap, ok := opts["context"].(map[string]any); ok {
					if redacted, ok := redactor.RedactValue(ctxMap).(map[string]any); ok {
						entry.Context = redacted
					}
				}
				switch errVal := opts["error"].(type) {
				case map[string]any:
					if redacted, ok := redactor.RedactValue(errVal).(map[string]any); ok {
						entry.Error = redacted
					}
				case string:
					if strings.TrimSpace(errVal) != "" {
						entry.Error = map[string]any{"message": redactor.RedactString(errVal)}
					}
				}
			}
		}
	}
	return entry, nil
}

// NewAuditNamespace exposes bazaar.audit.emit(eventType, payload, opts) with automatic secret redaction.
func NewAuditNamespace(_ *moelua.State, pluginID, instanceID string, redactor *Redactor, sink AuditSink) map[string]any {
	emit := moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		entry, err := parseAuditEntry(s, args, pluginID, instanceID, redactor)
		if err != nil {
			return moelua.Nil(), err
		}
		if sink != nil {
			sink(entry)
		}
		return moelua.Nil(), nil
	})
	return map[string]any{
		"emit": emit,
	}
}

// RegisterAuditModule preloads bazaar.audit on loop. When hold is nil or returns nil,
// emit returns synchronously without yielding; when hold returns a channel, only the calling
// coroutine suspends until that channel closes (allowing concurrent actor calls like steerTurn).
func RegisterAuditModule(loop *luatask.Loop, baseCtx context.Context, pluginID, instanceID string, redactor *Redactor, sink AuditSink, hold AuditHold) error {
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	return luatask.WrapError(loop.State().Preload("bazaar.audit", func(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		tbl, err := s.TryNewTable(0, 1)
		if err != nil {
			return nil, luatask.WrapError(err)
		}
		pin := s.Pin(tbl.Value())
		defer pin.Release()

		if err := loop.SetAsyncMethod(tbl, "emit", "bazaar.audit.emit", func(s *moelua.State, args []moelua.Value) (int64, []moelua.Value, error) {
			entry, err := parseAuditEntry(s, args, pluginID, instanceID, redactor)
			if err != nil {
				return 0, nil, err
			}
			if sink != nil {
				sink(entry)
			}
			if hold == nil {
				return 0, nil, nil
			}
			callCtx := loop.CurrentCallContext()
			if callCtx == nil {
				callCtx = baseCtx
			}
			waitCh := hold(callCtx, entry)
			if waitCh == nil {
				return 0, nil, nil
			}
			opID, resolve := loop.NewAsyncOp()
			go func() {
				select {
				case <-waitCh:
					luatask.ResolveNil(resolve)
				case <-callCtx.Done():
					luatask.ResolveErr(resolve, callCtx.Err())
				case <-baseCtx.Done():
					luatask.ResolveErr(resolve, baseCtx.Err())
				}
			}()
			return opID, nil, nil
		}); err != nil {
			return nil, err
		}
		return []moelua.Value{tbl.Value()}, nil
	}))
}

// NewSecretsNamespace exposes host.secrets.get(name) and host.secrets.register(val),
// automatically adding returned/registered secret values to redactor.
func NewSecretsNamespace(secrets map[string]string, redactor *Redactor) map[string]any {
	cp := make(map[string]string, len(secrets))
	for k, v := range secrets {
		cp[k] = v
		redactor.Add(v)
	}
	return map[string]any{
		"get": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			name, err := luatask.ArgString(s, args, 0)
			if err != nil || name == "" {
				return moelua.Nil(), errors.New("host.secrets.get: secret name is required")
			}
			v, ok := cp[name]
			if !ok {
				return moelua.Nil(), nil
			}
			redactor.Add(v)
			return s.TryString(v)
		}),
		"register": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			val, err := luatask.ArgString(s, args, 0)
			if err != nil {
				return moelua.Nil(), err
			}
			if len(strings.TrimSpace(val)) >= 4 {
				redactor.Add(val)
			}
			return moelua.Nil(), nil
		}),
	}
}

// NewCryptoNamespace exposes host.crypto primitives (MD5, SHA-256, HMAC-SHA1/256, AES-GCM/CBC, Base64, Hex, randomBytes).
// Binary payloads use Lua's native 8-bit binary-safe strings.
func NewCryptoNamespace(_ *moelua.State) map[string]any {
	return map[string]any{
		"md5": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			data, err := luatask.ArgBytes(s, args, 0)
			if err != nil {
				return moelua.Nil(), err
			}
			sum := md5.Sum(data)
			return s.TryString(hex.EncodeToString(sum[:]))
		}),
		"sha256": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			data, err := luatask.ArgBytes(s, args, 0)
			if err != nil {
				return moelua.Nil(), err
			}
			sum := sha256.Sum256(data)
			return s.TryString(hex.EncodeToString(sum[:]))
		}),
		"hmacSha1": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			key, err := luatask.ArgBytes(s, args, 0)
			if err != nil {
				return moelua.Nil(), err
			}
			data, err := luatask.ArgBytes(s, args, 1)
			if err != nil {
				return moelua.Nil(), err
			}
			mac := hmac.New(sha1.New, key)
			mac.Write(data)
			return s.TryString(hex.EncodeToString(mac.Sum(nil)))
		}),
		"hmacSha256": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			key, err := luatask.ArgBytes(s, args, 0)
			if err != nil {
				return moelua.Nil(), err
			}
			data, err := luatask.ArgBytes(s, args, 1)
			if err != nil {
				return moelua.Nil(), err
			}
			mac := hmac.New(sha256.New, key)
			mac.Write(data)
			return s.TryString(hex.EncodeToString(mac.Sum(nil)))
		}),
		"aesGcmEncrypt": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			key, err := luatask.ArgBytes(s, args, 0)
			if err != nil {
				return moelua.Nil(), err
			}
			nonce, err := luatask.ArgBytes(s, args, 1)
			if err != nil {
				return moelua.Nil(), err
			}
			plaintext, err := luatask.ArgBytes(s, args, 2)
			if err != nil {
				return moelua.Nil(), err
			}
			var aad []byte
			if v := luatask.Arg(args, 3); !v.IsNil() {
				aad, err = luatask.ArgBytes(s, args, 3)
				if err != nil {
					return moelua.Nil(), err
				}
			}
			block, err := aes.NewCipher(key)
			if err != nil {
				return moelua.Nil(), err
			}
			gcm, err := cipher.NewGCMWithNonceSize(block, len(nonce))
			if err != nil {
				return moelua.Nil(), err
			}
			sealed := gcm.Seal(nil, nonce, plaintext, aad)
			return s.TryString(string(sealed))
		}),
		"aesGcmDecrypt": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			key, err := luatask.ArgBytes(s, args, 0)
			if err != nil {
				return moelua.Nil(), err
			}
			nonce, err := luatask.ArgBytes(s, args, 1)
			if err != nil {
				return moelua.Nil(), err
			}
			ciphertext, err := luatask.ArgBytes(s, args, 2)
			if err != nil {
				return moelua.Nil(), err
			}
			var aad []byte
			if v := luatask.Arg(args, 3); !v.IsNil() {
				aad, err = luatask.ArgBytes(s, args, 3)
				if err != nil {
					return moelua.Nil(), err
				}
			}
			block, err := aes.NewCipher(key)
			if err != nil {
				return moelua.Nil(), err
			}
			gcm, err := cipher.NewGCMWithNonceSize(block, len(nonce))
			if err != nil {
				return moelua.Nil(), err
			}
			plain, err := gcm.Open(nil, nonce, ciphertext, aad)
			if err != nil {
				return moelua.Nil(), err
			}
			return s.TryString(string(plain))
		}),
		"aesCbcEncrypt": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			key, err := luatask.ArgBytes(s, args, 0)
			if err != nil {
				return moelua.Nil(), err
			}
			iv, err := luatask.ArgBytes(s, args, 1)
			if err != nil {
				return moelua.Nil(), err
			}
			plaintext, err := luatask.ArgBytes(s, args, 2)
			if err != nil {
				return moelua.Nil(), err
			}
			padBlockSize := aes.BlockSize
			if v := luatask.Arg(args, 3); !v.IsNil() {
				n, nerr := luatask.ArgNumber(args, 3)
				if nerr != nil || (n != 16 && n != 32) {
					return moelua.Nil(), errors.New("host.crypto.aesCbcEncrypt: padBlockSize must be 16 or 32")
				}
				padBlockSize = int(n)
			}
			block, err := aes.NewCipher(key)
			if err != nil {
				return moelua.Nil(), err
			}
			if len(iv) != aes.BlockSize {
				return moelua.Nil(), errors.New("host.crypto.aesCbcEncrypt: iv must be 16 bytes")
			}
			padded := pkcs7Pad(plaintext, padBlockSize)
			out := make([]byte, len(padded))
			cipher.NewCBCEncrypter(block, iv).CryptBlocks(out, padded)
			return s.TryString(string(out))
		}),
		"aesCbcDecrypt": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			key, err := luatask.ArgBytes(s, args, 0)
			if err != nil {
				return moelua.Nil(), err
			}
			iv, err := luatask.ArgBytes(s, args, 1)
			if err != nil {
				return moelua.Nil(), err
			}
			ciphertext, err := luatask.ArgBytes(s, args, 2)
			if err != nil {
				return moelua.Nil(), err
			}
			padBlockSize := aes.BlockSize
			if v := luatask.Arg(args, 3); !v.IsNil() {
				n, nerr := luatask.ArgNumber(args, 3)
				if nerr != nil || (n != 16 && n != 32) {
					return moelua.Nil(), errors.New("host.crypto.aesCbcDecrypt: padBlockSize must be 16 or 32")
				}
				padBlockSize = int(n)
			}
			block, err := aes.NewCipher(key)
			if err != nil {
				return moelua.Nil(), err
			}
			if len(iv) != aes.BlockSize || len(ciphertext) == 0 || len(ciphertext)%aes.BlockSize != 0 {
				return moelua.Nil(), errors.New("host.crypto.aesCbcDecrypt: invalid iv or ciphertext length")
			}
			out := make([]byte, len(ciphertext))
			cipher.NewCBCDecrypter(block, iv).CryptBlocks(out, ciphertext)
			unpadded, err := pkcs7Unpad(out, padBlockSize)
			if err != nil {
				return moelua.Nil(), err
			}
			return s.TryString(string(unpadded))
		}),
		"base64Encode": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			data, err := luatask.ArgBytes(s, args, 0)
			if err != nil {
				return moelua.Nil(), err
			}
			return s.TryString(base64.StdEncoding.EncodeToString(data))
		}),
		"base64Decode": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			str, err := luatask.ArgString(s, args, 0)
			if err != nil {
				return moelua.Nil(), err
			}
			out, err := base64.StdEncoding.DecodeString(str)
			if err != nil {
				return moelua.Nil(), err
			}
			return s.TryString(string(out))
		}),
		"hexEncode": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			data, err := luatask.ArgBytes(s, args, 0)
			if err != nil {
				return moelua.Nil(), err
			}
			return s.TryString(hex.EncodeToString(data))
		}),
		"hexDecode": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			str, err := luatask.ArgString(s, args, 0)
			if err != nil {
				return moelua.Nil(), err
			}
			out, err := hex.DecodeString(str)
			if err != nil {
				return moelua.Nil(), err
			}
			return s.TryString(string(out))
		}),
		"randomBytes": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			num, err := luatask.ArgNumber(args, 0)
			if err != nil {
				return moelua.Nil(), errors.New("host.crypto.randomBytes: byte length is required")
			}
			n := int(num)
			if n < 0 || n > 65536 {
				return moelua.Nil(), errors.New("host.crypto.randomBytes: length must be between 0 and 65536")
			}
			buf := make([]byte, n)
			if _, err := rand.Read(buf); err != nil {
				return moelua.Nil(), err
			}
			return s.TryString(string(buf))
		}),
	}
}

func pkcs7Pad(src []byte, blockSize int) []byte {
	pad := blockSize - (len(src) % blockSize)
	out := make([]byte, len(src)+pad)
	copy(out, src)
	for i := len(src); i < len(out); i++ {
		out[i] = byte(pad)
	}
	return out
}

func pkcs7Unpad(src []byte, blockSize int) ([]byte, error) {
	if len(src) == 0 || len(src)%aes.BlockSize != 0 {
		return nil, errors.New("invalid PKCS#7 padding")
	}
	pad := int(src[len(src)-1])
	if pad == 0 || pad > blockSize || pad > len(src) {
		return nil, errors.New("invalid PKCS#7 padding")
	}
	for i := len(src) - pad; i < len(src); i++ {
		if int(src[i]) != pad {
			return nil, errors.New("invalid PKCS#7 padding")
		}
	}
	return src[:len(src)-pad], nil
}

// NewCompressNamespace exposes bounded gzip and zlib compress/decompress helpers.
func NewCompressNamespace(_ *moelua.State, maxOutputBytes int64) map[string]any {
	if maxOutputBytes <= 0 {
		maxOutputBytes = defaultMaxDecompressBytes
	}
	return map[string]any{
		"gzipCompress": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			data, err := luatask.ArgBytes(s, args, 0)
			if err != nil {
				return moelua.Nil(), err
			}
			var buf bytes.Buffer
			gw := gzip.NewWriter(&buf)
			if _, err := gw.Write(data); err != nil {
				_ = gw.Close()
				return moelua.Nil(), err
			}
			if err := gw.Close(); err != nil {
				return moelua.Nil(), err
			}
			return s.TryString(buf.String())
		}),
		"gzipDecompress": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			data, err := luatask.ArgBytes(s, args, 0)
			if err != nil {
				return moelua.Nil(), err
			}
			gr, err := gzip.NewReader(bytes.NewReader(data))
			if err != nil {
				return moelua.Nil(), err
			}
			defer gr.Close()
			out, err := readLimited(gr, maxOutputBytes)
			if err != nil {
				return moelua.Nil(), err
			}
			return s.TryString(string(out))
		}),
		"zlibCompress": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			data, err := luatask.ArgBytes(s, args, 0)
			if err != nil {
				return moelua.Nil(), err
			}
			var buf bytes.Buffer
			zw := zlib.NewWriter(&buf)
			if _, err := zw.Write(data); err != nil {
				_ = zw.Close()
				return moelua.Nil(), err
			}
			if err := zw.Close(); err != nil {
				return moelua.Nil(), err
			}
			return s.TryString(buf.String())
		}),
		"zlibDecompress": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			data, err := luatask.ArgBytes(s, args, 0)
			if err != nil {
				return moelua.Nil(), err
			}
			zr, err := zlib.NewReader(bytes.NewReader(data))
			if err != nil {
				return moelua.Nil(), err
			}
			defer zr.Close()
			out, err := readLimited(zr, maxOutputBytes)
			if err != nil {
				return moelua.Nil(), err
			}
			return s.TryString(string(out))
		}),
	}
}

// NewURLNamespace exposes host.url.parse, host.url.encodeQuery, host.url.encodeComponent, and host.url.decodeComponent.
func NewURLNamespace(_ *moelua.State) map[string]any {
	return map[string]any{
		"parse": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			raw, err := luatask.ArgString(s, args, 0)
			if err != nil {
				return moelua.Nil(), fmt.Errorf("host.url.parse: %w", err)
			}
			u, err := url.Parse(raw)
			if err != nil {
				return moelua.Nil(), fmt.Errorf("host.url.parse: %w", err)
			}
			params := make(map[string]string, len(u.Query()))
			for k, vals := range u.Query() {
				if len(vals) > 0 {
					params[k] = vals[0]
				}
			}
			return luatask.FromGo(s, map[string]any{
				"scheme":   u.Scheme,
				"host":     u.Host,
				"hostname": u.Hostname(),
				"port":     u.Port(),
				"path":     u.Path,
				"query":    u.RawQuery,
				"fragment": u.Fragment,
				"params":   params,
			})
		}),
		"encodeQuery": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			v := luatask.Arg(args, 0)
			if !v.IsTable() {
				return moelua.Nil(), errors.New("host.url.encodeQuery: table is required")
			}
			goVal, err := luatask.ToGo(s, v)
			if err != nil {
				return moelua.Nil(), fmt.Errorf("host.url.encodeQuery: %w", err)
			}
			mp, ok := goVal.(map[string]any)
			if !ok {
				return s.TryString("")
			}
			vals := url.Values{}
			for k, elem := range mp {
				if elem == nil {
					continue
				}
				vals.Set(k, fmt.Sprint(elem))
			}
			return s.TryString(vals.Encode())
		}),
		"encodeComponent": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			raw, err := luatask.ArgString(s, args, 0)
			if err != nil {
				return moelua.Nil(), err
			}
			return s.TryString(url.QueryEscape(raw))
		}),
		"decodeComponent": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			raw, err := luatask.ArgString(s, args, 0)
			if err != nil {
				return moelua.Nil(), err
			}
			out, err := url.QueryUnescape(raw)
			if err != nil {
				return moelua.Nil(), err
			}
			return s.TryString(out)
		}),
	}
}

// NewTimeNamespace exposes wall-clock time helpers (host.time.nowMs, host.time.isoNow).
func NewTimeNamespace() map[string]any {
	return map[string]any{
		"nowMs": moelua.GoFunc1(func(_ *moelua.State, _ []moelua.Value) (moelua.Value, error) {
			return moelua.Int(time.Now().UnixMilli()), nil
		}),
		"monotonicNs": moelua.GoFunc1(func(_ *moelua.State, _ []moelua.Value) (moelua.Value, error) {
			return moelua.Int(monotonicNowNs()), nil
		}),
		"isoNow": moelua.GoFunc1(func(s *moelua.State, _ []moelua.Value) (moelua.Value, error) {
			return s.TryString(time.Now().UTC().Format(time.RFC3339Nano))
		}),
	}
}

// KVStore is the engine-agnostic persistence interface backing host.kv.
type KVStore interface {
	Get(ctx context.Context, pluginID, instanceID, key string) (string, bool, error)
	Set(ctx context.Context, pluginID, instanceID, key, value string, ttl time.Duration) error
	Delete(ctx context.Context, pluginID, instanceID, key string) error
	List(ctx context.Context, pluginID, instanceID, prefix string, limit int) ([]KVEntry, error)
}

// KVEntry is a single key/value item returned by KVStore.List.
type KVEntry struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// MarshalLua converts KVEntry directly into a Lua table without reflection.
func (e KVEntry) MarshalLua(s *moelua.State) (moelua.Value, error) {
	tbl, err := s.TryNewTable(0, 2)
	if err != nil {
		return moelua.Nil(), err
	}
	pin := s.Pin(tbl.Value())
	defer pin.Release()
	kv, err := s.TryString(e.Key)
	if err != nil {
		return moelua.Nil(), err
	}
	if err := tbl.SetString("key", kv); err != nil {
		return moelua.Nil(), err
	}
	vv, err := s.TryString(e.Value)
	if err != nil {
		return moelua.Nil(), err
	}
	if err := tbl.SetString("value", vv); err != nil {
		return moelua.Nil(), err
	}
	return tbl.Value(), nil
}

// MemoryKVStore is an in-memory KVStore fallback used when no persistent SQL store is attached.
type MemoryKVStore struct {
	mu   sync.RWMutex
	data map[string]memKVItem
}

type memKVItem struct {
	value     string
	expiresAt time.Time
}

func NewMemoryKVStore() *MemoryKVStore {
	return &MemoryKVStore{data: make(map[string]memKVItem)}
}

func (s *MemoryKVStore) key(pluginID, instanceID, k string) string {
	return pluginID + "\x00" + instanceID + "\x00" + k
}

func (s *MemoryKVStore) Get(_ context.Context, pluginID, instanceID, key string) (string, bool, error) {
	fullKey := s.key(pluginID, instanceID, key)
	s.mu.RLock()
	item, ok := s.data[fullKey]
	s.mu.RUnlock()
	if !ok {
		return "", false, nil
	}
	if !item.expiresAt.IsZero() && time.Now().After(item.expiresAt) {
		s.mu.Lock()
		cur, exists := s.data[fullKey]
		if !exists {
			s.mu.Unlock()
			return "", false, nil
		}
		if !cur.expiresAt.IsZero() && time.Now().After(cur.expiresAt) {
			delete(s.data, fullKey)
			s.mu.Unlock()
			return "", false, nil
		}
		val := cur.value
		s.mu.Unlock()
		return val, true, nil
	}
	return item.value, true, nil
}

func (s *MemoryKVStore) Set(_ context.Context, pluginID, instanceID, key, value string, ttl time.Duration) error {
	var exp time.Time
	if ttl > 0 {
		exp = time.Now().Add(ttl)
	}
	s.mu.Lock()
	s.data[s.key(pluginID, instanceID, key)] = memKVItem{value: value, expiresAt: exp}
	s.mu.Unlock()
	return nil
}

func (s *MemoryKVStore) Delete(_ context.Context, pluginID, instanceID, key string) error {
	s.mu.Lock()
	delete(s.data, s.key(pluginID, instanceID, key))
	s.mu.Unlock()
	return nil
}

func (s *MemoryKVStore) List(_ context.Context, pluginID, instanceID, prefix string, limit int) ([]KVEntry, error) {
	ns := pluginID + "\x00" + instanceID + "\x00"
	now := time.Now()
	s.mu.RLock()
	var out []KVEntry
	for fullKey, item := range s.data {
		if !strings.HasPrefix(fullKey, ns) {
			continue
		}
		if !item.expiresAt.IsZero() && now.After(item.expiresAt) {
			continue
		}
		k := strings.TrimPrefix(fullKey, ns)
		if prefix != "" && !strings.HasPrefix(k, prefix) {
			continue
		}
		out = append(out, KVEntry{Key: k, Value: item.value})
	}
	s.mu.RUnlock()
	slices.SortFunc(out, func(a, b KVEntry) int { return strings.Compare(a.Key, b.Key) })
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// RegisterKVModule registers the lazy "bazaar.kv" module into package.preload.
func RegisterKVModule(loop *luatask.Loop, ctx context.Context, store KVStore, pluginID, instanceID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return luatask.WrapError(loop.State().Preload("bazaar.kv", func(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		tbl, err := s.TryNewTable(0, 4)
		if err != nil {
			return nil, luatask.WrapError(err)
		}
		pin := s.Pin(tbl.Value())
		defer pin.Release()

		if err := loop.SetSimpleAsyncMethod(tbl, "get", "bazaar.kv.get", func(s *moelua.State, args []moelua.Value) (int64, error) {
			k, err := luatask.ArgString(s, args, 0)
			if err != nil || k == "" {
				return 0, errors.New("bazaar.kv.get: key is required")
			}
			callCtx := loop.CurrentCallContext()
			opID, resolve := loop.NewAsyncOp()
			go func() {
				val, ok, err := store.Get(callCtx, pluginID, instanceID, k)
				if err != nil {
					luatask.ResolveErr(resolve, err)
					return
				}
				luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
					if !ok {
						return moelua.Nil(), nil
					}
					return s.TryString(val)
				})
			}()
			return opID, nil
		}); err != nil {
			return nil, err
		}
		if err := loop.SetSimpleAsyncMethod(tbl, "set", "bazaar.kv.set", func(s *moelua.State, args []moelua.Value) (int64, error) {
			k, err := luatask.ArgString(s, args, 0)
			if err != nil || k == "" {
				return 0, errors.New("bazaar.kv.set: key is required")
			}
			v, err := luatask.ArgString(s, args, 1)
			if err != nil {
				return 0, errors.New("bazaar.kv.set: string value is required")
			}
			var ttl time.Duration
			if opts := luatask.Arg(args, 2); opts.IsTable() {
				if ttlMs, err := luatask.TableInt64(s.TableOf(opts), "ttlMs"); err == nil && ttlMs > 0 {
					ttl = time.Duration(ttlMs) * time.Millisecond
				}
			}
			callCtx := loop.CurrentCallContext()
			opID, resolve := loop.NewAsyncOp()
			go func() {
				err := store.Set(callCtx, pluginID, instanceID, k, v, ttl)
				luatask.ResolveValue(resolve, func(*moelua.State) (moelua.Value, error) {
					return moelua.Nil(), err
				})
			}()
			return opID, nil
		}); err != nil {
			return nil, err
		}
		if err := loop.SetSimpleAsyncMethod(tbl, "delete", "bazaar.kv.delete", func(s *moelua.State, args []moelua.Value) (int64, error) {
			k, err := luatask.ArgString(s, args, 0)
			if err != nil || k == "" {
				return 0, errors.New("bazaar.kv.delete: key is required")
			}
			callCtx := loop.CurrentCallContext()
			opID, resolve := loop.NewAsyncOp()
			go func() {
				err := store.Delete(callCtx, pluginID, instanceID, k)
				luatask.ResolveValue(resolve, func(*moelua.State) (moelua.Value, error) {
					return moelua.Nil(), err
				})
			}()
			return opID, nil
		}); err != nil {
			return nil, err
		}
		if err := loop.SetSimpleAsyncMethod(tbl, "list", "bazaar.kv.list", func(s *moelua.State, args []moelua.Value) (int64, error) {
			prefix, _ := luatask.ArgString(s, args, 0)
			limit := 100
			if num, err := luatask.ArgNumber(args, 1); err == nil {
				limit = int(num)
			}
			callCtx := loop.CurrentCallContext()
			opID, resolve := loop.NewAsyncOp()
			go func() {
				items, err := store.List(callCtx, pluginID, instanceID, prefix, limit)
				if err != nil {
					luatask.ResolveErr(resolve, err)
					return
				}
				if items == nil {
					items = []KVEntry{}
				}
				luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
					return luatask.MarshalSlice(s, items)
				})
			}()
			return opID, nil
		}); err != nil {
			return nil, err
		}
		return []moelua.Value{tbl.Value()}, nil
	}))
}

// CollectionQuery describes a dialect-agnostic query over a declared plugin collection.
type CollectionQuery struct {
	Where   map[string]any `json:"where,omitempty"`
	OrderBy string         `json:"orderBy,omitempty"`
	Desc    bool           `json:"desc,omitempty"`
	Limit   int            `json:"limit,omitempty"`
	Cursor  int            `json:"cursor,omitempty"`
}

// UnmarshalLua decodes a Lua query options table directly into CollectionQuery without reflection.
func (q *CollectionQuery) UnmarshalLua(s *moelua.State, v moelua.Value) error {
	if !v.IsTable() {
		return errors.New("expected query options table")
	}
	tbl := s.TableOf(v)
	var err error
	if wv := tbl.GetString("where"); !wv.IsNil() {
		if q.Where, err = luatask.TableToMap(s, wv); err != nil {
			return fmt.Errorf("where: %w", err)
		}
	}
	if q.OrderBy, err = luatask.TableString(s, tbl, "orderBy"); err != nil {
		return err
	}
	if q.Desc, err = luatask.TableBool(tbl, "desc"); err != nil {
		return err
	}
	if limit, err := luatask.TableInt64(tbl, "limit"); err != nil {
		return err
	} else {
		q.Limit = int(limit)
	}
	if cursor, err := luatask.TableInt64(tbl, "cursor"); err != nil {
		return err
	} else {
		q.Cursor = int(cursor)
	}
	return nil
}

// CollectionStore is the engine-agnostic document collection interface backing host.collections.
type CollectionStore interface {
	Put(ctx context.Context, pluginID, instanceID, collection, docID string, doc map[string]any) error
	Get(ctx context.Context, pluginID, instanceID, collection, docID string) (map[string]any, bool, error)
	Delete(ctx context.Context, pluginID, instanceID, collection, docID string) error
	Query(ctx context.Context, pluginID, instanceID, collection string, q CollectionQuery) ([]map[string]any, error)
	Count(ctx context.Context, pluginID, instanceID, collection string, where map[string]any) (int64, error)
}

// MemoryCollectionStore is an in-memory CollectionStore fallback used when no persistent SQL store is attached.
type MemoryCollectionStore struct {
	mu   sync.RWMutex
	docs map[string]map[string]json.RawMessage
}

func NewMemoryCollectionStore() *MemoryCollectionStore {
	return &MemoryCollectionStore{docs: make(map[string]map[string]json.RawMessage)}
}

func (s *MemoryCollectionStore) ns(pluginID, instanceID, col string) string {
	return pluginID + "\x00" + instanceID + "\x00" + col
}

func (s *MemoryCollectionStore) Put(_ context.Context, pluginID, instanceID, collection, docID string, doc map[string]any) error {
	raw, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ns := s.ns(pluginID, instanceID, collection)
	if s.docs[ns] == nil {
		s.docs[ns] = make(map[string]json.RawMessage)
	}
	s.docs[ns][docID] = raw
	return nil
}

func (s *MemoryCollectionStore) Get(_ context.Context, pluginID, instanceID, collection, docID string) (map[string]any, bool, error) {
	s.mu.RLock()
	raw, ok := s.docs[s.ns(pluginID, instanceID, collection)][docID]
	s.mu.RUnlock()
	if !ok {
		return nil, false, nil
	}
	out, err := decodeCollectionJSONDoc(raw)
	if err != nil {
		return nil, false, err
	}
	return out, true, nil
}

func (s *MemoryCollectionStore) Delete(_ context.Context, pluginID, instanceID, collection, docID string) error {
	s.mu.Lock()
	delete(s.docs[s.ns(pluginID, instanceID, collection)], docID)
	s.mu.Unlock()
	return nil
}

func (s *MemoryCollectionStore) Query(_ context.Context, pluginID, instanceID, collection string, q CollectionQuery) ([]map[string]any, error) {
	s.mu.RLock()
	bucket := s.docs[s.ns(pluginID, instanceID, collection)]
	type item struct {
		id  string
		doc map[string]any
	}
	var matched []item
	for id, raw := range bucket {
		doc, err := decodeCollectionJSONDoc(raw)
		if err != nil {
			continue
		}
		if matchesWhere(doc, q.Where) {
			matched = append(matched, item{id: id, doc: doc})
		}
	}
	s.mu.RUnlock()

	slices.SortFunc(matched, func(a, b item) int {
		cmp := 0
		if q.OrderBy != "" {
			cmp = compareField(a.doc[q.OrderBy], b.doc[q.OrderBy])
		}
		if cmp == 0 {
			cmp = strings.Compare(a.id, b.id)
		}
		if q.Desc {
			return -cmp
		}
		return cmp
	})

	start := max(q.Cursor, 0)
	if start >= len(matched) {
		return []map[string]any{}, nil
	}
	matched = matched[start:]
	if q.Limit > 0 && len(matched) > q.Limit {
		matched = matched[:q.Limit]
	}
	out := make([]map[string]any, len(matched))
	for i, it := range matched {
		out[i] = it.doc
	}
	return out, nil
}

func (s *MemoryCollectionStore) Count(ctx context.Context, pluginID, instanceID, collection string, where map[string]any) (int64, error) {
	rows, err := s.Query(ctx, pluginID, instanceID, collection, CollectionQuery{Where: where})
	if err != nil {
		return 0, err
	}
	return int64(len(rows)), nil
}

func matchesWhere(doc, where map[string]any) bool {
	for k, expected := range where {
		actual, exists := doc[k]
		if !exists || actual == nil {
			return false
		}
		if !scalarEqual(actual, expected) {
			return false
		}
	}
	return true
}

func decodeCollectionJSONDoc(raw []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var doc map[string]any
	if err := dec.Decode(&doc); err != nil {
		return nil, err
	}
	normalizeCollectionJSONMap(doc)
	return doc, nil
}

func normalizeCollectionJSONMap(m map[string]any) {
	for k, v := range m {
		m[k] = normalizeCollectionJSONValue(v)
	}
}

func normalizeCollectionJSONValue(v any) any {
	switch x := v.(type) {
	case json.Number:
		s := x.String()
		if !strings.ContainsAny(s, ".eE") {
			if i, err := x.Int64(); err == nil {
				return i
			}
		}
		if f, err := x.Float64(); err == nil {
			return f
		}
		return s
	case map[string]any:
		normalizeCollectionJSONMap(x)
		return x
	case []any:
		for i, item := range x {
			x[i] = normalizeCollectionJSONValue(item)
		}
		return x
	default:
		return v
	}
}

func scalarEqual(actual, expected any) bool {
	switch e := expected.(type) {
	case string:
		a, ok := actual.(string)
		return ok && a == e
	case bool:
		a, ok := actual.(bool)
		return ok && a == e
	default:
		if cmpRes, ok := compareExactNumbers(actual, expected); ok {
			return cmpRes == 0
		}
		return false
	}
}

func compareField(a, b any) int {
	if cmpRes, ok := compareExactNumbers(a, b); ok {
		return cmpRes
	}
	return strings.Compare(fmt.Sprint(a), fmt.Sprint(b))
}

func compareExactNumbers(a, b any) (int, bool) {
	ai, aInt := toInt64(a)
	bi, bInt := toInt64(b)
	if aInt && bInt {
		switch {
		case ai < bi:
			return -1, true
		case ai > bi:
			return 1, true
		default:
			return 0, true
		}
	}
	af, aNum := toFloat(a)
	bf, bNum := toFloat(b)
	if aInt && bNum {
		return compareInt64Float64(ai, bf), true
	}
	if aNum && bInt {
		return -compareInt64Float64(bi, af), true
	}
	if aNum && bNum {
		switch {
		case af < bf:
			return -1, true
		case af > bf:
			return 1, true
		default:
			return 0, true
		}
	}
	return 0, false
}

func compareInt64Float64(i int64, f float64) int {
	const (
		minInt64Float = -9223372036854775808.0
		maxInt64Bound = 9223372036854775808.0
	)
	if math.IsNaN(f) {
		return 0
	}
	if f < minInt64Float {
		return 1
	}
	if f >= maxInt64Bound {
		return -1
	}
	tf := math.Trunc(f)
	ti := int64(tf)
	if i < ti {
		return -1
	}
	if i > ti {
		return 1
	}
	switch {
	case f > tf:
		return -1
	case f < tf:
		return 1
	default:
		return 0
	}
}

func toInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int64:
		return n, true
	case int:
		return int64(n), true
	case json.Number:
		if !strings.ContainsAny(n.String(), ".eE") {
			if i, err := n.Int64(); err == nil {
				return i, true
			}
		}
	}
	return 0, false
}

func toFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case int64:
		return float64(n), true
	case int:
		return float64(n), true
	case json.Number:
		if f, err := n.Float64(); err == nil {
			return f, true
		}
	}
	return 0, false
}

// RegisterCollectionsModule registers the lazy "bazaar.collections" module into package.preload.
func RegisterCollectionsModule(
	loop *luatask.Loop,
	ctx context.Context,
	store CollectionStore,
	pluginID, instanceID string,
	schemas map[string]map[string]string,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return luatask.WrapError(loop.State().Preload("bazaar.collections", func(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		tbl, err := s.TryNewTable(0, 5)
		if err != nil {
			return nil, luatask.WrapError(err)
		}
		pin := s.Pin(tbl.Value())
		defer pin.Release()

		checkCol := func(col string) (map[string]string, error) {
			idx, ok := schemas[col]
			if !ok {
				return nil, fmt.Errorf("bazaar.collections: undeclared collection %q", col)
			}
			return idx, nil
		}
		checkIndexed := func(col string, idx map[string]string, field string) error {
			if _, ok := idx[field]; !ok {
				return fmt.Errorf("bazaar.collections: field %q is not indexed in collection %q", field, col)
			}
			return nil
		}

		if err := loop.SetSimpleAsyncMethod(tbl, "put", "bazaar.collections.put", func(s *moelua.State, args []moelua.Value) (int64, error) {
			col, err := luatask.ArgString(s, args, 0)
			if err != nil {
				return 0, err
			}
			if _, err := checkCol(col); err != nil {
				return 0, err
			}
			id, err := luatask.ArgString(s, args, 1)
			if err != nil || id == "" {
				return 0, errors.New("bazaar.collections.put: doc id is required")
			}
			doc, err := luatask.TableToMap(s, luatask.Arg(args, 2))
			if err != nil {
				return 0, fmt.Errorf("bazaar.collections.put: doc: %w", err)
			}
			callCtx := loop.CurrentCallContext()
			opID, resolve := loop.NewAsyncOp()
			go func() {
				err := store.Put(callCtx, pluginID, instanceID, col, id, doc)
				luatask.ResolveValue(resolve, func(*moelua.State) (moelua.Value, error) {
					return moelua.Nil(), err
				})
			}()
			return opID, nil
		}); err != nil {
			return nil, err
		}

		if err := loop.SetSimpleAsyncMethod(tbl, "get", "bazaar.collections.get", func(s *moelua.State, args []moelua.Value) (int64, error) {
			col, err := luatask.ArgString(s, args, 0)
			if err != nil {
				return 0, err
			}
			if _, err := checkCol(col); err != nil {
				return 0, err
			}
			id, err := luatask.ArgString(s, args, 1)
			if err != nil || id == "" {
				return 0, errors.New("bazaar.collections.get: doc id is required")
			}
			callCtx := loop.CurrentCallContext()
			opID, resolve := loop.NewAsyncOp()
			go func() {
				doc, ok, err := store.Get(callCtx, pluginID, instanceID, col, id)
				if err != nil {
					luatask.ResolveErr(resolve, err)
					return
				}
				luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
					if !ok {
						return moelua.Nil(), nil
					}
					return luatask.FromGo(s, doc)
				})
			}()
			return opID, nil
		}); err != nil {
			return nil, err
		}

		if err := loop.SetSimpleAsyncMethod(tbl, "delete", "bazaar.collections.delete", func(s *moelua.State, args []moelua.Value) (int64, error) {
			col, err := luatask.ArgString(s, args, 0)
			if err != nil {
				return 0, err
			}
			if _, err := checkCol(col); err != nil {
				return 0, err
			}
			id, err := luatask.ArgString(s, args, 1)
			if err != nil || id == "" {
				return 0, errors.New("bazaar.collections.delete: doc id is required")
			}
			callCtx := loop.CurrentCallContext()
			opID, resolve := loop.NewAsyncOp()
			go func() {
				err := store.Delete(callCtx, pluginID, instanceID, col, id)
				luatask.ResolveValue(resolve, func(*moelua.State) (moelua.Value, error) {
					return moelua.Nil(), err
				})
			}()
			return opID, nil
		}); err != nil {
			return nil, err
		}

		if err := loop.SetSimpleAsyncMethod(tbl, "query", "bazaar.collections.query", func(s *moelua.State, args []moelua.Value) (int64, error) {
			col, err := luatask.ArgString(s, args, 0)
			if err != nil {
				return 0, err
			}
			idx, err := checkCol(col)
			if err != nil {
				return 0, err
			}
			var q CollectionQuery
			if qv := luatask.Arg(args, 1); qv.IsTable() {
				if err := luatask.UnmarshalLua(s, qv, &q); err != nil {
					return 0, fmt.Errorf("bazaar.collections.query: %w", err)
				}
			}
			for field := range q.Where {
				if err := checkIndexed(col, idx, field); err != nil {
					return 0, err
				}
			}
			if q.OrderBy != "" {
				if err := checkIndexed(col, idx, q.OrderBy); err != nil {
					return 0, err
				}
			}
			callCtx := loop.CurrentCallContext()
			opID, resolve := loop.NewAsyncOp()
			go func() {
				rows, err := store.Query(callCtx, pluginID, instanceID, col, q)
				if err != nil {
					luatask.ResolveErr(resolve, err)
					return
				}
				if rows == nil {
					rows = []map[string]any{}
				}
				luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
					return luatask.FromGo(s, rows)
				})
			}()
			return opID, nil
		}); err != nil {
			return nil, err
		}

		if err := loop.SetSimpleAsyncMethod(tbl, "count", "bazaar.collections.count", func(s *moelua.State, args []moelua.Value) (int64, error) {
			col, err := luatask.ArgString(s, args, 0)
			if err != nil {
				return 0, err
			}
			idx, err := checkCol(col)
			if err != nil {
				return 0, err
			}
			var where map[string]any
			if qv := luatask.Arg(args, 1); qv.IsTable() {
				if wv := s.TableOf(qv).GetString("where"); !wv.IsNil() {
					where, err = luatask.TableToMap(s, wv)
					if err != nil {
						return 0, fmt.Errorf("bazaar.collections.count: where: %w", err)
					}
				}
			}
			for field := range where {
				if err := checkIndexed(col, idx, field); err != nil {
					return 0, err
				}
			}
			callCtx := loop.CurrentCallContext()
			opID, resolve := loop.NewAsyncOp()
			go func() {
				n, err := store.Count(callCtx, pluginID, instanceID, col, where)
				if err != nil {
					luatask.ResolveErr(resolve, err)
					return
				}
				luatask.ResolveValue(resolve, func(*moelua.State) (moelua.Value, error) {
					return moelua.Int(n), nil
				})
			}()
			return opID, nil
		}); err != nil {
			return nil, err
		}
		return []moelua.Value{tbl.Value()}, nil
	}))
}

// HostAPIHandler handles authorized bazaar.api.call(method, params) invocations from bridge/extension plugins.
type HostAPIHandler func(ctx context.Context, method string, params map[string]any) (any, error)

// ReviewStatusLookup queries the persisted review status ("approved", "pending", "denied") for a
// conversation key scoped strictly to the owning channel plugin instance (F126/F135).
type ReviewStatusLookup func(ctx context.Context, conversationKey string) (string, bool, error)

// RegisterReviewModule registers the lazy "bazaar.review" read-only module into package.preload.
func RegisterReviewModule(loop *luatask.Loop, ctx context.Context, lookup ReviewStatusLookup) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return luatask.WrapError(loop.State().Preload("bazaar.review", func(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		tbl, err := s.TryNewTable(0, 1)
		if err != nil {
			return nil, luatask.WrapError(err)
		}
		pin := s.Pin(tbl.Value())
		defer pin.Release()

		if err := loop.SetSimpleAsyncMethod(tbl, "status", "bazaar.review.status", func(s *moelua.State, args []moelua.Value) (int64, error) {
			if lookup == nil {
				return 0, errors.New("bazaar.review: lookup not configured")
			}
			key, err := luatask.ArgString(s, args, 0)
			if err != nil || strings.TrimSpace(key) == "" {
				return 0, errors.New("bazaar.review.status: conversationKey is required")
			}
			callCtx := loop.CurrentCallContext()
			opID, resolve := loop.NewAsyncOp()
			go func() {
				status, found, err := lookup(callCtx, key)
				if err != nil {
					luatask.ResolveErr(resolve, err)
					return
				}
				luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
					if !found || status == "" {
						return moelua.Nil(), nil
					}
					return s.TryString(status)
				})
			}()
			return opID, nil
		}); err != nil {
			return nil, err
		}
		return []moelua.Value{tbl.Value()}, nil
	}))
}

// RegisterHostAPIModule registers the lazy "bazaar.api" module into package.preload
// with static scope allowlist enforcement.
func RegisterHostAPIModule(loop *luatask.Loop, ctx context.Context, grantedScopes []string, handler HostAPIHandler) error {
	return RegisterHostAPIModuleWithChecker(loop, ctx, "", "", "", func(req AccessRequest) error {
		if !ScopeAllowed(grantedScopes, req.Target) {
			return fmt.Errorf("bazaar.api.call: scope %q is not approved", req.Target)
		}
		return nil
	}, handler)
}

// RegisterHostAPIModuleWithChecker registers the lazy "bazaar.api" module into package.preload
// enforcing method authorization through checker (nil permits all methods).
func RegisterHostAPIModuleWithChecker(loop *luatask.Loop, ctx context.Context, pluginID, pluginKind, instanceID string, checker AccessChecker, handler HostAPIHandler) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return luatask.WrapError(loop.State().Preload("bazaar.api", func(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
		tbl, err := s.TryNewTable(0, 1)
		if err != nil {
			return nil, luatask.WrapError(err)
		}
		pin := s.Pin(tbl.Value())
		defer pin.Release()

		if err := loop.SetSimpleAsyncMethod(tbl, "call", "bazaar.api.call", func(s *moelua.State, args []moelua.Value) (int64, error) {
			if handler == nil {
				return 0, errors.New("bazaar.api: handler not configured")
			}
			method, err := luatask.ArgString(s, args, 0)
			if err != nil || method == "" {
				return 0, errors.New("bazaar.api.call: method is required")
			}
			if checker != nil {
				if err := checker(AccessRequest{
					PluginID:   pluginID,
					PluginKind: pluginKind,
					InstanceID: instanceID,
					Action:     AccessHostAPI,
					Target:     method,
				}); err != nil {
					return 0, err
				}
			}
			var params map[string]any
			if pv := luatask.Arg(args, 1); pv.IsTable() {
				params, err = luatask.TableToMap(s, pv)
				if err != nil {
					return 0, fmt.Errorf("bazaar.api.call: params: %w", err)
				}
			}
			var timeout time.Duration
			hasTimeout := false
			if ov := luatask.Arg(args, 2); ov.IsTable() {
				if tv := s.TableOf(ov).GetString("timeoutMs"); !tv.IsNil() {
					hasTimeout = true
					var ms float64
					switch {
					case tv.IsInt():
						ms = float64(tv.Int())
					case tv.IsFloat():
						ms = tv.Float()
					default:
						return 0, errors.New("bazaar.api.call: opts.timeoutMs must be a number")
					}
					if math.IsNaN(ms) || math.IsInf(ms, 0) {
						return 0, errors.New("bazaar.api.call: opts.timeoutMs must be finite")
					}
					if ms <= 0 {
						return 0, context.DeadlineExceeded
					}
					timeout = time.Duration(ms * float64(time.Millisecond))
				}
			}
			callCtx := loop.CurrentCallContext()
			opID, resolve := loop.NewAsyncOp()
			go func() {
				reqCtx := callCtx
				if hasTimeout {
					var cancel context.CancelFunc
					reqCtx, cancel = context.WithTimeout(callCtx, timeout)
					defer cancel()
				}
				res, err := handler(reqCtx, method, params)
				if err != nil {
					luatask.ResolveErr(resolve, err)
					return
				}
				normalized, err := normalizeHostAPIResult(res)
				if err != nil {
					luatask.ResolveErr(resolve, fmt.Errorf("bazaar.api.call: encode result: %w", err))
					return
				}
				luatask.ResolveValue(resolve, func(s *moelua.State) (moelua.Value, error) {
					return luatask.FromGo(s, normalized)
				})
			}()
			return opID, nil
		}); err != nil {
			return nil, err
		}
		return []moelua.Value{tbl.Value()}, nil
	}))
}

// normalizeHostAPIResult converts arbitrary Go structs and typed slices returned by
// HostAPIHandler into JSON-normalized primitives ([]any / map[string]any / int64 / float64)
// so luatask.FromGo can marshal them into Lua without losing 64-bit integer precision.
func normalizeHostAPIResult(res any) (any, error) {
	if res == nil {
		return nil, nil
	}
	raw, err := json.Marshal(res)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var decoded any
	if err := dec.Decode(&decoded); err != nil {
		return nil, err
	}
	return normalizeJSONNumbers(decoded), nil
}

func normalizeJSONNumbers(v any) any {
	switch x := v.(type) {
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i
		}
		if f, err := x.Float64(); err == nil {
			return f
		}
		return x.String()
	case []any:
		for i, elem := range x {
			x[i] = normalizeJSONNumbers(elem)
		}
		return x
	case map[string]any:
		for k, val := range x {
			x[k] = normalizeJSONNumbers(val)
		}
		return x
	default:
		return v
	}
}
