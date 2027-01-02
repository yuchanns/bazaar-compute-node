package config

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

const secretPrefix = "enc:v1:"

// SecretBox provides authenticated AES-256-GCM encryption for secrets stored in
// the database (e.g., registry tokens, OAuth client secrets) and domain-separated
// HMAC subkeys (e.g., session cookie signing).
type SecretBox struct {
	master [32]byte
	aead   cipher.AEAD
}

// OpenSecretBox loads the 32-byte master key from BCS_MASTER_KEY (hex or base64)
// or <dataDir>/master.key, creating the key file with 0600 permissions if absent.
func OpenSecretBox(dataDir string) (*SecretBox, error) {
	if envKey := strings.TrimSpace(os.Getenv("BCS_MASTER_KEY")); envKey != "" {
		raw, err := decodeKey(envKey)
		if err != nil {
			return nil, fmt.Errorf("invalid BCS_MASTER_KEY: %w", err)
		}
		return newSecretBox(raw)
	}

	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}
	keyPath := filepath.Join(dataDir, "master.key")
	rawBytes, err := os.ReadFile(keyPath)
	if err == nil {
		raw, derr := decodeKey(strings.TrimSpace(string(rawBytes)))
		if derr != nil {
			return nil, fmt.Errorf("invalid master key %s: %w", keyPath, derr)
		}
		return newSecretBox(raw)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("read %s: %w", keyPath, err)
	}

	var key [32]byte
	if _, err := io.ReadFull(rand.Reader, key[:]); err != nil {
		return nil, fmt.Errorf("generate master key: %w", err)
	}
	encoded := hex.EncodeToString(key[:]) + "\n"
	f, err := os.OpenFile(keyPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		if errors.Is(err, fs.ErrExist) {
			rawBytes, rerr := os.ReadFile(keyPath)
			if rerr != nil {
				return nil, fmt.Errorf("read %s: %w", keyPath, rerr)
			}
			raw, derr := decodeKey(strings.TrimSpace(string(rawBytes)))
			if derr != nil {
				return nil, fmt.Errorf("invalid master key %s: %w", keyPath, derr)
			}
			return newSecretBox(raw)
		}
		return nil, fmt.Errorf("create %s: %w", keyPath, err)
	}
	if _, werr := f.WriteString(encoded); werr != nil {
		_ = f.Close()
		_ = os.Remove(keyPath)
		return nil, fmt.Errorf("write %s: %w", keyPath, werr)
	}
	if cerr := f.Close(); cerr != nil {
		return nil, fmt.Errorf("close %s: %w", keyPath, cerr)
	}
	return newSecretBox(key[:])
}

func decodeKey(s string) ([]byte, error) {
	if b, err := hex.DecodeString(s); err == nil && len(b) == 32 {
		return b, nil
	}
	for _, enc := range []*base64.Encoding{base64.RawURLEncoding, base64.URLEncoding, base64.StdEncoding, base64.RawStdEncoding} {
		if b, err := enc.DecodeString(s); err == nil && len(b) == 32 {
			return b, nil
		}
	}
	return nil, errors.New("master key must decode to 32 bytes (hex or base64)")
}

func newSecretBox(raw []byte) (*SecretBox, error) {
	if len(raw) != 32 {
		return nil, errors.New("master key must be 32 bytes")
	}
	var box SecretBox
	copy(box.master[:], raw)
	sub := box.DeriveKey("bcs:secretbox:v1")
	blk, err := aes.NewCipher(sub)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(blk)
	if err != nil {
		return nil, err
	}
	box.aead = aead
	return &box, nil
}

// DeriveKey returns a 32-byte domain-separated subkey derived via HMAC-SHA256.
func (b *SecretBox) DeriveKey(purpose string) []byte {
	mac := hmac.New(sha256.New, b.master[:])
	mac.Write([]byte(purpose))
	return mac.Sum(nil)
}

// Encrypt seals plaintext bound to optional associated data (e.g. namespace/key).
func (b *SecretBox) Encrypt(plaintext, aad []byte) (string, error) {
	nonce := make([]byte, b.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", err
	}
	sealed := b.aead.Seal(nonce, nonce, plaintext, aad)
	return secretPrefix + base64.RawURLEncoding.EncodeToString(sealed), nil
}

// Decrypt authenticates and decrypts a ciphertext produced by Encrypt.
func (b *SecretBox) Decrypt(ciphertext string, aad []byte) ([]byte, error) {
	encoded, ok := strings.CutPrefix(ciphertext, secretPrefix)
	if !ok {
		return nil, errors.New("unsupported ciphertext format")
	}
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("decode ciphertext: %w", err)
	}
	ns := b.aead.NonceSize()
	if len(raw) < ns {
		return nil, errors.New("ciphertext truncated")
	}
	plain, err := b.aead.Open(nil, raw[:ns], raw[ns:], aad)
	if err != nil {
		return nil, fmt.Errorf("authenticate ciphertext: %w", err)
	}
	return plain, nil
}
