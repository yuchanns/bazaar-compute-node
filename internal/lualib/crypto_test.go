package lualib

import (
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/pem"
	"testing"

	"github.com/yuchanns/moelua"
)

func TestCryptoDigestsAndCiphers(t *testing.T) {
	s := newCoreState(t)
	script := `
local c, hex = bcn.crypto, bcn.hex
assert(hex.encode(c.md5("abc")) == "900150983cd24fb0d6963f7d28e17f72")
assert(hex.encode(c.hmac_sha256("Jefe", "what do ya want for nothing?")) ==
	"5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843")
assert(#c.random_bytes(0) == 0 and #c.random_bytes(37) == 37)

local key = hex.decode("2b7e151628aed2a6abf7158809cf4f3c")
local block = hex.decode("6bc1bee22e409f96e93d7e117393172a")
assert(hex.encode(c.aes_ecb_encrypt(key, block, "none")) == "3ad77bb40d7a3660a89ecaf32466ef97")
assert(c.aes_ecb_decrypt(key, c.aes_ecb_encrypt(key, block, "none"), "none") == block)
local iv = hex.decode("000102030405060708090a0b0c0d0e0f")
assert(hex.encode(c.aes_cbc_encrypt(key, iv, block, "none")) == "7649abac8119b246cee98e9b12e9197d")
assert(c.aes_cbc_decrypt(key, iv, c.aes_cbc_encrypt(key, iv, block, "none"), "none") == block)

for _, msg in ipairs { "", "short", string.rep("x", 16), string.rep("y", 33) } do
	local ecb = c.aes_ecb_encrypt(key, msg)
	assert(#ecb == (#msg // 16 + 1) * 16 and c.aes_ecb_decrypt(key, ecb) == msg)
	local cbc = c.aes_cbc_encrypt(key, iv, msg, "pkcs7")
	assert(#cbc == (#msg // 16 + 1) * 16 and c.aes_cbc_decrypt(key, iv, cbc, "pkcs7") == msg)
end
assert(not pcall(c.aes_ecb_encrypt, key, "odd", "none"))
assert(not pcall(c.aes_cbc_encrypt, key, "short iv", block))

for _, size in ipairs { 16, 24, 32 } do
	local k, nonce = c.random_bytes(size), c.random_bytes(12)
	local ct, tag = c.aes_gcm_seal(k, nonce, "plain text", "aad")
	assert(#ct == #"plain text" and #tag == 16)
	assert(c.aes_gcm_open(k, nonce, ct, tag, "aad") == "plain text")
	assert(not pcall(c.aes_gcm_open, k, nonce, ct, tag))
	assert(not pcall(c.aes_gcm_open, k, nonce, ct, string.rep("\0", 16), "aad"))
	local bare_ct, bare_tag = c.aes_gcm_seal(k, nonce, "plain text")
	assert(c.aes_gcm_open(k, nonce, bare_ct, bare_tag) == "plain text")
end
`
	if _, err := s.DoString(script); err != nil {
		t.Fatal(err)
	}
}

func TestCryptoECDH(t *testing.T) {
	s := newCoreState(t)
	script := `
local c = bcn.crypto
for curve, size in pairs { p224 = 28, p256 = 32 } do
	local a_priv, a_pub = c.ecdh_generate(curve)
	local b_priv, b_pub = c.ecdh_generate(curve)
	assert(#a_priv == size and #a_pub == 2 * size + 1 and a_pub:byte(1) == 4)
	local ab, ba = c.ecdh_shared(curve, a_priv, b_pub), c.ecdh_shared(curve, b_priv, a_pub)
	assert(ab == ba and #ab == size)
	assert(not pcall(c.ecdh_shared, curve, a_priv, "\4" .. string.rep("\1", 2 * size)))
end
assert(not pcall(c.ecdh_generate, "p384"))
`
	if _, err := s.DoString(script); err != nil {
		t.Fatal(err)
	}
	peer, err := ecdh.P256().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	setGlobalString(t, s, "peer", string(peer.PublicKey().Bytes()))
	if _, err := s.DoString(`priv, pub = bcn.crypto.ecdh_generate("p256"); shared = bcn.crypto.ecdh_shared("p256", priv, peer)`); err != nil {
		t.Fatal(err)
	}
	pub, err := ecdh.P256().NewPublicKey([]byte(globalString(t, s, "pub")))
	if err != nil {
		t.Fatal(err)
	}
	want, err := peer.ECDH(pub)
	if err != nil {
		t.Fatal(err)
	}
	if globalString(t, s, "shared") != string(want) {
		t.Fatal("p256 shared secret differs from crypto/ecdh")
	}
}

func TestCryptoECDSAVerify(t *testing.T) {
	s := newCoreState(t)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256([]byte("signed data"))
	sig, err := ecdsa.SignASN1(rand.Reader, key, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	setGlobalString(t, s, "pub", string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})))
	setGlobalString(t, s, "sig", string(sig))
	script := `
local c = bcn.crypto
assert(c.ecdsa_verify(pub, "signed data", sig) == true)
assert(c.ecdsa_verify(pub, "other data", sig) == false)
assert(not pcall(c.ecdsa_verify, "not pem", "signed data", sig))
`
	if _, err := s.DoString(script); err != nil {
		t.Fatal(err)
	}
}

func TestCryptoRSAGenerate(t *testing.T) {
	s := newCoreState(t)
	if _, err := s.DoString(`priv, pub = bcn.crypto.rsa_generate(1024)`); err != nil {
		t.Fatal(err)
	}
	priv, pub := globalString(t, s, "priv"), globalString(t, s, "pub")
	block, _ := pem.Decode([]byte(pub))
	if block == nil || block.Type != "PUBLIC KEY" {
		t.Fatalf("public key PEM = %q", pub)
	}
	key, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	if k, ok := key.(*rsa.PublicKey); !ok || k.N.BitLen() != 1024 {
		t.Fatalf("public key = %T", key)
	}
	block, _ = pem.Decode([]byte(priv))
	if block == nil || block.Type != "PRIVATE KEY" {
		t.Fatalf("private key PEM = %q", priv)
	}
	if _, err := x509.ParsePKCS8PrivateKey(block.Bytes); err != nil {
		t.Fatal(err)
	}
}

func setGlobalString(t *testing.T, s *moelua.State, name, value string) {
	t.Helper()
	v, err := s.TryString(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Globals().SetString(name, v); err != nil {
		t.Fatal(err)
	}
}

func globalString(t *testing.T, s *moelua.State, name string) string {
	t.Helper()
	v, ok := s.ToString(s.Globals().GetString(name))
	if !ok {
		t.Fatalf("global %s is not a string", name)
	}
	return v
}
