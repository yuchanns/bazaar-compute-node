package lualib

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/md5"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"

	"filippo.io/nistec"
	"github.com/andreburgaud/crypt2go/padding"
	"github.com/yuchanns/moelua"
)

func cryptoFields() map[string]any {
	return map[string]any{
		"sha256":          stringTransform(sha256Sum),
		"md5":             stringTransform(md5Sum),
		"hmac_sha256":     moelua.GoFunc1(hmacSHA256),
		"random_bytes":    moelua.GoFunc1(randomBytes),
		"aes_gcm_seal":    moelua.GoFunc(aesGCMSeal),
		"aes_gcm_open":    moelua.GoFunc1(aesGCMOpen),
		"aes_cbc_encrypt": aesCBC(true),
		"aes_cbc_decrypt": aesCBC(false),
		"aes_ecb_encrypt": aesECB(true),
		"aes_ecb_decrypt": aesECB(false),
		"ecdh_generate":   moelua.GoFunc(ecdhGenerate),
		"ecdh_shared":     moelua.GoFunc1(ecdhShared),
		"ecdsa_verify":    moelua.GoFunc1(ecdsaVerify),
		"rsa_generate":    moelua.GoFunc(rsaGenerate),
	}
}

func md5Sum(v string) (string, error) {
	sum := md5.Sum([]byte(v))
	return string(sum[:]), nil
}

func stringArgs(s *moelua.State, args []moelua.Value, n int) ([]string, error) {
	out := make([]string, n)
	for i := range out {
		v, err := ArgString(s, args, i)
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

// optString is the string at idx, or def when it is nil.
func optString(s *moelua.State, args []moelua.Value, idx int, def string) (string, error) {
	if Arg(args, idx).IsNil() {
		return def, nil
	}
	return ArgString(s, args, idx)
}

func hmacSHA256(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	in, err := stringArgs(s, args, 2)
	if err != nil {
		return moelua.Nil(), err
	}
	mac := hmac.New(sha256.New, []byte(in[0]))
	mac.Write([]byte(in[1]))
	return s.TryString(string(mac.Sum(nil)))
}

func randomBytes(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	n, err := ArgInt(args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	if n < 0 {
		return moelua.Nil(), fmt.Errorf("random_bytes length must be nonnegative: %d", n)
	}
	buf := make([]byte, n)
	rand.Read(buf)
	return s.TryString(string(buf))
}

func gcm(key string) (cipher.AEAD, error) {
	block, err := aes.NewCipher([]byte(key))
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

// aesGCMSeal(key, nonce, plaintext [, aad]) is ciphertext, tag.
func aesGCMSeal(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	in, err := stringArgs(s, args, 3)
	if err != nil {
		return nil, err
	}
	aad, err := optString(s, args, 3, "")
	if err != nil {
		return nil, err
	}
	aead, err := gcm(in[0])
	if err != nil {
		return nil, err
	}
	if len(in[1]) != aead.NonceSize() {
		return nil, fmt.Errorf("aes_gcm_seal: nonce must be %d bytes", aead.NonceSize())
	}
	sealed := aead.Seal(nil, []byte(in[1]), []byte(in[2]), []byte(aad))
	split := len(sealed) - aead.Overhead()
	ct, err := s.TryString(string(sealed[:split]))
	if err != nil {
		return nil, err
	}
	pin := s.Pin(ct)
	defer pin.Release()
	tag, err := s.TryString(string(sealed[split:]))
	if err != nil {
		return nil, err
	}
	return []moelua.Value{ct, tag}, nil
}

// aesGCMOpen(key, nonce, ciphertext, tag [, aad]) is the plaintext.
func aesGCMOpen(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	in, err := stringArgs(s, args, 4)
	if err != nil {
		return moelua.Nil(), err
	}
	aad, err := optString(s, args, 4, "")
	if err != nil {
		return moelua.Nil(), err
	}
	aead, err := gcm(in[0])
	if err != nil {
		return moelua.Nil(), err
	}
	if len(in[1]) != aead.NonceSize() {
		return moelua.Nil(), fmt.Errorf("aes_gcm_open: nonce must be %d bytes", aead.NonceSize())
	}
	plain, err := aead.Open(nil, []byte(in[1]), []byte(in[2]+in[3]), []byte(aad))
	if err != nil {
		return moelua.Nil(), errors.New("aes_gcm_open: message authentication failed")
	}
	return s.TryString(string(plain))
}

// aesCBC(key, iv, data [, padding]) and aesECB(key, data [, padding]) use PKCS#7
// ("pkcs7", the default) or no padding ("none", data a whole number of blocks).
func aesCBC(encrypt bool) moelua.GoFunc1 {
	return func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		in, err := stringArgs(s, args, 3)
		if err != nil {
			return moelua.Nil(), err
		}
		block, err := aes.NewCipher([]byte(in[0]))
		if err != nil {
			return moelua.Nil(), err
		}
		if len(in[1]) != block.BlockSize() {
			return moelua.Nil(), fmt.Errorf("iv must be %d bytes", block.BlockSize())
		}
		var bm cipher.BlockMode
		if encrypt {
			bm = cipher.NewCBCEncrypter(block, []byte(in[1]))
		} else {
			bm = cipher.NewCBCDecrypter(block, []byte(in[1]))
		}
		return blockCrypt(s, args, bm, in[2], 3, encrypt)
	}
}

func aesECB(encrypt bool) moelua.GoFunc1 {
	return func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
		in, err := stringArgs(s, args, 2)
		if err != nil {
			return moelua.Nil(), err
		}
		block, err := aes.NewCipher([]byte(in[0]))
		if err != nil {
			return moelua.Nil(), err
		}
		return blockCrypt(s, args, ecb{block: block, encrypt: encrypt}, in[1], 2, encrypt)
	}
}

func blockCrypt(s *moelua.State, args []moelua.Value, bm cipher.BlockMode, data string, padIdx int, encrypt bool) (moelua.Value, error) {
	pad, err := optString(s, args, padIdx, "pkcs7")
	if err != nil {
		return moelua.Nil(), err
	}
	if pad != "pkcs7" && pad != "none" {
		return moelua.Nil(), fmt.Errorf("padding must be \"pkcs7\" or \"none\": %q", pad)
	}
	buf := []byte(data)
	if encrypt && pad == "pkcs7" {
		if buf, err = padding.NewPkcs7Padding(bm.BlockSize()).Pad(buf); err != nil {
			return moelua.Nil(), err
		}
	}
	if len(buf)%bm.BlockSize() != 0 {
		return moelua.Nil(), fmt.Errorf("data must be a multiple of %d bytes", bm.BlockSize())
	}
	bm.CryptBlocks(buf, buf)
	if !encrypt && pad == "pkcs7" {
		if buf, err = padding.NewPkcs7Padding(bm.BlockSize()).Unpad(buf); err != nil {
			return moelua.Nil(), err
		}
	}
	return s.TryString(string(buf))
}

type ecb struct {
	block   cipher.Block
	encrypt bool
}

func (e ecb) BlockSize() int { return e.block.BlockSize() }

func (e ecb) CryptBlocks(dst, src []byte) {
	n := e.block.BlockSize()
	for i := 0; i < len(src); i += n {
		if e.encrypt {
			e.block.Encrypt(dst[i:i+n], src[i:i+n])
		} else {
			e.block.Decrypt(dst[i:i+n], src[i:i+n])
		}
	}
}

type point[P any] interface {
	*P
	Bytes() []byte
	BytesX() ([]byte, error)
	SetBytes([]byte) (*P, error)
	ScalarBaseMult([]byte) (*P, error)
	ScalarMult(*P, []byte) (*P, error)
}

type curve struct {
	order    *big.Int
	generate func(scalar []byte) ([]byte, error)
	shared   func(scalar, peer []byte) ([]byte, error)
}

func nistCurve[P any, PP point[P]](params *elliptic.CurveParams, fresh func() PP) curve {
	return curve{
		order: params.N,
		generate: func(scalar []byte) ([]byte, error) {
			p, err := PP(fresh()).ScalarBaseMult(scalar)
			if err != nil {
				return nil, err
			}
			return PP(p).Bytes(), nil
		},
		shared: func(scalar, peer []byte) ([]byte, error) {
			q, err := PP(fresh()).SetBytes(peer)
			if err != nil {
				return nil, err
			}
			p, err := PP(fresh()).ScalarMult(q, scalar)
			if err != nil {
				return nil, err
			}
			return PP(p).BytesX()
		},
	}
}

var curves = map[string]curve{
	"p224": nistCurve(elliptic.P224().Params(), nistec.NewP224Point),
	"p256": nistCurve(elliptic.P256().Params(), nistec.NewP256Point),
}

func namedCurve(s *moelua.State, args []moelua.Value) (curve, error) {
	name, err := ArgString(s, args, 0)
	if err != nil {
		return curve{}, err
	}
	c, ok := curves[name]
	if !ok {
		return curve{}, fmt.Errorf("unsupported curve %q", name)
	}
	return c, nil
}

// ecdhGenerate(curve) is private_key, public_key: the scalar and the uncompressed point.
func ecdhGenerate(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	c, err := namedCurve(s, args)
	if err != nil {
		return nil, err
	}
	size := (c.order.BitLen() + 7) / 8
	var scalar []byte
	for {
		scalar = make([]byte, size)
		rand.Read(scalar)
		if k := new(big.Int).SetBytes(scalar); k.Sign() > 0 && k.Cmp(c.order) < 0 {
			break
		}
	}
	public, err := c.generate(scalar)
	if err != nil {
		return nil, err
	}
	priv, err := s.TryString(string(scalar))
	if err != nil {
		return nil, err
	}
	pin := s.Pin(priv)
	defer pin.Release()
	pub, err := s.TryString(string(public))
	if err != nil {
		return nil, err
	}
	return []moelua.Value{priv, pub}, nil
}

// ecdhShared(curve, private_key, peer_public_key) is the shared point's x coordinate,
// left-padded to the field size. The peer key must be a point on the curve.
func ecdhShared(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	c, err := namedCurve(s, args)
	if err != nil {
		return moelua.Nil(), err
	}
	in, err := stringArgs(s, args[1:], 2)
	if err != nil {
		return moelua.Nil(), err
	}
	x, err := c.shared([]byte(in[0]), []byte(in[1]))
	if err != nil {
		return moelua.Nil(), fmt.Errorf("ecdh_shared: %w", err)
	}
	return s.TryString(string(x))
}

// ecdsaVerify(public_key_pem, data, der_signature) reports whether the signature
// is valid over SHA-256(data).
func ecdsaVerify(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	in, err := stringArgs(s, args, 3)
	if err != nil {
		return moelua.Nil(), err
	}
	block, _ := pem.Decode([]byte(in[0]))
	if block == nil {
		return moelua.Nil(), errors.New("ecdsa_verify: public key is not PEM")
	}
	key, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return moelua.Nil(), err
	}
	pub, ok := key.(*ecdsa.PublicKey)
	if !ok {
		return moelua.Nil(), errors.New("ecdsa_verify: public key is not ECDSA")
	}
	digest := sha256.Sum256([]byte(in[1]))
	return moelua.Bool(ecdsa.VerifyASN1(pub, digest[:], []byte(in[2]))), nil
}

// rsaGenerate(bits) is private_key_pem (PKCS #8), public_key_pem (SubjectPublicKeyInfo).
func rsaGenerate(s *moelua.State, args []moelua.Value) ([]moelua.Value, error) {
	bits, err := ArgInt(args, 0)
	if err != nil {
		return nil, err
	}
	key, err := rsa.GenerateKey(rand.Reader, int(bits))
	if err != nil {
		return nil, err
	}
	priv, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, err
	}
	pub, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		return nil, err
	}
	out := make([]moelua.Value, 0, 2)
	for _, b := range []*pem.Block{{Type: "PRIVATE KEY", Bytes: priv}, {Type: "PUBLIC KEY", Bytes: pub}} {
		v, err := s.TryString(string(pem.EncodeToMemory(b)))
		if err != nil {
			return nil, err
		}
		pin := s.Pin(v)
		defer pin.Release()
		out = append(out, v)
	}
	return out, nil
}
