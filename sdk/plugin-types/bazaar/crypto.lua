---@meta bazaar.crypto
--- Binary-safe cryptographic and encoding primitives (`require "bazaar.crypto"`).

---@class BazaarCrypto
---@field sha256 fun(data: string): string
---@field hmacSha1 fun(key: string, data: string): string
---@field hmacSha256 fun(key: string, data: string): string
---@field aesGcmEncrypt fun(key: string, nonce: string, plaintext: string, aad?: string): string
---@field aesGcmDecrypt fun(key: string, nonce: string, ciphertext: string, aad?: string): string
---@field aesCbcEncrypt fun(key: string, iv: string, plaintext: string): string
---@field aesCbcDecrypt fun(key: string, iv: string, ciphertext: string): string
---@field base64Encode fun(data: string): string
---@field base64Decode fun(encoded: string): string
---@field hexEncode fun(data: string): string
---@field hexDecode fun(encoded: string): string
---@field randomBytes fun(length: integer): string

---@type BazaarCrypto
local crypto = {}
return crypto
