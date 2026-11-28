---@meta bazaar.kv
--- Dialect-agnostic instance-scoped key-value store (`require "bazaar.kv"`).

---@class BazaarKV
---@field get fun(key: string): string|nil
---@field set fun(key: string, value: string, opts?: { ttlMs?: integer })
---@field delete fun(key: string)
---@field list fun(prefix?: string, limit?: integer): { key: string, value: string }[]

---@type BazaarKV
local kv = {}
return kv
