---@meta bazaar.compress
--- Bounded gzip and zlib compression helpers (`require "bazaar.compress"`).

---@class BazaarCompress
---@field gzipCompress fun(data: string): string
---@field gzipDecompress fun(data: string): string
---@field zlibCompress fun(data: string): string
---@field zlibDecompress fun(data: string): string

---@type BazaarCompress
local compress = {}
return compress
