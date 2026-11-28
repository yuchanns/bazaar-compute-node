---@meta bazaar.url
--- URL parsing and encoding helpers (`require "bazaar.url"`).

---@class BazaarParsedURL
---@field scheme string
---@field host string
---@field hostname string
---@field port string
---@field path string
---@field query string
---@field fragment string
---@field params table<string, string>

---@class BazaarURL
---@field parse fun(raw: string): BazaarParsedURL
---@field encodeQuery fun(params: table<string, any>): string
---@field encodeComponent fun(raw: string): string
---@field decodeComponent fun(raw: string): string

---@type BazaarURL
local url = {}
return url
