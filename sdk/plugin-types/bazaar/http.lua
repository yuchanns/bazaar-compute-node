---@meta bazaar.http
--- Policy-guarded HTTP client (`require "bazaar.http"`, requires `permissions.network`).

---@class BazaarHTTPRequest
---@field url string
---@field method? string
---@field headers? table<string, string>
---@field body? string
---@field timeoutMs? integer
---@field maxResponseBytes? integer

---@class BazaarHTTPResponse
---@field status integer
---@field ok boolean
---@field headers table<string, string>
---@field body string

---@class BazaarHTTP
---@field request fun(req: string|BazaarHTTPRequest, opts?: BazaarHTTPRequest): BazaarHTTPResponse

---@type BazaarHTTP
local http = {}
return http
