---@meta bazaar.ws
--- OpenResty cosocket-style pull-based WebSocket client (`require "bazaar.ws"`, requires `permissions.network`).

---@class BazaarWebSocketOptions
---@field headers? table<string, string>
---@field protocols? string[]
---@field pingIntervalMs? integer
---@field timeoutMs? integer

---@class BazaarWebSocketHandle
--- Pull-based WebSocket supporting Lua 5.5 `<close>`.
---@field recv fun(self: BazaarWebSocketHandle, timeoutMs?: integer): (string|nil), ("text"|"binary"|"timeout"|"closed"|"error"), (integer|string)?, string?
---@field send fun(self: BazaarWebSocketHandle, data: string, binary?: boolean|{ binary?: boolean })
---@field close fun(self: BazaarWebSocketHandle, code?: integer, reason?: string)
---@field closed fun(self: BazaarWebSocketHandle): boolean

---@class BazaarWebSocket
---@field connect fun(url: string, options?: BazaarWebSocketOptions): BazaarWebSocketHandle

---@type BazaarWebSocket
local ws = {}
return ws
