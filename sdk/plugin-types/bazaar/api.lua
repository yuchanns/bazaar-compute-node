---@meta bazaar.api
--- Scope-guarded host control API bridge (`require "bazaar.api"`, requires `permissions.hostApi`).

---@class BazaarAPI
---@field call fun(method: string, params?: table): any

---@type BazaarAPI
local api = {}
return api
