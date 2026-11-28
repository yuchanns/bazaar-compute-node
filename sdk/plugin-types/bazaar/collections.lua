---@meta bazaar.collections
--- Dialect-agnostic indexed document collections (`require "bazaar.collections"`).

---@class BazaarCollections
---@field put fun(collection: string, id: string, doc: table)
---@field get fun(collection: string, id: string): table|nil
---@field delete fun(collection: string, id: string)
---@field query fun(collection: string, query?: { where?: table, orderBy?: string, desc?: boolean, limit?: integer, cursor?: integer }): table[]
---@field count fun(collection: string, query?: { where?: table }): integer

---@type BazaarCollections
local collections = {}
return collections
