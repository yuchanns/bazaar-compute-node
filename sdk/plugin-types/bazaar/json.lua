---@meta bazaar.json
--- JSON codec with explicit `null` sentinel & empty-array tagging (`require "bazaar.json"`).

---@class BazaarJSON
---@field null userdata
---@field encode fun(value: any): string
---@field decode fun(raw: string): any
---@field array fun(tbl?: table): table

---@type BazaarJSON
local json = {}
return json
