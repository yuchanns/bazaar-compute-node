---@meta bazaar.log
--- Secret-redacted structured logging (`require "bazaar.log"`).

---@class BazaarLog
---@field debug fun(message: string, fields?: table)
---@field info fun(message: string, fields?: table)
---@field warn fun(message: string, fields?: table)
---@field error fun(message: string, fields?: table)

---@type BazaarLog
local log = {}
return log
