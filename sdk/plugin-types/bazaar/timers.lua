---@meta bazaar.timers
--- Hierarchical TimerWheel primitives (`require "bazaar.timers"`).

---@class BazaarTimerHandle
--- Supports Lua 5.5 `<close>` (auto-cancels on scope exit).
---@field id integer
---@field active fun(self: BazaarTimerHandle): boolean
---@field deadline fun(self: BazaarTimerHandle): integer
---@field generation fun(self: BazaarTimerHandle): integer
---@field reset fun(self: BazaarTimerHandle, delayMs: integer)
---@field cancel fun(self: BazaarTimerHandle): boolean
---@field wait fun(self: BazaarTimerHandle)

---@class BazaarTimers
---@field tickMs integer
---@field maxDelayMs integer
---@field nowMs fun(): integer
---@field create fun(delayMs: integer): BazaarTimerHandle
---@field sleep fun(delayMs: integer)

---@type BazaarTimers
local timers = {}
return timers
