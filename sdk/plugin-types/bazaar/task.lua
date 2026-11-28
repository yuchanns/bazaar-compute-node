---@meta bazaar.task
--- Cloudwu ltask / Skynet-inspired cooperative Lua 5.5 coroutine scheduler.

---@class BazaarTaskChannel
--- Pure-Lua cooperative FIFO channel supporting Lua 5.5 `<close>`.
---@field send fun(self: BazaarTaskChannel, value: any): boolean
---@field try_send fun(self: BazaarTaskChannel, value: any): boolean, ("full"|"closed")?
---@field recv fun(self: BazaarTaskChannel, timeoutMs?: integer): any, (boolean|"timeout")
---@field try_recv fun(self: BazaarTaskChannel): any, boolean
---@field close fun(self: BazaarTaskChannel)
---@field closed fun(self: BazaarTaskChannel): boolean
---@field len fun(self: BazaarTaskChannel): integer
---@field iter fun(self: BazaarTaskChannel): fun(): any

---@class BazaarTaskParallelResult
---@field n? integer
---@field error? any
---@field rethrow? fun(self: BazaarTaskParallelResult)
---@field [integer] any

---@class BazaarTask
---@field running fun(): thread|nil
---@field fork fun(fn: fun(...), ...): thread
---@field yield fun()
---@field sleep fun(ms?: integer)
---@field timeout fun(ms: integer, fn: fun(...), ...): BazaarTimerHandle
---@field wait fun(token?: any, timeoutMs?: integer): ...
---@field wakeup fun(token: any, ...): boolean
---@field interrupt fun(token: any, err?: any): boolean
---@field multi_wait fun(token?: any): ...
---@field multi_wakeup fun(token: any, ...): boolean
---@field multi_interrupt fun(token: any, err?: any): boolean
---@field parallel fun(tasks: table[]): fun(): (table|nil, BazaarTaskParallelResult|nil)
---@field channel fun(capacity?: integer): BazaarTaskChannel

---@type BazaarTask
local task = {}
return task
