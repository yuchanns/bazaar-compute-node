---@meta bazaar.process
--- Pull-based streaming subprocess & one-shot exec (`require "bazaar.process"`, harness + `permissions.exec`).

---@class BazaarProcessExitInfo
---@field code integer
---@field signal? string
---@field error? string

---@class BazaarProcessExecResult
---@field code integer
---@field signal? string
---@field error? string
---@field stdout string
---@field stderr string
---@field timedOut boolean

---@class BazaarProcessHandle
--- Pull-based streaming subprocess supporting Lua 5.5 `<close>`.
---@field pid integer
---@field readStdout fun(self: BazaarProcessHandle): string|nil
---@field readLine fun(self: BazaarProcessHandle, maxBytes?: integer): string|nil
---@field readStderr fun(self: BazaarProcessHandle): string|nil
---@field readStderrLine fun(self: BazaarProcessHandle, maxBytes?: integer): string|nil
---@field writeStdin fun(self: BazaarProcessHandle, data: string)
---@field closeStdin fun(self: BazaarProcessHandle)
---@field signal fun(self: BazaarProcessHandle, signalName?: string)
---@field kill fun(self: BazaarProcessHandle)
---@field wait fun(self: BazaarProcessHandle): BazaarProcessExitInfo
---@field hasDetachedChildren fun(self: BazaarProcessHandle): boolean

---@class BazaarProcessSpawnOptions
---@field command string
---@field args? string[]
---@field cwd? string
---@field env? table<string, string>
---@field stdout? "pipe"|"discard"
---@field stderr? "pipe"|"discard"

---@class BazaarProcessExecOptions
---@field command string
---@field args? string[]
---@field cwd? string
---@field env? table<string, string>
---@field stdin? string
---@field timeoutMs? integer
---@field maxOutputBytes? integer

---@class BazaarProcess
---@field spawn fun(opts: BazaarProcessSpawnOptions): BazaarProcessHandle
---@field exec fun(opts: BazaarProcessExecOptions): BazaarProcessExecResult

---@type BazaarProcess
local process = {}
return process
