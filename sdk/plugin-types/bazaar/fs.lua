---@meta bazaar.fs
--- Read-only workspace and approved-root filesystem access (`require "bazaar.fs"`, harness-only).

---@class BazaarFS
---@field readFile fun(path: string): string
---@field readFileTail fun(path: string, opts?: { maxBytes?: integer }): string
---@field readDir fun(path: string): { name: string, isDir: boolean, size?: integer, modTimeMs?: integer }[]
---@field stat fun(path: string): { exists: boolean, isDir?: boolean, size?: integer, modTimeMs?: integer }
---@field lstat fun(path: string): { exists: boolean, isDir?: boolean, isSymlink?: boolean, size?: integer, modTimeMs?: integer }

---@type BazaarFS
local fs = {}
return fs
