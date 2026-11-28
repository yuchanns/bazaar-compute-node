---@meta bazaar.attachments
--- Streaming out-of-heap attachment transfer (`require "bazaar.attachments"`, requires `permissions.attachments`).

---@class BazaarAttachmentMeta
---@field attachmentId string
---@field filename string
---@field contentType string
---@field size integer
---@field sha256 string

---@class BazaarAttachments
---@field download fun(req: { url: string, headers?: table<string, string>, filename?: string, contentType?: string, maxBytes?: integer, timeoutMs?: integer }): BazaarAttachmentMeta
---@field upload fun(req: { attachmentId: string, url: string, method?: string, headers?: table<string, string>, fieldName?: string, fields?: table<string, string>, filename?: string, contentType?: string, timeoutMs?: integer }): { status: integer, headers: table<string, string>, body: string }
---@field stat fun(attachmentId: string): BazaarAttachmentMeta

---@type BazaarAttachments
local attachments = {}
return attachments
