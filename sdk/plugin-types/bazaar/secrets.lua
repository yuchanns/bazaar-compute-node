---@meta bazaar.secrets
--- Instance secret access and dynamic redaction registration (`require "bazaar.secrets"`).

---@class BazaarSecrets
---@field get fun(name: string): string|nil
---@field register fun(value: string)

---@type BazaarSecrets
local secrets = {}
return secrets
