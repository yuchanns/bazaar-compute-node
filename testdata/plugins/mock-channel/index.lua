local helper = require("helper")
local json = require("bazaar.json")

local connected = false
local M = {}

function M.connect(_ctx, config, emit)
  connected = true
  if type(emit) == "function" then
    local name = (type(config) == "table" and config.name) or "bot"
    emit({ type = "connected", identity = helper.formatGreeting(name) })
  end
  return { ok = true }
end

function M.send(req)
  if not connected then
    error("not connected")
  end
  return { ids = { "msg-1" }, target = req.target, body = req.body }
end

function M.disconnect()
  connected = false
end

function M.onTurnEvent(ev)
  return { target = ev and ev.target or "", type = ev and ev.type or "" }
end

function M.handleWebhook(req)
  return {
    status = 200,
    headers = { ["content-type"] = "application/json" },
    body = json.encode({ method = req.method, path = req.path, body = req.body }),
  }
end

return M
