local M = {}

function M.inspect()
  return { available = true, models = { "test-model-1" } }
end

function M.readQuota()
  return { remaining = 100 }
end

function M.openSession(_ctx, _config, input)
  local sid = (type(input) == "table" and input.sessionId) or "sess-1"
  return { sessionId = sid }
end

function M.startTurn(sessionId, input)
  return {
    sessionId = sessionId,
    turnId = input.turnId,
    reply = "echo:" .. tostring(input.inputText or ""),
  }
end

function M.cancelTurn(sessionId, turnId)
  return { sessionId = sessionId, turnId = turnId, cancelled = true }
end

function M.closeSession(sessionId)
  return { sessionId = sessionId, closed = true }
end

return M
