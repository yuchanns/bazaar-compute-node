-- bcn.websocket: WebSocket connections through .io.
local io = require "bcn.io"

local Socket = {}
Socket.__index = Socket

local websocket = {}

-- websocket.connect(url, {headers, timeout_ms}) opens a connection.
function websocket.connect(url, opts)
	opts = opts or {}
	local id = io.open("websocket.connect", { url = url, headers = opts.headers, timeout_ms = opts.timeout_ms })
	return setmetatable({ id = id }, Socket)
end

-- receive() is the next message and whether it is binary, or nil and the reason once
-- the connection has closed.
function Socket:receive()
	if self.reason then
		return nil, self.reason
	end
	local data, binary = io.next(self.id, "message")
	if data == nil then
		self.reason = binary
		io.forget(self.id)
	end
	return data, binary
end

function Socket:send(data, binary)
	io.call("websocket.send", self.id, data, binary == true)
end

function Socket:close()
	io.call("close", self.id)
end

return websocket
