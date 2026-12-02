-- bcn.websocket: WebSocket connections through .io.
local io = require "bcn.io"

local Socket = {}
Socket.__index = Socket

local websocket = {}

-- websocket.connect(url, {headers, timeout_ms, connect_timeout_ms, sock_connect_timeout_ms, heartbeat_ms, pong_timeout_ms}) opens a connection.
function websocket.connect(url, opts)
	local id = io.open("websocket.connect", {
		url = url,
		headers = opts and opts.headers or nil,
		timeout_ms = opts and opts.timeout_ms or nil,
		connect_timeout_ms = opts and opts.connect_timeout_ms or nil,
		sock_connect_timeout_ms = opts and opts.sock_connect_timeout_ms or nil,
		heartbeat_ms = opts and opts.heartbeat_ms or nil,
		pong_timeout_ms = opts and opts.pong_timeout_ms or nil,
	})
	return setmetatable({ id = id }, Socket)
end

-- receive() is the next message and whether it is binary, or nil and the reason once
-- the connection has closed.
function Socket:receive()
	if self.reason ~= nil or self.closed then
		return nil, self.reason or "closed"
	end
	local data, binary = io.next(self.id, "message")
	if data == nil then
		self.closed = true
		self.reason = binary or self.reason or "closed"
		io.forget(self.id)
		return nil, self.reason
	end
	return data, binary
end

function Socket:send(data, binary, timeout_ms)
	io.call("websocket.send", self.id, data, binary == true, timeout_ms)
end

function Socket:close()
	if self.closed then
		return
	end
	self.closed = true
	self.reason = self.reason or "closed"
	io.forget(self.id)
	io.call("close", self.id)
end

Socket.__close = Socket.close

function Socket:__gc()
	if not self.closed then
		self.closed = true
		self.reason = self.reason or "closed"
		io.forget(self.id)
		io.send("close", self.id)
	end
end

return websocket
