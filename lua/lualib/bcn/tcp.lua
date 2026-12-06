-- bcn.tcp: plain TCP connections through .io.
local io = require "bcn.io"

local Conn = {}
Conn.__index = Conn

local tcp = {}

-- tcp.connect("host:port", {timeout_ms}) opens a connection.
function tcp.connect(address, opts)
	local id = io.open("tcp.connect", address, opts)
	return setmetatable({ id = id, pending = {}, buffered = 0 }, Conn)
end

local function next_chunk(self)
	if self.reason ~= nil then
		return nil
	end
	local data, reason = io.next(self.id, "data")
	if data == nil then
		self.reason = reason or "closed"
		io.forget(self.id)
		return nil
	end
	return data
end

-- read() is the next bytes received, or nil and the reason ("eof", "closed" or an
-- error) once the connection has ended.
function Conn:read()
	if self.buffered > 0 then
		local data = table.concat(self.pending)
		self.pending, self.buffered = {}, 0
		return data
	end
	local data = next_chunk(self)
	if data == nil then
		return nil, self.reason
	end
	return data
end

-- read_exact(n) is exactly n bytes, or nil and the reason if the connection ends first.
function Conn:read_exact(n)
	if math.type(n) ~= "integer" or n < 0 then
		error("read_exact needs a nonnegative integer length", 2)
	end
	while self.buffered < n do
		local data = next_chunk(self)
		if data == nil then
			return nil, self.reason
		end
		self.pending[#self.pending + 1] = data
		self.buffered = self.buffered + #data
	end
	local all = table.concat(self.pending)
	local rest = all:sub(n + 1)
	self.pending, self.buffered = rest ~= "" and { rest } or {}, #rest
	return all:sub(1, n)
end

function Conn:write(data, timeout_ms)
	io.call("tcp.write", self.id, data, timeout_ms)
end

function Conn:close()
	if self.closed then
		return
	end
	self.closed = true
	self.reason = self.reason or "closed"
	io.forget(self.id)
	io.call("close", self.id)
end

Conn.__close = Conn.close

function Conn:__gc()
	if not self.closed then
		self.closed = true
		io.forget(self.id)
		io.send("close", self.id)
	end
end

return tcp
