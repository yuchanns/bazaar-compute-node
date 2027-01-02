-- .bcs_supervisor: spawns and tracks one isolated node_bridge Lua actor per computer.
local skynet = require "spacenet"
require "spacenet.manager"

local bridges = {} -- [computer_id] = addr (integer handle)

local CMD = {}

function CMD.ensure(computer_id)
	local addr = bridges[computer_id]
	if addr == nil then
		addr = skynet.newservice("node_bridge", computer_id)
		bridges[computer_id] = addr
	end
	return skynet.address(addr)
end

function CMD.get(computer_id)
	local addr = bridges[computer_id]
	if addr == nil then
		return ""
	end
	return skynet.address(addr)
end

function CMD.remove(computer_id)
	local addr = bridges[computer_id]
	if addr ~= nil then
		bridges[computer_id] = nil
		pcall(skynet.send, addr, "lua", "shutdown")
	end
	return true
end

function CMD.list()
	local out = {}
	for cid, addr in pairs(bridges) do
		out[cid] = skynet.address(addr)
	end
	return out
end

skynet.start(function()
	skynet.dispatch("lua", function(_, _, cmd, ...)
		local fn = CMD[cmd]
		if fn == nil then
			error("bcs_supervisor: unknown command " .. tostring(cmd))
		end
		skynet.retpack(fn(...))
	end)
end)
