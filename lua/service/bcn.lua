local spacenet = require "spacenet"
local bcn = require "bcn"

local lifecycle = bcn.queue("lifecycle")
local child_addr
local stopped = false

local function start_child()
	lifecycle(function()
		if stopped then
			return
		end
		local service
		if bcn.getenv("bcn_supervisor") == "on" then
			service = "supervisor"
		elseif bcn.getenv("bcn_db") == "on" then
			service = "reminder"
		else
			return
		end
		local ok, addr = pcall(bcn.newservice, service)
		if not ok then
			local reason = bcn.getenv("bcn_fatal") or (service .. ": " .. tostring(addr))
			pcall(spacenet.setenv, "bcn_fatal", reason)
			bcn.log.error("bcn: %s", reason)
			pcall(bcn.call, ".audit", "flush")
			spacenet.abort()
			return
		end
		child_addr = addr
	end)
end

local quit = bcn.quit
bcn.quit = function()
	lifecycle(function()
		stopped = true
		if child_addr ~= nil then
			local addr = child_addr
			child_addr = nil
			pcall(bcn.call, addr, "quit")
		end
	end)
	quit()
end

bcn.start({
	ping = function()
		return "pong"
	end,
	boot = function()
		bcn.register(".bcn")
		bcn.fork(start_child)
		return "ok"
	end,
}, function()
	local native = bcn.getenv("bcn_native")
	if native ~= nil then
		for name in string.gmatch(native, "%S+") do
			bcn.launch(name)
		end
		bcn.register(".bcn")
		start_child()
		return
	end
	bcn.register(".boot")
end)
