local bcn = require "bcn"

local lifecycle = bcn.queue("lifecycle")
local child_addr
local stopped = false

-- fail stops the whole node when a service it cannot run without does not start, so
-- the process exits and its service manager restarts it.
local function fail(what, err)
	bcn.log.error("node stopped: %s could not start: %s", what, tostring(err))
	pcall(bcn.call_within, 2000, ".audit", "flush")
	bcn.abort()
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
}, function()
	for name in string.gmatch(bcn.getenv("bcn_native"), "%S+") do
		if bcn.launch(name) == nil then
			return fail(name, "launch failed")
		end
	end
	bcn.register(".bcn")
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
			return fail(service, addr)
		end
		child_addr = addr
	end)
end)
