local bcn = require "bcn"

local lifecycle = bcn.queue("lifecycle")
local child_addr
local stopped = false

local NATIVE_COMPONENTS = {
	bcn_audit = "audit",
	bcn_plugins = "plugins",
	bcn_io = "io",
	bcn_bcc = "bcc",
	bcn_db = "db",
	bcn_config = "config",
	bcn_ipc = "ipc",
}

-- fail stops the whole node when a required component does not start, recording the
-- specific component and error for Node.Run before exiting so the service manager restarts it.
local function fail(what, err)
	local recorded = bcn.record_fatal(what, err)
	bcn.log.error("%s", recorded)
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
		local addr, err = bcn.launch_native(name)
		if addr == nil then
			return fail(NATIVE_COMPONENTS[name] or name, err)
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
