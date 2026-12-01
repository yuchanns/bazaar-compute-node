local bcn = require "bcn"

local lifecycle = bcn.queue("lifecycle")
local child_addr
local stopped = false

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
		bcn.launch(name)
	end
	bcn.register(".bcn")
	lifecycle(function()
		if stopped then
			return
		end
		if bcn.getenv("bcn_supervisor") == "on" then
			child_addr = bcn.newservice("supervisor")
		elseif bcn.getenv("bcn_db") == "on" then
			child_addr = bcn.newservice("reminder")
		end
	end)
end)
