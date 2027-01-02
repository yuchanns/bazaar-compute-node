-- BCS bootstrap entry point running inside SpaceNet.
local skynet = require "spacenet"
require "spacenet.manager"

skynet.start(function()
	local sup = skynet.newservice("bcs_supervisor")
	skynet.name(".bcs_supervisor", sup)
	skynet.exit()
end)
