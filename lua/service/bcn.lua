local spacenet = require "spacenet"
require "spacenet.manager"

local commands = {}

function commands.ping()
	return "pong"
end

spacenet.start(function()
	spacenet.launch("bcn_timer")
	spacenet.dispatch("lua", function(_, _, cmd, ...)
		spacenet.retpack(commands[cmd](...))
	end)
	spacenet.register(".bcn")
end)
