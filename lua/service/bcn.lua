local bcn = require "bcn"

bcn.start({
	ping = function()
		return "pong"
	end,
}, function()
	bcn.launch("bcn_timer")
	bcn.launch("bcn_audit")
	bcn.register(".bcn")
end)
