local bcn = require "bcn"

bcn.start({
	ping = function()
		return "pong"
	end,
}, function()
	for name in string.gmatch(bcn.getenv("bcn_native"), "%S+") do
		bcn.launch(name)
	end
	bcn.register(".bcn")
	if bcn.getenv("bcn_supervisor") == "on" then
		bcn.newservice("supervisor")
	elseif bcn.getenv("bcn_db") == "on" then
		bcn.newservice("reminder")
	end
end)
