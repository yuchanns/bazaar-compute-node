-- Shared provider helpers for agent channels and harness runtimes.
local provider = {}

-- handle parses a SpaceNet address (":0000001a" -> integer handle) for sender lookup.
function provider.handle(address)
	if type(address) == "string" then
		return tonumber(address:sub(2), 16)
	end
	return address
end

local function same(a, b)
	if type(a) ~= "table" or type(b) ~= "table" then
		return a == b
	end
	for k, v in pairs(a) do
		if not same(v, b[k]) then
			return false
		end
	end
	for k in pairs(b) do
		if a[k] == nil then
			return false
		end
	end
	return true
end

-- same deeply compares two plain provider option tables or scalar values.
provider.same = same

-- options returns a shallow copy of cfg without its "kind" field.
function provider.options(cfg)
	local out = {}
	for k, v in pairs(cfg) do
		if k ~= "kind" then
			out[k] = v
		end
	end
	return out
end

return provider
