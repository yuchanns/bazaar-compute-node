-- Canonical database metadata scope helpers shared across agent and reminder services.
local scope = {}

local function str(v)
	return type(v) == "string" and v or tostring(v)
end

-- key returns a deterministic, injective length-prefixed canonical key for s
-- ("" for nil or empty table), avoiding intermediate table allocations for 0/1/2-key scopes.
function scope.key(s)
	if type(s) ~= "table" then
		return ""
	end
	local k1, v1 = next(s)
	if k1 == nil then
		return ""
	end
	local k2, v2 = next(s, k1)
	if k2 == nil then
		local ks1, vs1 = str(k1), str(v1)
		return #ks1 .. ":" .. ks1 .. "=" .. #vs1 .. ":" .. vs1 .. ";"
	end
	if next(s, k2) == nil then
		local ks1, vs1 = str(k1), str(v1)
		local ks2, vs2 = str(k2), str(v2)
		if ks1 <= ks2 then
			return #ks1 .. ":" .. ks1 .. "=" .. #vs1 .. ":" .. vs1 .. ";"
				.. #ks2 .. ":" .. ks2 .. "=" .. #vs2 .. ":" .. vs2 .. ";"
		end
		return #ks2 .. ":" .. ks2 .. "=" .. #vs2 .. ":" .. vs2 .. ";"
			.. #ks1 .. ":" .. ks1 .. "=" .. #vs1 .. ":" .. vs1 .. ";"
	end
	local keys = {}
	local vals = nil
	for k, v in pairs(s) do
		if type(k) == "string" and type(v) == "string" then
			keys[#keys + 1] = k
		else
			local ks, vs = str(k), str(v)
			keys[#keys + 1] = ks
			if vals == nil then
				vals = {}
			end
			vals[ks] = vs
		end
	end
	table.sort(keys)
	for i = 1, #keys do
		local ks = keys[i]
		local vs = (vals ~= nil and vals[ks]) or s[ks]
		keys[i] = #ks .. ":" .. ks .. "=" .. #vs .. ":" .. vs .. ";"
	end
	return table.concat(keys)
end

-- copy returns a normalized string->string copy of s, or nil when s is nil or empty.
function scope.copy(s)
	if type(s) ~= "table" or next(s) == nil then
		return nil
	end
	local copy = {}
	for k, v in pairs(s) do
		copy[str(k)] = str(v)
	end
	return copy
end

-- copy_and_key returns a normalized string->string copy (nil when empty) and a
-- deterministic canonical key ("" for the default/nil scope).
function scope.copy_and_key(s)
	if type(s) ~= "table" or next(s) == nil then
		return nil, ""
	end
	return scope.copy(s), scope.key(s)
end

-- equal reports whether two scope tables carry the exact same stringified key/value pairs.
function scope.equal(a, b)
	if a == b then
		return true
	end
	local a_empty = type(a) ~= "table" or next(a) == nil
	local b_empty = type(b) ~= "table" or next(b) == nil
	if a_empty and b_empty then
		return true
	end
	if a_empty or b_empty then
		return false
	end
	local count = 0
	for k, v in pairs(a) do
		local ks = str(k)
		local vs = str(v)
		local bv = b[ks]
		if bv == nil then
			return false
		end
		if str(bv) ~= vs then
			return false
		end
		count = count + 1
	end
	for _ in pairs(b) do
		count = count - 1
	end
	return count == 0
end

-- scoped injectively combines canonical scope key sk and id so no (sk, id) pair can collide,
-- including between the empty default scope and any non-empty scope.
function scope.scoped(sk, id)
	if sk == nil or sk == "" then
		return "0::" .. id
	end
	return #sk .. ":" .. sk .. ":" .. id
end

return scope
