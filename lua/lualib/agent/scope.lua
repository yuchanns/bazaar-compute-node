-- Canonical database metadata scope helpers shared across agent and reminder services.
local scope = {}

-- copy_and_key returns a normalized string->string copy (nil when empty) and a
-- deterministic canonical key ("" for the default/nil scope).
function scope.copy_and_key(s)
	if type(s) ~= "table" or next(s) == nil then
		return nil, ""
	end
	local keys, copy = {}, {}
	for k, v in pairs(s) do
		local ks = type(k) == "string" and k or tostring(k)
		local vs = type(v) == "string" and v or tostring(v)
		keys[#keys + 1] = ks
		copy[ks] = vs
	end
	if #keys > 1 then
		table.sort(keys)
	end
	for i = 1, #keys do
		local ks = keys[i]
		keys[i] = ks .. "=" .. copy[ks]
	end
	return copy, table.concat(keys, "\0")
end

-- key returns the canonical string key for s ("" for nil or empty table).
function scope.key(s)
	if type(s) ~= "table" or next(s) == nil then
		return ""
	end
	local _, k = scope.copy_and_key(s)
	return k
end

-- equal reports whether two scope tables carry the exact same stringified key/value pairs.
function scope.equal(a, b)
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
		local ks = type(k) == "string" and k or tostring(k)
		local vs = type(v) == "string" and v or tostring(v)
		local bv = b[ks]
		if bv == nil then
			return false
		end
		if (type(bv) == "string" and bv or tostring(bv)) ~= vs then
			return false
		end
		count = count + 1
	end
	for _ in pairs(b) do
		count = count - 1
	end
	return count == 0
end

-- scoped prefixes id with sk when sk is non-empty, leaving default-scope ids unchanged.
function scope.scoped(sk, id)
	if sk == nil or sk == "" then
		return id
	end
	return sk .. "\1" .. id
end

return scope
