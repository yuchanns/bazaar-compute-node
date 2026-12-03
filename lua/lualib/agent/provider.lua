-- Shared provider helpers for agent channels and harness runtimes.
local bcn = require "bcn"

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

-- ATTEMPT_TIMEOUT_MS bounds one attempt to connect or start a provider; one that
-- has not answered by then has failed that attempt and is retried.
provider.ATTEMPT_TIMEOUT_MS = 60000

-- STOP_TIMEOUT_MS bounds waiting for a graceful plugin quit before force-killing.
provider.STOP_TIMEOUT_MS = 5000

-- remaining_ms returns milliseconds left until deadline, or raises TIMEOUT if elapsed.
function provider.remaining_ms(deadline)
	local left = deadline - bcn.monotonic_ms()
	if left <= 0 then
		bcn.error("TIMEOUT", "provider start attempt timed out")
	end
	return left
end

-- configured_entry returns the configured entry matching key from list, or nil.
function provider.configured_entry(list, key)
	for i = 1, #list do
		if list[i].key == key then
			return list[i]
		end
	end
	return nil
end

-- stop_instance asks .plugins to stop id gracefully, falling back to force-killing
-- it if the instance does not exit within STOP_TIMEOUT_MS.
function provider.stop_instance(id)
	local ok = pcall(bcn.native_within, provider.STOP_TIMEOUT_MS, ".plugins", "stop", id)
	if not ok then
		pcall(bcn.native, ".plugins", "kill", id)
	end
end

local RETRY_FIRST_MS <const> = 1000
local RETRY_RESET_MS <const> = 60000

-- retry_delay is the wait before the next attempt to connect a provider that failed
-- after waiting delay: it doubles from one second and starts over at one second
-- instead of growing past a minute, so a provider is retried for as long as it fails.
function provider.retry_delay(delay)
	if delay == nil then
		return RETRY_FIRST_MS
	end
	local next_delay = delay * 2
	if next_delay > RETRY_RESET_MS then
		return RETRY_FIRST_MS
	end
	return next_delay
end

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
