-- One agent's harness runtimes: the plugin instances its configuration names,
-- priority-ordered selection with monotonic ban cooldowns, in-place priority updates,
-- and graceful retirement. Translated from 0.3's agent harness_lifespan and loop.py's
-- Runtime / select.
local bcn = require "bcn"

local runtimes = {}

local function handle(address)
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

local function extract_options(provider)
	local out = {}
	for k, v in pairs(provider) do
		if k ~= "kind" then
			out[k] = v
		end
	end
	return out
end

local Runtimes = {}
Runtimes.__index = Runtimes

function runtimes.new(agent)
	return setmetatable({
		agent = agent,
		configured = {}, -- ordered list of { key, kind, priority }
		runtimes = {}, -- key -> runtime
		addresses = {}, -- handle -> runtime
	}, Runtimes)
end

function Runtimes:instance(key)
	return self.agent.id .. "/harness:" .. key
end

function Runtimes:sender_of(address)
	return self.addresses[handle(address)]
end

function Runtimes:apply(providers, on_started, on_retire)
	local wanted, positions, ordered = {}, {}, {}
	for priority, provider in ipairs(providers) do
		local position = positions[provider.kind] or 0
		positions[provider.kind] = position + 1
		local key = provider.kind .. ":" .. position
		local entry = {
			key = key,
			kind = provider.kind,
			options = extract_options(provider),
			priority = priority - 1,
		}
		wanted[key] = entry
		ordered[#ordered + 1] = { key = key, kind = provider.kind, priority = priority - 1 }
	end
	self.configured = ordered

	local to_retire = {}
	for key, runtime in pairs(self.runtimes) do
		local entry = wanted[key]
		if entry == nil or not same(entry.options, runtime.options) then
			to_retire[#to_retire + 1] = runtime
		else
			runtime.priority = entry.priority
		end
	end
	for _, runtime in ipairs(to_retire) do
		self:retire(runtime, on_retire)
	end

	local started = {}
	for _, item in ipairs(ordered) do
		local entry = wanted[item.key]
		if self.runtimes[entry.key] == nil then
			started[#started + 1] = self:connect(entry)
		end
	end
	if on_started ~= nil then
		for _, runtime in ipairs(started) do
			on_started(runtime)
		end
	end
end

function Runtimes:connect(entry)
	local runtime = {
		key = entry.key,
		name = entry.kind,
		kind = entry.kind,
		options = entry.options,
		priority = entry.priority,
		state = "starting",
		pending = 0,
		banned_until_ms = 0,
		capabilities = {},
	}
	local id = self:instance(entry.key)
	runtime.address = bcn.native(".plugins", "start", id, entry.kind, self.agent.id, self.agent.workspace)
	self.addresses[handle(runtime.address)] = runtime
	local ok, err = pcall(self.open, self, runtime)
	if not ok then
		runtime.state = "stopped"
		self.addresses[handle(runtime.address)] = nil
		pcall(bcn.native, ".plugins", "stop", id)
		error(err, 0)
	end
	self.runtimes[entry.key] = runtime
	return runtime
end

function Runtimes:open(runtime)
	local id = self:instance(runtime.key)
	local resolved = bcn.native(".plugins", "options", id, runtime.options or {})
	local input = {
		agent_id = self.agent.id,
		agent_name = self.agent.name,
		workspace = self.agent.workspace,
		startup_timeout = 60,
		shutdown_timeout = 5,
	}
	local caps = bcn.call(runtime.address, "start", input, resolved)
	if type(caps) == "table" then
		runtime.capabilities = caps
	else
		runtime.capabilities = {}
	end
	runtime.state = "running"
end

function Runtimes:retire(runtime, on_retire)
	runtime.state = "stopping"
	if on_retire ~= nil then
		pcall(on_retire, runtime)
	end
	runtime.state = "stopped"
	self.runtimes[runtime.key] = nil
	if runtime.address ~= nil then
		self.addresses[handle(runtime.address)] = nil
	end
	pcall(bcn.native, ".plugins", "stop", self:instance(runtime.key))
end

-- plugin handles .plugins hot-reload or unexpected exit notifications for harness instances.
function Runtimes:plugin(id, address, on_replaced)
	for _, runtime in pairs(self.runtimes) do
		if self:instance(runtime.key) == id then
			if runtime.address ~= nil then
				self.addresses[handle(runtime.address)] = nil
			end
			if on_replaced ~= nil then
				pcall(on_replaced, runtime, address)
			end
			if address == nil then
				runtime.state = "stopped"
				runtime.address = nil
				self.runtimes[runtime.key] = nil
				return true
			end
			runtime.address = address
			runtime.state = "starting"
			self.addresses[handle(address)] = runtime
			local ok, err = pcall(self.open, self, runtime)
			if not ok then
				runtime.state = "stopped"
				runtime.address = nil
				self.runtimes[runtime.key] = nil
				self.addresses[handle(address)] = nil
				pcall(bcn.native, ".plugins", "stop", id)
				bcn.log.error("agent could not reopen harness %s: %s", id, tostring(err))
				return true
			end
			return true
		end
	end
	return false
end

function Runtimes:stop(on_retire)
	local list = {}
	for _, runtime in pairs(self.runtimes) do
		list[#list + 1] = runtime
	end
	for _, runtime in ipairs(list) do
		self:retire(runtime, on_retire)
	end
end

-- select mirrors 0.3's AgentLoop.select: prefer the actor loop's bound runtime if still
-- running and not banned/excluded; otherwise pick the lowest-priority running unbanned
-- candidate, or if all candidates are banned, the one whose ban expires soonest.
function Runtimes:select(binding, exclude)
	local now_ms = bcn.monotonic_ms()
	if binding ~= nil
		and binding.runtime ~= nil
		and binding.runtime.state == "running"
		and (exclude == nil or not exclude[binding.runtime])
		and (binding.runtime.banned_until_ms or 0) <= now_ms then
		return binding.runtime
	end
	local best_unbanned = nil
	local best_banned = nil
	for _, runtime in pairs(self.runtimes) do
		if runtime.state == "running" and (exclude == nil or not exclude[runtime]) then
			local banned_until = runtime.banned_until_ms or 0
			if banned_until <= now_ms then
				if best_unbanned == nil
					or runtime.priority < best_unbanned.priority
					or (runtime.priority == best_unbanned.priority and runtime.key < best_unbanned.key) then
					best_unbanned = runtime
				end
			elseif best_unbanned == nil then
				if best_banned == nil then
					best_banned = runtime
				else
					local prev_ban = best_banned.banned_until_ms or 0
					if banned_until < prev_ban
						or (banned_until == prev_ban and (runtime.priority < best_banned.priority
							or (runtime.priority == best_banned.priority and runtime.key < best_banned.key))) then
						best_banned = runtime
					end
				end
			end
		end
	end
	return best_unbanned or best_banned
end

return runtimes
