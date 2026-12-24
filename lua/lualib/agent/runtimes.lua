-- One agent's harness runtimes: the plugin instances its configuration names,
-- priority-ordered selection with monotonic ban cooldowns, in-place priority updates,
-- and graceful retirement.
local bcn = require "bcn"
local provider_util = require "agent.provider"

local handle, same, extract_options = provider_util.handle, provider_util.same, provider_util.options

local STARTUP_TIMEOUT_SEC <const> = 60
local SHUTDOWN_TIMEOUT_SEC <const> = 5

local runtimes = {}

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

-- apply reconciles configured harnesses. A harness that fails to start is isolated
-- and logged without affecting healthy siblings or retrying automatically; apply
-- returns the list of startup failures.
function Runtimes:apply(providers, on_started, on_retire, only_kind)
	local wanted, positions, ordered = {}, {}, table.create(#providers)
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
		ordered[priority] = entry
	end
	self.configured = ordered
	if on_started ~= nil then
		self.on_started = on_started
	end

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

	local started, failures = {}, {}
	for i = 1, #ordered do
		if self.stopped then
			break
		end
		local entry = ordered[i]
		if self.runtimes[entry.key] == nil and (only_kind == nil or entry.kind == only_kind) then
			local ok, result = pcall(self.connect, self, entry)
			if ok then
				started[#started + 1] = result
			else
				bcn.log.error("agent %s harness %s failed to start: %s", self.agent.id, entry.key, tostring(result))
				failures[#failures + 1] = entry.key .. ": " .. tostring(result)
			end
		end
	end
	if self.on_started ~= nil then
		for _, runtime in ipairs(started) do
			local ok, err = pcall(self.on_started, runtime)
			if not ok then
				bcn.log.error("agent %s harness %s ready callback failed: %s", self.agent.id, runtime.key, tostring(err))
			end
		end
	end
	return failures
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
	local resolved = bcn.native(".plugins", "options", id, runtime.options)
	local input = {
		agent_id = self.agent.id,
		agent_name = self.agent.name,
		workspace = self.agent.workspace,
		startup_timeout = STARTUP_TIMEOUT_SEC,
		shutdown_timeout = SHUTDOWN_TIMEOUT_SEC,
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
	if self.runtimes[runtime.key] == runtime then
		self.runtimes[runtime.key] = nil
	end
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
			if self.runtimes[runtime.key] ~= runtime then
				return true
			end
			if not ok then
				runtime.state = "stopped"
				runtime.address = nil
				self.runtimes[runtime.key] = nil
				self.addresses[handle(address)] = nil
				pcall(bcn.native, ".plugins", "stop", id)
				bcn.log.error("agent could not reopen harness %s: %s", id, tostring(err))
				return true
			end
			if self.on_started ~= nil then
				local cb_ok, cb_err = pcall(self.on_started, runtime)
				if not cb_ok then
					bcn.log.error("agent %s harness %s reopened callback failed: %s", self.agent.id, runtime.key, tostring(cb_err))
				end
			end
			return true
		end
	end
	return false
end

function Runtimes:stop(on_retire)
	self.stopped = true
	local list = {}
	for _, runtime in pairs(self.runtimes) do
		list[#list + 1] = runtime
	end
	for _, runtime in ipairs(list) do
		self:retire(runtime, on_retire)
	end
end

-- select picks the best runtime: prefer the actor loop's bound runtime if still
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
