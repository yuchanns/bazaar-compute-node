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
		retries = {}, -- key -> retry of a harness that could not start
		addresses = {}, -- handle -> runtime
	}, Runtimes)
end

function Runtimes:instance(key)
	return self.agent.id .. "/harness:" .. key
end

function Runtimes:sender_of(address)
	return self.addresses[handle(address)]
end

-- apply reconciles the configured harnesses. A harness that cannot start fails
-- alone and is retried until it starts or leaves the configuration; on_started runs
-- for each one that starts, on_retire for each one retired. apply returns why each
-- one that could not start now failed.
function Runtimes:apply(providers, on_started, on_retire)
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
	self.on_started, self.on_retire = on_started, on_retire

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
	for key, retry in pairs(self.retries) do
		local entry = wanted[key]
		if entry ~= nil and same(entry.options, retry.entry.options) then
			retry.entry.priority = entry.priority
			retry.want = nil
		elseif retry.connecting then
			retry.want = entry or false
		else
			if retry.timer ~= nil then
				retry.timer()
			end
			self.retries[key] = nil
		end
	end

	local failures = {}
	for i = 1, #ordered do
		if self.stopped then
			break
		end
		local entry = ordered[i]
		if self.runtimes[entry.key] == nil and self.retries[entry.key] == nil then
			local err = self:attempt({ entry = entry })
			if err ~= nil then
				failures[#failures + 1] = entry.key .. ": " .. tostring(err)
			end
		end
	end
	return failures
end

-- attempt starts retry.entry; on failure it waits retry_delay and tries again, for
-- as long as the entry stays configured. A configuration change that arrives while
-- starting (retry.want) is applied once the attempt returns. It returns the error of
-- a failed attempt.
function Runtimes:attempt(retry)
	local entry = retry.entry
	if self.stopped then
		retry.connecting = false
		self.retries[entry.key] = nil
		return
	end
	self.retries[entry.key] = retry
	retry.connecting = true
	local ok, result = pcall(self.connect, self, entry)
	local want = retry.want
	if want ~= nil then
		retry.want = nil
		if ok then
			self:retire(result, self.on_retire)
		end
		-- Revalidate against self.configured after retire yields so updates like A->B->A
		-- during cleanup never start a stale entry.
		want = provider_util.configured_entry(self.configured, entry.key)
		retry.want = nil
		if want == nil or self.stopped then
			retry.connecting = false
			self.retries[entry.key] = nil
			return
		end
		retry.entry, retry.delay = want, nil
		return self:attempt(retry)
	end
	retry.connecting = false
	if not ok then
		self:retry_later(retry, result)
		return result
	end
	self.retries[entry.key] = nil
	if self.on_started ~= nil then
		local started_ok, err = pcall(self.on_started, result)
		if not started_ok then
			bcn.log.error("agent %s harness %s started but could not resume: %s", self.agent.id, entry.key, tostring(err))
		end
	end
end

-- retry_later schedules the next attempt of retry after an attempt failed with err.
function Runtimes:retry_later(retry, err)
	local entry = retry.entry
	if self.stopped then
		self.retries[entry.key] = nil
		return
	end
	local prev = self.retries[entry.key]
	if prev ~= nil and prev ~= retry and prev.timer ~= nil then
		prev.timer()
	end
	if retry.timer ~= nil then
		retry.timer()
	end
	retry.delay = provider_util.retry_delay(retry.delay)
	self.retries[entry.key] = retry
	bcn.log.error("agent %s harness %s could not start, retrying in %dms: %s",
		self.agent.id, entry.key, retry.delay, tostring(err))
	retry.timer = bcn.timeout(retry.delay, function()
		if self.retries[entry.key] == retry then
			self:attempt(retry)
		end
	end)
end

-- runtime_entry is the configured entry a runtime was started from.
local function runtime_entry(runtime)
	return { key = runtime.key, kind = runtime.kind, options = runtime.options, priority = runtime.priority }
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
	local deadline = bcn.monotonic_ms() + provider_util.ATTEMPT_TIMEOUT_MS
	local ok_start, addr = pcall(bcn.native_within, provider_util.ATTEMPT_TIMEOUT_MS, ".plugins", "start", id, entry.kind, self.agent.id, self.agent.workspace)
	if not ok_start then
		if type(addr) == "table" and addr.code == "TIMEOUT" then
			pcall(bcn.native, ".plugins", "kill", id)
		end
		error(addr, 0)
	end
	runtime.address = addr
	self.addresses[handle(runtime.address)] = runtime
	local ok, err = pcall(self.open, self, runtime, deadline)
	if not ok then
		runtime.state = "stopped"
		self.addresses[handle(runtime.address)] = nil
		provider_util.stop_instance(id)
		error(err, 0)
	end
	runtime.priority = entry.priority
	self.runtimes[entry.key] = runtime
	return runtime
end

function Runtimes:open(runtime, deadline)
	local id = self:instance(runtime.key)
	local resolved = bcn.native(".plugins", "options", id, runtime.options)
	local input = {
		agent_id = self.agent.id,
		agent_name = self.agent.name,
		workspace = self.agent.workspace,
		startup_timeout = STARTUP_TIMEOUT_SEC,
		shutdown_timeout = SHUTDOWN_TIMEOUT_SEC,
	}
	local timeout_ms = deadline and provider_util.remaining_ms(deadline) or provider_util.ATTEMPT_TIMEOUT_MS
	local caps = bcn.call_within(timeout_ms, runtime.address, "start", input, resolved)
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
	provider_util.stop_instance(self:instance(runtime.key))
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
				self:retry_later({ entry = runtime_entry(runtime) }, "harness instance stopped")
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
				local key = runtime.key
				local retry = { entry = runtime_entry(runtime), connecting = true }
				runtime.state = "stopped"
				runtime.address = nil
				self.runtimes[key] = nil
				self.addresses[handle(address)] = nil
				self.retries[key] = retry
				provider_util.stop_instance(id)
				retry.want = nil
				retry.connecting = false
				local current = provider_util.configured_entry(self.configured, key)
				if current == nil or self.stopped then
					self.retries[key] = nil
					return true
				end
				if not same(current.options, retry.entry.options) then
					retry.entry, retry.delay = current, nil
					self:attempt(retry)
					return true
				end
				retry.entry.priority = current.priority
				self:retry_later(retry, err)
				return true
			end
			if self.on_started ~= nil then
				local started_ok, resume_err = pcall(self.on_started, runtime)
				if not started_ok then
					bcn.log.error("agent %s harness %s reopened but could not resume: %s", self.agent.id, runtime.key, tostring(resume_err))
				end
			end
			return true
		end
	end
	return false
end

function Runtimes:stop(on_retire)
	self.stopped = true
	local connecting = {}
	for key, retry in pairs(self.retries) do
		if retry.timer ~= nil then
			retry.timer()
		end
		if retry.connecting then
			retry.want = false
			connecting[#connecting + 1] = key
		end
		self.retries[key] = nil
	end
	local list = {}
	for _, runtime in pairs(self.runtimes) do
		list[#list + 1] = runtime
	end
	for _, runtime in ipairs(list) do
		self:retire(runtime, on_retire)
	end
	for i = 1, #connecting do
		provider_util.stop_instance(self:instance(connecting[i]))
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
