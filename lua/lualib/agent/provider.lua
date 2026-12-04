-- Shared provider helpers, cycling backoff retry, and unified provider lifecycle
-- management for agent channels, harness runtimes, and supervisor components.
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

local RETRY_FIRST_MS <const> = 1000
local RETRY_RESET_MS <const> = 60000

-- retry_delay doubles from 1s and resets to 1s instead of exceeding 60s, so a
-- failing component keeps retrying indefinitely with bounded backoff.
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

local Retries = {}
Retries.__index = Retries

-- retries creates a keyed cycling-backoff timer table for supervisor-managed
-- components (agents and Starlink).
function provider.retries()
	return setmetatable({ items = {} }, Retries)
end

function Retries:get(key)
	return self.items[key]
end

function Retries:is(key, slot)
	return slot ~= nil and self.items[key] == slot
end

function Retries:cancel(key)
	local slot = self.items[key]
	if slot ~= nil then
		self.items[key] = nil
		if slot.timer ~= nil then
			slot.timer()
		end
	end
end

function Retries:cancel_all()
	for key in pairs(self.items) do
		self:cancel(key)
	end
end

function Retries:schedule(key, payload, fn)
	local slot = self.items[key] or {}
	if slot.timer ~= nil then
		slot.timer()
	end
	slot.delay = provider.retry_delay(slot.delay)
	slot.payload = payload
	self.items[key] = slot
	slot.timer = bcn.timeout(slot.delay, function()
		if self.items[key] == slot then
			fn(slot)
		end
	end)
	return slot.delay
end

local function configured_entry(list, key)
	for i = 1, #list do
		if list[i].key == key then
			return list[i]
		end
	end
	return nil
end

local function item_entry(item)
	return { key = item.key, kind = item.kind, options = item.options, priority = item.priority }
end

-- manage installs the shared plugin-instance lifecycle on class (Channels or Runtimes).
-- Each provider fails alone and retries with cycling backoff until it succeeds or
-- leaves configuration; class supplies open(item) and spec supplies kind-specific hooks.
function provider.manage(class, spec)
	local kind, active = spec.kind, spec.active
	local handle, extract_options = provider.handle, provider.options

	local function detach(self, item, addr)
		item.state = "stopped"
		if self[active][item.key] == item then
			self[active][item.key] = nil
		end
		addr = addr or item.address
		if addr ~= nil then
			self.addresses[handle(addr)] = nil
		end
		if spec.cleanup ~= nil then
			spec.cleanup(item)
		end
	end

	local function notify_ready(self, item, phase)
		if self.on_ready ~= nil then
			local ok, err = pcall(self.on_ready, item)
			if not ok then
				bcn.log.error("agent %s %s %s %s callback failed: %s", self.agent.id, kind, item.key, phase, tostring(err))
			end
		end
	end

	function class:instance(key)
		return self.agent.id .. "/" .. kind .. ":" .. key
	end

	function class:sender_of(address)
		return self.addresses[handle(address)]
	end

	function class:apply(providers, on_ready, on_retire)
		local wanted, positions, ordered = {}, {}, table.create(#providers)
		for priority, cfg in ipairs(providers) do
			local pos = positions[cfg.kind] or 0
			positions[cfg.kind] = pos + 1
			local key = cfg.kind .. ":" .. pos
			local entry = { key = key, kind = cfg.kind, options = extract_options(cfg), priority = priority - 1 }
			wanted[key], ordered[priority] = entry, entry
		end
		self.configured = ordered
		if on_ready ~= nil then self.on_ready = on_ready end
		if on_retire ~= nil then self.on_retire = on_retire end
		local items, to_retire = self[active], {}
		for key, item in pairs(items) do
			local entry = wanted[key]
			if entry == nil or not same(entry.options, item.options) then
				to_retire[#to_retire + 1] = item
			else
				item.priority = entry.priority
			end
		end
		for _, item in ipairs(to_retire) do
			self:retire(item, on_retire)
		end
		for key, retry in pairs(self.retries) do
			local entry = wanted[key]
			if entry ~= nil and same(entry.options, retry.entry.options) then
				retry.entry.priority = entry.priority
				retry.want = nil
			elseif retry.connecting then
				retry.want = entry or false
			else
				if retry.timer ~= nil then retry.timer() end
				self.retries[key] = nil
			end
		end
		local failures = {}
		for i = 1, #ordered do
			if self.stopped then break end
			local entry = ordered[i]
			if items[entry.key] == nil and self.retries[entry.key] == nil then
				local err = self:attempt({ entry = entry })
				if err ~= nil then
					failures[#failures + 1] = entry.key .. ": " .. tostring(err)
				end
			end
		end
		return failures
	end

	function class:attempt(retry)
		local entry = retry.entry
		if self.stopped then
			retry.connecting = false
			self.retries[entry.key] = nil
			return
		end
		self.retries[entry.key] = retry
		retry.connecting = true
		local ok, result = pcall(self.connect, self, entry)
		if retry.want ~= nil then
			retry.want = nil
			if ok then self:retire(result, self.on_retire) end
			local current = configured_entry(self.configured, entry.key)
			retry.want = nil
			if current == nil or self.stopped then
				retry.connecting = false
				self.retries[entry.key] = nil
				return
			end
			retry.entry, retry.delay = current, nil
			return self:attempt(retry)
		end
		retry.connecting = false
		if not ok then
			self:retry_later(retry, result)
			return result
		end
		self.retries[entry.key] = nil
		notify_ready(self, result, "ready")
	end

	function class:retry_later(retry, err)
		local entry = retry.entry
		if self.stopped then
			self.retries[entry.key] = nil
			return
		end
		local prev = self.retries[entry.key]
		if prev ~= nil and prev ~= retry and prev.timer ~= nil then prev.timer() end
		if retry.timer ~= nil then retry.timer() end
		retry.delay = provider.retry_delay(retry.delay)
		self.retries[entry.key] = retry
		bcn.log.error("agent %s %s %s failed, retrying in %dms: %s",
			self.agent.id, kind, entry.key, retry.delay, tostring(err))
		retry.timer = bcn.timeout(retry.delay, function()
			if self.retries[entry.key] == retry then
				self:attempt(retry)
			end
		end)
	end

	function class:connect(entry)
		local item = spec.create(entry)
		local id = self:instance(entry.key)
		item.address = bcn.native(".plugins", "start", id, entry.kind, self.agent.id, self.agent.workspace)
		self.addresses[handle(item.address)] = item
		local ok, err = pcall(self.open, self, item)
		if not ok then
			detach(self, item)
			pcall(bcn.native, ".plugins", "stop", id)
			error(err, 0)
		end
		item.priority = entry.priority
		self[active][entry.key] = item
		if spec.published ~= nil then spec.published(self, item) end
		return item
	end

	function class:retire(item, on_retire)
		local cb = on_retire or self.on_retire
		if cb ~= nil then
			item.state = "stopping"
			pcall(cb, item)
		end
		detach(self, item)
		pcall(bcn.native, ".plugins", "stop", self:instance(item.key))
	end

	function class:plugin(id, address, on_replaced)
		local items = self[active]
		for _, item in pairs(items) do
			if self:instance(item.key) == id then
				if item.address ~= nil then self.addresses[handle(item.address)] = nil end
				if on_replaced ~= nil then pcall(on_replaced, item, address) end
				local key = item.key
				if address == nil then
					detach(self, item)
					self:retry_later({ entry = item_entry(item) }, kind .. " instance stopped")
					return true
				end
				item.address, item.state = address, "starting"
				if spec.reset ~= nil then spec.reset(item) end
				self.addresses[handle(address)] = item
				local ok, err = pcall(self.open, self, item)
				if items[key] ~= item then return true end
				if not ok then
					local retry = { entry = item_entry(item), connecting = true }
					detach(self, item, address)
					self.retries[key] = retry
					pcall(bcn.native, ".plugins", "stop", id)
					retry.want, retry.connecting = nil, false
					local current = configured_entry(self.configured, key)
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
				if spec.published ~= nil then spec.published(self, item) end
				notify_ready(self, item, "reopened")
				return true
			end
		end
		return false
	end

	function class:stop(on_retire)
		self.stopped = true
		local connecting, list = {}, {}
		for key, retry in pairs(self.retries) do
			if retry.timer ~= nil then retry.timer() end
			if retry.connecting then
				retry.want = false
				connecting[#connecting + 1] = key
			end
			self.retries[key] = nil
		end
		for _, item in pairs(self[active]) do
			list[#list + 1] = item
		end
		for _, item in ipairs(list) do
			self:retire(item, on_retire)
		end
		for i = 1, #connecting do
			pcall(bcn.native, ".plugins", "stop", self:instance(connecting[i]))
		end
	end
end

return provider
