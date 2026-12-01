-- One agent's activity summary: today's token usage (rolling at local midnight),
-- latest audit event, active working turns, channel connection health, and runtime
-- status / quota snapshots. Translated from 0.3's agent activity.py.
local bcn = require "bcn"
local core = require "bcn.agent.core"

local activity = {}

local function usage_zero()
	return { input = 0, output = 0, cached = 0, cost = nil }
end

local function usage_since(cur, earlier)
	if earlier == nil then
		return { input = cur.input, output = cur.output, cached = cur.cached, cost = cur.cost }
	end
	local cost = nil
	if cur.cost ~= nil then
		cost = cur.cost - (earlier.cost or 0.0)
	end
	return {
		input = cur.input - earlier.input,
		output = cur.output - earlier.output,
		cached = cur.cached - earlier.cached,
		cost = cost,
	}
end

local function usage_plus(a, b)
	local cost = nil
	if a.cost ~= nil or b.cost ~= nil then
		cost = (a.cost or 0.0) + (b.cost or 0.0)
	end
	return {
		input = a.input + b.input,
		output = a.output + b.output,
		cached = a.cached + b.cached,
		cost = cost,
	}
end

local Activity = {}
Activity.__index = Activity

function activity.new(agent, channels, runtimes, actor_loop)
	return setmetatable({
		agent = agent,
		channels = channels,
		runtimes = runtimes,
		actor_loop = actor_loop,
		day = core.local_day(),
		before = {}, -- session_id -> Usage snapshot at previous day roll
		totals = {}, -- session_id -> Usage
		last_event = nil,
		last_event_at_ms = nil,
		links = {}, -- connection_key -> { connected_at_ms, failures, error, retrying }
	}, Activity)
end

function Activity:roll(day)
	if day > self.day then
		for session_id, total in pairs(self.totals) do
			self.before[session_id] = total
		end
		self.totals = {}
		self.day = day
	end
end

function Activity:observe(record)
	if type(record) ~= "table" then
		return
	end
	local ctx = record.context
	if type(ctx) ~= "table" or ctx.agent_id ~= self.agent.id then
		return
	end
	local occurred_at_ms = record.occurred_at_ms
	if type(occurred_at_ms) == "number" then
		self:roll(core.local_day(occurred_at_ms))
	end
	local event_name = record.event_name
	local payload = record.payload
	if event_name == "harness.usage.updated" and type(payload) == "table" then
		local inner = payload.payload
		if type(inner) == "table" and type(inner.total) == "table" and type(payload.session_id) == "string" then
			local total = inner.total
			-- cache writes were read fresh first, so they count as input; reasoning is part of output already
			self.totals[payload.session_id] = {
				input = (total.input_tokens or 0) + (total.cache_write_input_tokens or 0),
				output = total.output_tokens or 0,
				cached = total.cached_input_tokens or 0,
				cost = inner.cost_usd,
			}
		end
	elseif event_name == "channel.connected" and type(ctx.connection) == "string" then
		self.links[ctx.connection] = {
			connected_at_ms = occurred_at_ms,
			failures = 0,
			error = nil,
			retrying = false,
		}
	elseif event_name == "channel.connection.failed" and type(ctx.connection) == "string" then
		local prev = self.links[ctx.connection] or { failures = 0 }
		local err_msg = nil
		if type(record.error) == "table" and type(record.error.message) == "string" then
			err_msg = record.error.message
		end
		local retrying = type(payload) == "table" and payload.retry_in_ms ~= nil
		self.links[ctx.connection] = {
			connected_at_ms = prev.connected_at_ms,
			failures = (prev.failures or 0) + 1,
			error = err_msg,
			retrying = retrying,
		}
	end
	self.last_event = event_name
	self.last_event_at_ms = occurred_at_ms
end

function Activity:snapshot(include_quota)
	self:roll(core.local_day())
	local said_at_ms = bcn.now()
	local now_mono = bcn.monotonic_ms()
	local today_usage = usage_zero()
	for session_id, total in pairs(self.totals) do
		today_usage = usage_plus(today_usage, usage_since(total, self.before[session_id]))
	end

	local channel_statuses = {}
	for _, entry in ipairs(self.channels.configured or {}) do
		local conn = self.channels.connections[entry.key]
		local link = self.links[entry.key]
		local base_state = conn ~= nil and conn.state or "stopped"
		local state = base_state
		if base_state == "running" and link ~= nil and (link.failures or 0) > 0 then
			state = link.retrying and "reconnecting" or "disconnected"
		end
		channel_statuses[#channel_statuses + 1] = {
			kind = entry.kind,
			connection = entry.key,
			state = state,
			identity = conn ~= nil and conn.identity or nil,
			connected_at_ms = link ~= nil and link.connected_at_ms or nil,
			received_at_ms = conn ~= nil and conn.received_at_ms or nil,
			failures = link ~= nil and (link.failures or 0) or 0,
			error = link ~= nil and link.error or nil,
		}
	end

	local selected = self.runtimes:select()
	local quota_by_key = {}
	if include_quota then
		local req <close> = bcn.request()
		local calls = {}
		for _, entry in ipairs(self.runtimes.configured or {}) do
			local runtime = self.runtimes.runtimes[entry.key]
			if runtime ~= nil and runtime.state == "running" and runtime.capabilities and runtime.capabilities.quota then
				calls[req:add(runtime.address, "read_quota", 60000)] = entry.key
			end
		end
		if next(calls) ~= nil then
			local ok, err = pcall(function()
				for call, answer in req:select() do
					local key = calls[call]
					if answer ~= false and type(answer) == "table" and answer[1] ~= nil then
						quota_by_key[key] = answer[1]
					end
				end
			end)
			if not ok then
				bcn.log.warning("runtime quota read failed for agent %s: %s", self.agent.id, tostring(err))
			end
		end
	end

	local runtime_statuses = {}
	for _, entry in ipairs(self.runtimes.configured or {}) do
		local runtime = self.runtimes.runtimes[entry.key]
		local state = runtime ~= nil and runtime.state or "stopped"
		local banned_remaining = 0
		if runtime ~= nil and (runtime.banned_until_ms or 0) > now_mono then
			banned_remaining = runtime.banned_until_ms - now_mono
		end
		runtime_statuses[#runtime_statuses + 1] = {
			kind = entry.kind,
			connection = entry.key,
			state = state,
			in_use = runtime ~= nil and runtime == selected,
			banned_until_ms = banned_remaining > 0 and (said_at_ms + banned_remaining) or nil,
			quota = quota_by_key[entry.key],
		}
	end

	local working, turns = self.actor_loop:working_summary()
	local state = self.actor_loop.stopping and "stopping" or "running"

	return {
		state = state,
		reason = nil,
		usage = today_usage,
		event = self.last_event,
		event_at_ms = self.last_event_at_ms,
		started_at_ms = self.actor_loop.started_at_ms,
		working = working,
		turns = bcn.json.array(turns),
		said_at_ms = said_at_ms,
		channels = bcn.json.array(channel_statuses),
		runtimes = bcn.json.array(runtime_statuses),
	}
end

return activity
