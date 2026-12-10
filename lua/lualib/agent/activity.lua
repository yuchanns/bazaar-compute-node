-- One agent's activity summary: today's token usage (rolling at local midnight),
-- latest audit event, active working turns, channel connection health, and runtime
-- status / quota snapshots.
local bcn = require "bcn"
local core = require "bcn.agent.core"

local QUOTA_TIMEOUT_MS <const> = 60000

local activity = {}

local Activity = {}
Activity.__index = Activity

function activity.new(agent, channels, runtimes, actor_loop)
	local day, _, day_end_ms = core.local_day()
	return setmetatable({
		agent = agent,
		channels = channels,
		runtimes = runtimes,
		actor_loop = actor_loop,
		day = day,
		day_end_ms = day_end_ms,
		before = {}, -- session_id -> Usage snapshot at previous day roll
		totals = {}, -- session_id -> Usage
		last_event = nil,
		last_event_at_ms = nil,
		links = {}, -- connection_key -> { connected_at_ms, failures, error, retrying }
	}, Activity)
end

function Activity:roll_ms(ms)
	if ms < self.day_end_ms then
		return
	end
	local day, _, end_ms = core.local_day(ms)
	if day > self.day then
		for session_id, total in pairs(self.totals) do
			self.before[session_id] = total
		end
		self.totals = {}
		self.day = day
		self.day_end_ms = end_ms
	end
end

function Activity:observe(event_name, occurred_at_ms, a, b, c, d, e, f)
	if type(event_name) ~= "string" then
		return
	end
	if type(occurred_at_ms) == "number" and occurred_at_ms >= self.day_end_ms then
		self:roll_ms(occurred_at_ms)
	end
	if event_name == "harness.usage.updated" then
		if type(a) == "string" then
			-- cache writes were read fresh first, so they count as input; reasoning is part of output already
			local input = (b or 0) + (c or 0)
			local output = d or 0
			local cached = e or 0
			local entry = self.totals[a]
			if entry == nil then
				self.totals[a] = {
					input = input,
					output = output,
					cached = cached,
					cost = f,
				}
			else
				entry.input = input
				entry.output = output
				entry.cached = cached
				entry.cost = f
			end
		end
	elseif event_name == "channel.connection.connected" then
		if type(a) == "string" then
			local link = self.links[a]
			if link == nil then
				self.links[a] = {
					connected_at_ms = occurred_at_ms,
					failures = 0,
					error = nil,
					retrying = false,
				}
			else
				link.connected_at_ms = occurred_at_ms
				link.failures = 0
				link.error = nil
				link.retrying = false
			end
		end
	elseif event_name == "channel.connection.failed" then
		if type(a) == "string" then
			local err_msg = type(b) == "string" and b or nil
			local retrying = c == true
			local link = self.links[a]
			if link == nil then
				self.links[a] = {
					connected_at_ms = nil,
					failures = 1,
					error = err_msg,
					retrying = retrying,
				}
			else
				link.failures = (link.failures or 0) + 1
				link.error = err_msg
				link.retrying = retrying
			end
		end
	end
	self.last_event = event_name
	self.last_event_at_ms = occurred_at_ms
end

function Activity:snapshot(include_quota)
	local said_at_ms = bcn.now()
	if said_at_ms >= self.day_end_ms then
		self:roll_ms(said_at_ms)
	end
	local now_mono = bcn.monotonic_ms()
	local today_input, today_output, today_cached, today_cost = 0, 0, 0, nil
	for session_id, total in pairs(self.totals) do
		local earlier = self.before[session_id]
		if earlier == nil then
			today_input = today_input + total.input
			today_output = today_output + total.output
			today_cached = today_cached + total.cached
			if total.cost ~= nil then
				today_cost = (today_cost or 0.0) + total.cost
			end
		else
			today_input = today_input + (total.input - earlier.input)
			today_output = today_output + (total.output - earlier.output)
			today_cached = today_cached + (total.cached - earlier.cached)
			if total.cost ~= nil then
				today_cost = (today_cost or 0.0) + (total.cost - (earlier.cost or 0.0))
			end
		end
	end
	local today_usage = { input = today_input, output = today_output, cached = today_cached, cost = today_cost }

	local configured_channels = self.channels.configured
	local channel_statuses = table.create(#configured_channels)
	for i = 1, #configured_channels do
		local entry = configured_channels[i]
		local conn = self.channels.connections[entry.key]
		local link = self.links[entry.key]
		local base_state = conn ~= nil and conn.state or "stopped"
		local state = base_state
		if base_state == "running" and link ~= nil and (link.failures or 0) > 0 then
			state = link.retrying and "reconnecting" or "disconnected"
		end
		channel_statuses[i] = {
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
	local configured_runtimes = self.runtimes.configured
	if include_quota and #configured_runtimes > 0 then
		local req <close> = bcn.request()
		local calls = {}
		for i = 1, #configured_runtimes do
			local entry = configured_runtimes[i]
			local runtime = self.runtimes.runtimes[entry.key]
			if runtime ~= nil and runtime.state == "running" and runtime.capabilities and runtime.capabilities.quota then
				calls[req:add(runtime.address, "read_quota", QUOTA_TIMEOUT_MS)] = entry.key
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

	local runtime_statuses = table.create(#configured_runtimes)
	local quota_targets = nil
	for i = 1, #configured_runtimes do
		local entry = configured_runtimes[i]
		local runtime = self.runtimes.runtimes[entry.key]
		local state = runtime ~= nil and runtime.state or "stopped"
		local banned_remaining = 0
		if runtime ~= nil and (runtime.banned_until_ms or 0) > now_mono then
			banned_remaining = runtime.banned_until_ms - now_mono
		end
		if not include_quota and runtime ~= nil and runtime.state == "running" and runtime.capabilities and runtime.capabilities.quota then
			local qk = runtime.capabilities.quota_key
			if type(qk) ~= "string" or qk == "" then
				qk = nil
			end
			if quota_targets == nil then
				quota_targets = {}
			end
			quota_targets[#quota_targets + 1] = {
				index = i,
				kind = entry.kind,
				key = entry.key,
				address = runtime.address,
				quota_key = qk,
			}
		end
		runtime_statuses[i] = {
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
	}, quota_targets
end

return activity
