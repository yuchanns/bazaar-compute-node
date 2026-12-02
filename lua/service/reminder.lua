-- .reminder holds the node-wide reminder frontier across all background metadata sets,
-- registering at most one nearest expiry on .timer and dispatching due batches to each
-- owning .agent.<agent_id> service. Translated from 0.3's reminder/scheduler.py.
local bcn = require "bcn"
local core = require "bcn.core"

local WALL_CLOCK_RECHECK_MS = 60000
local CYCLE_RETRY_MS = 5000
local DUE_BATCH_SIZE = 100
local MAX_DELAY_MS = core.timer_max_delay_ms

local stopping = false
local poked = false
local wait_co = nil
local active_timer = nil
local observed_scopes = {} -- canonical key -> string->string copy
local unavailable_agents = {} -- agent_id -> retry_at_ms

local function scope_copy(scope)
	if type(scope) ~= "table" or next(scope) == nil then
		return nil, ""
	end
	local keys, copy = {}, {}
	for k, v in pairs(scope) do
		local ks, vs = tostring(k), tostring(v)
		keys[#keys + 1] = ks
		copy[ks] = vs
	end
	table.sort(keys)
	local parts = {}
	for i = 1, #keys do
		parts[i] = keys[i] .. "=" .. copy[keys[i]]
	end
	return copy, table.concat(parts, "\0")
end

local function remember_scope(scope)
	local copy, key = scope_copy(scope)
	if copy ~= nil then
		observed_scopes[key] = copy
	end
end

local function scopes_for(job)
	local list, seen = {}, {}
	local function add(scope)
		local copy, key = scope_copy(scope)
		if seen[key] then
			return
		end
		seen[key] = true
		list[#list + 1] = { key = key, scope = copy }
	end
	local sets = bcn.background and bcn.background(job) or nil
	if sets == nil then
		add(nil)
	elseif type(sets) == "table" then
		for _, scope in ipairs(sets) do
			add(scope)
		end
	end
	if job == "reminder.frontier" then
		for _, copy in pairs(observed_scopes) do
			add(copy)
		end
	end
	return list
end

local function active_excludes(now_ms)
	local excludes = {}
	for aid, retry_at in pairs(unavailable_agents) do
		if retry_at <= now_ms then
			unavailable_agents[aid] = nil
		else
			excludes[#excludes + 1] = aid
		end
	end
	table.sort(excludes)
	return excludes
end

local function poke()
	if stopping then
		return
	end
	poked = true
	if wait_co ~= nil then
		local co = wait_co
		wait_co = nil
		bcn.wakeup(co)
	end
end

local function wait_for_frontier(delay_ms)
	if poked or stopping then
		poked = false
		return
	end
	local co = coroutine.running()
	local fired = false
	local handle
	if delay_ms ~= nil then
		handle = bcn.timeout(delay_ms, function()
			fired = true
			if wait_co == co then
				wait_co = nil
				bcn.wakeup(co)
			end
		end)
		active_timer = handle
	end
	if not fired and not poked and not stopping then
		wait_co = co
		bcn.wait(co)
		if wait_co == co then
			wait_co = nil
		end
	end
	if handle ~= nil then
		handle.cancel()
		if active_timer == handle then
			active_timer = nil
		end
	end
	poked = false
end

local function publish_pending_recovery()
	for _, entry in ipairs(scopes_for("unread.recover")) do
		if stopping then
			return
		end
		local ok, owners = pcall(bcn.db.messages.unread_owners, entry.scope, nil, "")
		if not ok then
			bcn.log.error("unread recovery scan failed: %s", tostring(owners))
		elseif type(owners) == "table" then
			for _, owner in ipairs(owners) do
				if stopping then
					return
				end
				if type(owner) == "table" and type(owner.agent) == "string" and owner.trigger_message ~= nil then
					local aid = bcn.actor.id(owner.agent)
					pcall(bcn.send, ".agent." .. aid, "recover_unread", owner.trigger_message, entry.scope)
				end
			end
		end
	end
end

local function dispatch_due_batch(due, scope)
	local agent_order, by_agent = {}, {}
	for _, item in ipairs(due) do
		local aid = item.agent_id
		if by_agent[aid] == nil then
			by_agent[aid] = {}
			agent_order[#agent_order + 1] = aid
		end
		local bucket = by_agent[aid]
		bucket[#bucket + 1] = item
	end
	local req <close> = bcn.request()
	local calls = {}
	for _, aid in ipairs(agent_order) do
		local ok, call = pcall(req.add, req, ".agent." .. aid, "reminder_due", by_agent[aid], scope)
		if ok then
			calls[call] = aid
		else
			unavailable_agents[aid] = bcn.now() + CYCLE_RETRY_MS
			bcn.log.warning("reminder.due.agent_unavailable: agent=%s", tostring(aid))
		end
	end
	local made_no_progress = false
	if next(calls) ~= nil then
		for call, answer in req:select() do
			local aid = calls[call]
			if answer == false then
				unavailable_agents[aid] = bcn.now() + CYCLE_RETRY_MS
				bcn.log.warning("reminder.due.agent_unavailable: agent=%s", tostring(aid))
			else
				local advanced = answer[1]
				if type(advanced) ~= "number" or advanced <= 0 then
					made_no_progress = true
				end
			end
		end
	end
	return made_no_progress
end

local function materialize_due_batches()
	local had_error = false
	local made_no_progress = false
	for _, entry in ipairs(scopes_for("reminder.frontier")) do
		while not stopping do
			local now_ms = bcn.now()
			local excludes = active_excludes(now_ms)
			local ok, due = pcall(bcn.db.reminders.list_due, entry.scope, now_ms, DUE_BATCH_SIZE, excludes)
			if not ok then
				had_error = true
				bcn.log.error("reminder due query failed: %s", tostring(due))
				break
			end
			if type(due) ~= "table" or #due == 0 then
				break
			end
			local stalled = dispatch_due_batch(due, entry.scope)
			if stalled then
				made_no_progress = true
				break
			end
			if #due < DUE_BATCH_SIZE then
				break
			end
		end
	end
	return had_error, made_no_progress
end

local function next_frontier_delay_ms(had_error, made_no_progress)
	local now_ms = bcn.now()
	local excludes = active_excludes(now_ms)
	local earliest_fire_at_ms = nil
	for _, entry in ipairs(scopes_for("reminder.frontier")) do
		if stopping then
			return nil
		end
		local ok, owned = pcall(bcn.db.reminders.get_next_scheduled, entry.scope, nil, excludes)
		if not ok then
			had_error = true
			bcn.log.error("reminder frontier query failed: %s", tostring(owned))
		elseif type(owned) == "table" and type(owned.reminder) == "table" and owned.reminder.next_fire_at_ms ~= nil then
			local t = owned.reminder.next_fire_at_ms
			if earliest_fire_at_ms == nil or t < earliest_fire_at_ms then
				earliest_fire_at_ms = t
			end
		end
	end
	local delay_ms = nil
	local function clamp(ms)
		if delay_ms == nil or ms < delay_ms then
			delay_ms = ms
		end
	end
	if earliest_fire_at_ms ~= nil then
		local rem = earliest_fire_at_ms - bcn.now()
		if rem <= 0 then
			if not made_no_progress then
				return 0
			end
			clamp(CYCLE_RETRY_MS)
		else
			clamp(rem)
		end
	end
	now_ms = bcn.now()
	for aid, retry_at in pairs(unavailable_agents) do
		local rem = retry_at - now_ms
		if rem <= 0 then
			unavailable_agents[aid] = nil
			clamp(0)
		else
			clamp(rem)
		end
	end
	if had_error then
		clamp(CYCLE_RETRY_MS)
	end
	if delay_ms == nil then
		return nil
	end
	if delay_ms < 0 then
		delay_ms = 0
	end
	return math.min(delay_ms, WALL_CLOCK_RECHECK_MS, MAX_DELAY_MS)
end

local function run()
	publish_pending_recovery()
	while not stopping do
		local ok, err = pcall(function()
			local had_error, made_no_progress = materialize_due_batches()
			if stopping then
				return
			end
			local delay_ms = next_frontier_delay_ms(had_error, made_no_progress)
			if stopping then
				return
			end
			wait_for_frontier(delay_ms)
		end)
		if not ok and not stopping then
			bcn.log.error("reminder cycle failed; retrying: %s", tostring(err))
			wait_for_frontier(CYCLE_RETRY_MS)
		end
	end
end

local quit = bcn.quit
bcn.quit = function()
	stopping = true
	if active_timer ~= nil then
		active_timer.cancel()
		active_timer = nil
	end
	if wait_co ~= nil then
		local co = wait_co
		wait_co = nil
		bcn.wakeup(co)
	end
	quit()
end

bcn.start({
	report = function(agent_id, scope, _next_fire_at_ms)
		if type(agent_id) == "string" and agent_id ~= "" then
			unavailable_agents[agent_id] = nil
		end
		remember_scope(scope)
		poke()
	end,
	poke = function(scope)
		remember_scope(scope)
		poke()
	end,
	agent_ready = function(agent_id)
		if type(agent_id) == "string" and agent_id ~= "" then
			unavailable_agents[agent_id] = nil
		end
		poke()
	end,
}, function()
	bcn.register(".reminder")
	bcn.fork(run)
end)
