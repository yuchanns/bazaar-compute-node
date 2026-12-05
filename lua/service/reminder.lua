-- .reminder holds the node-wide reminder frontier across all background metadata sets,
-- sleeping on SpaceNet's timing wheel until the nearest expiry and dispatching due batches
-- to each owning .agent.<agent_id> service.
local bcn = require "bcn"
local scope_mod = require "agent.scope"

local WALL_CLOCK_RECHECK_MS <const> = 60000
local CYCLE_RETRY_MS <const> = 5000
local DUE_BATCH_SIZE <const> = 100
local MAX_DELAY_MS <const> = bcn.timer_max_delay_ms

local stopping = false
local poked = false
local wait_co = nil
local observed_scopes = {} -- canonical key -> string->string copy
local unavailable_agents = {} -- agent_id -> retry_at_ms
local EMPTY_EXCLUDES = {}
local DEFAULT_ONLY = { false }

local function remember_scope(scope)
	local copy, key = scope_mod.copy_and_key(scope)
	if copy ~= nil and observed_scopes[key] == nil then
		observed_scopes[key] = copy
	end
end

-- frontier_scopes returns the scopes to scan for the reminder frontier (false represents the default nil scope).
local function frontier_scopes()
	local sets = bcn.background("reminder.frontier")
	if sets == nil and next(observed_scopes) == nil then
		return DEFAULT_ONLY
	end
	local list, seen = {}, {}
	if sets == nil then
		seen[""] = true
		list[1] = false
	elseif type(sets) == "table" then
		for i = 1, #sets do
			local s = sets[i]
			local key = scope_mod.key(s)
			if not seen[key] then
				seen[key] = true
				list[#list + 1] = key ~= "" and s or false
			end
		end
	end
	for key, copy in pairs(observed_scopes) do
		if not seen[key] then
			seen[key] = true
			list[#list + 1] = copy
		end
	end
	return list
end

local function active_excludes(now_ms)
	if next(unavailable_agents) == nil then
		return EMPTY_EXCLUDES
	end
	local excludes = nil
	for aid, retry_at in pairs(unavailable_agents) do
		if retry_at <= now_ms then
			unavailable_agents[aid] = nil
		else
			if excludes == nil then
				excludes = { aid }
			else
				excludes[#excludes + 1] = aid
			end
		end
	end
	if excludes == nil then
		return EMPTY_EXCLUDES
	end
	if #excludes > 1 then
		table.sort(excludes)
	end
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
	wait_co = co
	if delay_ms ~= nil then
		bcn.sleep(delay_ms, co)
	else
		bcn.wait(co)
	end
	if wait_co == co then
		wait_co = nil
	end
	poked = false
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
			if not answer then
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

local function materialize_due_batches(scopes)
	local had_error = false
	local made_no_progress = false
	for i = 1, #scopes do
		local scope = scopes[i] or nil
		while not stopping do
			local now_ms = bcn.now()
			local excludes = active_excludes(now_ms)
			local ok, due = pcall(bcn.db.reminders.list_due, scope, now_ms, DUE_BATCH_SIZE, excludes)
			if not ok then
				had_error = true
				bcn.log.error("reminder due query failed: %s", tostring(due))
				break
			end
			if type(due) ~= "table" or #due == 0 then
				break
			end
			local stalled = dispatch_due_batch(due, scope)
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

local function next_frontier_delay_ms(scopes, had_error, made_no_progress)
	local now_ms = bcn.now()
	local excludes = active_excludes(now_ms)
	local earliest_fire_at_ms = nil
	for i = 1, #scopes do
		if stopping then
			return nil
		end
		local scope = scopes[i] or nil
		local ok, owned = pcall(bcn.db.reminders.get_next_scheduled, scope, nil, excludes)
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
	if earliest_fire_at_ms ~= nil then
		local rem = earliest_fire_at_ms - bcn.now()
		if rem <= 0 then
			if not made_no_progress then
				return 0
			end
			delay_ms = CYCLE_RETRY_MS
		else
			delay_ms = rem
		end
	end
	if next(unavailable_agents) ~= nil then
		now_ms = bcn.now()
		for aid, retry_at in pairs(unavailable_agents) do
			local rem = retry_at - now_ms
			if rem <= 0 then
				unavailable_agents[aid] = nil
				rem = 0
			end
			if delay_ms == nil or rem < delay_ms then
				delay_ms = rem
			end
		end
	end
	if had_error and (delay_ms == nil or CYCLE_RETRY_MS < delay_ms) then
		delay_ms = CYCLE_RETRY_MS
	end
	if delay_ms == nil then
		return nil
	end
	if delay_ms < 0 then
		delay_ms = 0
	end
	return math.min(delay_ms, WALL_CLOCK_RECHECK_MS, MAX_DELAY_MS)
end

local function run_cycle()
	local scopes = frontier_scopes()
	local had_error, made_no_progress = materialize_due_batches(scopes)
	if stopping then
		return
	end
	local delay_ms = next_frontier_delay_ms(scopes, had_error, made_no_progress)
	if stopping then
		return
	end
	wait_for_frontier(delay_ms)
end

local function run()
	while not stopping do
		local ok, err = pcall(run_cycle)
		if not ok and not stopping then
			bcn.log.error("reminder cycle failed; retrying: %s", tostring(err))
			wait_for_frontier(CYCLE_RETRY_MS)
		end
	end
end

local quit = bcn.quit
bcn.quit = function()
	stopping = true
	if wait_co ~= nil then
		local co = wait_co
		wait_co = nil
		bcn.wakeup(co)
	end
	quit()
end

bcn.start({
	report = function(agent_id, scope)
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
