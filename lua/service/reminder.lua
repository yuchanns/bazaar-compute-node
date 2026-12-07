-- .reminder holds the node-wide reminder frontier across all background metadata sets,
-- sleeping on SpaceNet's timing wheel until the nearest expiry and dispatching due batches
-- to each owning .agent.<agent_id> service (or to .reminder_dispatch when configured).
local bcn = require "bcn"
local scope_mod = require "agent.scope"

local WALL_CLOCK_RECHECK_MS <const> = 60000
local CYCLE_RETRY_MS <const> = 5000
local DUE_BATCH_SIZE <const> = 100
local SCOPE_CONCURRENCY <const> = 16
local MAX_DELAY_MS <const> = bcn.timer_max_delay_ms
local HAS_DISPATCHER <const> = bcn.getenv("bcn_reminder_dispatch") == "on"

local stopping = false
local poked = false
local wait_co = nil
local observed_scopes = {} -- canonical key -> string->string copy
local unavailable_agents = {} -- scope_key -> { [agent_id] = retry_at_ms }
local EMPTY_EXCLUDES = {}
local EMPTY_SCOPE = {}
local DEFAULT_ONLY = { false }

local function remember_scope(scope)
	local copy, key = scope_mod.copy_and_key(scope)
	if copy ~= nil and observed_scopes[key] == nil then
		observed_scopes[key] = copy
	end
end

local function mark_unavailable(sk, aid, retry_at_ms)
	local by_agent = unavailable_agents[sk]
	if by_agent == nil then
		by_agent = {}
		unavailable_agents[sk] = by_agent
	end
	by_agent[aid] = retry_at_ms
end

local function clear_unavailable(aid, scope)
	if scope ~= nil then
		local sk = scope_mod.key(scope)
		local by_agent = unavailable_agents[sk]
		if by_agent ~= nil then
			by_agent[aid] = nil
			if next(by_agent) == nil then
				unavailable_agents[sk] = nil
			end
		end
		return
	end
	for sk, by_agent in pairs(unavailable_agents) do
		by_agent[aid] = nil
		if next(by_agent) == nil then
			unavailable_agents[sk] = nil
		end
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

local function active_excludes(sk, now_ms)
	local by_agent = unavailable_agents[sk]
	if by_agent == nil then
		return EMPTY_EXCLUDES
	end
	local excludes = nil
	for aid, retry_at in pairs(by_agent) do
		if retry_at <= now_ms then
			by_agent[aid] = nil
		else
			if excludes == nil then
				excludes = { aid }
			else
				excludes[#excludes + 1] = aid
			end
		end
	end
	if next(by_agent) == nil then
		unavailable_agents[sk] = nil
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

local function dispatch_due_batch(due, scope, sk)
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
	if HAS_DISPATCHER then
		local retry_at = bcn.now() + CYCLE_RETRY_MS
		for _, aid in ipairs(agent_order) do
			mark_unavailable(sk, aid, retry_at)
			local ok, call = pcall(req.add, req, ".reminder_dispatch", "dispatch", aid, scope)
			if ok then
				calls[call] = aid
			else
				bcn.log.warning("reminder.due.dispatch_failed: agent=%s err=%s", tostring(aid), tostring(call))
			end
		end
		if next(calls) ~= nil then
			for call, answer in req:select() do
				local aid = calls[call]
				if type(answer) ~= "table" or answer[1] ~= "ok" then
					mark_unavailable(sk, aid, bcn.now() + CYCLE_RETRY_MS)
					local err = (type(answer) == "table" and answer[2]) or "dispatch failed"
					bcn.log.warning("reminder.due.dispatch_failed: agent=%s err=%s", tostring(aid), tostring(err))
				end
			end
		end
		return false
	end

	for _, aid in ipairs(agent_order) do
		local ok, call = pcall(req.add, req, ".agent." .. aid, "reminder_due", by_agent[aid], scope)
		if ok then
			calls[call] = aid
		else
			mark_unavailable(sk, aid, bcn.now() + CYCLE_RETRY_MS)
			bcn.log.warning("reminder.due.agent_unavailable: agent=%s", tostring(aid))
		end
	end
	local made_no_progress = false
	if next(calls) ~= nil then
		for call, answer in req:select() do
			local aid = calls[call]
			if not answer then
				mark_unavailable(sk, aid, bcn.now() + CYCLE_RETRY_MS)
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
	local n_scopes = #scopes
	if n_scopes == 0 then
		return false, false
	end
	local pending = table.create(n_scopes)
	for i = 1, n_scopes do
		local scope = scopes[i] or nil
		pending[i] = { scope = scope, sk = scope_mod.key(scope) }
	end
	while #pending > 0 and not stopping do
		local next_pending = {}
		local n_pending = #pending
		for start_idx = 1, n_pending, SCOPE_CONCURRENCY do
			if stopping then
				break
			end
			local end_idx = math.min(start_idx + SCOPE_CONCURRENCY - 1, n_pending)
			local chunk_len = end_idx - start_idx + 1
			local now_ms = bcn.now()
			local req <close> = bcn.request()
			local calls = {}
			local answers = table.create(chunk_len)
			for k = 1, chunk_len do
				local entry = pending[start_idx + k - 1]
				local excludes = active_excludes(entry.sk, now_ms)
				local ok, call = pcall(req.add, req, ".db", "reminders.list_due", entry.scope or EMPTY_SCOPE, now_ms, DUE_BATCH_SIZE, excludes)
				if ok then
					calls[call] = k
				else
					answers[k] = { "error", call }
				end
			end
			if next(calls) ~= nil then
				for call, answer in req:select() do
					answers[calls[call]] = answer
				end
			end
			for k = 1, chunk_len do
				if stopping then
					break
				end
				local entry = pending[start_idx + k - 1]
				local answer = answers[k]
				if type(answer) ~= "table" or answer[1] ~= "ok" then
					had_error = true
					local err = (type(answer) == "table" and answer[2]) or "db call failed"
					bcn.log.error("reminder due query failed: %s", tostring(err))
				else
					local due = answer[2]
					if type(due) == "table" and #due > 0 then
						local stalled = dispatch_due_batch(due, entry.scope, entry.sk)
						if stalled then
							made_no_progress = true
						elseif #due >= DUE_BATCH_SIZE then
							next_pending[#next_pending + 1] = entry
						end
					end
				end
			end
		end
		pending = next_pending
	end
	return had_error, made_no_progress
end

local function next_frontier_delay_ms(scopes, had_error, made_no_progress)
	local earliest_fire_at_ms = nil
	local n_scopes = #scopes
	for start_idx = 1, n_scopes, SCOPE_CONCURRENCY do
		if stopping then
			return nil
		end
		local end_idx = math.min(start_idx + SCOPE_CONCURRENCY - 1, n_scopes)
		local now_ms = bcn.now()
		local req <close> = bcn.request()
		local has_calls = false
		for j = start_idx, end_idx do
			local scope = scopes[j] or nil
			local sk = scope_mod.key(scope)
			local excludes = active_excludes(sk, now_ms)
			local ok = pcall(req.add, req, ".db", "reminders.get_next_scheduled", scope or EMPTY_SCOPE, nil, excludes)
			if ok then
				has_calls = true
			else
				had_error = true
				bcn.log.error("reminder frontier query failed: db service unavailable")
			end
		end
		if has_calls then
			for _, answer in req:select() do
				if type(answer) ~= "table" or answer[1] ~= "ok" then
					had_error = true
					local err = (type(answer) == "table" and answer[2]) or "db call failed"
					bcn.log.error("reminder frontier query failed: %s", tostring(err))
				else
					local owned = answer[2]
					if type(owned) == "table" and type(owned.reminder) == "table" and owned.reminder.next_fire_at_ms ~= nil then
						local t = owned.reminder.next_fire_at_ms
						if earliest_fire_at_ms == nil or t < earliest_fire_at_ms then
							earliest_fire_at_ms = t
						end
					end
				end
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
		local now_ms = bcn.now()
		for sk, by_agent in pairs(unavailable_agents) do
			for aid, retry_at in pairs(by_agent) do
				local rem = retry_at - now_ms
				if rem <= 0 then
					by_agent[aid] = nil
					rem = 0
				end
				if delay_ms == nil or rem < delay_ms then
					delay_ms = rem
				end
			end
			if next(by_agent) == nil then
				unavailable_agents[sk] = nil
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
			clear_unavailable(agent_id, scope)
		end
		remember_scope(scope)
		poke()
	end,
}, function()
	bcn.register(".reminder")
	bcn.fork(run)
end)
