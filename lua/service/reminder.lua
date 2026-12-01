-- .reminder holds the node-wide reminder frontier across all background metadata sets,
-- registering at most one nearest expiry on .timer and dispatching due batches to each
-- owning .agent.<agent_id> service. Translated from 0.3's reminder/scheduler.py.
local bcn = require "bcn"
local core = require "bcn.core"
local scope_mod = require "agent.scope"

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
local recovered_scopes = {} -- scope_key -> true once all owners in scope recovered
local scope_epochs = {} -- scope_key -> generation bumped when agent_ready invalidates sk
local pending_recovery_agents = {} -- agent_id -> { [scope_key] = true } awaiting agent_ready
local recovery_pending = true
local recovery_gen = 0 -- generation bumped whenever agent_ready requests a fresh recovery pass
local EMPTY_EXCLUDES = {}
local DEFAULT_ONLY = { false }

local function remember_scope(scope)
	local copy, key = scope_mod.copy_and_key(scope)
	if copy ~= nil and observed_scopes[key] == nil then
		observed_scopes[key] = copy
	end
end

-- scopes_for returns a list of scope tables (with false representing the default nil scope).
local function scopes_for(job)
	local sets = bcn.background and bcn.background(job) or nil
	if sets == nil and (job ~= "reminder.frontier" or next(observed_scopes) == nil) then
		return DEFAULT_ONLY
	end
	local list, seen = {}, {}
	if sets == nil then
		seen[""] = true
		list[1] = false
	elseif type(sets) == "table" then
		for i = 1, #sets do
			local copy, key = scope_mod.copy_and_key(sets[i])
			if not seen[key] then
				seen[key] = true
				list[#list + 1] = copy or false
			end
		end
	end
	if job == "reminder.frontier" then
		for key, copy in pairs(observed_scopes) do
			if not seen[key] then
				seen[key] = true
				list[#list + 1] = copy
			end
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
	local start_gen = recovery_gen
	local had_error = false
	local pending_any = false
	local scopes = scopes_for("unread.recover")
	for i = 1, #scopes do
		if stopping then
			return false
		end
		local scope, sk = scope_mod.copy_and_key(scopes[i] or nil)
		if not recovered_scopes[sk] then
			local start_epoch = scope_epochs[sk] or 0
			local ok, owners = pcall(bcn.db.messages.unread_owners, scope, nil, "")
			if not ok then
				had_error = true
				pending_any = true
				bcn.log.error("unread recovery scan failed: %s", tostring(owners))
			else
				local scope_ok = true
				local has_waiting = false
				if type(owners) == "table" then
					local req <close> = bcn.request()
					local calls = {}
					for _, owner in ipairs(owners) do
						if stopping then
							return false
						end
						if type(owner) == "table" and type(owner.agent) == "string" and owner.trigger_message ~= nil then
							local aid = bcn.actor.id(owner.agent)
							local addr = bcn.localname(".agent." .. aid)
							if addr == nil then
								has_waiting = true
								local waiting = pending_recovery_agents[aid]
								if waiting == nil then
									waiting = {}
									pending_recovery_agents[aid] = waiting
								end
								waiting[sk] = true
							else
								local added, call = pcall(req.add, req, addr, "recover_unread", owner.trigger_message, scope)
								if added then
									calls[call] = aid
								else
									scope_ok = false
									had_error = true
									pending_any = true
									bcn.log.warning("unread recovery request failed (agent=%s): %s", tostring(aid), tostring(call))
								end
							end
						end
					end
					if next(calls) ~= nil then
						for call, answer in req:select() do
							local aid = calls[call]
							if answer == false then
								scope_ok = false
								had_error = true
								pending_any = true
								bcn.log.warning("unread recovery agent failed (agent=%s)", tostring(aid))
							elseif answer[1] ~= true then
								scope_ok = false
								had_error = true
								pending_any = true
							end
						end
					end
				end
				if stopping then
					return false
				end
				if (scope_epochs[sk] or 0) ~= start_epoch then
					pending_any = true
				elseif scope_ok and not has_waiting then
					recovered_scopes[sk] = true
				end
			end
		end
	end
	recovery_pending = pending_any or (recovery_gen ~= start_gen)
	return had_error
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
	local scopes = scopes_for("reminder.frontier")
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

local function next_frontier_delay_ms(had_error, made_no_progress)
	local now_ms = bcn.now()
	local excludes = active_excludes(now_ms)
	local earliest_fire_at_ms = nil
	local scopes = scopes_for("reminder.frontier")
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
	local recovery_err = false
	if recovery_pending then
		recovery_err = publish_pending_recovery()
		if stopping then
			return
		end
	end
	local had_error, made_no_progress = materialize_due_batches()
	if stopping then
		return
	end
	if recovery_pending and not recovery_err then
		poked = false
		return
	end
	local delay_ms = next_frontier_delay_ms(had_error or recovery_err, made_no_progress)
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
			local waiting = pending_recovery_agents[agent_id]
			if waiting ~= nil then
				pending_recovery_agents[agent_id] = nil
				for sk in pairs(waiting) do
					recovered_scopes[sk] = nil
					scope_epochs[sk] = (scope_epochs[sk] or 0) + 1
				end
				recovery_gen = recovery_gen + 1
				recovery_pending = true
			end
		end
		poke()
	end,
}, function()
	bcn.register(".reminder")
	bcn.fork(run)
end)
