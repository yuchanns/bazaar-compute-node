-- bcn_agent_actor.lua: SpaceNet snlua cooperative-coroutine actor implementing
-- BCN's per-(agent, actor) FIFO turn queue, 3s quiet steer debounce, idle-timeout
-- session reaping with background-job check, harness failover/banning, and
-- hot-reload drain queries with zero Go mutexes or per-actor goroutines.

local spacenet = require "spacenet"

local spawn_id = tonumber(...)

local agent_id = ""
local actor_id = ""
local scope_id = ""
local idle_timeout_sec = 0
local steer_debounce_ms = 3000
local turn_timeout_ms = 0

local stopped = false
local loop_started = false
local loop_exited = false
local stop_waiters = {}

local pending = {}          -- FIFO list of item tables waiting for next turn
local mid_pending = {}      -- items arriving mid-turn for 3s quiet steer debounce
local in_turn = false

local binding = nil         -- { sessionId, providerThreadId, sessionToken, slotId, slotGen, slotPluginId, expired }
local active = nil          -- { turnId, sessionId, sessionToken, slotId, slotGen, slotPluginId, attemptId, running, finished, terminal, participants, primaryConv, waitCo }
local working_since_ms = 0
local working_on = ""
local idle_remaining_ms = nil
local announced_notices = {}

local loop_wait_co = nil
local idle_timer_id = nil
local idle_seq = 0
local idle_fired = false
local debounce_timer_id = nil
local debounce_seq = 0
local steering_in_flight = false
local steer_pending_after = false

local function host_call(op, ...)
	return spacenet.call(".bcn_host", "lua", op, ...)
end

local function host_send(op, ...)
	spacenet.send(".bcn_host", "lua", op, ...)
end

local function wake_loop()
	if loop_wait_co then
		local co = loop_wait_co
		loop_wait_co = nil
		spacenet.wakeup(co)
	end
end

local function wake_turn()
	if active and active.waitCo then
		local co = active.waitCo
		active.waitCo = nil
		spacenet.wakeup(co)
	end
end

local function cancel_idle_timer()
	idle_seq = idle_seq + 1
	idle_fired = false
	if idle_timer_id then
		local tid = idle_timer_id
		idle_timer_id = nil
		host_send("timer_cancel", tid)
	end
end

local function cancel_debounce_timer()
	debounce_seq = debounce_seq + 1
	if debounce_timer_id then
		local tid = debounce_timer_id
		debounce_timer_id = nil
		host_send("timer_cancel", tid)
	end
end

local function collect_item_ids(list)
	local ids = {}
	for i = 1, #list do
		ids[i] = list[i].itemId
	end
	return ids
end

local function release_item_list(list)
	if #list > 0 then
		host_send("release_items", collect_item_ids(list))
	end
end

local function close_session()
	local b = binding
	binding = nil
	if not b then
		return
	end
	host_call("close_session", agent_id, actor_id, b.slotGen, b.slotId, b.slotPluginId, b.sessionId, b.sessionToken)
end

local function has_background_job()
	local b = binding
	if not b then
		return false
	end
	local has = host_call("has_background_job", agent_id, b.slotGen, b.sessionId, actor_id)
	return has == true
end

local function matches_active_turn(cur, ev)
	if not cur or not ev then
		return false
	end
	if not ev.sessionId or ev.sessionId == "" or not cur.sessionId or cur.sessionId == "" or ev.sessionId ~= cur.sessionId then
		return false
	end
	if not ev.turnId or ev.turnId == "" or not cur.turnId or cur.turnId == "" or ev.turnId ~= cur.turnId then
		return false
	end
	return true
end

local function steer_active_turn_once()
	local cur = active
	if not cur or not cur.running or cur.finished or #mid_pending == 0 or stopped then
		return false
	end

	local count = #mid_pending
	local batch = {}
	local item_ids = {}
	local batch_id_set = {}
	for i = 1, count do
		local it = mid_pending[i]
		batch[i] = it
		item_ids[i] = it.itemId
		batch_id_set[it.itemId] = true
	end

	local accepted, fresh_count, fresh_ids, next_notices = host_call(
		"steer_turn",
		agent_id,
		actor_id,
		scope_id,
		cur.slotGen,
		cur.sessionId,
		cur.turnId,
		item_ids,
		announced_notices
	)

	local still_same = (active == cur) and cur.running and (not cur.finished)
	local final_accepted = (accepted == true) and still_same

	if final_accepted and next_notices ~= nil then
		announced_notices = next_notices
	end

	-- Commit accepted participant and mid_pending mutations synchronously BEFORE
	-- any yielding host call, filtering strictly by the exact itemIds owned by
	-- this accepted batch rather than slicing by count.
	if final_accepted then
		local keep_set = {}
		if fresh_ids then
			for _, id in ipairs(fresh_ids) do
				keep_set[id] = true
			end
		end
		local released = {}
		local added_ids = {}
		for i = 1, count do
			local it = batch[i]
			if keep_set[it.itemId] and not cur.participants[it.convId] then
				cur.participants[it.convId] = it
				added_ids[#added_ids + 1] = it.itemId
			else
				released[#released + 1] = it.itemId
			end
		end
		if #added_ids > 0 and cur.attemptId then
			host_send("add_turn_participants", cur.attemptId, added_ids)
		end
		if #released > 0 then
			host_send("release_items", released)
		end
		local rest = {}
		for i = 1, #mid_pending do
			local it = mid_pending[i]
			if not batch_id_set[it.itemId] then
				rest[#rest + 1] = it
			end
		end
		mid_pending = rest
	end

	if fresh_count and fresh_count > 0 then
		host_send(
			"record_steer_outcome",
			agent_id,
			actor_id,
			cur.slotPluginId,
			cur.sessionId,
			cur.turnId,
			fresh_count,
			final_accepted
		)
	end
	return final_accepted
end

local function steer_active_turn()
	if steering_in_flight then
		steer_pending_after = true
		return
	end
	steering_in_flight = true
	while true do
		steer_pending_after = false
		local ok, err = pcall(steer_active_turn_once)
		if not ok then
			spacenet.error("bcn_agent_actor steer_active_turn error: " .. tostring(err))
			break
		end
		if not steer_pending_after then
			break
		end
		if debounce_timer_id ~= nil or not in_turn or stopped or #mid_pending == 0 then
			break
		end
		if not active or not active.running or active.finished then
			break
		end
	end
	steer_pending_after = false
	steering_in_flight = false
end

local function arm_steer_debounce(my_seq)
	if my_seq ~= debounce_seq or stopped or not in_turn or #mid_pending == 0 then
		return
	end
	local delay_ms = steer_debounce_ms
	if not delay_ms or delay_ms <= 0 then
		delay_ms = 3000
	end
	if my_seq ~= debounce_seq or stopped or not in_turn or #mid_pending == 0 then
		return
	end
	local tid = host_call("timer_create", delay_ms)
	if not tid or tid == 0 then
		return
	end
	-- Re-check after yielding to timer_create.
	if my_seq ~= debounce_seq or stopped or not in_turn then
		host_send("timer_cancel", tid)
		return
	end
	debounce_timer_id = tid
	local status = host_call("timer_wait", tid)
	if debounce_timer_id == tid then
		debounce_timer_id = nil
	end
	if status == "fired" and my_seq == debounce_seq and in_turn and not stopped and #mid_pending > 0 then
		steer_active_turn()
	end
end

local function establish_session(slot_gen, resume_thread_id)
	local final_resume = resume_thread_id or ""
	local cur = binding
	if cur then
		local stopping = host_call("is_slot_stopping", agent_id, cur.slotGen)
		local reuse = (cur.slotGen == slot_gen) and (not stopping)
		if reuse and cur.expired then
			if cur.processDead or not has_background_job() then
				reuse = false
			end
		end
		if reuse then
			return cur, nil, "", false, true
		end
		if final_resume == "" and cur.slotGen == slot_gen and cur.expired and cur.processDead then
			final_resume = cur.providerThreadId or ""
		end
		close_session()
	end

	local ok, res_or_err, fail_reason, fail_reconcile = host_call("open_session", agent_id, actor_id, scope_id, slot_gen, final_resume)
	if not ok then
		return nil, tostring(res_or_err or "harness session failed to open"), tostring(fail_reason or "unavailable"), fail_reconcile == true, false
	end
	binding = {
		sessionId = res_or_err.sessionId,
		providerThreadId = res_or_err.providerThreadId or "",
		sessionToken = res_or_err.sessionToken or "",
		slotId = res_or_err.slotId,
		slotGen = res_or_err.slotGen,
		slotPluginId = res_or_err.slotPluginId or "",
		expired = false,
	}
	return binding, nil, "", false, false
end

local function collect_participant_ids(parts)
	local ids = {}
	for _, it in pairs(parts) do
		ids[#ids + 1] = it.itemId
	end
	return ids
end

local function execute_turn(batch)
	local batch_ids = collect_item_ids(batch)
	local prep, next_notices = host_call("prepare_turn", agent_id, actor_id, scope_id, batch_ids, announced_notices)
	if stopped or not prep or prep.skip then
		release_item_list(batch)
		return
	end
	if next_notices ~= nil then
		announced_notices = next_notices
	end

	local primary = batch[1]
	local turn_id = prep.turnId
	local client_msg_id = prep.clientMsgId
	local text = prep.text

	local participants = {}
	local redundant_ids = {}
	for i = 1, #batch do
		local it = batch[i]
		if not participants[it.convId] then
			participants[it.convId] = it
		else
			redundant_ids[#redundant_ids + 1] = it.itemId
		end
	end
	if #redundant_ids > 0 then
		host_send("release_items", redundant_ids)
	end

	local function release_all_participants()
		local ids = collect_participant_ids(participants)
		if #ids > 0 then
			host_send("release_items", ids)
		end
	end

	local function announce_terminal(parts, term_ev)
		local ids = collect_participant_ids(parts)
		if #ids > 0 and term_ev and term_ev.type then
			host_call("announce_turn_terminal", agent_id, ids, {
				type = term_ev.type,
				sessionId = term_ev.sessionId or "",
				turnId = term_ev.turnId or turn_id,
				error = term_ev.error or "",
				failureReason = term_ev.failureReason or "",
				reconcile = term_ev.reconcile == true,
			})
		end
	end

	local bound_gen = binding and binding.slotGen or 0
	local slot = host_call("select_harness", agent_id, bound_gen, {})
	if not slot or not slot.slotGen or slot.slotGen == 0 then
		release_all_participants()
		return
	end

	local attempted = {}
	local reconcile_retried = {}
	local pending_resume_thread = ""
	local recorded = false

	while slot and slot.slotGen and slot.slotGen > 0 do
		if stopped then
			release_all_participants()
			return
		end
		if not reconcile_retried[slot.slotGen] then
			attempted[#attempted + 1] = slot.slotGen
		end

		local b, est_err, est_reason, est_reconcile, reused_session = establish_session(slot.slotGen, pending_resume_thread)
		pending_resume_thread = ""
		if stopped then
			if b then
				close_session()
			end
			release_all_participants()
			return
		end
		local session_id = ""
		local session_token = ""
		if b then
			session_id = b.sessionId
			session_token = b.sessionToken
		else
			session_id = host_call("new_uuid")
		end

		if not recorded then
			local rec_ok, rec_err = host_call("record_runtime_attempt", agent_id, turn_id, session_id, client_msg_id, actor_id)
			if not rec_ok then
				spacenet.error("bcn_agent_actor record_runtime_attempt failed: " .. tostring(rec_err or "unknown error"))
				release_all_participants()
				return
			end
			recorded = true
		end

		local cur = {
			turnId = turn_id,
			sessionId = session_id,
			sessionToken = session_token,
			slotId = slot.slotId,
			slotGen = slot.slotGen,
			slotPluginId = slot.slotPluginId or "",
			attemptId = nil,
			running = false,
			providerStarted = false,
			reconciling = false,
			reconciledTerminal = nil,
			finished = false,
			terminal = nil,
			participants = {},
			primaryConv = primary.convId,
			waitCo = nil,
		}
		for conv_id, it in pairs(participants) do
			cur.participants[conv_id] = it
		end
		active = cur

		local fallback_reopen_same_slot = false

		if est_err then
			cur.terminal = {
				type = "turn_failed",
				sessionId = session_id,
				turnId = turn_id,
				error = host_call("scrub_token", est_err, session_token),
				failureReason = est_reason ~= "" and est_reason or "unavailable",
				reconcile = est_reconcile == true,
			}
			cur.finished = true
		else
			local attempt_id = host_call(
				"begin_turn_attempt",
				agent_id,
				actor_id,
				slot.slotGen,
				session_id,
				turn_id,
				session_token,
				primary.itemId,
				collect_participant_ids(cur.participants)
			)
			cur.attemptId = attempt_id

			local start_returned = false
			local function launch_start_turn()
				start_returned = false
				host_call("publish_event", "harness.turn.requested", agent_id, actor_id, slot.slotPluginId or "", {
					sessionId = session_id,
					turnId = turn_id,
					harnessId = slot.slotId,
					inputText = text,
				})
				spacenet.fork(function()
					local ok, err_msg, reason, reconcile = host_call("start_turn", attempt_id, text)
					start_returned = true
					if not ok then
						if not cur.finished then
							cur.terminal = {
								type = "turn_failed",
								sessionId = session_id,
								turnId = turn_id,
								error = err_msg or "turn failed",
								failureReason = reason or "execution",
								reconcile = reconcile == true,
							}
							cur.finished = true
						end
					end
					if cur.finished and cur.waitCo then
						local co = cur.waitCo
						cur.waitCo = nil
						spacenet.wakeup(co)
					end
				end)
			end

			local active_turn_timeout_ms = turn_timeout_ms
			local turn_deadline_ms = 0
			local turn_tid = nil
			local function arm_turn_timeout(delay_ms)
				if turn_tid and turn_tid > 0 then
					host_send("timer_cancel", turn_tid)
					turn_tid = nil
				end
				if cur.finished or stopped or not delay_ms or delay_ms <= 0 then
					return
				end
				local tid = host_call("timer_create", delay_ms)
				if not tid or tid <= 0 then
					return
				end
				if cur.finished or stopped then
					host_send("timer_cancel", tid)
					return
				end
				turn_tid = tid
				spacenet.fork(function()
					local st = host_call("timer_wait", tid)
					if st == "fired" and turn_tid == tid and not cur.finished then
						host_call("cancel_turn", attempt_id)
						if not cur.finished then
							cur.terminal = {
								type = "turn_failed",
								sessionId = session_id,
								turnId = turn_id,
								error = "turn execution timed out",
								failureReason = "timeout",
								reconcile = true,
							}
							cur.finished = true
						end
						if cur.waitCo then
							local co = cur.waitCo
							cur.waitCo = nil
							spacenet.wakeup(co)
						end
					end
				end)
			end
			if not cur.finished and not stopped and active_turn_timeout_ms and active_turn_timeout_ms > 0 then
				turn_deadline_ms = (host_call("now_ms") or 0) + active_turn_timeout_ms
				arm_turn_timeout(active_turn_timeout_ms)
			end

			local start_reconcile_used = false
			launch_start_turn()

			while true do
				while not cur.finished and not stopped do
					cur.waitCo = coroutine.running()
					spacenet.wait()
					cur.waitCo = nil
				end

				if stopped then
					if not cur.finished then
						host_call("cancel_turn", attempt_id)
						cur.terminal = {
							type = "turn_cancelled",
							sessionId = session_id,
							turnId = turn_id,
						}
						cur.finished = true
					end
					break
				end

				local t = cur.terminal
				if not t or t.type ~= "turn_failed" then
					break
				end

				local r_lower = string.lower(tostring(t.failureReason or ""))
				local t_reconcile = (t.reconcile == true)
				if not t_reconcile and b then
					t_reconcile = host_call("consume_reconcile", agent_id, slot.slotGen, b.sessionId) == true
					if t_reconcile then
						t.reconcile = true
					end
				end

				-- 0.3 parity (loop.py:1396-1440): pre-start unavailable/connection_lost triggers
				-- one reconcile_session(session, nil) + start_turn retry without banning.
				if
					not cur.providerStarted
					and not start_reconcile_used
					and (r_lower == "unavailable" or r_lower == "connection_lost")
				then
					start_reconcile_used = true
					host_call("publish_event", "harness.turn.unavailable", agent_id, actor_id, slot.slotPluginId or "", {
						sessionId = session_id,
						turnId = turn_id,
						attempt = 1,
						failureReason = r_lower,
						error = host_call("scrub_token", tostring(t.error or ""), session_token),
					})
					local rec = host_call("reconcile_session", agent_id, actor_id, slot.slotGen, session_id, "")
					if rec and rec.supported then
						if rec.status == "confirmed" then
							if rec.recoveredTurn then
								cur.terminal = {
									type = "turn_failed",
									sessionId = session_id,
									turnId = turn_id,
									error = "Unwritten turn unexpectedly recovered a stream",
									failureReason = "internal",
									reconcile = false,
								}
								break
							end
							if binding and rec.providerThreadId and rec.providerThreadId ~= "" then
								binding.providerThreadId = rec.providerThreadId
							end
							cur.finished = false
							cur.terminal = nil
							launch_start_turn()
						else
							cur.terminal = {
								type = "turn_failed",
								sessionId = session_id,
								turnId = turn_id,
								error = rec.error and rec.error ~= "" and rec.error or t.error,
								failureReason = rec.failureReason and rec.failureReason ~= "" and rec.failureReason or t.failureReason,
								reconcile = rec.reconcile == true,
							}
							break
						end
					elseif reused_session and t_reconcile and not reconcile_retried[slot.slotGen] then
						-- Fallback for harness plugins without the reconcile capability:
						-- close and reopen the dead reused session once without banning.
						fallback_reopen_same_slot = true
						break
					else
						break
					end
				-- 0.3 parity (loop.py:1458-1488): mid-turn failure with needs_reconciliation
				-- (and reason != "interrupted") reconciles with turnId to re-attach the live turn.
				elseif t_reconcile and r_lower ~= "interrupted" then
					cur.reconciling = true
					cur.reconciledTerminal = nil
					local rec = host_call("reconcile_session", agent_id, actor_id, slot.slotGen, session_id, turn_id)
					cur.reconciling = false
					if not rec or not rec.supported then
						break
					end
					if rec.status == "confirmed" and rec.recoveredTurn then
						if binding and rec.providerThreadId and rec.providerThreadId ~= "" then
							binding.providerThreadId = rec.providerThreadId
						end
						if cur.reconciledTerminal ~= nil then
							cur.terminal = cur.reconciledTerminal
							cur.reconciledTerminal = nil
							cur.finished = true
						else
							if turn_deadline_ms > 0 then
								local rem_ms = turn_deadline_ms - (host_call("now_ms") or 0)
								if rem_ms <= 0 then
									host_call("cancel_turn", attempt_id)
									cur.terminal = {
										type = "turn_failed",
										sessionId = session_id,
										turnId = turn_id,
										error = "turn execution timed out",
										failureReason = "timeout",
										reconcile = false,
									}
									cur.finished = true
									break
								end
								cur.terminal = nil
								cur.finished = false
								cur.running = true
								cur.providerStarted = true
								arm_turn_timeout(rem_ms)
							else
								cur.terminal = nil
								cur.finished = false
								cur.running = true
								cur.providerStarted = true
							end
						end
					else
						cur.reconciledTerminal = nil
						if rec.status == "failed" then
							cur.terminal = {
								type = "turn_failed",
								sessionId = session_id,
								turnId = turn_id,
								error = rec.error and rec.error ~= "" and rec.error or t.error,
								failureReason = rec.failureReason and rec.failureReason ~= "" and rec.failureReason or t.failureReason,
								reconcile = rec.reconcile == true,
							}
						end
						break
					end
				else
					break
				end
			end

			if turn_tid and turn_tid > 0 then
				host_send("timer_cancel", turn_tid)
			end

			host_call("end_turn_attempt", attempt_id, not start_returned)
		end

		if active == cur then
			active = nil
		end

		-- Propagate any newly steered participants across fallback attempts.
		for conv_id, it in pairs(cur.participants) do
			if not participants[conv_id] then
				participants[conv_id] = it
			end
		end

		local term = cur.terminal or { type = "turn_failed", failureReason = "execution" }
		local reason_lower = string.lower(tostring(term.failureReason or ""))

		-- Strict 0.3 terminal classification (loop.py:1175, 1530-1581):
		-- 1. stopped or turn_cancelled -> NEVER ban, NEVER report error; announce terminal once.
		--    (TurnFailed with failureReason == "interrupted" is a real failure and DOES ban/fallback/report!)
		if stopped or term.type == "turn_cancelled" then
			announce_terminal(cur.participants, {
				type = "turn_cancelled",
				sessionId = session_id,
				turnId = turn_id,
			})
			release_all_participants()
			return
		end

		-- 2. turn_completed -> clear any ban on this slot, announce terminal once, and return.
		if term.type == "turn_completed" then
			host_call("clear_harness_ban", agent_id, actor_id, slot.slotGen)
			announce_terminal(cur.participants, term)
			release_all_participants()
			return
		end

		-- 3. Real failure -> close broken session, ban slot, try fallback or announce terminal + report error.
		local err_msg = host_call("scrub_token", tostring(term.error or ""), session_token)
		if err_msg == "" then
			err_msg = tostring(term.failureReason or "")
		end
		local needs_reconcile = (term.reconcile == true)
		if not needs_reconcile and b then
			needs_reconcile = host_call("consume_reconcile", agent_id, slot.slotGen, b.sessionId) == true
		end
		local saved_thread = b and b.providerThreadId or ""
		if needs_reconcile or est_err ~= nil or fallback_reopen_same_slot then
			close_session()
		end

		if fallback_reopen_same_slot and not reconcile_retried[slot.slotGen] then
			reconcile_retried[slot.slotGen] = true
			pending_resume_thread = saved_thread
		else
			local cur_bound = binding and binding.slotGen or 0
			local alt = host_call("ban_harness", agent_id, actor_id, slot.slotGen, tostring(term.failureReason or ""), cur_bound, attempted)
			if alt and alt.slotGen and alt.slotGen > 0 then
				close_session()
				slot = alt
			else
				announce_terminal(cur.participants, {
					type = "turn_failed",
					sessionId = session_id,
					turnId = turn_id,
					error = err_msg,
					failureReason = reason_lower,
					reconcile = needs_reconcile,
				})
				local part_ids = collect_participant_ids(cur.participants)
				host_call("report_turn_error", agent_id, actor_id, part_ids, reason_lower, err_msg, needs_reconcile)
				release_all_participants()
				return
			end
		end
	end

	release_all_participants()
end

local function run_loop()
	while not stopped do
		if #pending == 0 then
			if binding then
				local idle_sec = idle_timeout_sec
				if stopped then
					break
				end
				if #pending > 0 then
					-- New work arrived while querying idle timeout; process immediately.
				elseif binding and idle_sec and idle_sec > 0 then
					local rem_ms = idle_remaining_ms
					if not rem_ms or rem_ms <= 0 then
						rem_ms = idle_sec * 1000
					end
					-- 0.3 parity (loop.py:1007-1037, F12): chunk idle wait by wheel.MaxDelay so
					-- legal idle timeouts larger than one wheel horizon never exit run_loop.
					local max_delay_ms = host_call("timer_max_delay_ms") or 0
					local wait_ms = rem_ms
					if max_delay_ms > 0 and wait_ms > max_delay_ms then
						wait_ms = max_delay_ms
					end
					idle_seq = idle_seq + 1
					local my_idle_seq = idle_seq
					idle_fired = false
					local tid = host_call("timer_create", wait_ms)
					if not tid or tid == 0 then
						break
					end
					if stopped or #pending > 0 or my_idle_seq ~= idle_seq then
						host_send("timer_cancel", tid)
					else
						idle_timer_id = tid
						spacenet.fork(function()
							local status = host_call("timer_wait", tid)
							if idle_timer_id == tid then
								idle_timer_id = nil
							end
							if status == "fired" and my_idle_seq == idle_seq then
								idle_fired = true
								wake_loop()
							end
						end)
						if not stopped and #pending == 0 and not idle_fired then
							loop_wait_co = coroutine.running()
							spacenet.wait()
							loop_wait_co = nil
						end
						local fired = idle_fired
						cancel_idle_timer()

						if stopped then
							break
						end
						if fired and #pending == 0 then
							local next_rem = rem_ms - wait_ms
							if next_rem > 0 then
								idle_remaining_ms = next_rem
							elseif has_background_job() then
								idle_remaining_ms = idle_sec * 1000
							else
								idle_remaining_ms = 0
								close_session()
							end
						end
					end
				elseif not stopped and #pending == 0 then
					loop_wait_co = coroutine.running()
					spacenet.wait()
					loop_wait_co = nil
				end
			elseif not stopped and #pending == 0 then
				loop_wait_co = coroutine.running()
				spacenet.wait()
				loop_wait_co = nil
			end
		else
			local batch = pending
			pending = {}
			mid_pending = {}
			in_turn = true

			working_since_ms = host_call("now_ms") or 0
			working_on = batch[1].workLabel or ""

			local ok, err = pcall(execute_turn, batch)
			if not ok then
				spacenet.error("bcn_agent_actor execute_turn error: " .. tostring(err))
			end

			cancel_debounce_timer()
			steer_pending_after = false
			in_turn = false

			if #mid_pending > 0 then
				if not stopped then
					local combined = {}
					for i = 1, #mid_pending do
						combined[#combined + 1] = mid_pending[i]
					end
					for i = 1, #pending do
						combined[#combined + 1] = pending[i]
					end
					pending = combined
				else
					release_item_list(mid_pending)
				end
				mid_pending = {}
			end

			local idle_sec = idle_timeout_sec
			working_since_ms = 0
			working_on = ""
			if idle_sec and idle_sec > 0 then
				idle_remaining_ms = idle_sec * 1000
			else
				idle_remaining_ms = 0
			end

			if binding and #pending == 0 and not stopped then
				if host_call("is_slot_stopping", agent_id, binding.slotGen) then
					close_session()
				end
			end
		end
	end

	cancel_idle_timer()
	cancel_debounce_timer()
	release_item_list(pending)
	pending = {}
	release_item_list(mid_pending)
	mid_pending = {}
	close_session()

	loop_exited = true
	for _, co in ipairs(stop_waiters) do
		spacenet.wakeup(co)
	end
	stop_waiters = {}
end

local CMD = {}

local function apply_actor_config(cfg)
	if type(cfg) ~= "table" then
		return
	end
	if type(cfg.idleTimeoutSec) == "number" then
		local prev = idle_timeout_sec
		idle_timeout_sec = cfg.idleTimeoutSec
		if prev ~= idle_timeout_sec then
			if idle_timeout_sec > 0 then
				idle_remaining_ms = idle_timeout_sec * 1000
			else
				idle_remaining_ms = 0
			end
			if loop_started and (not stopped) and (not in_turn) and binding then
				cancel_idle_timer()
				wake_loop()
			end
		end
	end
	if type(cfg.steerDebounceMs) == "number" and cfg.steerDebounceMs > 0 then
		steer_debounce_ms = cfg.steerDebounceMs
	end
	if type(cfg.turnTimeoutMs) == "number" then
		turn_timeout_ms = cfg.turnTimeoutMs
	end
end

function CMD.init(a_id, act_id, sc_id, cfg)
	agent_id = a_id or ""
	actor_id = act_id or ""
	scope_id = sc_id or ""
	apply_actor_config(cfg)
	if idle_timeout_sec and idle_timeout_sec > 0 then
		idle_remaining_ms = idle_timeout_sec * 1000
	end
	loop_started = true
	spacenet.fork(run_loop)
	return true
end

function CMD.update_config(cfg)
	apply_actor_config(cfg)
	return true
end

function CMD.enqueue(item)
	if stopped then
		return false
	end
	if in_turn then
		mid_pending[#mid_pending + 1] = item
		cancel_debounce_timer()
		local my_seq = debounce_seq
		spacenet.fork(function()
			arm_steer_debounce(my_seq)
		end)
	else
		pending[#pending + 1] = item
		cancel_idle_timer()
		wake_loop()
	end
	return true
end

function CMD.harness_event(ev)
	if not ev or not ev.type then
		return
	end
	local t = ev.type
	if t == "session_started" then
		if binding and ev.providerThreadId and ev.providerThreadId ~= "" then
			if (not ev.sessionId or ev.sessionId == "") or binding.sessionId == ev.sessionId then
				binding.providerThreadId = ev.providerThreadId
			end
		end
	elseif t == "turn_started" then
		if active and matches_active_turn(active, ev) and (not active.finished or active.reconciling) then
			active.running = true
			active.providerStarted = true
		end
	elseif t == "turn_completed" or t == "turn_failed" or t == "turn_cancelled" then
		if active and matches_active_turn(active, ev) then
			if active.reconciling then
				active.reconciledTerminal = ev
			elseif not active.finished then
				active.terminal = ev
				active.finished = true
				wake_turn()
			end
		end
	end
end

function CMD.matches_binding(slot_gen, session_id)
	return binding ~= nil and binding.slotGen == slot_gen and binding.sessionId == session_id
end

function CMD.expire_slot_binding(slot_gen, preserve_thread, expected_session_id)
	if binding and binding.slotGen == slot_gen then
		if expected_session_id and expected_session_id ~= "" and binding.sessionId ~= expected_session_id then
			return false
		end
		binding.expired = true
		if preserve_thread == true then
			binding.processDead = true
		else
			binding.processDead = false
			binding.providerThreadId = ""
		end
		return true
	end
	return false
end

function CMD.snapshot()
	return {
		boundSlotId = binding and binding.slotId or "",
		activeTurnId = active and active.turnId or "",
		workingSinceMs = active and working_since_ms or 0,
		workingOn = active and working_on or "",
		busy = (in_turn or active ~= nil or #pending > 0 or #mid_pending > 0),
	}
end

function CMD.is_agent_busy()
	if in_turn or active ~= nil or #pending > 0 or #mid_pending > 0 then
		return true
	end
	if binding ~= nil then
		local b = binding
		if has_background_job() then
			return true
		end
		-- 0.3 parity (registry.py:325-349, F03): re-check state/task/queue after async background check.
		if in_turn or active ~= nil or #pending > 0 or #mid_pending > 0 or binding ~= b then
			return true
		end
	end
	return false
end

function CMD.is_harness_busy(slot_gen)
	if active ~= nil and active.slotGen == slot_gen then
		return true
	end
	if binding ~= nil and binding.slotGen == slot_gen then
		if in_turn or #pending > 0 or #mid_pending > 0 then
			return true
		end
		local b = binding
		if has_background_job() then
			return true
		end
		-- 0.3 parity (registry.py:326-349, F03): re-check after yielding and close idle session on expiring runtime.
		if binding ~= b or in_turn or active ~= nil or #pending > 0 or #mid_pending > 0 then
			return true
		end
		close_session()
		return false
	end
	return false
end

local function item_matches_channel(it, channel_id, channel_gen)
	if not it then
		return false
	end
	if it.channelGen and it.channelGen > 0 then
		return it.channelGen == channel_gen
	end
	return it.channelId == channel_id
end

function CMD.is_channel_busy(channel_id, channel_gen)
	if active and active.participants then
		for _, it in pairs(active.participants) do
			if item_matches_channel(it, channel_id, channel_gen) then
				return true
			end
		end
	end
	for i = 1, #pending do
		if item_matches_channel(pending[i], channel_id, channel_gen) then
			return true
		end
	end
	for i = 1, #mid_pending do
		if item_matches_channel(mid_pending[i], channel_id, channel_gen) then
			return true
		end
	end
	-- 0.3 parity (registry.py:301, F03): replacing a channel waits for the agent to be idle including background jobs.
	return CMD.is_agent_busy()
end

function CMD.stop()
	if not stopped then
		stopped = true
		cancel_idle_timer()
		cancel_debounce_timer()
		wake_loop()
		wake_turn()
	end
	if loop_started and not loop_exited then
		stop_waiters[#stop_waiters + 1] = coroutine.running()
		spacenet.wait()
	end
	-- Exit asynchronously right after sending reply so spacenet.call returns cleanly.
	spacenet.fork(function()
		spacenet.exit()
	end)
	return true
end

spacenet.start(function()
	spacenet.dispatch("lua", function(session, _source, cmd, ...)
		local f = CMD[cmd]
		if not f then
			if session ~= 0 then
				error("bcn_agent_actor: unknown command " .. tostring(cmd))
			end
			return
		end
		if session ~= 0 then
			spacenet.ret(spacenet.pack(f(...)))
		else
			f(...)
		end
	end)
	spacenet.send(".bcn_supervisor", "lua", "actor_ready", spawn_id, spacenet.self())
end)
