-- One agent's reminder commands (schedule, list, snooze, update, cancel) and due-batch
-- materialization.
local bcn = require "bcn"
local core = require "bcn.reminder.core"
local scope_mod = require "agent.scope"

local reminders = {}

local function thread_queue(scope, thread, sk)
	return bcn.queue(scope_mod.scoped(sk or scope_mod.key(scope), thread))
end

local Reminders = {}
Reminders.__index = Reminders

function reminders.new(agent, msg_db, rem_db, channels, msg_service)
	return setmetatable({
		agent = agent,
		actor = bcn.actor.agent(agent.id),
		msg_db = msg_db,
		rem_db = rem_db,
		channels = channels,
		msg_service = msg_service,
		accepting = true,
		in_flight = 0,
		drain_waiters = {},
	}, Reminders)
end

local function fail(code, message, opts)
	bcn.error(code, message, opts)
end

local function is_non_empty_string(v)
	return type(v) == "string" and #v > 0
end

local function strict_positive_int(v)
	if type(v) ~= "number" or v ~= v or v == math.huge or v == -math.huge or v ~= math.floor(v) then
		return nil
	end
	local n = math.tointeger(v)
	if n == nil or n <= 0 then
		return nil
	end
	return n
end

local function copy_table(t)
	local out = {}
	if t ~= nil then
		for k, v in pairs(t) do
			out[k] = v
		end
	end
	return out
end

local function compare_wake(a, b)
	if a.thread_id ~= b.thread_id then
		return a.thread_id < b.thread_id
	end
	return (a.seq or 0) < (b.seq or 0)
end

local function serialize_reminder(r)
	return {
		reminder_id = r.reminder_id,
		owner_thread_id = r.owner_thread_id,
		anchor_message_id = r.anchor_message_id,
		title = r.title,
		state = r.state,
		next_fire_at_ms = r.next_fire_at_ms,
		repeat_rule = r.repeat_rule,
		timezone = r.timezone,
		revision = r.revision,
		last_occurrence_no = r.last_occurrence_no,
		created_at_ms = r.created_at_ms,
		updated_at_ms = r.updated_at_ms,
		last_fired_at_ms = r.last_fired_at_ms,
		canceled_at_ms = r.canceled_at_ms,
	}
end

local function reminder_payload(r)
	return { ok = true, result = { reminder = serialize_reminder(r) } }
end

function Reminders:stop()
	self.accepting = false
	local co = coroutine.running()
	while self.in_flight > 0 do
		self.drain_waiters[#self.drain_waiters + 1] = co
		bcn.wait(co)
	end
end

function Reminders:report_frontier(scope)
	pcall(bcn.send, ".reminder", "report", self.agent.id, scope)
end

function Reminders:append_audit(event_name, state, reminder, anchor, extra_meta, error_kind, error_message, message_id)
	local null = bcn.json.null
	local corr = {
		thread_id = reminder.owner_thread_id,
	}
	if anchor ~= nil then
		corr.channel = anchor.channel
		corr.channel_session_id = anchor.channel_session_id
	end
	local meta = {
		reminder_id = reminder.reminder_id,
		title = reminder.title,
		state = reminder.state,
		next_fire_at_ms = reminder.next_fire_at_ms ~= nil and reminder.next_fire_at_ms or null,
		repeat_rule = reminder.repeat_rule ~= nil and reminder.repeat_rule or null,
		timezone = reminder.timezone,
		revision = reminder.revision,
		last_fired_at_ms = reminder.last_fired_at_ms ~= nil and reminder.last_fired_at_ms or null,
		anchor_message_id = reminder.anchor_message_id,
		target = (anchor ~= nil and anchor.target ~= nil) and anchor.target or null,
		target_kind = (anchor ~= nil and anchor.target_kind ~= nil) and anchor.target_kind or null,
		target_name = (anchor ~= nil and type(anchor.target_presentation) == "table" and anchor.target_presentation.display_name ~= nil)
			and anchor.target_presentation.display_name or null,
	}
	if extra_meta ~= nil then
		for k, v in pairs(extra_meta) do
			meta[k] = v
		end
	end
	self.channels:publish(event_name, state, corr, meta, error_kind, error_message, message_id)
end

function Reminders:threads_in_reach(scope, actor)
	if bcn.actor.is_thread(actor) then
		return { actor }
	end
	return self.msg_db(scope, "thread_ids", nil)
end

function Reminders:anchor_of(scope, reminder)
	return self.msg_db(scope, "resolve_message", bcn.actor.thread(reminder.owner_thread_id), reminder.anchor_message_id, "inbound", false)
end

function Reminders:resolve_anchor(scope, actor, message_id)
	for _, thread in ipairs(self:threads_in_reach(scope, actor)) do
		local ok, anchor = pcall(self.msg_db, scope, "resolve_message", thread, message_id, "inbound", false)
		if not ok then
			if type(anchor) == "table" and anchor.code == "REMINDER_ID_INVALID" then
				fail("REMINDER_ANCHOR_NOT_FOUND", anchor.message)
			end
			error(anchor, 0)
		end
		if anchor ~= nil then
			return thread, anchor
		end
	end
	fail("REMINDER_ANCHOR_NOT_FOUND", "Reminder anchor was not found in reach: " .. message_id)
end

function Reminders:resolve_reminder(scope, actor, reminder_id)
	for _, thread in ipairs(self:threads_in_reach(scope, actor)) do
		local ok, r = pcall(self.rem_db, scope, "get", self.actor, thread, reminder_id)
		if not ok then
			if type(r) == "table" and r.code == "REMINDER_ID_INVALID" then
				fail("REMINDER_NOT_FOUND", r.message)
			end
			error(r, 0)
		end
		if r ~= nil then
			return thread, r
		end
	end
	fail("REMINDER_NOT_FOUND", "Reminder was not found in reach: " .. reminder_id)
end

function Reminders:held_reminder(scope, owner_thread, reminder_id)
	local r = self.rem_db(scope, "get", self.actor, owner_thread, reminder_id)
	if r == nil then
		fail("REMINDER_NOT_FOUND", "Reminder was not found in reach: " .. reminder_id)
	end
	return r
end

local valid_statuses = { scheduled = true, fired = true, canceled = true }

local function parse_listed_statuses(all_flag, status_text)
	if all_flag and status_text ~= nil then
		fail("INVALID_COMMAND", "--all and --status cannot be used together")
	end
	if all_flag then
		return { "canceled", "fired", "scheduled" }
	end
	if status_text == nil then
		return { "fired", "scheduled" }
	end
	local seen, out = {}, {}
	local pos, len = 1, #status_text
	while pos <= len + 1 do
		local comma = string.find(status_text, ",", pos, true)
		local stop = comma and (comma - 1) or len
		local trimmed = bcn.text.trim(string.sub(status_text, pos, stop))
		if trimmed ~= "" then
			if not valid_statuses[trimmed] then
				fail("INVALID_COMMAND", "invalid Reminder status list: " .. status_text)
			end
			if not seen[trimmed] then
				seen[trimmed] = true
				out[#out + 1] = trimmed
			end
		end
		if not comma then
			break
		end
		pos = comma + 1
	end
	if #out == 0 then
		fail("INVALID_COMMAND", "--status must contain at least one Reminder status")
	end
	if #out > 1 then
		table.sort(out)
	end
	return out
end

function Reminders:handle_schedule(scope, actor, req, sk)
	if req.delay_seconds ~= nil and req.fire_at ~= nil then
		fail("REMINDER_TIME_CONFLICT", "--delay-seconds and --fire-at are mutually exclusive.")
	end
	if req.delay_seconds == nil and req.fire_at == nil and req.repeat_rule == nil then
		fail("REMINDER_TIME_REQUIRED", "A Reminder requires --delay-seconds, --fire-at, or --repeat.")
	end
	local title_ok, title_err = core.validate_title(req.title)
	if not title_ok then
		fail("REMINDER_TITLE_REQUIRED", title_err)
	end
	local canonical_msg_id, id_err = core.canonical_id(req.message_id)
	if canonical_msg_id == nil then
		fail("REMINDER_ANCHOR_NOT_FOUND", id_err)
	end
	local sched, sched_err, sched_code = core.resolve_schedule(bcn.now(), req.delay_seconds, req.fire_at, req.repeat_rule, req.timezone)
	if sched == nil then
		fail(sched_code or "REMINDER_TIME_REQUIRED", sched_err)
	end
	local owner_thread, anchor = self:resolve_anchor(scope, actor, canonical_msg_id)
	local saved = thread_queue(scope, owner_thread, sk)(function()
		local created_ms = bcn.now()
		return self.rem_db(scope, "save_new", self.actor, {
			reminder_id = "pending",
			owner_thread_id = bcn.actor.id(owner_thread),
			anchor_message_id = anchor.message_id,
			title = req.title,
			state = "scheduled",
			next_fire_at_ms = sched.next_fire_at_ms,
			repeat_rule = sched.repeat_rule,
			timezone = sched.timezone,
			revision = 1,
			last_occurrence_no = 0,
			created_at_ms = created_ms,
			updated_at_ms = created_ms,
		})
	end)
	self:report_frontier(scope)
	self:append_audit("reminder.scheduled", "completed", saved, anchor)
	return reminder_payload(saved)
end

function Reminders:handle_list(scope, actor, req)
	local statuses = parse_listed_statuses(req.all, req.status)
	local listed = {}
	for _, thread in ipairs(self:threads_in_reach(scope, actor)) do
		local items = self.rem_db(scope, "list", self.actor, thread, statuses)
		if items ~= nil then
			for _, r in ipairs(items) do
				listed[#listed + 1] = serialize_reminder(r)
			end
		end
	end
	return { ok = true, result = { reminders = bcn.json.array(listed) } }
end

function Reminders:handle_snooze(scope, actor, req, sk)
	local canonical_id, id_err = core.canonical_id(req.reminder_id)
	if canonical_id == nil then
		fail("REMINDER_NOT_FOUND", id_err)
	end
	local dur, dur_err, dur_code = core.parse_duration(req.by)
	if dur == nil then
		fail(dur_code or "INVALID_COMMAND", dur_err)
	end
	local owner_thread = self:resolve_reminder(scope, actor, canonical_id)
	local updated, anchor = thread_queue(scope, owner_thread, sk)(function()
		local current = self:held_reminder(scope, owner_thread, canonical_id)
		local now_ms = bcn.now()
		if now_ms < current.updated_at_ms then
			fail("REMINDER_NOT_SCHEDULED", "reminder transition time cannot move backwards", {
				next_action = "Create a new Reminder if this Reminder is no longer reusable.",
			})
		end
		if current.state == "canceled" then
			fail("REMINDER_NOT_SCHEDULED", "a canceled reminder cannot be snoozed", {
				next_action = "Create a new Reminder if this Reminder is no longer reusable.",
			})
		end
		local base_ms = current.state == "scheduled" and current.next_fire_at_ms or now_ms
		if base_ms == nil then
			fail("REMINDER_NOT_SCHEDULED", "a scheduled reminder has no next fire time", {
				next_action = "Create a new Reminder if this Reminder is no longer reusable.",
			})
		end
		if base_ms > math.maxinteger - dur.milliseconds then
			fail("INVALID_COMMAND", "reminder fire time overflows timestamp range")
		end
		local next_state = copy_table(current)
		next_state.state = "scheduled"
		next_state.next_fire_at_ms = base_ms + dur.milliseconds
		next_state.revision = current.revision + 1
		next_state.updated_at_ms = now_ms
		next_state.canceled_at_ms = nil
		-- gather audit context before committing transition
		local anc = self:anchor_of(scope, current)
		local saved = self.rem_db(scope, "save_transition", self.actor, current.revision, next_state)
		return saved, anc
	end)
	self:report_frontier(scope)
	self:append_audit("reminder.snoozed", "completed", updated, anchor)
	return reminder_payload(updated)
end

function Reminders:handle_update(scope, actor, req, sk)
	local canonical_id, id_err = core.canonical_id(req.reminder_id)
	if canonical_id == nil then
		fail("REMINDER_NOT_FOUND", id_err)
	end
	local provided = 0
	if req.fire_at ~= nil then provided = provided + 1 end
	if req.in_duration ~= nil then provided = provided + 1 end
	if req.cadence ~= nil then provided = provided + 1 end
	if req.title ~= nil then provided = provided + 1 end
	if provided ~= 1 then
		fail("REMINDER_UPDATE_FAILED", "exactly one reminder update option must be provided")
	end
	local next_fire_at_ms, in_dur_ms, repeat_rule, new_title
	if req.fire_at ~= nil then
		local ms, err = core.parse_fire_at(req.fire_at)
		if ms == nil then
			fail("REMINDER_UPDATE_FAILED", err)
		end
		if ms <= bcn.now() then
			fail("REMINDER_UPDATE_FAILED", "next_fire_at_ms must be in the future")
		end
		next_fire_at_ms = ms
	elseif req.in_duration ~= nil then
		local dur, err = core.parse_duration(req.in_duration)
		if dur == nil then
			fail("REMINDER_UPDATE_FAILED", err)
		end
		in_dur_ms = dur.milliseconds
	elseif req.cadence ~= nil then
		local rec, err = core.parse_repeat_rule(req.cadence)
		if rec == nil then
			fail("REMINDER_REPEAT_INVALID", err)
		end
		repeat_rule = rec.canonical
	elseif req.title ~= nil then
		local ok, err = core.validate_title(req.title)
		if not ok then
			fail("REMINDER_UPDATE_FAILED", err)
		end
		new_title = req.title
	end
	local owner_thread = self:resolve_reminder(scope, actor, canonical_id)
	local updated, anchor = thread_queue(scope, owner_thread, sk)(function()
		local current = self:held_reminder(scope, owner_thread, canonical_id)
		local now_ms = bcn.now()
		if current.state ~= "scheduled" then
			local next_action = current.state == "fired"
				and "Run `bcc reminder snooze` first, or create a new Reminder."
				or "Create a new Reminder if follow-up is still needed."
			fail("REMINDER_UPDATE_FAILED",
				"Only a scheduled Reminder can be updated; current state is " .. current.state .. ".",
				{ next_action = next_action })
		end
		if now_ms < current.updated_at_ms then
			fail("REMINDER_UPDATE_FAILED", "reminder transition time cannot move backwards")
		end
		local target_fire_at_ms = next_fire_at_ms
		if in_dur_ms ~= nil then
			if now_ms > math.maxinteger - in_dur_ms then
				fail("REMINDER_UPDATE_FAILED", "reminder fire time overflows timestamp range")
			end
			target_fire_at_ms = now_ms + in_dur_ms
		end
		local next_state = copy_table(current)
		if new_title ~= nil then
			next_state.title = new_title
		elseif target_fire_at_ms ~= nil then
			if target_fire_at_ms <= now_ms then
				fail("REMINDER_UPDATE_FAILED", "next_fire_at_ms must be in the future")
			end
			next_state.next_fire_at_ms = target_fire_at_ms
		elseif repeat_rule ~= nil then
			next_state.repeat_rule = repeat_rule
		end
		next_state.revision = current.revision + 1
		next_state.updated_at_ms = now_ms
		local anc = self:anchor_of(scope, current)
		local saved = self.rem_db(scope, "save_transition", self.actor, current.revision, next_state)
		return saved, anc
	end)
	self:report_frontier(scope)
	self:append_audit("reminder.updated", "completed", updated, anchor)
	return reminder_payload(updated)
end

function Reminders:handle_cancel(scope, actor, req, sk)
	local canonical_id, id_err = core.canonical_id(req.reminder_id)
	if canonical_id == nil then
		fail("REMINDER_NOT_FOUND", id_err)
	end
	local owner_thread = self:resolve_reminder(scope, actor, canonical_id)
	local updated, anchor = thread_queue(scope, owner_thread, sk)(function()
		local current = self:held_reminder(scope, owner_thread, canonical_id)
		local now_ms = bcn.now()
		if current.state ~= "scheduled" then
			fail("REMINDER_NOT_SCHEDULED",
				"Only a scheduled Reminder can be canceled; current state is " .. current.state .. ".")
		end
		if now_ms < current.updated_at_ms then
			fail("REMINDER_NOT_SCHEDULED", "reminder transition time cannot move backwards")
		end
		local next_state = copy_table(current)
		next_state.state = "canceled"
		next_state.next_fire_at_ms = nil
		next_state.revision = current.revision + 1
		next_state.updated_at_ms = now_ms
		next_state.canceled_at_ms = now_ms
		local anc = self:anchor_of(scope, current)
		local saved = self.rem_db(scope, "save_transition", self.actor, current.revision, next_state)
		return saved, anc
	end)
	self:report_frontier(scope)
	self:append_audit("reminder.canceled", "completed", updated, anchor)
	return reminder_payload(updated)
end

function Reminders:cancel_unusable(scope, current, reason, at_ms)
	local cancel_ms = at_ms or bcn.now()
	if cancel_ms < current.updated_at_ms then
		cancel_ms = current.updated_at_ms
	end
	local canceled = copy_table(current)
	canceled.state = "canceled"
	canceled.next_fire_at_ms = nil
	canceled.revision = current.revision + 1
	canceled.updated_at_ms = cancel_ms
	canceled.canceled_at_ms = cancel_ms
	local retired = self.rem_db(scope, "save_transition", self.actor, current.revision, canceled, true)
	if retired == nil then
		return
	end
	self:append_audit("reminder.canceled", "failed", retired, nil, nil, "internal", reason, nil)
	bcn.log.error("%s; reminder canceled (agent=%s thread=%s reminder=%s anchor=%s)",
		reason, self.agent.id, current.owner_thread_id, current.reminder_id, current.anchor_message_id)
end

local DUE_BATCH_SIZE <const> = 100

-- handle_due materializes one batch of due reminder snapshots for this agent under scope,
-- serialized per owning thread queue, then publishes wakes in (thread_id, seq) order.
function Reminders:handle_due(snapshots, scope)
	if not self.accepting then
		return 0
	end
	self.in_flight = self.in_flight + 1
	local ok, result = pcall(self.handle_due_inner, self, snapshots, scope)
	self.in_flight = self.in_flight - 1
	if self.in_flight == 0 and #self.drain_waiters > 0 then
		local waiters = self.drain_waiters
		self.drain_waiters = {}
		for _, token in ipairs(waiters) do
			bcn.wakeup(token)
		end
	end
	if ok then
		return result
	end
	error(result, 0)
end

-- deliver_due queries and materializes all currently due reminders for this agent under scope.
-- Returns (true, total) on success or (false, code, message) so structured error codes cross
-- the SpaceNet actor boundary to .supervisor intact.
function Reminders:deliver_due(scope)
	local total = 0
	while true do
		if not self.accepting then
			return false, "AGENT_NOT_AVAILABLE", "Agent is not available"
		end
		local ok, due = pcall(self.rem_db, scope, "list_due", bcn.now(), DUE_BATCH_SIZE, nil, self.actor)
		if not ok then
			if not self.accepting then
				return false, "AGENT_NOT_AVAILABLE", "Agent is not available"
			end
			if type(due) == "table" and type(due.code) == "string" and due.code ~= "" then
				return false, due.code, tostring(due.message or due)
			end
			return false, nil, tostring(due)
		end
		if type(due) ~= "table" or #due == 0 then
			break
		end
		if not self.accepting then
			return false, "AGENT_NOT_AVAILABLE", "Agent is not available"
		end
		local h_ok, advanced = pcall(self.handle_due, self, due, scope)
		if not h_ok then
			if not self.accepting then
				return false, "AGENT_NOT_AVAILABLE", "Agent is not available"
			end
			if type(advanced) == "table" and type(advanced.code) == "string" and advanced.code ~= "" then
				return false, advanced.code, tostring(advanced.message or advanced)
			end
			return false, nil, tostring(advanced)
		end
		total = total + advanced
		if advanced <= 0 or #due < DUE_BATCH_SIZE then
			break
		end
	end
	if total > 0 then
		self:report_frontier(scope)
	end
	return true, total
end

local function fire_due_item(self, scope, thread, snap, to_wake)
	local current = self.rem_db(scope, "get", self.actor, thread, snap.reminder_id, false)
	if current == nil then
		return 1
	end
	if current.state ~= "scheduled"
		or current.revision ~= snap.revision
		or current.next_fire_at_ms ~= snap.next_fire_at_ms then
		return 1
	end
	local scheduled_for_ms = current.next_fire_at_ms
	if scheduled_for_ms == nil then
		return 1
	end
	local fired_at_ms = bcn.now()
	if fired_at_ms < scheduled_for_ms or fired_at_ms < current.updated_at_ms then
		return 0
	end
	local next_fire_at_ms = nil
	if current.repeat_rule ~= nil then
		local next_ms = core.next_recurrence_ms(scheduled_for_ms, current.repeat_rule, current.timezone)
		if next_ms == nil then
			self:cancel_unusable(scope, current, "reminder recurrence is invalid", fired_at_ms)
			return 1
		end
		next_fire_at_ms = next_ms
	end
	local anchor = self.msg_db(scope, "resolve_message", thread, current.anchor_message_id, "inbound", false)
	if anchor == nil then
		self:cancel_unusable(scope, current, "reminder anchor is missing", fired_at_ms)
		return 1
	end
	local fired = copy_table(current)
	fired.state = current.repeat_rule ~= nil and "scheduled" or "fired"
	fired.next_fire_at_ms = next_fire_at_ms
	fired.revision = current.revision + 1
	fired.last_occurrence_no = current.last_occurrence_no + 1
	fired.updated_at_ms = fired_at_ms
	fired.last_fired_at_ms = fired_at_ms
	local body, body_err = core.render_fire_body(
		fired.reminder_id, fired.title, fired.repeat_rule, anchor.target, next_fire_at_ms)
	if body == nil then
		self:cancel_unusable(scope, current, "reminder body could not be rendered: " .. tostring(body_err), fired_at_ms)
		return 1
	end
	local system_message = {
		direction = "inbound",
		seq = 0,
		message_id = bcn.uuid.v7(),
		thread_id = current.owner_thread_id,
		channel_session_id = anchor.channel_session_id,
		channel = anchor.channel,
		provider_thread_id = anchor.provider_thread_id,
		received_at_ms = fired_at_ms,
		sender = { name = "system" },
		message_type = "text",
		target = anchor.target,
		target_kind = anchor.target_kind,
		body = body,
		mentions_agent = false,
		notifies_runtime = true,
		metadata = {
			sender_kind = "system",
			system_message_kind = "reminder",
			reminder_id = current.reminder_id,
		},
	}
	local materialized = self.rem_db(scope, "materialize_message", current.revision, self.actor, fired, system_message)
	if materialized == nil then
		return 1
	end
	self:append_audit("reminder.fired", "completed", fired, anchor,
		{ scheduled_for_ms = scheduled_for_ms }, nil, nil, materialized.message_id)
	to_wake[#to_wake + 1] = materialized
	return 1
end

local function wake_due_message(channels, message, scope, sk)
	return channels.wake(message, nil, nil, scope, sk)
end

function Reminders:handle_due_inner(snapshots, scope)
	local sk
	scope, sk = self.channels:intern_scope(scope)
	local to_wake = {}
	local advanced = 0
	if snapshots ~= nil then
		for _, item in ipairs(snapshots) do
			local snap = item.reminder
			if type(snap) == "table" and type(snap.owner_thread_id) == "string" then
				local thread = bcn.actor.thread(snap.owner_thread_id)
				self.channels:remember_scope(thread, scope, sk)
				local ok, delta = pcall(thread_queue(scope, thread, sk), fire_due_item, self, scope, thread, snap, to_wake)
				if ok then
					advanced = advanced + delta
				else
					bcn.log.error("reminder fire failed (agent=%s reminder=%s): %s",
						self.agent.id, tostring(snap.reminder_id), tostring(delta))
				end
			end
		end
	end
	if #to_wake > 1 then
		table.sort(to_wake, compare_wake)
	end
	for _, message in ipairs(to_wake) do
		local q = self.channels:ingress_queue(sk, message.thread_id)
		local ok, err = pcall(q, wake_due_message, self.channels, message, scope, sk)
		if not ok then
			bcn.log.error("reminder wake publish failed (agent=%s thread=%s): %s",
				self.agent.id, tostring(message.thread_id), tostring(err))
		end
	end
	return advanced
end

local function parse_request_fields(command, raw)
	if not is_non_empty_string(raw.actor_id) then
		fail("SESSION_REQUIRED", "actor_id must be a non-empty string")
	end
	if command == "schedule" then
		if not is_non_empty_string(raw.title) then
			fail("REMINDER_TITLE_REQUIRED", "Reminder title must be a non-empty string.")
		end
		if not is_non_empty_string(raw.message_id) then
			fail("REMINDER_ANCHOR_REQUIRED", "Reminder --message-id is required.")
		end
		local delay_seconds = nil
		if raw.delay_seconds ~= nil then
			delay_seconds = strict_positive_int(raw.delay_seconds)
			if delay_seconds == nil then
				fail("REMINDER_TIME_REQUIRED", "--delay-seconds must be a positive integer.")
			end
		end
		if raw.fire_at ~= nil and not is_non_empty_string(raw.fire_at) then
			fail("REMINDER_TIME_REQUIRED", "--fire-at must be a non-empty ISO-8601 timestamp.")
		end
		if raw.repeat_rule ~= nil and not is_non_empty_string(raw.repeat_rule) then
			fail("REMINDER_REPEAT_INVALID", "--repeat must be a non-empty recurrence rule.")
		end
		if raw.timezone ~= nil and not is_non_empty_string(raw.timezone) then
			fail("REMINDER_TIMEZONE_INVALID", "--tz must be a non-empty IANA timezone.")
		end
		return {
			actor_id = raw.actor_id,
			title = raw.title,
			message_id = raw.message_id,
			delay_seconds = delay_seconds,
			fire_at = raw.fire_at,
			repeat_rule = raw.repeat_rule,
			timezone = raw.timezone,
		}
	elseif command == "list" then
		local all_flag = false
		if raw.all ~= nil then
			if type(raw.all) ~= "boolean" then
				fail("INVALID_COMMAND", "reminder list all flag must be boolean")
			end
			all_flag = raw.all
		end
		if raw.status ~= nil and not is_non_empty_string(raw.status) then
			fail("INVALID_COMMAND", "--status must be a non-empty comma-separated status list")
		end
		return {
			actor_id = raw.actor_id,
			all = all_flag,
			status = raw.status,
		}
	elseif command == "snooze" then
		if not is_non_empty_string(raw.reminder_id) then
			fail("REMINDER_NOT_FOUND", "Reminder --id is required.")
		end
		if not is_non_empty_string(raw.by) then
			fail("INVALID_COMMAND", "Reminder snooze requires --by <duration>.")
		end
		return {
			actor_id = raw.actor_id,
			reminder_id = raw.reminder_id,
			by = raw.by,
		}
	elseif command == "update" then
		if not is_non_empty_string(raw.reminder_id) then
			fail("REMINDER_NOT_FOUND", "Reminder --id is required.")
		end
		if raw.fire_at ~= nil and not is_non_empty_string(raw.fire_at) then
			fail("REMINDER_UPDATE_FAILED", "Reminder update fire_at must be non-empty text.")
		end
		local in_duration = raw["in"]
		if in_duration ~= nil and not is_non_empty_string(in_duration) then
			fail("REMINDER_UPDATE_FAILED", "Reminder update in must be non-empty text.")
		end
		if raw.cadence ~= nil and not is_non_empty_string(raw.cadence) then
			fail("REMINDER_UPDATE_FAILED", "Reminder update cadence must be non-empty text.")
		end
		if raw.title ~= nil and not is_non_empty_string(raw.title) then
			fail("REMINDER_UPDATE_FAILED", "Reminder update title must be non-empty text.")
		end
		return {
			actor_id = raw.actor_id,
			reminder_id = raw.reminder_id,
			fire_at = raw.fire_at,
			in_duration = in_duration,
			cadence = raw.cadence,
			title = raw.title,
		}
	elseif command == "cancel" then
		if not is_non_empty_string(raw.reminder_id) then
			fail("REMINDER_NOT_FOUND", "Reminder --id is required.")
		end
		return {
			actor_id = raw.actor_id,
			reminder_id = raw.reminder_id,
		}
	end
	fail("UNKNOWN_COMMAND", "unsupported reminder command: " .. tostring(command))
end

local supported_commands = {
	schedule = true,
	list = true,
	snooze = true,
	update = true,
	cancel = true,
}

local function error_response(err)
	if type(err) == "table" and err.code ~= nil then
		local resp = { ok = false, code = err.code, error = err.message }
		if err.draft_saved then
			resp.draft_saved = true
		end
		if err.next_action ~= nil then
			resp.next_action = err.next_action
		end
		return resp
	end
	return { ok = false, code = "COMMAND_FAILED", error = tostring(err) }
end

function Reminders:dispatch_inner(raw)
	if type(raw) ~= "table" or raw.kind ~= "command" then
		fail("INVALID_COMMAND", "request kind is not supported")
	end
	if not is_non_empty_string(raw.resource) then
		fail("RESOURCE_REQUIRED", "resource must be a non-empty string")
	end
	if not is_non_empty_string(raw.command) then
		fail("COMMAND_REQUIRED", "command must be a non-empty string")
	end
	if raw.resource ~= "reminder" then
		fail("UNKNOWN_RESOURCE", "unsupported command resource: " .. raw.resource)
	end
	if not supported_commands[raw.command] then
		fail("UNKNOWN_COMMAND", "unsupported reminder command: " .. raw.command)
	end
	local req = parse_request_fields(raw.command, raw)
	local actor = self.msg_service:resolve_actor(req.actor_id)
	local session = self.msg_service:validate_binding(actor, raw)
	local scope, sk = session.scope, session.scope_key

	if raw.command == "schedule" then
		return self:handle_schedule(scope, actor, req, sk)
	elseif raw.command == "list" then
		return self:handle_list(scope, actor, req)
	elseif raw.command == "snooze" then
		return self:handle_snooze(scope, actor, req, sk)
	elseif raw.command == "update" then
		return self:handle_update(scope, actor, req, sk)
	elseif raw.command == "cancel" then
		return self:handle_cancel(scope, actor, req, sk)
	end
	fail("UNKNOWN_COMMAND", "unsupported reminder command: " .. raw.command)
end

function Reminders:dispatch(raw)
	if not self.accepting then
		return { ok = false, code = "SERVICE_NOT_READY", error = "command service is not accepting requests" }
	end
	self.in_flight = self.in_flight + 1
	local ok, result = pcall(self.dispatch_inner, self, raw)
	self.in_flight = self.in_flight - 1
	if self.in_flight == 0 and #self.drain_waiters > 0 then
		local waiters = self.drain_waiters
		self.drain_waiters = {}
		for _, token in ipairs(waiters) do
			bcn.wakeup(token)
		end
	end
	if ok then
		return result
	end
	return error_response(result)
end

return reminders
