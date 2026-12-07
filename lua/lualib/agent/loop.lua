-- One agent's ActorLoop coordinator: per-actor queues, runtime session lifecycle,
-- turn execution & event forwarding, mid-turn quiet-period steering, approval routing,
-- session reconciliation, runtime failover/banning, idle timeout with background-job
-- deferral, and error feedback.
local bcn = require "bcn"
local core = require "bcn.agent.core"
local scope_mod = require "agent.scope"

local loop_mod = {}
local EMPTY = {}
local db_enabled = bcn.getenv("bcn_db") == "on"

local APPROVAL_SCOPE_ORDER = { "once", "session", "always" }
local STEER_QUIET_MS <const> = 3000
local RUNTIME_BAN_MS <const> = 3600000
local DEFAULT_TIMEOUT_MS <const> = 600000
local RECONCILE_TIMEOUT_MS <const> = 60000
local SHUTDOWN_STOP_TIMEOUT_MS <const> = 5000
local RECOVER_RETRY_MS <const> = 500
local RECOVER_MAX_BACKOFF_MS <const> = 30000
local ERROR_SEND_POLICY = { timeout = DEFAULT_TIMEOUT_MS, max_attempts = 3, initial_backoff = 250, maximum_backoff = 4000 }

local function copy_shallow(t)
	local out = {}
	if t ~= nil then
		for k, v in pairs(t) do
			out[k] = v
		end
	end
	return out
end

local function redact_literal(text, secret)
	if type(text) ~= "string" or type(secret) ~= "string" or secret == "" then
		return text
	end
	return bcn.text.replace(text, secret, "<redacted>")
end

local function redact_failure(failure, secret)
	if type(failure) ~= "table" or type(secret) ~= "string" or secret == "" then
		return failure
	end
	local msg = failure.message
	local new_msg = type(msg) == "string" and redact_literal(msg, secret) or msg
	local code = failure.code
	local new_code = type(code) == "string" and redact_literal(code, secret) or code
	if new_msg == msg and new_code == code then
		return failure
	end
	local out = copy_shallow(failure)
	out.message = new_msg
	out.code = new_code
	return out
end

local function scope_allowed(allowed, scope)
	if type(allowed) ~= "table" then
		return false
	end
	for _, s in ipairs(allowed) do
		if s == scope then
			return true
		end
	end
	return false
end

local function approval_key(session_id, turn_id)
	return tostring(session_id) .. "\0" .. tostring(turn_id)
end

local function channel_target_for(anchor)
	return {
		kind = anchor.target_kind,
		thread_id = anchor.provider_thread_id or "",
		reply_to_message_id = anchor.provider_message_id,
	}
end

-- FIFO ring queue with guarded timer-wheel wait and optional push notification.
local Queue = {}
Queue.__index = Queue

local function new_queue()
	return setmetatable({
		head = 1,
		tail = 0,
		closed = false,
		wait_co = nil,
		notify = nil,
	}, Queue)
end

function Queue:empty()
	return self.head > self.tail
end

function Queue:push(item)
	local tail = self.tail + 1
	self.tail = tail
	self[tail] = item
	local co = self.wait_co
	if co ~= nil then
		self.wait_co = nil
		bcn.wakeup(co)
	end
	if self.notify ~= nil then
		self.notify()
	end
end

function Queue:pop()
	if self.head > self.tail then
		return nil
	end
	local head = self.head
	local item = self[head]
	self[head] = nil
	if head == self.tail then
		self.head, self.tail = 1, 0
	else
		self.head = head + 1
	end
	return item
end

function Queue:drain_into(dst)
	local head, tail = self.head, self.tail
	if head > tail then
		return 0
	end
	local n = #dst
	for i = head, tail do
		n = n + 1
		dst[n] = self[i]
		self[i] = nil
	end
	self.head, self.tail = 1, 0
	return tail - head + 1
end

function Queue:close()
	self.closed = true
	local co = self.wait_co
	if co ~= nil then
		self.wait_co = nil
		bcn.wakeup(co)
	end
	if self.notify ~= nil then
		self.notify()
	end
end

function Queue:set_notify(fn)
	self.notify = fn
end

-- pop_wait waits for the next item or until timeout_ms expires (if non-nil).
-- Returns (item, timed_out).
function Queue:pop_wait(timeout_ms)
	if self.head <= self.tail then
		return self:pop(), false
	end
	if self.closed then
		return nil, false
	end
	local co = coroutine.running()
	self.wait_co = co
	local timed_out = false
	if timeout_ms ~= nil then
		timed_out = (bcn.sleep(timeout_ms, co) ~= "BREAK")
	else
		bcn.wait(co)
	end
	if self.wait_co == co then
		self.wait_co = nil
	end
	if self.head <= self.tail then
		return self:pop(), false
	end
	return nil, timed_out
end

-- Event stream buffered from harness turn_event pushes.
local Stream = {}
Stream.__index = Stream

local function new_stream(id, runtime, session_id, turn_id)
	return setmetatable({
		id = id,
		runtime = runtime,
		session_id = session_id,
		turn_id = turn_id,
		head = 1,
		tail = 0,
		closed = false,
		eof_received = false,
		waiter = nil,
	}, Stream)
end

function Stream:push(event)
	if event == nil then
		self.closed = true
		self.eof_received = true
	else
		local tail = self.tail + 1
		self.tail = tail
		self[tail] = event
	end
	local co = self.waiter
	if co ~= nil then
		self.waiter = nil
		bcn.wakeup(co)
	end
end

function Stream:close()
	self.closed = true
	local co = self.waiter
	if co ~= nil then
		self.waiter = nil
		bcn.wakeup(co)
	end
end

function Stream:next()
	local co = coroutine.running()
	while true do
		if self.head <= self.tail then
			local head = self.head
			local item = self[head]
			self[head] = nil
			if head == self.tail then
				self.head, self.tail = 1, 0
			else
				self.head = head + 1
			end
			return item
		end
		if self.closed then
			return nil
		end
		self.waiter = co
		bcn.wait(co)
		if self.waiter == co then
			self.waiter = nil
		end
	end
end

local AgentLoop = {}
AgentLoop.__index = AgentLoop

function loop_mod.new(agent, db, rem_db, channels, runtimes, msg_service, candidate_scopes_fn)
	return setmetatable({
		agent = agent,
		self_actor = bcn.actor.agent(agent.id),
		db = db,
		rem_db = rem_db,
		channels = channels,
		runtimes = runtimes,
		msg_service = msg_service,
		candidate_scopes = candidate_scopes_fn,
		started_at_ms = bcn.now(),
		idle_timeout_ms = 0,
		sandbox_policy = "workspace-write",
		wrapper_dir = nil,
		endpoint = "",
		actor_loops = {}, -- scoped actor -> ActorLoop
		streams = {}, -- stream_id -> Stream
		approvals = {}, -- session_id\0turn_id -> ApprovalRoute
		notified = {}, -- scoped thread_id -> max seq
		recovered_scopes = {}, -- scope_key -> true once startup recovery succeeded
		recover_in_progress = {}, -- scope_key -> true while startup recovery is running
		recover_timer = nil,
		recover_backoff_ms = RECOVER_RETRY_MS,
		stopping = false,
		active_loops = 0,
		loop_waiters = {},
		teardowns = 0,
		teardown_waiters = {},
		retiring_runtimes = {},
		host_notices = nil,
		host_notice_seqs = {},
	}, AgentLoop)
end

function AgentLoop:set_notice(key, text, seq)
	if type(key) ~= "string" or key == "" then
		return
	end
	seq = tonumber(seq) or 0
	local prev_seq = self.host_notice_seqs[key] or 0
	if seq > 0 and seq < prev_seq then
		return
	end
	self.host_notice_seqs[key] = seq
	local next_text = (type(text) == "string" and text ~= "") and text or nil
	local prev_text = self.host_notices and self.host_notices[key] or nil
	if next_text == prev_text then
		return
	end
	if next_text ~= nil then
		if self.host_notices == nil then
			self.host_notices = {}
		end
		self.host_notices[key] = next_text
	elseif self.host_notices ~= nil then
		self.host_notices[key] = nil
		if next(self.host_notices) == nil then
			self.host_notices = nil
		end
	end
	for _, loop in pairs(self.actor_loops) do
		if next_text ~= nil then
			if loop.pending_notices == nil then
				loop.pending_notices = {}
			end
			loop.pending_notices[key] = next_text
		elseif loop.pending_notices ~= nil then
			loop.pending_notices[key] = nil
			if next(loop.pending_notices) == nil then
				loop.pending_notices = nil
			end
		end
	end
end

function AgentLoop:set_config(values, wrapper_dir, endpoint)
	local idle = tonumber(values.idle_timeout) or 0
	if idle < 0 or idle ~= idle or idle == math.huge then
		idle = 0
	end
	self.idle_timeout_ms = math.floor(idle * 1000)
	local prev_policy = self.sandbox_policy
	if values.mode == "dangerous_individual" then
		self.sandbox_policy = "danger-full-access"
	elseif type(values.sandbox) == "string" and values.sandbox ~= "" then
		self.sandbox_policy = values.sandbox
	else
		self.sandbox_policy = "workspace-write"
	end
	if self.sandbox_policy ~= prev_policy then
		for _, loop in pairs(self.actor_loops) do
			local binding = loop.state.kind ~= "dormant" and loop.state.binding or nil
			if binding ~= nil then
				binding.validity = "expired"
			end
		end
	end
	if wrapper_dir ~= nil then
		self.wrapper_dir = wrapper_dir
	end
	if endpoint ~= nil then
		self.endpoint = endpoint
	end
end

function AgentLoop:actor_for_thread(thread_id)
	if self.agent.mode == "dangerous_individual" then
		return self.self_actor
	end
	return bcn.actor.thread(thread_id)
end

function AgentLoop:thread_scope(thread_id)
	if thread_id == nil then
		return nil
	end
	return self.channels:single_thread_scope(bcn.actor.thread(thread_id))
end

function AgentLoop:working_summary()
	local working = nil
	local turns = {}
	for _, loop in pairs(self.actor_loops) do
		if loop.working_since_ms ~= nil then
			if working == nil or loop.working_since_ms < working.since_ms then
				working = {
					since_ms = loop.working_since_ms,
					conversation = loop.working_on,
				}
			end
		end
		if loop.active ~= nil and loop.active.turn ~= nil then
			turns[#turns + 1] = loop.active.turn.id
		end
	end
	table.sort(turns)
	return working, turns
end

function AgentLoop:wake(message, connection, runtime, scope, sk)
	if self.stopping then
		return false
	end
	if type(message) ~= "table" or type(message.thread_id) ~= "string" then
		return false
	end
	local wake_id = connection == nil and bcn.uuid.v7() or nil
	if runtime == nil then
		runtime = self.runtimes:select()
	end
	if runtime == nil then
		if scope == nil and sk == nil then
			scope = self:thread_scope(message.thread_id)
		end
		local _, miss_sk = self.channels:intern_scope(scope, sk)
		self.recovered_scopes[miss_sk] = nil
		return false
	end
	if scope == nil and sk == nil then
		scope = self:thread_scope(message.thread_id)
	end
	scope, sk = self.channels:intern_scope(scope, sk)
	local seq = tonumber(message.seq) or 0
	local thread_id = message.thread_id
	local notified_key = scope_mod.scoped(sk, thread_id)
	local is_recovery = connection == nil
	local anchor = self.rem_db(scope, "resolve_anchor", self.self_actor, message)
	if anchor == nil then
		return false
	end
	if connection == nil then
		local session = self.db(scope, "get_channel_session", anchor.channel_session_id)
		if session == nil then
			return false
		end
		connection = self.channels:find(session.channel, session.channel_identity, false)
		if connection == nil then
			return false
		end
	end
	if self.stopping then
		return false
	end
	-- Commit the notified watermark only after all yielding DB lookups succeed,
	-- so transient DB errors never poison future recovery retries.
	local prev = self.notified[notified_key]
	if is_recovery and prev ~= nil and seq <= prev then
		return true
	end
	if prev == nil or seq > prev then
		self.notified[notified_key] = seq
	end
	local actor = self:actor_for_thread(thread_id)
	local loop_key = scope_mod.scoped(sk, actor)
	local loop = self.actor_loops[loop_key]
	if loop == nil then
		loop = {
			key = loop_key,
			actor = actor,
			scope = scope,
			scope_key = sk,
			queue = new_queue(),
			state = { kind = "dormant" },
			busy_turn = false,
			idle_remaining_ms = self.idle_timeout_ms,
			active = nil,
			pending_notices = self.host_notices ~= nil and copy_shallow(self.host_notices) or nil,
			working_since_ms = nil,
			working_on = nil,
			monitor_wake = nil,
		}
		self.actor_loops[loop_key] = loop
		self.active_loops = self.active_loops + 1
		bcn.fork(function()
			local ok, err = pcall(self.run, self, loop)
			if not ok then
				local cap = loop.state.kind ~= "dormant" and loop.state.binding and loop.state.binding.capability or nil
				bcn.log.error("actor loop failed (agent=%s actor=%s): %s", self.agent.id, actor, redact_literal(tostring(err), cap))
			end
			self.actor_loops[loop_key] = nil
			self.active_loops = self.active_loops - 1
			if self.active_loops == 0 and #self.loop_waiters > 0 then
				local waiters = self.loop_waiters
				self.loop_waiters = {}
				for _, co in ipairs(waiters) do
					bcn.wakeup(co)
				end
			end
		end)
	elseif runtime.state == "running" then
		local binding = loop.state.kind ~= "dormant" and loop.state.binding or nil
		runtime = self.runtimes:select(binding) or runtime
	end
	runtime.pending = runtime.pending + 1
	loop.queue:push({
		message = message,
		runtime = runtime,
		anchor = anchor,
		connection = connection,
		wake_id = wake_id,
		scope = scope,
		scope_key = sk,
	})
	return true
end

local function recover_thread_queued(self, msg, sc, sk, runtime, notified_key, seq)
	if self.stopping then
		return false
	end
	local cur = self.notified[notified_key]
	if cur ~= nil and seq <= cur then
		return true
	end
	if runtime ~= nil and runtime.state ~= "running" then
		runtime = nil
	end
	self.channels:remember_scope(bcn.actor.thread(msg.thread_id), sc, sk)
	return self:wake(msg, nil, runtime, sc, sk)
end

local function recover_thread(self, msg, sc, sk, runtime)
	local notified_key = scope_mod.scoped(sk, msg.thread_id)
	local seq = tonumber(msg.seq) or 0
	local prev = self.notified[notified_key]
	if prev ~= nil and seq <= prev then
		return true
	end
	local q = self.channels:ingress_queue(sk, msg.thread_id)
	return q(recover_thread_queued, self, msg, sc, sk, runtime, notified_key, seq)
end

local function recover_scope(self, sc, sk, thread_id, runtime)
	local ok, owners = pcall(self.db, sc, "unread_owners")
	if not ok then
		bcn.log.error("agent unread recovery scan failed (agent=%s): %s", self.agent.id, tostring(owners))
		return false
	end
	if type(owners) ~= "table" then
		return true
	end
	local all_ok = true
	for _, owner in ipairs(owners) do
		if self.stopping then
			return false
		end
		local msg = owner.trigger_message
		if owner.agent == self.self_actor and type(msg) == "table" and type(msg.thread_id) == "string" then
			if thread_id == nil or msg.thread_id == thread_id then
				local wake_ok, woken = pcall(recover_thread, self, msg, sc, sk, runtime)
				if not wake_ok then
					all_ok = false
					bcn.log.error("agent unread recovery wake failed (agent=%s thread=%s): %s",
						self.agent.id, msg.thread_id, tostring(woken))
				elseif not woken then
					all_ok = false
				end
			end
		end
	end
	return all_ok
end

-- recover wakes unread notifying conversations on startup (once channels & harnesses are up)
-- or for a specific thread after contact review approval.
function AgentLoop:recover(thread, scope)
	if self.stopping or not db_enabled then
		return
	end
	if thread == nil and not self.channels:has_running() then
		return
	end
	local runtime = self.runtimes:select()
	if runtime == nil then
		return
	end
	if thread ~= nil then
		local sc, sk = self.channels:intern_scope(scope)
		recover_scope(self, sc, sk, bcn.actor.id(thread), runtime)
		return
	end
	local scopes = self.candidate_scopes()
	local any_failed = false
	for i = 1, #scopes do
		if self.stopping then
			return
		end
		local sc, sk = self.channels:intern_scope(scopes[i] or nil)
		if not self.recovered_scopes[sk] and not self.recover_in_progress[sk] then
			self.recover_in_progress[sk] = true
			local ok = recover_scope(self, sc, sk, nil, runtime)
			self.recover_in_progress[sk] = nil
			if ok then
				self.recovered_scopes[sk] = true
			else
				any_failed = true
			end
		end
	end
	if any_failed then
		if not self.stopping and self.recover_timer == nil then
			local delay = self.recover_backoff_ms
			self.recover_backoff_ms = math.min(delay * 2, RECOVER_MAX_BACKOFF_MS)
			local handle
			handle = bcn.timeout(delay, function()
				if self.recover_timer == handle then
					self.recover_timer = nil
				end
				if not self.stopping then
					self:recover()
				end
			end)
			self.recover_timer = handle
		end
	else
		self.recover_backoff_ms = RECOVER_RETRY_MS
	end
end

function AgentLoop:handle_turn_event(runtime, stream_id, event)
	local stream = self.streams[stream_id]
	if stream == nil or stream.runtime ~= runtime then
		return
	end
	stream:push(event)
end

function AgentLoop:handle_expire(runtime, session_id)
	local matched = false
	for _, loop in pairs(self.actor_loops) do
		local binding = loop.state.kind ~= "dormant" and loop.state.binding or nil
		if binding ~= nil and binding.runtime == runtime and binding.session.id == session_id then
			matched = true
			break
		end
	end
	if not matched then
		return
	end
	for _, loop in pairs(self.actor_loops) do
		local binding = loop.state.kind ~= "dormant" and loop.state.binding or nil
		if binding ~= nil and binding.runtime == runtime then
			binding.validity = "expired"
		end
	end
end

function AgentLoop:on_runtime_replaced(runtime, _address)
	self.recovered_scopes = {}
	for _, stream in pairs(self.streams) do
		if stream.runtime == runtime then
			stream:close()
		end
	end
end

function AgentLoop:background(loop)
	local binding = loop.state.kind ~= "dormant" and loop.state.binding or nil
	if binding == nil or binding.runtime.address == nil then
		return false
	end
	local ok, busy = pcall(bcn.call, binding.runtime.address, "has_background_job", binding.session, DEFAULT_TIMEOUT_MS, binding.scope)
	if not ok then
		bcn.log.error("runtime background job check failed (agent=%s session=%s): %s",
			self.agent.id, binding.session.id, redact_literal(tostring(busy), binding.capability))
		return true
	end
	return busy == true
end

local function wake_retire(runtime)
	if runtime == nil then
		return
	end
	runtime.retire_gen = (runtime.retire_gen or 0) + 1
	local waiters = runtime.retire_waiters
	if waiters ~= nil then
		runtime.retire_waiters = nil
		for co in pairs(waiters) do
			bcn.wakeup(co)
		end
	end
end

function AgentLoop:retire_runtime(runtime)
	local co = coroutine.running()
	self.retiring_runtimes[runtime] = (self.retiring_runtimes[runtime] or 0) + 1
	local ok, err = pcall(function()
		while true do
			local gen = runtime.retire_gen or 0
			local has_binding = false
			local has_bg_busy = false
			for _, loop in pairs(self.actor_loops) do
				local binding = loop.state.kind ~= "dormant" and loop.state.binding or nil
				if binding ~= nil and binding.runtime == runtime then
					has_binding = true
					if not loop.busy_turn and loop.queue:empty() then
						if self.stopping or not self:background(loop) then
							local current = loop.state.kind ~= "dormant" and loop.state.binding or nil
							if current == binding and (self.stopping or (not loop.busy_turn and loop.queue:empty())) then
								self:close_session(loop, self.stopping and SHUTDOWN_STOP_TIMEOUT_MS or DEFAULT_TIMEOUT_MS)
							end
						else
							has_bg_busy = true
						end
					end
				end
			end
			if runtime.pending <= 0 and not has_binding then
				return
			end
			if (runtime.retire_gen or 0) == gen then
				local waiters = runtime.retire_waiters
				if waiters == nil then
					waiters = {}
					runtime.retire_waiters = waiters
				end
				waiters[co] = true
				if has_bg_busy and not self.stopping then
					bcn.sleep(100, co)
				else
					bcn.wait(co)
				end
				if runtime.retire_waiters ~= nil then
					runtime.retire_waiters[co] = nil
					if next(runtime.retire_waiters) == nil then
						runtime.retire_waiters = nil
					end
				end
			end
		end
	end)
	local count = (self.retiring_runtimes[runtime] or 1) - 1
	if count <= 0 then
		self.retiring_runtimes[runtime] = nil
	else
		self.retiring_runtimes[runtime] = count
	end
	if runtime.retire_waiters ~= nil then
		runtime.retire_waiters[co] = nil
		if next(runtime.retire_waiters) == nil then
			runtime.retire_waiters = nil
		end
	end
	if not ok then
		error(err, 0)
	end
end

function AgentLoop:start_session(loop, runtime, connection, scope)
	local session_id = bcn.uuid.v7()
	local capability = bcn.random_token(32)
	local mode = bcn.actor.is_thread(loop.actor) and "session" or "dangerous_individual"
	local bot_names = self.channels:bot_names()
	local instruction = core.render_developer_instructions(
		self.agent.name, bot_names, self.agent.id, self.agent.workspace, mode)
	local environment = {
		BCN_AGENT_ID = self.agent.id,
		BCN_AGENT_MODE = mode,
		BCN_ACTOR_ID = bcn.actor.id(loop.actor),
		BCN_RUNTIME_SESSION_ID = session_id,
		BCN_COMMAND_CAPABILITY = capability,
	}
	if self.endpoint ~= nil and self.endpoint ~= "" then
		environment.BCN_ENDPOINT = self.endpoint
	end
	if self.wrapper_dir ~= nil and self.wrapper_dir ~= "" then
		local host_path = bcn.host_path() or ""
		if host_path ~= "" then
			environment.PATH = self.wrapper_dir .. bcn.pathsep .. host_path
		else
			environment.PATH = self.wrapper_dir
		end
	end
	local request = {
		id = session_id,
		workspace = self.agent.workspace,
		instructions = { instruction },
		environment = environment,
		sandbox_policy = self.sandbox_policy,
	}
	local context = {
		agent_id = self.agent.id,
		channel = connection.kind,
		harness = runtime.name,
		session_id = session_id,
	}
	local audit_env = copy_shallow(environment)
	audit_env.BCN_COMMAND_CAPABILITY = nil
	local audit_req = {
		id = request.id,
		workspace = request.workspace,
		instructions = request.instructions,
		environment = audit_env,
		sandbox_policy = request.sandbox_policy,
	}
	bcn.audit.publish("harness.session.requested", context, audit_req)

	local binding = {
		session = { id = session_id },
		runtime = runtime,
		capability = capability,
		validity = "valid",
		scope = scope,
		sandbox_policy = self.sandbox_policy,
	}
	loop.state = { kind = "recovering", binding = binding }
	self.msg_service:bind_session(loop.actor, {
		session_id = session_id,
		capability = capability,
		turn_id = nil,
		scope = scope,
		scope_key = loop.scope_key,
	})

	local ok, result = pcall(bcn.call, runtime.address, "start_session", request, DEFAULT_TIMEOUT_MS, scope)
	if not ok then
		result = {
			status = "failed",
			failure = {
				reason = "internal",
				message = tostring(result),
				needs_reconciliation = false,
			},
		}
	end
	if type(result) == "table" and result.status == "confirmed" then
		if type(result.value) ~= "table" or result.value.id ~= session_id then
			error("Harness returned a mismatched session")
		end
		binding.session = result.value
		loop.state = { kind = "idle", binding = binding }
	else
		local failure = type(result) == "table" and result.failure or {
			reason = "internal",
			message = "Harness start_session returned an invalid result",
			needs_reconciliation = false,
		}
		if failure.needs_reconciliation then
			loop.state = { kind = "recovering", binding = binding, failure = failure }
		else
			loop.state = { kind = "failed", failure = failure, binding = binding }
		end
	end
	local status = type(result) == "table" and result.status or "failed"
	local failure = redact_failure(type(result) == "table" and result.failure or nil, capability)
	if loop.state.failure ~= nil then
		loop.state.failure = redact_failure(loop.state.failure, capability)
	end
	bcn.audit.publish(
		status == "confirmed" and "harness.session.started" or ("harness.session." .. tostring(status)),
		context,
		{
			status = status,
			session = binding.session,
			failure = failure,
		},
		nil,
		failure ~= nil and { kind = failure.reason or "internal", message = failure.message or "" } or nil
	)
end

function AgentLoop:close_session(loop, timeout_ms)
	local state = loop.state
	local binding = state.kind ~= "dormant" and state.binding or nil
	loop.state = { kind = "dormant" }
	if binding == nil then
		return
	end
	self.msg_service:unbind_session(loop.actor, binding.session.id)
	local session, runtime = binding.session, binding.runtime
	local context = {
		agent_id = self.agent.id,
		harness = runtime.name,
		session_id = session.id,
	}
	bcn.audit.publish("harness.session.stopping", context, session)
	runtime.pending = runtime.pending + 1
	self.teardowns = self.teardowns + 1
	wake_retire(runtime)
	local stop_timeout = timeout_ms or DEFAULT_TIMEOUT_MS
	bcn.fork(function()
		local ok, err = pcall(self.close_runtime, self, runtime, session, context, stop_timeout, binding.scope, binding.capability)
		if not ok then
			bcn.log.error("Harness teardown failed (agent=%s session=%s): %s",
				self.agent.id, session.id, redact_literal(tostring(err), binding.capability))
		end
		runtime.pending = runtime.pending - 1
		wake_retire(runtime)
		self.teardowns = self.teardowns - 1
		if self.teardowns == 0 and #self.teardown_waiters > 0 then
			local waiters = self.teardown_waiters
			self.teardown_waiters = {}
			for _, co in ipairs(waiters) do
				bcn.wakeup(co)
			end
		end
	end)
end

function AgentLoop:close_runtime(runtime, session, context, timeout_ms, scope, capability)
	if runtime.address == nil then
		bcn.audit.publish("harness.session.stopped", context, {
			status = "confirmed",
			session_id = session.id,
			failure = nil,
		})
		return
	end
	local ok, result = pcall(bcn.call, runtime.address, "stop_session", session, timeout_ms, scope)
	if not ok then
		local msg = redact_literal(tostring(result), capability)
		bcn.log.error("Harness session stop failed (agent=%s session=%s): %s",
			self.agent.id, session.id, msg)
		bcn.audit.publish("harness.session.stop.failed", context, {
			error_type = "LuaError",
			failure = { reason = "internal", message = msg, needs_reconciliation = false },
			session_id = session.id,
		}, nil, { kind = "LuaError", message = msg })
		return
	end
	local status = type(result) == "table" and result.status or "confirmed"
	local failure = redact_failure(type(result) == "table" and result.failure or nil, capability)
	bcn.audit.publish(
		status == "confirmed" and "harness.session.stopped" or ("harness.session.stop." .. tostring(status)),
		context,
		{
			status = status,
			session_id = session.id,
			failure = failure,
		},
		nil,
		failure ~= nil and { kind = failure.reason or "internal", message = failure.message or "" } or nil
	)
end

function AgentLoop:reconcile(loop, active, has_approval)
	local state = loop.state
	local binding = state.kind ~= "dormant" and state.binding or nil
	assert(binding ~= nil, "reconcile requires an active session binding")
	local session, runtime = binding.session, binding.runtime
	local turn = active ~= nil and active.turn or nil
	local stream_id = bcn.uuid.v7()
	local stream = new_stream(stream_id, runtime, session.id, turn and turn.id or nil)
	self.streams[stream_id] = stream

	local ok, result = pcall(bcn.call, runtime.address, "reconcile_session",
		session, turn, stream_id, has_approval == true, RECONCILE_TIMEOUT_MS, binding.scope)
	if not ok then
		self.streams[stream_id] = nil
		result = {
			status = "failed",
			failure = {
				reason = "internal",
				message = tostring(result),
				needs_reconciliation = false,
			},
		}
	end
	local recovered_stream = nil
	if type(result) == "table" and result.status == "confirmed" then
		local value = result.value
		if type(value) ~= "table" or type(value.session) ~= "table" or value.session.id ~= session.id then
			self.streams[stream_id] = nil
			error("Harness reconciled a mismatched session")
		end
		binding.session = value.session
		if value.has_stream then
			recovered_stream = stream
			loop.state = { kind = "working", binding = binding }
		else
			self.streams[stream_id] = nil
			loop.state = { kind = "idle", binding = binding }
		end
	else
		self.streams[stream_id] = nil
		local failure = type(result) == "table" and result.failure or {
			reason = "internal",
			message = "Harness reconcile_session returned an invalid result",
			needs_reconciliation = false,
		}
		if failure.needs_reconciliation then
			loop.state = { kind = "recovering", binding = binding, failure = failure }
		else
			loop.state = { kind = "failed", failure = failure, binding = binding }
		end
	end
	local status = type(result) == "table" and result.status or "failed"
	local failure = redact_failure(type(result) == "table" and result.failure or nil, binding.capability)
	if loop.state.failure ~= nil then
		loop.state.failure = redact_failure(loop.state.failure, binding.capability)
	end
	bcn.audit.publish("harness.session.reconciled", {
		agent_id = self.agent.id,
		harness = runtime.name,
		session_id = session.id,
	}, {
		status = status,
		recovered_turn = recovered_stream ~= nil,
		failure = failure,
	})
	return recovered_stream
end

function AgentLoop:establish(loop, runtime, connection, scope)
	local state = loop.state
	local binding = state.kind ~= "dormant" and state.binding or nil
	if binding == nil
		or binding.runtime ~= runtime
		or binding.sandbox_policy ~= self.sandbox_policy
		or not scope_mod.equal(binding.scope, scope)
		or (binding.validity == "expired" and not self:background(loop)) then
		self:close_session(loop)
	end
	local retries = 3
	for attempt = 0, retries do
		if self.stopping then
			return false
		end
		state = loop.state
		if state.kind == "dormant" or state.binding == nil then
			self:start_session(loop, runtime, connection, scope)
		end
		if loop.state.kind == "recovering" then
			local stream = self:reconcile(loop, nil, false)
			if stream ~= nil then
				self.streams[stream.id] = nil
				pcall(bcn.call, runtime.address, "close_turn", loop.state.binding.session.id, stream.id, DEFAULT_TIMEOUT_MS)
				error("Session establishment recovered an active turn")
			end
		end
		if loop.state.kind == "idle" then
			return true
		end
		if attempt == retries then
			return false
		end
		if loop.state.kind ~= "recovering" then
			self:close_session(loop)
		end
		local ceiling = math.min(1000 * (2 ^ attempt), bcn.timer_max_delay_ms)
		local delay = bcn.random_int(ceiling + 1)
		if not self.stopping then
			local co = coroutine.running()
			loop.sleep_co = co
			bcn.sleep(delay, co)
			if loop.sleep_co == co then
				loop.sleep_co = nil
			end
		end
	end
	return false
end

function AgentLoop:snapshot_notices(loop)
	local pending = loop.pending_notices
	if pending == nil then
		return nil, nil
	end
	local keys = {}
	for k in pairs(pending) do
		keys[#keys + 1] = k
	end
	if #keys == 0 then
		loop.pending_notices = nil
		return nil, nil
	end
	if #keys > 1 then
		table.sort(keys)
	end
	local texts = {}
	local delivered = {}
	for i = 1, #keys do
		local key = keys[i]
		local text = pending[key]
		texts[i] = text
		delivered[key] = text
	end
	return texts, delivered
end

function AgentLoop:consume_notices(loop, delivered)
	local pending = loop.pending_notices
	if delivered == nil or pending == nil then
		return
	end
	for key, text in pairs(delivered) do
		if pending[key] == text then
			pending[key] = nil
		end
	end
	if next(pending) == nil then
		loop.pending_notices = nil
	end
end

function AgentLoop:unread_summary(loop, scope)
	local actor_scope = bcn.actor.is_thread(loop.actor) and loop.actor or nil
	local summary = self.db(scope, "unread_summary", actor_scope, 100)
	if summary == nil or type(summary.messages) ~= "table" or #summary.messages == 0 then
		return nil
	end
	return summary
end

function AgentLoop:render_notice(loop, summary)
	local pending_texts, delivered = self:snapshot_notices(loop)
	return core.render_inbox_notice(summary.messages, summary.total, true, pending_texts), delivered
end

function AgentLoop:steer(loop, pending)
	local active = loop.active
	if active == nil or active.state ~= "running" then
		return false
	end
	local fresh = {}
	for _, item in ipairs(pending) do
		local cursor = self.db(item.scope, "get_consumer_cursor", bcn.actor.thread(item.message.thread_id))
		if cursor == nil or (item.message.seq or 0) > (cursor.delivered_through_seq or 0) then
			fresh[#fresh + 1] = item
		end
	end
	if #fresh == 0 then
		return true
	end
	local actor_scope = bcn.actor.is_thread(loop.actor) and loop.actor or nil
	local summary = self.db(active.scope, "unread_summary", actor_scope, 0)
	local total = math.max((summary and summary.total) or 0, #fresh)
	local pending_texts, delivered_notices = self:snapshot_notices(loop)
	local msgs = table.create(#fresh)
	for i = 1, #fresh do
		msgs[i] = fresh[i].message
	end
	local text = core.render_inbox_notice(msgs, total, false, pending_texts)
	local steer_cap = loop.state.kind ~= "dormant" and loop.state.binding and loop.state.binding.capability or nil
	local ok, accepted = pcall(bcn.call, active.runtime.address, "steer_turn",
		active.session, active.turn, text, DEFAULT_TIMEOUT_MS, active.scope)
	if not ok then
		bcn.log.error("runtime turn steer failed (agent=%s session=%s): %s",
			self.agent.id, active.session.id, redact_literal(tostring(accepted), steer_cap))
		accepted = false
	end
	accepted = accepted == true
	if accepted and (loop.active ~= active or active.state ~= "running") then
		accepted = false
	end
	if accepted then
		self:consume_notices(loop, delivered_notices)
		for _, item in ipairs(fresh) do
			local tid = item.message.thread_id
			if active.participants[tid] == nil then
				active.participants[tid] = item
				self.channels:bind(active.session.id, active.turn.id, tid,
					item.connection.key, channel_target_for(item.anchor))
			end
		end
	end
	bcn.audit.publish(
		accepted and "harness.turn.steer.accepted" or "harness.turn.steer.not_accepted",
		active.context,
		{ provider_method = "turn/steer" }
	)
	return accepted
end

-- STREAMED are the harness events that arrive piece by piece; they go to bcn.events
-- for whoever follows them, the rest are audited.
local TURN_ENDS = { completed = true, failed = true, cancelled = true, interrupted = true }

local STREAMED = {
	["content.delta"] = true,
	["tool.text.delta"] = true,
	["tool.patch.updated"] = true,
	["tool.interaction"] = true,
}

function AgentLoop:forward(context, event, deliver, secret)
	-- Drop event.raw up front (before any redaction shallow-copy) so neither audit,
	-- mid-turn announce, nor terminal outcome announce carries provider wire payloads.
	if event.raw ~= nil then
		event.raw = nil
	end
	local payload = event.payload or EMPTY
	local ptype = payload.type or "unknown"
	if type(secret) == "string" and secret ~= "" then
		if type(payload.failure) == "table" then
			local redacted = redact_failure(payload.failure, secret)
			if redacted ~= payload.failure then
				payload = copy_shallow(payload)
				payload.failure = redacted
				event = copy_shallow(event)
				event.payload = payload
			end
		elseif type(payload.error_message) == "string" then
			local redacted = redact_literal(payload.error_message, secret)
			if redacted ~= payload.error_message then
				payload = copy_shallow(payload)
				payload.error_message = redacted
				event = copy_shallow(event)
				event.payload = payload
			end
		end
	end
	-- a turn moving between thinking and replying is a fact worth auditing; the
	-- deltas themselves are not
	local phase_changed = false
	if ptype == "content.delta" then
		local phases = self.content_phases
		if phases == nil then
			phases = {}
			self.content_phases = phases
		end
		if event.turn_id ~= nil and phases[event.turn_id] ~= payload.kind then
			phases[event.turn_id] = payload.kind
			phase_changed = true
		end
	elseif TURN_ENDS[ptype] and self.content_phases ~= nil and event.turn_id ~= nil then
		self.content_phases[event.turn_id] = nil
	end
	local streamed_followed = STREAMED[ptype] and bcn.events.subscribed("harness." .. ptype, context.agent_id)
	if STREAMED[ptype] and not streamed_followed and not phase_changed then
		if deliver then
			self.channels:announce(event)
		end
		return
	end
	local call_id = nil
	if ptype == "tool.started" or ptype == "tool.completed" or ptype == "tool.failed" then
		call_id = payload.call and payload.call.call_id or nil
	elseif ptype == "tool.text.delta" or ptype == "tool.patch.updated" or ptype == "tool.interaction" then
		call_id = payload.call_id
	end
	local audit_err = nil
	if ptype == "failed" and type(payload.failure) == "table" then
		audit_err = { kind = payload.failure.reason or "internal", message = payload.failure.message or "" }
	elseif ptype == "tool.failed" then
		audit_err = { kind = "tool_call_failed", message = payload.error_message }
	end
	-- bcn.audit.publish copies tables synchronously in Go without yielding; patch context
	-- around the call to avoid allocating a copy per streamed event.
	local prev_psid = context.provider_session_id
	local prev_ptid = context.provider_turn_id
	local prev_cid = context.call_id
	if event.provider_session_id ~= nil then
		context.provider_session_id = event.provider_session_id
	end
	if event.provider_turn_id ~= nil then
		context.provider_turn_id = event.provider_turn_id
	end
	if call_id ~= nil then
		context.call_id = call_id
	end
	local ok, pub_err = true, nil
	if not STREAMED[ptype] then
		ok, pub_err = pcall(bcn.audit.publish, "harness." .. ptype, context, event, event.occurred_at_ms, audit_err)
	else
		if streamed_followed then
			ok, pub_err = pcall(bcn.events.publish, "harness." .. ptype, context, event, event.occurred_at_ms)
		end
		if ok and phase_changed then
			local marker = copy_shallow(event)
			marker.payload = copy_shallow(payload)
			marker.payload.text = ""
			ok, pub_err = pcall(bcn.audit.publish, "harness." .. ptype, context, marker, event.occurred_at_ms)
		end
	end
	context.provider_session_id = prev_psid
	context.provider_turn_id = prev_ptid
	context.call_id = prev_cid
	if not ok then
		error(pub_err, 0)
	end
	if deliver then
		self.channels:announce(event)
	end
end

function AgentLoop:handle_approval(runtime, request, timeout_ms)
	if type(request) ~= "table" then
		return { request_id = "", decision = "rejected", reason = "The approval request for this operation is invalid." }
	end
	local route = self.approvals[approval_key(request.session_id, request.turn_id)]
	if route == nil or route.runtime ~= runtime then
		-- find any active route belonging to this runtime so session/turn mismatches are still audited
		for _, candidate in pairs(self.approvals) do
			if candidate.runtime == runtime then
				route = candidate
				break
			end
		end
	end
	if route == nil then
		return {
			request_id = request.request_id,
			decision = "rejected",
			reason = "The approval request for this operation is invalid.",
		}
	end
	local channel_request = {
		approval = request,
		target = route.target,
		sender_id = route.sender_id,
		channel = route.channel_kind,
		channel_identity = route.channel_identity,
	}
	bcn.audit.publish("approval.requested", route.context, channel_request, request.created_at_ms)

	local result
	if request.session_id ~= route.session_id or request.turn_id ~= route.turn_id then
		bcn.log.warning(
			"approval session/turn mismatch: request_id=%s expected=(%s,%s) received=(%s,%s) agent=%s",
			tostring(request.request_id), tostring(route.session_id), tostring(route.turn_id),
			tostring(request.session_id), tostring(request.turn_id), self.agent.id
		)
		result = {
			request_id = request.request_id,
			decision = "rejected",
			reason = "The approval request for this operation is invalid.",
		}
	elseif route.sandbox_policy == "danger-full-access" then
		local chosen = "once"
		for _, scope in ipairs(APPROVAL_SCOPE_ORDER) do
			if scope_allowed(request.allowed_scopes, scope) then
				chosen = scope
				break
			end
		end
		result = {
			request_id = request.request_id,
			decision = "approved",
			scope = chosen,
			reason = "Full-access execution allows tool use without asking.",
		}
	elseif route.sender_kind ~= "human" or route.sender_id == "" then
		result = {
			request_id = request.request_id,
			decision = "rejected",
			reason = core.render_approval_no_person(),
		}
	else
		local ok, ans = pcall(self.channels.request_approval, self.channels, channel_request, timeout_ms or DEFAULT_TIMEOUT_MS)
		if ok and type(ans) == "table" then
			result = copy_shallow(ans)
		else
			result = {
				request_id = request.request_id,
				decision = "rejected",
				reason = ok and "The approval decision could not be matched to this operation." or tostring(ans),
			}
		end
	end

	if result.decision == "approved" and result.scope == nil then
		result.scope = "once"
	end
	if result.request_id ~= request.request_id then
		bcn.log.warning(
			"approval result request_id mismatch: expected=%s received=%s agent=%s",
			tostring(request.request_id), tostring(result.request_id), self.agent.id
		)
		result = {
			request_id = request.request_id,
			decision = "rejected",
			reason = "The approval decision could not be matched to this operation.",
		}
	elseif result.decision == "approved" and not scope_allowed(request.allowed_scopes, result.scope) then
		bcn.log.warning(
			"approval result scope mismatch: request_id=%s scope=%s agent=%s",
			tostring(request.request_id), tostring(result.scope), self.agent.id
		)
		result = {
			request_id = request.request_id,
			decision = "rejected",
			reason = "The approval scope is not supported for this operation.",
		}
	end
	bcn.audit.publish("approval.decided", route.context, result, result.decided_at_ms)
	return result
end

function AgentLoop:consume(loop, active, stream, turn_state)
	local binding = loop.state.kind ~= "dormant" and loop.state.binding or nil
	assert(binding ~= nil, "consume requires an active binding")
	active.stream = stream
	if turn_state.cancelled or self.stopping then
		turn_state.cancelled = true
		stream:close()
	end

	local ok, outcome = pcall(function()
		while true do
			if turn_state.cancelled or self.stopping then
				turn_state.cancelled = true
				return {
					session_id = active.session.id,
					turn_id = active.turn.id,
					payload = { type = "cancelled", event_name = "runtime turn cancelled" },
				}
			end
			local event = stream:next()
			if event == nil then
				if turn_state.cancelled or self.stopping then
					turn_state.cancelled = true
					return {
						session_id = active.session.id,
						turn_id = active.turn.id,
						payload = { type = "cancelled", event_name = "runtime turn cancelled" },
					}
				end
				local failure = {
					reason = "connection_lost",
					message = "Execution stream ended without a terminal event",
					needs_reconciliation = true,
				}
				local lost = {
					session_id = active.session.id,
					turn_id = active.turn.id,
					payload = {
						type = "failed",
						event_name = "runtime stream ended without a terminal event",
						failure = failure,
					},
				}
				loop.state = { kind = "recovering", binding = binding, failure = failure }
				active.state = "finished"
				self:forward(active.context, lost, false, binding.capability)
				return lost
			end
			if event.session_id ~= active.session.id or event.turn_id ~= active.turn.id then
				bcn.log.error(
					"Harness event correlation mismatch expected=(%s,%s) received=(%s,%s)",
					tostring(active.session.id), tostring(active.turn.id),
					tostring(event.session_id), tostring(event.turn_id)
				)
			else
				local payload = event.payload or EMPTY
				local ptype = payload.type
				if ptype == "started" then
					active.state = "running"
					loop.state = { kind = "working", binding = binding }
				end
				local terminal = (ptype == "completed" or ptype == "failed" or ptype == "cancelled")
				self:forward(active.context, event, not terminal, binding.capability)
				if terminal then
					active.state = "finished"
					if ptype == "failed"
						and type(payload.failure) == "table"
						and payload.failure.needs_reconciliation
						and payload.failure.reason ~= "interrupted" then
						loop.state = { kind = "recovering", binding = binding, failure = payload.failure }
					else
						loop.state = { kind = "idle", binding = binding }
					end
					return event
				end
			end
		end
	end)

	active.stream = nil
	self.streams[stream.id] = nil
	if not stream.eof_received and active.runtime.address ~= nil then
		pcall(bcn.call, active.runtime.address, "close_turn", active.session.id, stream.id,
			turn_state.cancelled and SHUTDOWN_STOP_TIMEOUT_MS or DEFAULT_TIMEOUT_MS)
	end
	bcn.audit.publish("harness.stream.closed", active.context, EMPTY)
	if not ok then
		error(outcome, 0)
	end
	return outcome
end

function AgentLoop:report_error(active, failure)
	local err_text = failure.reason == "internal" and failure.reason or (failure.message or failure.reason or "execution failed")
	local body = core.render_runtime_failed(err_text, failure.needs_reconciliation == true)
	for _, item in pairs(active.participants) do
		local ok, err = pcall(function()
			local receipt = self.channels:send({
				target = channel_target_for(item.anchor),
				body = body,
				attachments = {},
				actor_id = item.message.thread_id,
				channel = item.connection.kind,
				channel_identity = item.connection.identity and item.connection.identity.id or nil,
			}, ERROR_SEND_POLICY)
			local ctx = copy_shallow(active.context)
			ctx.thread_id = item.message.thread_id
			local sent = receipt.status == "confirmed" or receipt.status == "queued"
			bcn.audit.publish(
				sent and "harness.error_feedback.sent" or "harness.error_feedback.failed",
				ctx,
				receipt,
				nil,
				not sent and { kind = receipt.status or "failed" } or nil
			)
		end)
		if not ok then
			bcn.log.error("runtime error feedback failed (agent=%s): %s", self.agent.id, tostring(err))
		end
	end
end

function AgentLoop:turn(loop, batch, turn_state)
	local wakeup = batch[1]
	local scope = wakeup.scope
	local summary = self:unread_summary(loop, scope)
	if summary == nil then
		return
	end
	local message, anchor, connection = wakeup.message, wakeup.anchor, wakeup.connection
	local turn_id = "turn-" .. (wakeup.wake_id or message.message_id)
	if self.db(scope, "has_runtime_attempt", turn_id) then
		return
	end
	local recorded = false
	local current_binding = loop.state.kind ~= "dormant" and loop.state.binding or nil
	local runtime
	if wakeup.runtime.state == "stopping" then
		runtime = wakeup.runtime
	else
		runtime = self.runtimes:select(current_binding) or wakeup.runtime
	end
	local attempted = {}
	local participants = {}
	for _, item in ipairs(batch) do
		if participants[item.message.thread_id] == nil then
			participants[item.message.thread_id] = item
		end
	end

	while true do
		local attempt = runtime
		attempted[runtime] = true
		runtime.pending = runtime.pending + 1
		local done, err = pcall(function()
			local ok_est, est_res = pcall(self.establish, self, loop, runtime, connection, scope)
			local established = false
			if ok_est then
				established = est_res == true
			else
				local binding = loop.state.kind ~= "dormant" and loop.state.binding or nil
				local msg = redact_literal(tostring(est_res), binding and binding.capability or nil)
				bcn.log.error("runtime session failed (agent=%s): %s", self.agent.id, msg)
				loop.state = {
					kind = "failed",
					failure = {
						reason = "internal",
						message = msg,
						needs_reconciliation = false,
					},
					binding = binding,
				}
			end
			local state = loop.state
			local binding = state.kind ~= "dormant" and state.binding or nil
			local session = binding ~= nil and binding.session or { id = bcn.uuid.v7() }
			local text, delivered_notices = self:render_notice(loop, summary)
			local turn = { id = turn_id, session_id = session.id, input_text = text }
			local context = {
				agent_id = self.agent.id,
				channel = connection.kind,
				connection = runtime.key,
				harness = runtime.name,
				target_kind = anchor.target_kind,
				thread_id = message.thread_id,
				message_id = message.message_id,
				sender_id = anchor.sender and anchor.sender.id or nil,
				session_id = session.id,
				turn_id = turn.id,
				provider_session_id = session.provider_thread_id,
			}
			local active = {
				session = session,
				runtime = runtime,
				turn = turn,
				context = context,
				participants = participants,
				scope = scope,
				state = "preparing",
				stream = nil,
			}
			loop.active = active
			if binding ~= nil then
				binding.scope = scope
				self.msg_service:bind_session(loop.actor, {
					session_id = session.id,
					capability = binding.capability,
					turn_id = turn.id,
					scope = scope,
					scope_key = loop.scope_key,
				})
			end
			for tid, item in pairs(participants) do
				self.channels:bind(session.id, turn.id, tid, item.connection.key, channel_target_for(item.anchor))
			end
			local target = channel_target_for(anchor)
			local akey = approval_key(session.id, turn.id)
			local anchor_sender_kind = (anchor.metadata and anchor.metadata.sender_kind) or anchor.sender_kind or "human"
			self.approvals[akey] = {
				runtime = runtime,
				channel_kind = connection.kind,
				channel_identity = connection.identity and connection.identity.id or "",
				target = target,
				session_id = session.id,
				turn_id = turn.id,
				sender_id = (anchor.sender and anchor.sender.id) or "",
				sender_kind = anchor_sender_kind,
				context = context,
				sandbox_policy = self.sandbox_policy,
			}

			local turn_ok, turn_res = pcall(function()
				if not recorded then
					self.db(scope, "record_runtime_attempt", turn.id, session.id,
						wakeup.wake_id or message.message_id, bcn.now())
					recorded = true
				end
				local outcome
				if turn_state.cancelled then
					outcome = {
						session_id = session.id,
						turn_id = turn.id,
						payload = { type = "cancelled", event_name = "runtime turn cancelled" },
					}
					self:forward(context, outcome, true)
					return "done"
				end
				if not established then
					local fail_detail = (loop.state.failure) or {
						reason = "internal",
						message = "runtime session failed to start",
						needs_reconciliation = false,
					}
					outcome = {
						session_id = session.id,
						turn_id = turn.id,
						payload = {
							type = "failed",
							event_name = "runtime session failed to start",
							failure = fail_detail,
						},
					}
					self:forward(context, outcome, false, binding and binding.capability or nil)
				else
					local exec_ok, exec_res = pcall(function()
						local stream = nil
						local start_failure = nil
						for unavailable = 0, 1 do
							if turn_state.cancelled or self.stopping then
								turn_state.cancelled = true
								break
							end
							bcn.audit.publish("harness.turn.requested", context, turn)
							local stream_id = bcn.uuid.v7()
							local candidate = new_stream(stream_id, runtime, session.id, turn.id)
							self.streams[stream_id] = candidate
							local call_ok, start_res = pcall(bcn.call, runtime.address, "start_turn",
								session, turn, stream_id, DEFAULT_TIMEOUT_MS, scope)
							if not call_ok then
								self.streams[stream_id] = nil
								error(start_res, 0)
							end
							if type(start_res) == "table" and start_res.unavailable then
								self.streams[stream_id] = nil
								start_failure = redact_failure({
									reason = "unavailable",
									message = start_res.message or "runtime session unavailable",
									needs_reconciliation = false,
								}, binding and binding.capability or nil)
								bcn.audit.publish("harness.turn.unavailable", context, {
									attempt = unavailable + 1,
									failure = start_failure,
								}, nil, { kind = start_failure.reason, message = start_failure.message })
								if unavailable == 1 or turn_state.cancelled or self.stopping then
									break
								end
								loop.state = { kind = "recovering", binding = binding }
								local rec_stream = self:reconcile(loop, nil, false)
								if rec_stream ~= nil then
									self.streams[rec_stream.id] = nil
									pcall(bcn.call, runtime.address, "close_turn", binding.session.id, rec_stream.id, DEFAULT_TIMEOUT_MS)
									error("Unwritten turn unexpectedly recovered a stream")
								end
								if loop.state.kind ~= "idle" then
									start_failure = loop.state.failure or start_failure
									break
								end
								session = binding.session
								active.session = session
								turn.session_id = session.id
								text, delivered_notices = self:render_notice(loop, summary)
								turn.input_text = text
							else
								stream = candidate
								self:consume_notices(loop, delivered_notices)
								break
							end
						end
						if stream == nil then
							if turn_state.cancelled or self.stopping then
								turn_state.cancelled = true
								outcome = {
									session_id = session.id,
									turn_id = turn.id,
									payload = { type = "cancelled", event_name = "runtime turn cancelled" },
								}
							else
								outcome = {
									session_id = session.id,
									turn_id = turn.id,
									payload = {
										type = "failed",
										event_name = "runtime turn failed to start",
										failure = start_failure or {
											reason = "unavailable",
											message = "runtime turn failed to start",
											needs_reconciliation = false,
										},
									},
								}
								self:forward(context, outcome, false, binding and binding.capability or nil)
							end
						else
							outcome = self:consume(loop, active, stream, turn_state)
						end
						while stream ~= nil and loop.state.kind == "recovering" and not turn_state.cancelled and not self.stopping do
							stream = self:reconcile(loop, active, true)
							if stream == nil then
								if (loop.state.kind == "recovering" or loop.state.kind == "failed")
									and loop.state.failure ~= nil then
									outcome = copy_shallow(outcome)
									outcome.payload = {
										type = "failed",
										event_name = "runtime session recovery failed",
										failure = loop.state.failure,
									}
									self:forward(active.context, outcome, false, binding and binding.capability or nil)
								end
								break
							end
							active.session = binding.session
							active.state = "running"
							outcome = self:consume(loop, active, stream, turn_state)
						end
					end)
					if not exec_ok then
						local err_msg = redact_literal(tostring(exec_res), binding and binding.capability or nil)
						bcn.log.error("harness turn failed (agent=%s actor=%s): %s",
							self.agent.id, loop.actor, err_msg)
						bcn.audit.publish("harness.turn.error", context, {
							error_type = "LuaError",
							error_message = err_msg,
						}, nil, { kind = "LuaError", message = err_msg })
						loop.state = { kind = "idle", binding = binding }
						outcome = {
							session_id = session.id,
							turn_id = turn.id,
							payload = {
								type = "failed",
								event_name = "runtime turn failed",
								failure = {
									reason = "internal",
									message = err_msg,
									needs_reconciliation = false,
								},
							},
						}
						self:forward(context, outcome, false, binding and binding.capability or nil)
					end
				end

				active.state = "finished"
				if turn_state.cancelled then
					self:forward(context, {
						session_id = session.id,
						turn_id = turn.id,
						payload = { type = "cancelled", event_name = "runtime turn cancelled" },
					}, true)
					return "done"
				end

				if outcome.payload and outcome.payload.type == "failed" then
					local failure = copy_shallow(outcome.payload.failure or { reason = "internal", message = "execution failed" })
					if binding ~= nil then
						failure.message = redact_literal(failure.message, binding.capability)
						if type(failure.code) == "string" then
							failure.code = redact_literal(failure.code, binding.capability)
						end
						outcome = copy_shallow(outcome)
						outcome.payload = copy_shallow(outcome.payload)
						outcome.payload.failure = failure
					end
					if loop.state.kind ~= "idle" then
						self:close_session(loop)
					end
					runtime.banned_until_ms = bcn.monotonic_ms() + RUNTIME_BAN_MS
					local alternative = self.runtimes:select(nil, attempted)
					bcn.audit.publish("harness.pool.banned", context, {
						ban_until_ms = runtime.banned_until_ms,
						terminal_state = outcome.payload.type,
						fallback = alternative ~= nil and alternative.key or nil,
					})
					if alternative ~= nil then
						self:close_session(loop)
						runtime = alternative
						return "retry"
					end
				elseif outcome.payload and outcome.payload.type == "completed" and (runtime.banned_until_ms or 0) > 0 then
					runtime.banned_until_ms = 0
					bcn.audit.publish("harness.pool.released", context, EMPTY)
				end

				self.channels:announce(outcome)
				if outcome.payload and outcome.payload.type == "failed" then
					self:report_error(active, outcome.payload.failure)
				end
				return "done"
			end)

			active.state = "finished"
			loop.active = nil
			self.approvals[akey] = nil
			self.channels:release_turn(session.id, turn.id)
			if binding ~= nil and loop.state.kind ~= "dormant" and loop.state.binding == binding then
				self.msg_service:bind_session(loop.actor, {
					session_id = binding.session.id,
					capability = binding.capability,
					turn_id = nil,
					scope = scope,
					scope_key = loop.scope_key,
				})
			end
			if not turn_ok then
				error(turn_res, 0)
			end
			return turn_res
		end)
		attempt.pending = attempt.pending - 1
		wake_retire(attempt)
		if not done then
			error(err, 0)
		end
		if err ~= "retry" then
			return
		end
	end
end

function AgentLoop:run(loop)
	local pending = {}
	local active_batch = nil
	local active_joined = nil
	local active_quiet_handle = nil
	local ok, run_err = pcall(function()
		while not self.stopping do
			if #pending == 0 then
				local delay = nil
				if loop.state.kind ~= "dormant"
					and loop.state.binding ~= nil
					and self.idle_timeout_ms > 0
					and loop.queue:empty() then
					delay = math.min(bcn.timer_max_delay_ms, math.max(0, loop.idle_remaining_ms))
				end
				local item, timed_out = loop.queue:pop_wait(delay)
				if self.stopping then
					if item ~= nil then
						pending[#pending + 1] = item
					end
					break
				end
				if item ~= nil then
					pending[#pending + 1] = item
				elseif delay ~= nil and timed_out then
					loop.idle_remaining_ms = loop.idle_remaining_ms - delay
					if loop.idle_remaining_ms <= 0 then
						local idle_binding = loop.state.kind ~= "dormant" and loop.state.binding or nil
						if self:background(loop) then
							loop.idle_remaining_ms = self.idle_timeout_ms
						else
							local current = loop.state.kind ~= "dormant" and loop.state.binding or nil
							if current == idle_binding and loop.queue:empty() then
								self:close_session(loop)
							end
						end
					end
				end
			end

			if #pending == 0 then
				-- loop back to wait again (e.g. after idle expiry)
			else
				loop.queue:drain_into(pending)
				local batch = pending
				pending = {}
				local joined = {}
				active_batch = batch
				active_joined = joined

				loop.busy_turn = true
				loop.working_since_ms = bcn.now()
				local pres = batch[1].message.target_presentation
				loop.working_on = type(pres) == "table" and pres.display_name or nil

				local turn_state = { done = false, cancelled = false }
				local monitor_state = { co = coroutine.running(), waiting = false }
				local arrived = false
				local quiet_due = false
				local quiet_handle = nil
				local quiet_seq = 0

				local function wake_monitor()
					if monitor_state.waiting then
						monitor_state.waiting = false
						bcn.wakeup(monitor_state.co)
					end
				end
				loop.monitor_wake = function()
					if self.stopping then
						turn_state.cancelled = true
						if loop.active ~= nil and loop.active.stream ~= nil then
							loop.active.stream:close()
						end
					end
					wake_monitor()
				end
				loop.queue:set_notify(function()
					arrived = true
					wake_monitor()
				end)

				bcn.fork(function()
					local turn_ok, turn_err = pcall(self.turn, self, loop, batch, turn_state)
					if not turn_ok and not turn_state.cancelled then
						local cap = loop.state.kind ~= "dormant" and loop.state.binding and loop.state.binding.capability or nil
						bcn.log.error("agent turn failed (agent=%s actor=%s): %s",
							self.agent.id, loop.actor, redact_literal(tostring(turn_err), cap))
					end
					turn_state.done = true
					wake_monitor()
				end)

				while not turn_state.done do
					if self.stopping and not turn_state.cancelled then
						turn_state.cancelled = true
						if loop.active ~= nil and loop.active.stream ~= nil then
							loop.active.stream:close()
						end
					end
					if arrived or not loop.queue:empty() then
						arrived = false
						if loop.queue:drain_into(pending) > 0 then
							quiet_seq = quiet_seq + 1
							local seq = quiet_seq
							if quiet_handle ~= nil then
								quiet_handle.cancel()
								quiet_handle = nil
								active_quiet_handle = nil
							end
							quiet_due = false
							local handle = bcn.timeout(STEER_QUIET_MS, function()
								if quiet_seq == seq then
									quiet_handle = nil
									active_quiet_handle = nil
									quiet_due = true
									wake_monitor()
								end
							end)
							if quiet_seq == seq and not turn_state.done then
								quiet_handle = handle
								active_quiet_handle = handle
							else
								handle.cancel()
							end
						end
					end
					if quiet_due and not turn_state.done then
						quiet_due = false
						if #pending > 0 and self:steer(loop, pending) then
							for i = 1, #pending do
								joined[#joined + 1] = pending[i]
							end
							pending = {}
						end
					end
					if not turn_state.done and not arrived and not quiet_due and loop.queue:empty()
						and not (self.stopping and not turn_state.cancelled) then
						monitor_state.waiting = true
						bcn.wait(monitor_state.co)
						monitor_state.waiting = false
					end
				end

				loop.queue:set_notify(nil)
				loop.monitor_wake = nil
				quiet_seq = quiet_seq + 1
				if quiet_handle ~= nil then
					quiet_handle.cancel()
					quiet_handle = nil
					active_quiet_handle = nil
				end
				loop.queue:drain_into(pending)
				active_batch = nil
				active_joined = nil
				for _, item in ipairs(batch) do
					item.runtime.pending = item.runtime.pending - 1
					wake_retire(item.runtime)
				end
				for _, item in ipairs(joined) do
					item.runtime.pending = item.runtime.pending - 1
					wake_retire(item.runtime)
				end
				loop.busy_turn = false
				loop.working_since_ms = nil
				loop.working_on = nil
				loop.idle_remaining_ms = self.idle_timeout_ms

				local binding = loop.state.kind ~= "dormant" and loop.state.binding or nil
				if binding ~= nil then
					wake_retire(binding.runtime)
				end
				if binding ~= nil
					and binding.runtime.state ~= "running"
					and #pending == 0
					and loop.queue:empty() then
					if self.stopping or not self:background(loop) then
						local current = loop.state.kind ~= "dormant" and loop.state.binding or nil
						if current == binding and #pending == 0 and loop.queue:empty() then
							self:close_session(loop, self.stopping and SHUTDOWN_STOP_TIMEOUT_MS or DEFAULT_TIMEOUT_MS)
						end
					end
				end
			end
		end
	end)

	loop.queue:set_notify(nil)
	loop.monitor_wake = nil
	if active_quiet_handle ~= nil then
		active_quiet_handle.cancel()
		active_quiet_handle = nil
	end
	loop.busy_turn = false
	loop.working_since_ms = nil
	loop.working_on = nil
	if active_batch ~= nil then
		for _, item in ipairs(active_batch) do
			item.runtime.pending = item.runtime.pending - 1
			wake_retire(item.runtime)
		end
		active_batch = nil
	end
	if active_joined ~= nil then
		for _, item in ipairs(active_joined) do
			item.runtime.pending = item.runtime.pending - 1
			wake_retire(item.runtime)
		end
		active_joined = nil
	end
	loop.queue:drain_into(pending)
	for _, item in ipairs(pending) do
		item.runtime.pending = item.runtime.pending - 1
		wake_retire(item.runtime)
	end
	self:close_session(loop, self.stopping and SHUTDOWN_STOP_TIMEOUT_MS or DEFAULT_TIMEOUT_MS)
	if not ok then
		error(run_err, 0)
	end
end

function AgentLoop:stop()
	self.stopping = true
	for runtime in pairs(self.retiring_runtimes) do
		wake_retire(runtime)
	end
	if self.recover_timer ~= nil then
		self.recover_timer.cancel()
		self.recover_timer = nil
	end
	for _, loop in pairs(self.actor_loops) do
		loop.queue:close()
		if loop.sleep_co ~= nil then
			local co = loop.sleep_co
			loop.sleep_co = nil
			bcn.wakeup(co)
		end
		if loop.monitor_wake ~= nil then
			loop.monitor_wake()
		end
		if loop.active ~= nil and loop.active.stream ~= nil then
			loop.active.stream:close()
		end
	end
	local co = coroutine.running()
	while self.active_loops > 0 do
		self.loop_waiters[#self.loop_waiters + 1] = co
		bcn.wait(co)
	end
	while self.teardowns > 0 do
		self.teardown_waiters[#self.teardown_waiters + 1] = co
		bcn.wait(co)
	end
end

return loop_mod
