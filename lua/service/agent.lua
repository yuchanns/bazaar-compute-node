-- One agent: its configuration, conversations, runtimes, ActorLoop, activity and
-- everything that answers for them.
local bcn = require "bcn"
local channels = require "agent.channels"
local runtimes_mod = require "agent.runtimes"
local loop_mod = require "agent.loop"
local activity_mod = require "agent.activity"
local messages = require "agent.messages"
local reminders = require "agent.reminders"
local scope_mod = require "agent.scope"

local id = ...
local self = bcn.actor.agent(id)
local config
local agent
local runtimes
local actor_loop
local activity
local msg_service
local rem_service
local wrapper_mode
local wrapper_dir
local bcn_endpoint
local channels_started = false
local initial_notices = nil

-- db runs a storage operation as the agent, in the databases the channel metadata
-- scope resolves to, or the default one when scope is nil.
local function db(scope, name, ...)
	return bcn.db.messages[name](scope, self, config.name, ...)
end

local function rem_db(scope, name, ...)
	return bcn.db.reminders[name](scope, ...)
end

-- serialize each thread's operations in arrival order
local function thread_queue(scope, thread)
	return bcn.queue(scope_mod.scoped(scope_mod.key(scope), thread))
end

local DEFAULT_ONLY = { false }
local DEFAULT_INSPECT_TIMEOUT_MS <const> = 60000

-- candidate_scopes lists every known database metadata scope for this agent:
-- observed inbound scopes plus embedder background scopes (when configured),
-- falling back to false (default nil scope) only when no background scopes are configured.
local function candidate_scopes()
	local has_observed = agent ~= nil and next(agent.scopes) ~= nil
	local ok, sets = pcall(bcn.background, "unread.recover")
	local has_background = ok and type(sets) == "table"
	if not has_observed and not has_background then
		return DEFAULT_ONLY
	end
	local list, seen = {}, {}
	if has_observed then
		for key, scope in pairs(agent.scopes) do
			seen[key] = true
			list[#list + 1] = scope
		end
	end
	if has_background then
		for i = 1, #sets do
			local s = sets[i]
			local key = scope_mod.key(s)
			if not seen[key] then
				seen[key] = true
				list[#list + 1] = key ~= "" and s or false
			end
		end
	end
	if not has_background and not seen[""] then
		list[#list + 1] = false
	end
	return list
end

local function resolve_thread_scope(thread, explicit_scope)
	if explicit_scope ~= nil then
		local scope = scope_mod.copy(explicit_scope)
		local ok, found = pcall(db, scope, "get_thread", thread)
		if ok and found ~= nil then
			if agent then
				agent:remember_scope(thread, scope)
			end
			return true, scope, false
		end
		return false, nil, false
	end
	local checked, matches = {}, {}
	local function probe(scope)
		local norm, sk = scope_mod.copy_and_key(scope)
		if checked[sk] then
			return
		end
		checked[sk] = true
		local ok, found = pcall(db, norm, "get_thread", thread)
		if ok and found ~= nil then
			if agent then
				agent:remember_scope(thread, norm)
			end
			matches[#matches + 1] = norm or false
		end
	end
	if agent then
		local by_scope = agent.thread_scopes[thread]
		if by_scope ~= nil then
			for _, cached in pairs(by_scope) do
				probe(cached or nil)
			end
		end
	end
	local scopes = candidate_scopes()
	for i = 1, #scopes do
		probe(scopes[i] or nil)
	end
	if #matches == 0 then
		return false, nil, false
	end
	if #matches > 1 then
		return true, nil, true
	end
	return true, matches[1] or nil, false
end

-- reconcile_attachments removes orphaned managed files from <workspace>/attachments
-- once during startup strictly before channels have ever started downloading.
local function reconcile_attachments(workspace)
	if channels_started or bcn.getenv("bcn_db") ~= "on" then
		return
	end
	if type(workspace) ~= "string" or workspace == "" then
		return
	end
	local scopes = DEFAULT_ONLY
	local ok, sets = pcall(bcn.background, "attachments.reconcile")
	if not ok then
		bcn.log.error("attachments reconcile scopes failed (agent=%s): %s", id, tostring(sets))
		return
	end
	if sets ~= nil then
		if type(sets) ~= "table" or #sets == 0 then
			return
		end
		local list, seen = {}, {}
		for i = 1, #sets do
			local s = sets[i]
			local key = scope_mod.key(s)
			if not seen[key] then
				seen[key] = true
				list[#list + 1] = key ~= "" and s or false
			end
		end
		scopes = list
	end
	local referenced, seen = {}, {}
	for i = 1, #scopes do
		local scope = scopes[i] or nil
		local ok, paths = pcall(db, scope, "ready_attachment_paths")
		if not ok then
			bcn.log.error("attachments reconcile query failed (agent=%s): %s", id, tostring(paths))
			return
		end
		if type(paths) == "table" then
			for _, p in ipairs(paths) do
				if type(p) == "string" and p ~= "" and not seen[p] then
					seen[p] = true
					referenced[#referenced + 1] = p
				end
			end
		end
	end
	local ok, err = pcall(bcn.native, ".bcc", "attachments.reconcile", workspace, referenced)
	if not ok then
		bcn.log.error("attachments reconcile cleanup failed (agent=%s): %s", id, tostring(err))
		return
	end
end

local quit = bcn.quit
bcn.quit = function()
	if actor_loop then
		actor_loop.stopping = true
	end
	if msg_service then
		msg_service:stop()
	end
	if rem_service then
		rem_service:stop()
	end
	if actor_loop then
		actor_loop:stop()
	end
	if runtimes then
		runtimes:stop(function(runtime)
			if actor_loop then
				actor_loop:retire_runtime(runtime)
			end
		end)
	end
	if config and config.workspace and wrapper_mode ~= nil then
		pcall(bcn.native, ".bcc", "wrapper.remove", config.workspace)
		wrapper_mode = nil
	end
	if agent then
		agent:stop()
	end
	pcall(bcn.audit.unsubscribe)
	quit()
end

bcn.start({
	configure = function(values)
		config = values
		if not agent then
			local info = { id = id, name = values.name, mode = values.mode, workspace = values.workspace }
			agent = channels.new(info, db)
			runtimes = runtimes_mod.new(info)
			msg_service = messages.new(info, db, agent)
			rem_service = reminders.new(info, db, rem_db, agent, msg_service)
			actor_loop = loop_mod.new(info, db, rem_db, agent, runtimes, msg_service, candidate_scopes)
			if initial_notices ~= nil then
				for k, item in pairs(initial_notices) do
					actor_loop:set_notice(k, item.text, item.seq)
				end
				initial_notices = nil
			end
			activity = activity_mod.new(info, agent, runtimes, actor_loop)
			agent.wake = function(message, connection, runtime, scope, sk)
				return actor_loop:wake(message, connection, runtime, scope, sk)
			end
		else
			agent.agent.name = values.name
			agent.agent.mode = values.mode
			agent.agent.workspace = values.workspace
		end
		if wrapper_mode ~= values.mode then
			local _, dir, ep = bcn.native(".bcc", "wrapper.install", values.workspace, id, values.mode)
			wrapper_dir = dir
			bcn_endpoint = ep or ""
			wrapper_mode = values.mode
		end
		actor_loop:set_config(values, wrapper_dir, bcn_endpoint)
		if not channels_started then
			reconcile_attachments(values.workspace)
			channels_started = true
		end
		local function recover_unread()
			bcn.fork(function()
				actor_loop:recover()
			end)
		end
		local failures = agent:apply(values.channel or {}, recover_unread)
		if agent.stopped then
			return failures
		end
		local harness_failures = runtimes:apply(values.harness or {}, recover_unread, function(runtime)
			actor_loop:retire_runtime(runtime)
		end)
		table.move(harness_failures, 1, #harness_failures, #failures + 1, failures)
		return failures
	end,
	-- messages_request handles bcc message/inbox/thread commands routed via .supervisor
	messages_request = function(payload)
		return bcn.json.encode(msg_service:dispatch(payload))
	end,
	-- reminder_request handles bcc reminder commands routed via .supervisor
	reminder_request = function(payload)
		return bcn.json.encode(rem_service:dispatch(payload))
	end,
	-- reminder_due is dispatched by .reminder when scheduled reminders reach their fire instant
	reminder_due = function(snapshots, scope)
		return rem_service:handle_due(snapshots, scope)
	end,
	-- recover_unread is dispatched at startup for threads with unread notifying messages
	recover_unread = function(message, scope)
		return actor_loop ~= nil and actor_loop:recover_message(message, scope) or false
	end,
	-- bind_session / unbind_session track active runtime sessions for bcc verification
	bind_session = function(actor, binding)
		msg_service:bind_session(actor, binding)
	end,
	unbind_session = function(actor, session_id, scope)
		msg_service:unbind_session(actor, session_id, scope)
	end,
	-- inbound(message) comes from a channel instance of this agent; a call
	-- waits for the storage transaction to commit and returns ("ok", receipt)
	-- or ("error", message, code), while a one-way send stays asynchronous.
	inbound = function(message)
		local sync = bcn.has_session()
		if agent == nil then
			if sync then
				return "error", "agent is not configured", "CHANNEL_NOT_READY"
			end
			return
		end
		return agent:inbound(bcn.caller(), message, sync)
	end,
	-- turn_event(stream_id, event) comes from a harness instance of this agent
	turn_event = function(stream_id, event)
		local runtime = runtimes and runtimes:sender_of(bcn.caller()) or nil
		if runtime ~= nil and actor_loop ~= nil then
			actor_loop:handle_turn_event(runtime, stream_id, event)
		end
	end,
	-- harness_expire(session_id) comes from a harness instance when its instructions or skills changed
	harness_expire = function(session_id)
		local runtime = runtimes and runtimes:sender_of(bcn.caller()) or nil
		if runtime ~= nil and actor_loop ~= nil then
			actor_loop:handle_expire(runtime, session_id)
		end
	end,
	-- channel_session(id) lets a channel read back the review of a conversation it
	-- named id, and the thread the agent keeps it as
	channel_session = function(channel_session_id, thread_id, scope)
		local connection = agent:sender_of(bcn.caller())
		if connection == nil then
			bcn.error("FORBIDDEN", "only this agent's channels read its conversations")
		end
		local session = db(scope, "get_channel_session", agent:local_id("channel-session", channel_session_id))
		if session == nil then
			return nil
		end
		return { review = session.review, thread_id = thread_id and agent:local_id("bcn-session", thread_id) }
	end,
	-- request_approval handles both harness ApprovalRequests (via ApprovalRoute) and
	-- direct ChannelApprovalRequests.
	request_approval = function(request, timeout_ms)
		local runtime = runtimes and runtimes:sender_of(bcn.caller()) or nil
		if runtime ~= nil and actor_loop ~= nil then
			return actor_loop:handle_approval(runtime, request, timeout_ms)
		end
		return agent:request_approval(request, timeout_ms)
	end,
	-- audit receives subscribed .audit activity fields for this agent
	audit = function(event_name, occurred_at_ms, a, b, c, d, e, f)
		if activity ~= nil then
			activity:observe(event_name, occurred_at_ms, a, b, c, d, e, f)
		end
	end,
	-- activity returns this agent's current activity snapshot
	activity = function(include_quota)
		if activity == nil then
			return nil
		end
		return activity:snapshot(include_quota ~= false)
	end,
	-- inspect_harnesses runs optional inspect on each running harness instance
	inspect_harnesses = function(timeout_ms)
		local out = {}
		if runtimes == nil then
			return out
		end
		local timeout = timeout_ms or DEFAULT_INSPECT_TIMEOUT_MS
		for _, entry in ipairs(runtimes.configured) do
			local runtime = runtimes.runtimes[entry.key]
			if runtime ~= nil and runtime.state == "running" and runtime.address ~= nil then
				local ok, res = pcall(bcn.call, runtime.address, "inspect", config.workspace, timeout)
				out[#out + 1] = {
					kind = entry.kind,
					connection = entry.key,
					result = ok and res or { available = false, error = tostring(res) },
				}
			end
		end
		return out
	end,
	plugin = function(instance, address)
		if runtimes and runtimes:plugin(instance, address, function(runtime, new_addr)
			if actor_loop then
				actor_loop:on_runtime_replaced(runtime, new_addr)
			end
		end) then
			return
		end
		agent:plugin(instance, address)
	end,
	owns = function(thread, scope)
		local owned, _, ambiguous = resolve_thread_scope(thread, scope)
		return owned, ambiguous
	end,
	pending_contacts = function()
		local scopes = candidate_scopes()
		if #scopes == 1 and scopes[1] == false then
			return db(nil, "inbox_catalog", nil, 0, "pending").targets
		end
		local merged, seen = {}, {}
		local any_ok, first_err = false, nil
		for i = 1, #scopes do
			local scope = scopes[i] or nil
			local ok, catalog = pcall(db, scope, "inbox_catalog", nil, 0, "pending")
			if ok and type(catalog) == "table" then
				any_ok = true
				if catalog.targets ~= nil then
					local sk = scope_mod.key(scope)
					local meta = scope or {}
					for _, target in ipairs(catalog.targets) do
						local key = target.thread_id or target.target
						local skey = key ~= nil and scope_mod.scoped(sk, key) or nil
						if skey == nil or not seen[skey] then
							if skey ~= nil then
								seen[skey] = true
							end
							if agent and target.thread_id ~= nil then
								agent:remember_scope(bcn.actor.thread(target.thread_id), scope, sk)
							end
							target.metadata = meta
							merged[#merged + 1] = target
						end
					end
				end
			elseif first_err == nil then
				first_err = catalog
			end
		end
		if not any_ok and first_err ~= nil then
			error(first_err, 0)
		end
		return merged
	end,
	review_contact = function(thread, decision, explicit_scope)
		local owned, scope, ambiguous = resolve_thread_scope(thread, explicit_scope)
		if ambiguous then
			bcn.error("AMBIGUOUS_THREAD", "thread exists in multiple metadata scopes; specify metadata to review it")
		end
		if not owned then
			scope = explicit_scope
		end
		return thread_queue(scope, thread)(function()
			local session, previous = db(scope, "review_contact", thread, decision, bcn.now())
			local target = db(scope, "resolve_target", session.canonical_target)
			agent:publish("channel.session.reviewed", "completed", {
				thread_id = bcn.actor.id(thread), channel = session.channel, channel_session_id = session.id,
			}, {
				thread_id = bcn.actor.id(thread), review = decision, target = session.canonical_target,
				target_name = target.display_target,
			})
			if session.review ~= previous then
				agent:reviewed { agent_id = id, thread_id = bcn.actor.id(thread), review = session.review }
				if session.review == "approved" and actor_loop ~= nil then
					bcn.fork(function()
						actor_loop:recover(thread, scope)
					end)
				end
			end
			return session.review
		end)
	end,
	set_notice = function(key, text, seq)
		if actor_loop ~= nil then
			actor_loop:set_notice(key, text, seq)
			return
		end
		if type(key) ~= "string" or key == "" then
			return
		end
		seq = tonumber(seq) or 0
		if initial_notices == nil then
			initial_notices = {}
		end
		local prev = initial_notices[key]
		if prev ~= nil and seq > 0 and seq < prev.seq then
			return
		end
		initial_notices[key] = { text = text, seq = seq }
	end,
	setting = function(key)
		return db(nil, "get_setting", key)
	end,
	set_setting = function(key, value)
		db(nil, "set_setting", key, value, bcn.now())
		-- the value is not recorded: it is the operator's words, not a fact
		agent:publish("setting.changed", "completed", {}, { key = key })
	end,
}, function()
	bcn.register(".agent." .. id)
	bcn.audit.subscribe("activity", id)
end)
