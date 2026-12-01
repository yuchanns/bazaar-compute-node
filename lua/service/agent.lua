-- One agent: its configuration, conversations, runtimes, ActorLoop, activity and
-- everything that answers for them.
local bcn = require "bcn"
local channels = require "agent.channels"
local runtimes_mod = require "agent.runtimes"
local loop_mod = require "agent.loop"
local activity_mod = require "agent.activity"
local messages = require "agent.messages"
local reminders = require "agent.reminders"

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

-- db runs a storage operation as the agent, in the databases the channel metadata
-- scope resolves to, or the default one when scope is nil.
local function db(scope, name, ...)
	return bcn.db.messages[name](scope, self, config.name, ...)
end

local function rem_db(scope, name, ...)
	return bcn.db.reminders[name](scope, ...)
end

-- each thread's operations run in arrival order, as 0.3's per-thread locks keep them
local function thread_queue(thread)
	return bcn.queue(thread)
end

local DEFAULT_ONLY = { false }

local function scope_key(scope)
	if type(scope) ~= "table" or next(scope) == nil then
		return ""
	end
	local keys = {}
	for k in pairs(scope) do
		keys[#keys + 1] = type(k) == "string" and k or tostring(k)
	end
	if #keys > 1 then
		table.sort(keys)
	end
	for i = 1, #keys do
		local ks = keys[i]
		keys[i] = ks .. "=" .. tostring(scope[ks])
	end
	return table.concat(keys, "\0")
end

-- candidate_scopes lists every known database metadata scope for this agent:
-- observed inbound scopes, embedder background scopes (if configured), and false (default nil).
local function candidate_scopes()
	local has_observed = agent ~= nil and next(agent.scopes) ~= nil
	if not has_observed and bcn.background == nil then
		return DEFAULT_ONLY
	end
	local list, seen = {}, {}
	if has_observed then
		for key, scope in pairs(agent.scopes) do
			seen[key] = true
			list[#list + 1] = scope
		end
	end
	if bcn.background then
		local ok, sets = pcall(bcn.background, "unread.recover")
		if ok and type(sets) == "table" then
			for i = 1, #sets do
				local scope = sets[i]
				local key = scope_key(scope)
				if not seen[key] then
					seen[key] = true
					list[#list + 1] = key ~= "" and scope or false
				end
			end
		end
	end
	if not seen[""] then
		list[#list + 1] = false
	end
	return list
end

local function resolve_thread_scope(thread)
	if agent then
		local cached = agent.thread_scopes[thread]
		if cached ~= nil then
			local scope = cached or nil
			local ok, found = pcall(db, scope, "get_thread", thread)
			if ok and found ~= nil then
				return true, scope
			end
		end
	end
	local scopes = candidate_scopes()
	for i = 1, #scopes do
		local scope = scopes[i] or nil
		local ok, found = pcall(db, scope, "get_thread", thread)
		if ok and found ~= nil then
			if agent then
				agent:remember_scope(thread, scope)
			end
			return true, scope
		end
	end
	return false, nil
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
			activity = activity_mod.new(info, agent, runtimes, actor_loop)
			agent.wake = function(message, connection, runtime, scope)
				return actor_loop:wake(message, connection, runtime, scope)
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
		agent:apply(values.channel or {})
		runtimes:apply(values.harness or {}, function()
			bcn.fork(function()
				actor_loop:recover()
			end)
		end, function(runtime)
			actor_loop:retire_runtime(runtime)
		end)
	end,
	-- messages_request handles bcc message/inbox/thread commands routed via .supervisor
	messages_request = function(payload)
		return msg_service:dispatch(payload)
	end,
	-- reminder_request handles bcc reminder commands routed via .supervisor
	reminder_request = function(payload)
		return rem_service:dispatch(payload)
	end,
	-- reminder_due is dispatched by .reminder when scheduled reminders reach their fire instant
	reminder_due = function(snapshots, scope)
		return rem_service:handle_due(snapshots, scope)
	end,
	-- recover_unread is dispatched at startup for threads with unread notifying messages
	recover_unread = function(message, scope)
		if agent and type(message) == "table" and type(message.thread_id) == "string" then
			agent:remember_scope(bcn.actor.thread(message.thread_id), scope)
			pcall(agent.wake, message, nil, nil, scope)
		end
	end,
	-- bind_session / unbind_session track active runtime sessions for bcc verification
	bind_session = function(actor, binding)
		msg_service:bind_session(actor, binding)
	end,
	unbind_session = function(actor, session_id)
		msg_service:unbind_session(actor, session_id)
	end,
	-- inbound(message) comes from a channel instance of this agent
	inbound = function(message)
		agent:inbound(bcn.caller(), message)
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
	-- audit receives subscribed .audit records for agent-activity tracking
	audit = function(record)
		if activity ~= nil then
			activity:observe(record)
		end
	end,
	-- activity returns this agent's 0.3 Activity snapshot
	activity = function(include_quota)
		if activity == nil then
			return nil
		end
		return activity:snapshot(include_quota ~= false)
	end,
	-- inspect_harnesses runs optional inspect on each running harness instance
	inspect_harnesses = function(timeout_ms)
		local out = {}
		if runtimes == nil or runtimes.configured == nil then
			return out
		end
		local timeout = timeout_ms or 60000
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
	owns = function(thread)
		local owned = resolve_thread_scope(thread)
		return owned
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
					for _, target in ipairs(catalog.targets) do
						local key = target.thread_id or target.target
						if key == nil or not seen[key] then
							if key ~= nil then
								seen[key] = true
							end
							if agent and target.thread_id ~= nil then
								agent:remember_scope(bcn.actor.thread(target.thread_id), scope)
							end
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
	review_contact = function(thread, decision)
		return thread_queue(thread)(function()
			local owned, scope = resolve_thread_scope(thread)
			if not owned then
				scope = nil
			end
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
	bcn.audit.subscribe()
end)
