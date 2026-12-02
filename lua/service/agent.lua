-- One agent: its configuration, conversations and everything that answers for them.
local bcn = require "bcn"
local channels = require "agent.channels"
local messages = require "agent.messages"
local reminders = require "agent.reminders"

local id = ...
local self = bcn.actor.agent(id)
local config
local agent
local msg_service
local rem_service
local wrapper_mode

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

local function scope_key(scope)
	if type(scope) ~= "table" or next(scope) == nil then
		return ""
	end
	local keys = {}
	for k in pairs(scope) do
		keys[#keys + 1] = tostring(k)
	end
	table.sort(keys)
	local parts = {}
	for i = 1, #keys do
		parts[i] = keys[i] .. "=" .. tostring(scope[keys[i]])
	end
	return table.concat(parts, "\0")
end

-- candidate_scopes lists every known database metadata scope for this agent:
-- observed inbound scopes, embedder background scopes (if configured), and nil (default).
local function candidate_scopes()
	local list, seen = {}, {}
	local function add(scope)
		local key = scope_key(scope)
		if seen[key] then
			return
		end
		seen[key] = true
		list[#list + 1] = { scope = key ~= "" and scope or nil }
	end
	if agent then
		for _, scope in pairs(agent.scopes) do
			add(scope)
		end
	end
	if bcn.background then
		local ok, sets = pcall(bcn.background, "unread.recover")
		if ok and type(sets) == "table" then
			for _, scope in ipairs(sets) do
				add(scope)
			end
		end
	end
	add(nil)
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
	for _, entry in ipairs(candidate_scopes()) do
		local ok, found = pcall(db, entry.scope, "get_thread", thread)
		if ok and found ~= nil then
			if agent then
				agent:remember_scope(thread, entry.scope)
			end
			return true, entry.scope
		end
	end
	return false, nil
end

local quit = bcn.quit
bcn.quit = function()
	if msg_service then
		msg_service:stop()
	end
	if rem_service then
		rem_service:stop()
	end
	if config and config.workspace and wrapper_mode ~= nil then
		pcall(bcn.native, ".bcc", "wrapper.remove", config.workspace)
		wrapper_mode = nil
	end
	if agent then
		agent:stop()
	end
	quit()
end

bcn.start({
	configure = function(values)
		config = values
		if not agent then
			local info = { id = id, name = values.name, mode = values.mode, workspace = values.workspace }
			agent = channels.new(info, db)
			msg_service = messages.new(info, db, agent)
			rem_service = reminders.new(info, db, rem_db, agent, msg_service)
		else
			agent.agent.name = values.name
			agent.agent.mode = values.mode
			agent.agent.workspace = values.workspace
		end
		if wrapper_mode ~= values.mode then
			bcn.native(".bcc", "wrapper.install", values.workspace, id, values.mode)
			wrapper_mode = values.mode
		end
		agent:apply(values.channel or {})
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
			pcall(agent.wake, message, nil)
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
	-- request_approval(request, timeout_ms) asks the channel the request's bot speaks
	-- through, and answers what it decided
	request_approval = function(request, timeout_ms)
		return agent:request_approval(request, timeout_ms)
	end,
	plugin = function(instance, address)
		agent:plugin(instance, address)
	end,
	owns = function(thread)
		local owned = resolve_thread_scope(thread)
		return owned
	end,
	pending_contacts = function()
		local scopes = candidate_scopes()
		if #scopes == 1 and scopes[1].scope == nil then
			return db(nil, "inbox_catalog", nil, 0, "pending").targets
		end
		local merged, seen = {}, {}
		local any_ok, first_err = false, nil
		for _, entry in ipairs(scopes) do
			local ok, catalog = pcall(db, entry.scope, "inbox_catalog", nil, 0, "pending")
			if ok and type(catalog) == "table" then
				any_ok = true
				for _, target in ipairs(catalog.targets or {}) do
					local key = target.thread_id or target.target
					if key == nil or not seen[key] then
						if key ~= nil then
							seen[key] = true
						end
						if agent and target.thread_id ~= nil then
							agent:remember_scope(bcn.actor.thread(target.thread_id), entry.scope)
						end
						merged[#merged + 1] = target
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
end)
