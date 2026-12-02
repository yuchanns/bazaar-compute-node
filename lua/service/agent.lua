-- One agent: its configuration, conversations and everything that answers for them.
local bcn = require "bcn"

local id = ...
local self = bcn.actor.agent(id)
local config

local function db(name, ...)
	return bcn.db.messages[name](nil, self, config.name, ...)
end


-- publish is collaboration's _publish: a runtime event in the shared audit shape
local function publish(event_name, correlation, metadata)
	local at_ms = bcn.now()
	correlation.node_id = id
	bcn.audit.publish(event_name, { agent_id = id, channel = correlation.channel, thread_id = correlation.thread_id }, {
		event_name = event_name, state = "completed", created_at_ms = at_ms, correlation = correlation, metadata = metadata,
	}, at_ms)
end

-- each thread's operations run in arrival order, as 0.3's per-thread locks keep them
local function thread_queue(thread)
	return bcn.queue(thread)
end

bcn.start({
	configure = function(agent)
		config = agent
	end,
	stop = function()
		bcn.exit()
	end,
	owns = function(thread)
		return db("get_thread", thread) ~= nil
	end,
	pending_contacts = function()
		return db("inbox_catalog", nil, 0, "pending").targets
	end,
	review_contact = function(thread, decision)
		return thread_queue(thread)(function()
			local session = db("review_contact", thread, decision, bcn.now())
			local target = db("resolve_targets", session.canonical_target)[1]
			publish("channel.session.reviewed", {
				thread_id = bcn.actor.id(thread), channel = session.channel, channel_session_id = session.id,
			}, {
				thread_id = bcn.actor.id(thread), review = decision, target = session.canonical_target,
				target_name = target.display_target,
			})
			return session.review
		end)
	end,
	setting = function(key)
		return db("get_setting", key)
	end,
	set_setting = function(key, value)
		db("set_setting", key, value, bcn.now())
		-- the value is not recorded: it is the operator's words, not a fact
		publish("setting.changed", {}, { key = key })
	end,
}, function()
	bcn.register(".agent." .. id)
end)
