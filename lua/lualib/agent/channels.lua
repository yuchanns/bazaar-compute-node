-- One agent's channels: the plugin instances its configuration names, the messages
-- they bring in, and every send, DM address and approval routed back to the one that
-- speaks for a conversation.
local spacenet = require "spacenet"
local bcn = require "bcn"
local provider_util = require "agent.provider"
local sender = require "agent.sender"
local scope_mod = require "agent.scope"

local handle, same, options = provider_util.handle, provider_util.same, provider_util.options

local channels = {}
local EMPTY = {}

local function by_priority_key(a, b)
	if a.priority ~= b.priority then
		return a.priority < b.priority
	end
	return a.key < b.key
end

local function by_priority(a, b)
	return a.priority < b.priority
end

local function new_buffer()
	return { head = 1, tail = 0 }
end

local function push_buffer(buf, msg)
	local tail = buf.tail + 1
	buf.tail = tail
	buf[tail] = msg
end

local Channels = {}
Channels.__index = Channels

-- new(agent, db) is the channels of agent {id, name, workspace}; db(name, ...) runs a
-- storage operation as the agent.
function channels.new(agent, db)
	return setmetatable({
		agent = agent,
		db = db,
		configured = {}, -- ordered list of { key, kind, priority }
		connections = {}, -- key → connection
		retries = {}, -- key → retry state of a channel that could not connect
		addresses = {}, -- instance address → connection
		turns = {}, -- session_id → { turn_id → { thread_id → { key, target } } }
		ingress = setmetatable({}, { __mode = "v" }), -- scoped thread_id → ingress queue
		post_ingress = {}, -- scoped thread_id → post-commit FIFO buffer
		thread_scopes = {}, -- actor thread → { [scope_key] = canonical scope table or false }
		scopes = {}, -- canonical key → scope table
		pending = 0,
		-- wake(message, connection, runtime, scope) is the ActorLoop's, once it runs
		wake = function() end,
	}, Channels)
end

-- intern_scope returns the cached canonical scope table (or nil for default scope)
-- and its canonical scope key, copying scope only on cache miss.
function Channels:intern_scope(scope, sk)
	if type(scope) ~= "table" or next(scope) == nil then
		return nil, ""
	end
	if sk == nil then
		sk = scope_mod.key(scope)
	end
	local canonical = self.scopes[sk]
	if canonical == nil then
		canonical = scope_mod.copy(scope)
		self.scopes[sk] = canonical
	end
	return canonical, sk
end

function Channels:remember_scope(thread, scope, sk)
	local canonical
	canonical, sk = self:intern_scope(scope, sk)
	if thread ~= nil then
		local val = canonical or false
		local by_scope = self.thread_scopes[thread]
		if by_scope == nil then
			self.thread_scopes[thread] = { [sk] = val }
		else
			by_scope[sk] = val
		end
	end
	return canonical, sk
end

-- single_thread_scope returns the unique remembered scope for thread, or nil if none
-- or ambiguous across multiple scopes.
function Channels:single_thread_scope(thread)
	local by_scope = self.thread_scopes[thread]
	if by_scope == nil then
		return nil
	end
	local k, v = next(by_scope)
	if k == nil or next(by_scope, k) ~= nil then
		return nil
	end
	if v == false then
		return nil
	end
	return v
end

-- local_id derives a provider ID scoped to this agent.
function Channels:local_id(kind, id)
	return bcn.uuid.v5(bcn.uuid.url, "bcn:" .. self.agent.id .. ":" .. kind .. ":" .. id)
end

local function configured_entry(list, key)
	for i = 1, #list do
		if list[i].key == key then
			return list[i]
		end
	end
	return nil
end

local function connection_entry(connection)
	return { key = connection.key, kind = connection.kind, options = connection.options, priority = connection.priority }
end

function Channels:instance(key)
	return self.agent.id .. "/channel:" .. key
end

function Channels:sender_of(address)
	return self.addresses[handle(address)]
end

function Channels:detach(connection, addr)
	connection.state = "stopped"
	connection.buffered = nil
	if self.connections[connection.key] == connection then
		self.connections[connection.key] = nil
	end
	addr = addr or connection.address
	if addr ~= nil then
		self.addresses[handle(addr)] = nil
	end
end

function Channels:notify_connected(connection)
	if self.on_connected ~= nil then
		local ok, err = pcall(self.on_connected, connection)
		if not ok then
			bcn.log.error("agent %s channel %s connected callback failed: %s", self.agent.id, connection.key, tostring(err))
		end
	end
end

-- apply reconciles configured channel providers: each provider is keyed as
-- <kind>:<position among its kind>; changed providers are replaced and order
-- changes apply in place. A channel that fails to connect fails alone and retries
-- with cycling backoff until it connects or leaves configuration.
function Channels:apply(providers, on_connected)
	local wanted, positions, ordered = {}, {}, table.create(#providers)
	for priority, provider in ipairs(providers) do
		local position = positions[provider.kind] or 0
		positions[provider.kind] = position + 1
		local key = provider.kind .. ":" .. position
		local entry = { key = key, kind = provider.kind, options = options(provider), priority = priority - 1 }
		wanted[key] = entry
		ordered[priority] = entry
	end
	self.configured = ordered
	if on_connected ~= nil then
		self.on_connected = on_connected
	end
	for key, retry in pairs(self.retries) do
		local entry = wanted[key]
		if entry ~= nil and same(entry.options, retry.entry.options) then
			retry.entry.priority = entry.priority
			retry.want = nil
		elseif retry.connecting then
			retry.want = entry or false
		else
			if retry.timer ~= nil then retry.timer() end
			self.retries[key] = nil
		end
	end
	local to_retire = {}
	for key, connection in pairs(self.connections) do
		local entry = wanted[key]
		if entry == nil or not same(entry.options, connection.options) then
			to_retire[#to_retire + 1] = connection
		else
			connection.priority = entry.priority
		end
	end
	for _, connection in ipairs(to_retire) do
		self:retire(connection)
	end
	local failures = {}
	for i = 1, #ordered do
		if self.stopped then break end
		local entry = ordered[i]
		if self.connections[entry.key] == nil and self.retries[entry.key] == nil then
			local err = self:attempt({ entry = entry })
			if err ~= nil then
				failures[#failures + 1] = entry.key .. ": " .. tostring(err)
			end
		end
	end
	return failures
end

function Channels:attempt(retry)
	local entry = retry.entry
	if self.stopped then
		retry.connecting = false
		self.retries[entry.key] = nil
		return
	end
	self.retries[entry.key] = retry
	retry.connecting = true
	local ok, result = pcall(self.connect, self, entry)
	if retry.want ~= nil then
		retry.want = nil
		if ok then self:retire(result) end
		local current = configured_entry(self.configured, entry.key)
		retry.want = nil
		if current == nil or self.stopped then
			retry.connecting = false
			self.retries[entry.key] = nil
			return
		end
		retry.entry, retry.delay = current, nil
		return self:attempt(retry)
	end
	retry.connecting = false
	if not ok then
		self:retry_later(retry, result)
		return result
	end
	self.retries[entry.key] = nil
	self:notify_connected(result)
end

function Channels:retry_later(retry, err)
	local entry = retry.entry
	if self.stopped then
		self.retries[entry.key] = nil
		return
	end
	local prev = self.retries[entry.key]
	if prev ~= nil and prev ~= retry and prev.timer ~= nil then prev.timer() end
	if retry.timer ~= nil then retry.timer() end
	retry.delay = provider_util.retry_delay(retry.delay)
	self.retries[entry.key] = retry
	bcn.log.error("agent %s channel %s failed, retrying in %dms: %s",
		self.agent.id, entry.key, retry.delay, tostring(err))
	retry.timer = bcn.timeout(retry.delay, function()
		if self.retries[entry.key] == retry then
			self:attempt(retry)
		end
	end)
end

function Channels:connect(entry)
	local connection = {
		key = entry.key,
		kind = entry.kind,
		options = entry.options,
		priority = entry.priority,
		state = "starting",
		buffered = new_buffer(),
	}
	local id = self:instance(entry.key)
	connection.address = bcn.native(".plugins", "start", id, entry.kind, self.agent.id, self.agent.workspace)
	self.addresses[handle(connection.address)] = connection
	local ok, err = pcall(self.open, self, connection)
	if not ok then
		self:detach(connection)
		pcall(bcn.native, ".plugins", "stop", id)
		error(err, 0)
	end
	connection.priority = entry.priority
	self.connections[entry.key] = connection
	self:flush_buffered(connection)
	return connection
end

-- open connects the instance and checks its bot is not configured twice.
function Channels:open(connection)
	-- field_env options are filled in by the node; the instance never reads the environment
	local options = bcn.native(".plugins", "options", self:instance(connection.key), connection.options)
	connection.identity = bcn.call(connection.address, "connect",
		{ agent_id = self.agent.id, agent_name = self.agent.name, workspace = self.agent.workspace }, options)
	if type(connection.identity) ~= "table" or connection.identity.id == nil then
		bcn.error("CHANNEL_ERROR", "channel " .. tostring(connection.kind) .. " returned no identity")
	end
	for _, member in pairs(self.connections) do
		if member ~= connection and member.state == "running" and member.kind == connection.kind
			and member.identity.id == connection.identity.id then
			local first, second = member.priority + 1, connection.priority + 1
			if first > second then
				first, second = second, first
			end
			bcn.error("DUPLICATE_CHANNEL_IDENTITY", string.format(
				"channel %s identity %s is configured twice (positions %d and %d)",
				connection.kind, connection.identity.id, first, second))
		end
	end
	connection.state = "running"
end

function Channels:retire(connection)
	self:detach(connection)
	pcall(bcn.native, ".plugins", "stop", self:instance(connection.key))
end

-- plugin is .plugins telling that an instance was replaced, or stopped when address
-- is nil.
function Channels:plugin(id, address)
	for _, connection in pairs(self.connections) do
		if self:instance(connection.key) == id then
			if connection.address ~= nil then self.addresses[handle(connection.address)] = nil end
			local key = connection.key
			if address == nil then
				self:detach(connection)
				local current = configured_entry(self.configured, key)
				if current ~= nil then
					self:retry_later({ entry = current }, "channel instance stopped")
				end
				return
			end
			if configured_entry(self.configured, key) == nil or self.stopped then
				self:detach(connection, address)
				pcall(bcn.native, ".plugins", "stop", id)
				return
			end
			connection.address = address
			connection.identity = nil
			connection.state = "starting"
			connection.buffered = new_buffer()
			self.addresses[handle(address)] = connection
			local ok, err = pcall(self.open, self, connection)
			if self.connections[key] ~= connection then return end
			if not ok then
				local retry = { entry = connection_entry(connection), connecting = true }
				self:detach(connection, address)
				self.retries[key] = retry
				pcall(bcn.native, ".plugins", "stop", id)
				retry.want, retry.connecting = nil, false
				local current = configured_entry(self.configured, key)
				if current == nil or self.stopped then
					self.retries[key] = nil
					return
				end
				if not same(current.options, retry.entry.options) then
					retry.entry, retry.delay = current, nil
					self:attempt(retry)
					return
				end
				retry.entry.priority = current.priority
				self:retry_later(retry, err)
				return
			end
			self:flush_buffered(connection)
			self:notify_connected(connection)
			return
		end
	end
end

function Channels:stop()
	self.stopped = true
	local connecting, list = {}, {}
	for key, retry in pairs(self.retries) do
		if retry.timer ~= nil then retry.timer() end
		if retry.connecting then
			retry.want = false
			connecting[#connecting + 1] = key
		end
		self.retries[key] = nil
	end
	for _, connection in pairs(self.connections) do
		list[#list + 1] = connection
	end
	for _, connection in ipairs(list) do
		self:retire(connection)
	end
	for i = 1, #connecting do
		pcall(bcn.native, ".plugins", "stop", self:instance(connecting[i]))
	end
end

-- running picks the connection of kind whose bot is identity, as routing.py's select.
function Channels:select(kind, identity, allow_draining)
	local match = nil
	for _, connection in pairs(self.connections) do
		if (connection.state == "running" or allow_draining) and connection.kind == kind
			and connection.identity and connection.identity.id == identity then
			if match ~= nil then
				bcn.error("CHANNEL_UNAVAILABLE", "Channel is unavailable or ambiguous: " .. tostring(kind))
			end
			match = connection
		end
	end
	if match == nil then
		bcn.error("CHANNEL_UNAVAILABLE", "Channel is unavailable or ambiguous: " .. tostring(kind))
	end
	return match
end

function Channels:identity()
	local best
	for _, connection in pairs(self.connections) do
		if connection.state == "running" and (best == nil or connection.priority < best.priority) then
			best = connection
		end
	end
	return best and best.identity
end

function Channels:has_running()
	for _, connection in pairs(self.connections) do
		if connection.state == "running" then
			return true
		end
	end
	return false
end

function Channels:bot_names()
	local running = {}
	for _, connection in pairs(self.connections) do
		if connection.state == "running" and connection.identity ~= nil then
			running[#running + 1] = connection
		end
	end
	if #running > 1 then
		table.sort(running, by_priority_key)
	end
	local names, seen = {}, {}
	for _, connection in ipairs(running) do
		local name = connection.identity.name
		if name == nil or name == "" then
			name = connection.identity.id
		end
		if name ~= nil and name ~= "" and not seen[name] then
			seen[name] = true
			names[#names + 1] = name
		end
	end
	return names
end

function Channels:backfill_provider_thread_id(provider_thread_id, channel, channel_identity)
	local connection = self:select(channel, channel_identity, true)
	return bcn.call(connection.address, "backfill_provider_thread_id", provider_thread_id, channel, channel_identity)
end

function Channels:dm_address(request)
	local candidates = {}
	if request.channel_identity ~= nil then
		candidates[1] = self:select(request.channel, request.channel_identity, true)
	else
		for _, connection in pairs(self.connections) do
			if connection.state == "running" then
				candidates[#candidates + 1] = connection
			end
		end
		if #candidates > 1 then
			table.sort(candidates, by_priority)
		end
	end
	for _, connection in ipairs(candidates) do
		local address = bcn.call(connection.address, "dm_address", request)
		if address ~= nil then
			address.channel_session_id = self:local_id("channel-session", address.channel_session_id)
			address.thread_id = self:local_id("bcn-session", address.thread_id)
			address.channel_identity = connection.identity.id
			return address
		end
	end
	return nil
end

local function unavailable(request)
	local message = request.channel_identity ~= nil
		and string.format("%s bot %s is not up", request.channel, request.channel_identity)
		or string.format("conversation %s has no channel here", tostring(request.actor_id))
	return { kind = "channel_unavailable", message = message, phase = "prepare", delivery = "not_sent", retryable = false }
end

local Route = {}
Route.__index = Route

function Route:prepare(r)
	local connection = self.connection
	if connection == nil then
		return nil, unavailable(r)
	end
	if connection.state == "drained" then
		bcn.error("CHANNEL_STOPPING", "Channel is stopping and no longer accepts new sends")
	end
	return bcn.call(connection.address, "prepare_send", r)
end

function Route:part(send_id, index, attempt)
	return bcn.call(self.connection.address, "send_part", send_id, index, attempt)
end

function Route:release(send_id)
	if self.connection ~= nil and self.connection.state ~= "stopped" then
		bcn.send(self.connection.address, "release", send_id)
	end
end

-- route is the channel handle sender.send attempts the operations of request through:
-- the connection speaking for the request's bot.
function Channels:route(request)
	local connection
	for _, member in pairs(self.connections) do
		if request.channel_identity ~= nil and member.state ~= "stopped" and member.kind == request.channel
			and member.identity and member.identity.id == request.channel_identity then
			connection = member
		end
	end
	return setmetatable({ connection = connection }, Route)
end

-- send delivers request through the shared sender retry policy when given.
function Channels:send(request, policy, on_message)
	return sender.send(self:route(request), request, policy, on_message)
end

function Channels:request_approval(request, timeout_ms)
	for _, connection in pairs(self.connections) do
		if connection.state == "running" and connection.kind == request.channel
			and connection.identity.id == request.channel_identity then
			return bcn.call(connection.address, "request_approval", request, timeout_ms)
		end
	end
	return { request_id = request.approval.request_id, decision = "rejected", reason = "channel_unavailable" }
end

-- bind records which channel target a turn answers for thread_id, for announce.
function Channels:bind(session_id, turn_id, thread_id, key, target)
	local by_turn = self.turns[session_id]
	if by_turn == nil then
		by_turn = {}
		self.turns[session_id] = by_turn
	end
	local routes = by_turn[turn_id]
	if routes == nil then
		routes = {}
		by_turn[turn_id] = routes
	end
	routes[thread_id] = { key = key, target = target }
end

function Channels:release_turn(session_id, turn_id)
	local by_turn = self.turns[session_id]
	if by_turn == nil then
		return
	end
	by_turn[turn_id] = nil
	if next(by_turn) == nil then
		self.turns[session_id] = nil
	end
end

-- announce is CHANNEL_TURN: a turn's progress, to each channel target it answers.
function Channels:announce(event)
	local by_turn = self.turns[event.session_id]
	local routes = by_turn and by_turn[event.turn_id]
	if routes == nil then
		return
	end
	local first_addr, first_target
	local event_tail
	for _, route in pairs(routes) do
		local connection = self.connections[route.key]
		if connection ~= nil and connection.state ~= "stopped" then
			if first_addr == nil then
				first_addr = connection.address
				first_target = route.target
			else
				if event_tail == nil then
					event_tail = spacenet.packstring(event)
					spacenet.rawsend(first_addr, "lua", spacenet.packstring("turn", first_target) .. event_tail)
				end
				spacenet.rawsend(connection.address, "lua", spacenet.packstring("turn", route.target) .. event_tail)
			end
		end
	end
	if first_addr ~= nil and event_tail == nil then
		bcn.send(first_addr, "turn", first_target, event)
	end
end

-- reviewed is CONTACT_REVIEWED, to every channel.
function Channels:reviewed(event)
	local first_addr
	local packed
	for _, connection in pairs(self.connections) do
		if first_addr == nil then
			first_addr = connection.address
		else
			if packed == nil then
				packed = spacenet.packstring("reviewed", event)
				spacenet.rawsend(first_addr, "lua", packed)
			end
			spacenet.rawsend(connection.address, "lua", packed)
		end
	end
	if first_addr ~= nil and packed == nil then
		bcn.send(first_addr, "reviewed", event)
	end
end

local function basename(name)
	if name == nil or name == "" then
		return ""
	end
	if not string.find(name, "/", 1, true) and not string.find(name, "\\", 1, true) then
		return name
	end
	return name:match("([^/\\]*)$")
end

local function validate_inbound(inbound)
	if type(inbound) ~= "table" then
		return "inbound message must be a table"
	end
	if type(inbound.id) ~= "string" or inbound.id == "" then
		return "inbound message requires id"
	end
	if type(inbound.channel_session_id) ~= "string" or inbound.channel_session_id == "" then
		return "inbound message requires channel_session_id"
	end
	if type(inbound.thread_id) ~= "string" or inbound.thread_id == "" then
		return "inbound message requires thread_id"
	end
	if type(inbound.provider_message_id) ~= "string" or inbound.provider_message_id == "" then
		return "inbound message requires provider_message_id"
	end
	if type(inbound.target) ~= "table" or type(inbound.target.kind) ~= "string" or inbound.target.kind == ""
		or type(inbound.target.thread_id) ~= "string" or inbound.target.thread_id == "" then
		return "inbound message requires target kind and thread_id"
	end
	if type(inbound.sender) ~= "table" then
		return "inbound message requires sender"
	end
	if inbound.body ~= nil and type(inbound.body) ~= "string" then
		return "inbound message body must be a string"
	end
	return nil
end

local function error_parts(err)
	if type(err) == "table" and err.message ~= nil then
		local code = type(err.code) == "string" and err.code ~= "" and err.code or "INBOUND_FAILED"
		return tostring(err.message), code
	end
	return tostring(err), "INBOUND_FAILED"
end

-- inbound is a message a channel instance brought in: its ids are scoped to the agent
-- and it is accepted on its conversation's queue, as loop.py's receive and dispatch.
-- One-way sends arriving while connect is still resolving identity are buffered in
-- arrival order until the connection is ready. Synchronous calls (sync == true) never
-- silently buffer or drop: they return ("ok", receipt) only after storage commits, or
-- ("error", message, code).
function Channels:inbound(address, inbound, sync)
	local connection = self.addresses[handle(address)]
	if connection == nil then
		if sync then
			return "error", "channel connection is not registered", "CHANNEL_NOT_READY"
		end
		return
	end
	if self.stopped or connection.state == "stopped" or connection.state == "drained" then
		if sync then
			return "error", "channel is stopping", "CHANNEL_STOPPING"
		end
		return
	end
	if connection.state == "starting" then
		if sync then
			return "error", "channel is not ready", "CHANNEL_NOT_READY"
		end
		local buffered = connection.buffered
		if buffered ~= nil then
			push_buffer(buffered, inbound)
		end
		return
	end
	if connection.state ~= "running" then
		if sync then
			return "error", "channel is not ready", "CHANNEL_NOT_READY"
		end
		return
	end
	if connection.buffered ~= nil then
		if sync then
			return "error", "channel is not ready", "CHANNEL_NOT_READY"
		end
		push_buffer(connection.buffered, inbound)
		return
	end
	if sync then
		local problem = validate_inbound(inbound)
		if problem ~= nil then
			return "error", problem, "INVALID_INBOUND"
		end
		return self:dispatch_inbound(connection, inbound, true)
	end
	self:dispatch_inbound(connection, inbound, false)
end

function Channels:flush_buffered(connection)
	local buffered = connection.buffered
	if buffered == nil or buffered.head > buffered.tail then
		connection.buffered = nil
		return
	end
	bcn.fork(function()
		while connection.state == "running" and connection.buffered == buffered and buffered.head <= buffered.tail do
			local head = buffered.head
			local msg = buffered[head]
			buffered[head] = nil
			buffered.head = head + 1
			self:dispatch_inbound(connection, msg, false)
		end
		if connection.buffered == buffered then
			connection.buffered = nil
		end
	end)
end

local function run_commit(self, inbound, connection, sk, ik)
	local ok, result = pcall(self.commit_inbound, self, inbound, connection, sk, ik)
	self.pending = self.pending - 1
	return ok, result
end

function Channels:dispatch_inbound(connection, inbound, sync)
	inbound.channel_session_id = self:local_id("channel-session", inbound.channel_session_id)
	inbound.thread_id = self:local_id("bcn-session", inbound.thread_id)
	self.pending = self.pending + 1
	local sk = scope_mod.key(inbound.channel_metadata)
	local ik = scope_mod.scoped(sk, inbound.thread_id)
	local q = self.ingress[ik]
	if q == nil then
		q = bcn.newqueue()
		self.ingress[ik] = q
	end
	local ok, result = q(run_commit, self, inbound, connection, sk, ik)
	if not ok then
		if sync then
			local msg, code = error_parts(result)
			return "error", msg, code
		end
		bcn.log.error("agent could not accept inbound message: %s", tostring(result))
		return
	end
	if sync then
		return "ok", result
	end
end

function Channels:enqueue_post_accept(ik, item)
	local q = self.post_ingress[ik]
	if q == nil then
		q = new_buffer()
		self.post_ingress[ik] = q
		push_buffer(q, item)
		self.pending = self.pending + 1
		bcn.fork(function()
			while q.head <= q.tail do
				local head = q.head
				local cur = q[head]
				q[head] = nil
				q.head = head + 1
				local ok, err = pcall(self.post_accept, self, cur.inbound, cur.connection, cur.scope, cur.sk, cur.recorded)
				if not ok then
					bcn.log.error("agent could not finish post-commit inbound work: %s", tostring(err))
				end
			end
			if self.post_ingress[ik] == q then
				self.post_ingress[ik] = nil
			end
			self.pending = self.pending - 1
		end)
		return
	end
	push_buffer(q, item)
end

local function delivered(message)
	return message ~= nil and (message.delivery_state == "queued" or message.delivery_state == "sent")
end

-- commit_inbound persists inbound inside the thread's serialized write queue, schedules
-- detached post-commit work (attachments, unreviewed reply, runtime wake) when a new
-- message was inserted, and returns the committed receipt.
function Channels:commit_inbound(inbound, connection, sk, ik)
	if self.stopped or connection.state == "stopped" or connection.state == "drained" then
		bcn.error("CHANNEL_STOPPING", "channel is stopping")
	end
	if connection.state ~= "running" or connection.identity == nil then
		bcn.error("CHANNEL_NOT_READY", "channel is not ready")
	end
	local identity = connection.identity
	local scope
	scope, sk = self:intern_scope(inbound.channel_metadata, sk)
	bcn.audit.publish("channel.received", {
		agent_id = self.agent.id, channel = connection.kind, connection = connection.key,
		target_kind = inbound.target.kind, thread_id = inbound.thread_id, message_id = inbound.id,
		sender_id = inbound.sender.id,
	}, inbound, inbound.occurred_at_ms)
	local attachments
	if inbound.attachments ~= nil then
		local n = #inbound.attachments
		attachments = table.create(n)
		for i = 1, n do
			local source = inbound.attachments[i]
			local name = basename(source.name)
			attachments[i] = {
				attachment_id = bcn.uuid.v7(),
				name = name ~= "" and name or "attachment.bin",
				kind = source.kind or "file",
				state = (source.state or "ready") == "ready" and "downloading" or "failed",
				media_type = source.media_type,
				error = source.error,
			}
		end
	else
		attachments = {}
	end
	local metadata = inbound.metadata or {}
	if metadata.sender_kind == nil then
		metadata.sender_kind = inbound.sender.kind or "human"
	end
	if inbound.target.reply_to_message_id ~= nil then
		metadata.provider_reply_to_message_id = inbound.target.reply_to_message_id
	end
	local message = {
		direction = "inbound",
		seq = "",
		message_id = inbound.id,
		thread_id = inbound.thread_id,
		channel_session_id = inbound.channel_session_id,
		target = inbound.target.kind .. ":" .. inbound.channel_session_id,
		body = inbound.body or "",
		sender = { id = inbound.sender.id, name = inbound.sender.name, display_name = inbound.sender.display_name },
		message_type = inbound.message_type or "text",
		reply_to_message_id = inbound.reply_to_message_id,
		provider_payload_ref = inbound.provider_payload_ref,
		target_kind = inbound.target.kind,
		target_presentation = inbound.target_presentation,
		attachments = attachments,
		channel = connection.kind,
		channel_identity = identity.id,
		provider_thread_id = inbound.target.thread_id,
		provider_message_id = inbound.provider_message_id,
		edit_version = inbound.edit_version,
		provider_time_ms = inbound.occurred_at_ms,
		received_at_ms = inbound.received_at_ms or bcn.now(),
		mentions_agent = inbound.mentions_agent == true,
		notifies_runtime = inbound.notifies_runtime ~= false,
		metadata = metadata,
	}
	connection.received_at_ms = message.received_at_ms
	local thread = bcn.actor.thread(message.thread_id)
	local recorded = bcn.queue(scope_mod.scoped(sk, thread))(self.record, self, scope, message)
	if recorded == nil or recorded.message == nil then
		bcn.error("INBOUND_FAILED", "inbound message was not persisted")
	end
	self:remember_scope(thread, scope, sk)
	if recorded.message_created then
		self:enqueue_post_accept(ik, {
			inbound = inbound,
			connection = connection,
			scope = scope,
			sk = sk,
			recorded = recorded,
		})
	end
	local persisted = recorded.message
	return {
		message_id = persisted.message_id,
		seq = persisted.seq,
		thread_id = persisted.thread_id,
		channel_session_id = persisted.channel_session_id,
		created = recorded.message_created == true,
	}
end

-- post_accept runs detached from the inbound commit receipt: fail attachments or send
-- the unreviewed reply for unapproved conversations, otherwise download attachments and
-- wake the runtime.
function Channels:post_accept(inbound, connection, scope, sk, recorded)
	local message = recorded.message
	if recorded.channel_session.review ~= "approved" then
		local msg_atts = message.attachments
		if msg_atts ~= nil and #msg_atts > 0 then
			local changed = {}
			for _, attachment in ipairs(msg_atts) do
				if attachment.state == "downloading" then
					attachment.state = "failed"
					attachment.error = "Attachment download requires an approved conversation."
				end
				changed[#changed + 1] = attachment
			end
			self.db(scope, "update_attachments", message.message_id, changed)
		end
		if inbound.notifies_runtime ~= false then
			self:answer_unreviewed(scope, message, recorded.channel_session)
		end
		return
	end
	self:download(scope, message, inbound, connection)
	if message.notifies_runtime then
		self.wake(message, connection, nil, scope, sk)
	end
end

-- record is collaboration's record_inbound: skip quiet context already in readable
-- history, resolve the provider's reply reference, and store.
function Channels:record(scope, message)
	local channel, thread, id = message.channel, message.provider_thread_id, message.provider_message_id
	if not message.notifies_runtime then
		local existing = self.db(scope, "find_message", channel, thread, id, nil, "outbound")
		if delivered(existing) then
			-- quiet context can refer to a message already in readable history
			return { message = existing, message_created = false, skipped_echo = true }
		end
	end
	local reference = message.metadata.provider_reply_to_message_id
	if message.reply_to_message_id == nil and type(reference) == "string" then
		local parent = self.db(scope, "find_message", channel, thread, reference, nil, "outbound")
		if not delivered(parent) then
			parent = self.db(scope, "find_message", channel, thread, reference, nil, "inbound")
		end
		if parent ~= nil then
			message.reply_to_message_id = parent.message_id
		end
	end
	local recorded = self.db(scope, "record_inbound", message, bcn.now(),
		message.metadata.review == "approved" and "approved" or "pending")
	if recorded.message_created then
		local m, session = recorded.message, recorded.channel_session
		local attachments
		if m.attachments ~= nil then
			local n = #m.attachments
			attachments = table.create(n)
			for i = 1, n do
				local a = m.attachments[i]
				attachments[i] = { name = a.name, media_type = a.media_type, size_bytes = a.size_bytes }
			end
		else
			attachments = {}
		end
		self:publish("channel.inbound.persisted", "completed", {
			channel = m.channel, channel_session_id = m.channel_session_id, thread_id = m.thread_id,
			provider_thread_id = m.provider_thread_id, inbound_seq = m.seq,
		}, {
			notifies_runtime = m.notifies_runtime,
			review = session.review,
			channel_session_mapping = recorded.channel_session_created and "created" or "reused",
			thread_mapping = recorded.thread_created and "created" or "reused",
			-- the sanitizer drops any key called body, and rightly so for provider
			-- payloads; the message text goes by its own name
			text = m.body,
			target = m.target,
			target_kind = m.target_kind,
			target_name = session.target_display_name,
			message_type = m.message_type,
			sender = m.sender and {
				id = m.sender.id, name = m.sender.name, display_name = m.sender.display_name,
				kind = m.metadata.sender_kind,
			},
			reply_to_message_id = m.reply_to_message_id,
			attachments = bcn.json.array(attachments),
		}, nil, nil, m.message_id)
	end
	return recorded
end

-- publish is collaboration's _publish: a runtime event in the shared audit shape.
function Channels:publish(event_name, state, correlation, metadata, error_kind, error_message, message_id)
	local at_ms = bcn.now()
	correlation.node_id = self.agent.id
	local payload = {
		event_name = event_name, state = state, created_at_ms = at_ms,
		correlation = correlation, metadata = metadata or EMPTY,
	}
	if error_kind == nil and error_message ~= nil then
		payload.error_message = error_message
	end
	bcn.audit.publish(event_name, {
		agent_id = self.agent.id, channel = correlation.channel, thread_id = correlation.thread_id,
		message_id = message_id,
	}, payload, at_ms, error_kind and { kind = error_kind, message = error_message })
end

-- answer_unreviewed says to a conversation not yet let in what the agent is set to
-- say, if anything: the one word it gets, every time it writes.
function Channels:answer_unreviewed(scope, message, session)
	local reply = self.db(scope, "get_setting", "review.reply")
	if not reply or reply == "" or message.provider_thread_id == nil then
		return
	end
	local receipt = self:send {
		actor_id = message.thread_id,
		body = reply,
		attachments = {},
		target = { kind = message.target_kind, thread_id = message.provider_thread_id },
		channel = message.channel,
		channel_identity = message.channel_identity,
	}
	local sent = receipt.status == "confirmed" or receipt.status == "queued"
	self:publish("channel.review.replied", sent and "completed" or "failed", {
		channel = message.channel, channel_session_id = session.id, thread_id = message.thread_id,
		inbound_seq = message.seq,
	}, {
		review = session.review,
		delivery_state = receipt.status == "confirmed" and "sent" or receipt.status == "queued" and "queued" or "failed",
	}, not sent and "provider_failed" or nil, receipt.error)
end

local function collect_downloads(self, scope, message_id, request, calls)
	for call, answer in request:select() do
		local attachment = calls[call]
		local result, problem = answer and answer[1], answer and answer[2]
		local update = {}
		for k, v in pairs(attachment) do
			update[k] = v
		end
		if type(result) == "table" and result.relative_path then
			update.state = "ready"
			update.relative_path = result.relative_path
			update.size_bytes = result.size_bytes
			update.name = result.name or update.name
			update.media_type = result.media_type or update.media_type
		else
			update.state = "failed"
			update.error = tostring(problem or "attachment download failed")
		end
		self.db(scope, "update_attachments", message_id, { update })
		-- only what was stored counts, as loop.py keeps its list
		for k, v in pairs(update) do
			attachment[k] = v
		end
	end
end

-- download fetches each attachment still downloading through the channel that
-- brought it, all at once, as loop.py does once the conversation is let in. A
-- channel that fails one answers why and only that attachment fails; anything
-- else drops the downloads still out, fails what is left and carries on.
function Channels:download(scope, message, inbound, connection)
	local attachments = message.attachments
	if attachments == nil or #attachments == 0 then
		return
	end
	local request <close> = bcn.request()
	local calls = {}
	for i, attachment in ipairs(attachments) do
		if attachment.state == "downloading" then
			-- the channel answers where it saved the file, or nil and why it could not
			calls[request:add(connection.address, "attachment", inbound.attachments[i].ref, {
				attachment_id = attachment.attachment_id, name = attachment.name, media_type = attachment.media_type,
			})] = attachment
		end
	end
	if next(calls) == nil then
		return
	end
	local ok, err = pcall(collect_downloads, self, scope, message.message_id, request, calls)
	if not ok then
		request:close()
		for _, attachment in ipairs(attachments) do
			if attachment.state == "downloading" then
				attachment.state = "failed"
				attachment.error = tostring(err)
			end
		end
		self.db(scope, "update_attachments", message.message_id, attachments)
		bcn.log.error("agent could not download inbound attachments: %s", tostring(err))
	end
end

return channels
