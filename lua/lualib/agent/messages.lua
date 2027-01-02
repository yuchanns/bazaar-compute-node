-- One agent's message commands: check, read, search, send (with freshness snapshots,
-- in-memory drafts, multi-bot DM broadcast and first-contact DM opening), inbox check,
-- and thread unfollow.
local bcn = require "bcn"
local scope_mod = require "agent.scope"

local messages = {}

local SEND_TIMEOUT_MS <const> = 600000
local SEND_MAX_ATTEMPTS <const> = 3
local SEND_INITIAL_BACKOFF_MS <const> = 250
local SEND_MAXIMUM_BACKOFF_MS <const> = 4000
local DEFAULT_READ_LIMIT <const> = 100
local DEFAULT_SEARCH_LIMIT <const> = 20
local MAX_SEARCH_LIMIT <const> = 50
local MAX_QUERY_WORDS <const> = 5

-- Outbound delivery retry policy (600s per-attempt provider timeout).
local send_policy = {
	timeout = SEND_TIMEOUT_MS,
	max_attempts = SEND_MAX_ATTEMPTS,
	initial_backoff = SEND_INITIAL_BACKOFF_MS,
	maximum_backoff = SEND_MAXIMUM_BACKOFF_MS,
}
local nil_identity = {}
local EMPTY = {}

local Messages = {}
Messages.__index = Messages

function messages.new(agent, db, channels)
	return setmetatable({
		agent = agent,
		db = db,
		channels = channels,
		drafts = {}, -- scoped sorted thread key -> draft
		freshness = {}, -- scoped thread_id -> max observed seq
		bindings = {}, -- actor -> { [scope_key] = binding }
		bindings_by_session = {}, -- session_id -> binding
		accepting = true,
		in_flight = 0,
		drain_waiters = {},
	}, Messages)
end

local function fail(code, message, opts)
	bcn.error(code, message, opts)
end

local function strict_int(v)
	if type(v) ~= "number" or v ~= v or v == math.huge or v == -math.huge or v ~= math.floor(v) then
		return nil
	end
	return math.tointeger(v)
end

local function is_non_empty_string(v)
	return type(v) == "string" and #v > 0
end

local function non_empty(v)
	return type(v) == "string" and #v > 0 and v or nil
end

-- normalize_query collapses Unicode whitespace and keeps at most MAX_QUERY_WORDS terms.
local function normalize_query(query)
	local pos = bcn.text.first_non_space(query)
	if pos == nil then
		return ""
	end
	local first_word
	local parts
	local count = 0
	while pos ~= nil do
		local stop = bcn.text.first_space(query, pos)
		local word = (pos == 1 and stop == nil) and query or string.sub(query, pos, stop and (stop - 1) or nil)
		count = count + 1
		if count == 1 then
			first_word = word
		else
			if parts == nil then
				parts = table.create(MAX_QUERY_WORDS)
				parts[1] = first_word
			end
			parts[count] = word
		end
		if stop == nil or count == MAX_QUERY_WORDS then
			break
		end
		pos = bcn.text.first_non_space(query, stop)
	end
	if parts == nil then
		return first_word
	end
	return table.concat(parts, " ")
end

local function compare_messages(a, b)
	local ta = a.received_at_ms ~= nil and a.received_at_ms or (a.created_at_ms or 0)
	local tb = b.received_at_ms ~= nil and b.received_at_ms or (b.created_at_ms or 0)
	if ta ~= tb then return ta < tb end
	if a.thread_id ~= b.thread_id then return a.thread_id < b.thread_id end
	return a.seq < b.seq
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

-- bind_session registers the active runtime session for (actor, scope);
-- ActorLoop calls this on session start/turn change without clobbering sessions
-- running on other metadata scopes for the same actor.
function Messages:bind_session(actor, binding)
	local sk = binding.scope_key or scope_mod.key(binding.scope)
	local by_scope = self.bindings[actor]
	if by_scope == nil then
		by_scope = {}
		self.bindings[actor] = by_scope
	end
	local prev = by_scope[sk]
	if prev ~= nil and prev.session_id ~= binding.session_id then
		self.bindings_by_session[prev.session_id] = nil
	end
	local entry = {
		actor = actor,
		session_id = binding.session_id,
		capability = binding.capability,
		turn_id = binding.turn_id,
		scope = binding.scope,
		scope_key = sk,
	}
	by_scope[sk] = entry
	if entry.session_id ~= nil then
		self.bindings_by_session[entry.session_id] = entry
	end
end

function Messages:unbind_session(actor, session_id, scope)
	if session_id ~= nil then
		local entry = self.bindings_by_session[session_id]
		if entry ~= nil and entry.actor == actor then
			self.bindings_by_session[session_id] = nil
			local by_scope = self.bindings[actor]
			if by_scope ~= nil and by_scope[entry.scope_key] == entry then
				by_scope[entry.scope_key] = nil
				if next(by_scope) == nil then
					self.bindings[actor] = nil
				end
			end
		end
		return
	end
	local by_scope = self.bindings[actor]
	if by_scope == nil then
		return
	end
	if scope ~= nil then
		local sk = scope_mod.key(scope)
		local entry = by_scope[sk]
		if entry ~= nil then
			if entry.session_id ~= nil then
				self.bindings_by_session[entry.session_id] = nil
			end
			by_scope[sk] = nil
			if next(by_scope) == nil then
				self.bindings[actor] = nil
			end
		end
		return
	end
	for _, entry in pairs(by_scope) do
		if entry.session_id ~= nil then
			self.bindings_by_session[entry.session_id] = nil
		end
	end
	self.bindings[actor] = nil
end

function Messages:stop()
	self.accepting = false
	local co = coroutine.running()
	while self.in_flight > 0 do
		self.drain_waiters[#self.drain_waiters + 1] = co
		bcn.wait(co)
	end
end

function Messages:observe_freshness(scope, thread_id, seq, sk)
	local key = scope_mod.scoped(sk or scope_mod.key(scope), thread_id)
	local prev = self.freshness[key]
	if prev == nil or seq > prev then
		self.freshness[key] = seq
	end
end

function Messages:require_in_reach(actor, thread_id, raw_target)
	if bcn.actor.is_thread(actor) and bcn.actor.id(actor) ~= thread_id then
		fail("INVALID_COMMAND", "inbox target is not this conversation: " .. raw_target)
	end
end

local function require_approved(channel_session, raw_target)
	if channel_session.review ~= "approved" then
		fail("INVALID_COMMAND", "inbox target does not resolve to an owned session: " .. raw_target)
	end
end

function Messages:correlation(opts)
	local c = { node_id = self.agent.id }
	if opts.channel ~= nil then c.channel = opts.channel end
	if opts.channel_session_id ~= nil then c.channel_session_id = opts.channel_session_id end
	if opts.thread_id ~= nil then c.thread_id = opts.thread_id end
	if opts.actor ~= nil then c.actor_id = bcn.actor.id(opts.actor) end
	if opts.session ~= nil then
		c.runtime_session_id = opts.session.id
		if opts.session.turn_id ~= nil then
			c.turn_id = opts.session.turn_id
		end
	end
	if opts.inbound_seq ~= nil then c.inbound_seq = opts.inbound_seq end
	if opts.outbound_message_id ~= nil then c.outbound_message_id = opts.outbound_message_id end
	return c
end

function Messages:publish(event_name, state, correlation, metadata, error_kind, error_message)
	self.channels:publish(event_name, state, correlation, metadata, error_kind, error_message)
end

-- serialize_attachment formats an inbound or outbound attachment payload.
local function serialize_attachment(a)
	if a.attachment_id ~= nil then
		return {
			attachment_id = a.attachment_id,
			name = a.name,
			kind = a.kind or "file",
			state = a.state,
			media_type = a.media_type,
			relative_path = a.relative_path,
			size_bytes = a.size_bytes,
			error = a.error,
		}
	end
	return {
		name = a.name,
		kind = "file",
		state = "ready",
		media_type = a.media_type,
		relative_path = a.relative_path,
		size_bytes = a.size_bytes,
		sha256 = a.sha256,
	}
end

-- serialize_message formats a stored message with target projection and attachments.
local function serialize_message(m, projections)
	projections = projections or EMPTY
	local meta = m.metadata or EMPTY
	local source_target = meta.system_message_source_target
	if type(source_target) == "string" then
		source_target = projections[source_target] or source_target
	else
		source_target = nil
	end
	local attachments
	if m.attachments ~= nil then
		local n = #m.attachments
		attachments = table.create(n)
		for i = 1, n do
			attachments[i] = serialize_attachment(m.attachments[i])
		end
	else
		attachments = {}
	end
	local out = {
		seq = m.seq,
		message_id = m.message_id,
		direction = m.direction,
		thread_id = m.thread_id,
		channel_session_id = m.channel_session_id,
		channel = m.channel,
		received_at_ms = m.received_at_ms,
		created_at_ms = m.created_at_ms,
		provider_time_ms = m.provider_time_ms,
		sender = m.sender,
		sender_kind = m.sender_kind,
		system_message_kind = meta.system_message_kind,
		system_message_source_target = source_target,
		system_message_source_message_id = meta.system_message_source_message_id,
		message_type = m.message_type,
		target = projections[m.target] or m.target,
		canonical_target = m.target,
		target_kind = m.target_kind,
		mentions_agent = m.mentions_agent,
		notifies_runtime = m.notifies_runtime,
		attachments = bcn.json.array(attachments),
		body = m.body,
		reply_to_message_id = m.reply_to_message_id,
		edit_of_message_id = m.edit_of_message_id,
	}
	if m.direction == "outbound" then
		out.delivery_state = m.delivery_state
	end
	return out
end

local function serialize_messages(list, projections)
	local out
	if list ~= nil then
		local n = #list
		out = table.create(n)
		for i = 1, n do
			out[i] = serialize_message(list[i], projections)
		end
	else
		out = {}
	end
	return bcn.json.array(out)
end

-- from_receipt normalizes a channel send receipt into an outbound delivery outcome.
local default_error_kind = {
	partial = "provider_partial",
	failed = "provider_failed",
	unknown = "provider_unknown",
}

local function from_receipt(receipt)
	local status = receipt.status or "unknown"
	local meta = copy_table(receipt.receipt)
	if status == "failed" or status == "unknown" then
		if receipt.provider_message_id ~= nil then meta.provider_message_id = receipt.provider_message_id end
		if receipt.provider_receipt_ref ~= nil then meta.provider_receipt_ref = receipt.provider_receipt_ref end
		if receipt.provider_thread_id ~= nil then meta.provider_thread_id = receipt.provider_thread_id end
	end
	local err_kind = receipt.error_kind or default_error_kind[status]
	if status == "confirmed" then
		return {
			state = "sent",
			provider_message_id = receipt.provider_message_id,
			provider_receipt_ref = receipt.provider_receipt_ref,
			provider_thread_id = receipt.provider_thread_id,
			receipt = meta,
		}
	elseif status == "queued" then
		return {
			state = "queued",
			provider_message_id = receipt.provider_message_id,
			provider_receipt_ref = receipt.provider_receipt_ref,
			provider_thread_id = receipt.provider_thread_id,
			receipt = meta,
		}
	elseif status == "partial" then
		return {
			state = "partial",
			provider_message_id = receipt.provider_message_id,
			provider_receipt_ref = receipt.provider_receipt_ref,
			provider_thread_id = receipt.provider_thread_id,
			error_kind = err_kind or "provider_partial",
			error_message = receipt.error,
			receipt = meta,
		}
	end
	local state = status == "failed" and "failed" or "unknown"
	return {
		state = state,
		provider_message_id = non_empty(meta.provider_message_id),
		provider_receipt_ref = non_empty(meta.provider_receipt_ref),
		provider_thread_id = non_empty(meta.provider_thread_id),
		error_kind = err_kind or (state == "failed" and "provider_failed" or "provider_unknown"),
		error_message = receipt.error,
		receipt = meta,
	}
end

local function reached_the_peer(result)
	local st = result.state
	return st == "sent" or st == "queued" or st == "partial"
		or result.provider_message_id ~= nil or result.provider_thread_id ~= nil
end

local function answered(outbound, delivery_result, at_ms)
	local out = copy_table(outbound)
	local st = delivery_result.state
	if out.delivery_state ~= st then
		if st == "sent" or st == "partial" or st == "failed" or st == "unknown" then
			out.completed_at_ms = at_ms
		end
		out.delivery_state = st
		out.provider_message_id = delivery_result.provider_message_id or out.provider_message_id
		out.provider_receipt_ref = delivery_result.provider_receipt_ref or out.provider_receipt_ref
		out.error_kind = delivery_result.error_kind or out.error_kind
		out.error_message = delivery_result.error_message or out.error_message
	end
	if delivery_result.receipt ~= nil and next(delivery_result.receipt) ~= nil then
		local meta = copy_table(out.metadata)
		meta.delivery_receipt = copy_table(delivery_result.receipt)
		out.metadata = meta
	end
	return out
end

local delivery_outcomes = {
	sent = { nil, "completed" },
	queued = { nil, "completed" },
	partial = { "provider_partial", "partial" },
	failed = { "provider_failed", "failed" },
	unknown = { "provider_unknown", "unknown" },
}

local send_failures = {
	partial = {
		code = "SEND_PARTIAL",
		fallback = "Message delivery was only partially confirmed.",
		next_action = "Do not retry the complete message automatically; reconcile confirmed delivery first.",
	},
	unknown = {
		code = "SEND_UNKNOWN",
		fallback = "Message delivery outcome is unknown.",
		next_action = "Reconcile channel delivery before retrying.",
	},
	failed = {
		code = "SEND_FAILED",
		fallback = "Message delivery failed.",
		next_action = "Fix the provider error before retrying.",
	},
}

local function send_failure(delivery)
	local st = delivery.message.delivery_state
	if st == nil then
		error("outbound message has no delivery state")
	end
	if st == "sent" or st == "queued" then
		return nil
	end
	local spec = send_failures[st]
	if spec == nil then
		error("message send returned unsupported state: " .. tostring(st))
	end
	return {
		code = spec.code,
		message = delivery.message.error_message or spec.fallback,
		next_action = spec.next_action,
	}
end

local function is_reached_state(st)
	return st == "sent" or st == "queued" or st == "partial"
end

function Messages:record_delivery(audit_context, outbound, delivery_result, canonical_target)
	local st = outbound.delivery_state
	if st == nil then
		error("outbound message has no delivery state")
	end
	local outcome = delivery_outcomes[delivery_result.state] or delivery_outcomes.unknown
	local terminal_kind, terminal_state = outcome[1], outcome[2]
	local meta = copy_table(delivery_result.receipt)
	meta.text = outbound.body
	meta.reply_to_message_id = outbound.reply_to_message_id
	local atts = {}
	if outbound.attachments ~= nil then
		for i, a in ipairs(outbound.attachments) do
			atts[i] = { name = a.name, media_type = a.media_type, size_bytes = a.size_bytes }
		end
	end
	meta.attachments = bcn.json.array(atts)
	self:publish("channel.outbound." .. st, terminal_state, audit_context, meta, terminal_kind, outbound.error_message)
	self:publish("tool.bcc.message.send." .. st, terminal_state, audit_context, {
		kind = "tool_call",
		operation = "bcc.message.send",
		status = st,
		arguments = {
			target = canonical_target,
			delivery_state = st,
		},
	}, terminal_kind, outbound.error_message)
end

function Messages:audit_freshness_hold(thread_id, canonical_target, hold)
	local ctx = self:correlation({ thread_id = thread_id, inbound_seq = hold.current_inbound_seq })
	local shown = hold.messages ~= nil and #hold.messages or 0
	self:publish("bcc.send.freshness_hold", "completed", ctx, {
		target = canonical_target,
		snapshot_seq = hold.snapshot_seq,
		current_inbound_seq = hold.current_inbound_seq,
		shown = shown,
		total = hold.newer_message_total,
		draft_replaced = hold.draft_replaced,
	})
	self:publish("tool.bcc.message.send.freshness_hold", "completed", ctx, {
		kind = "tool_call",
		operation = "bcc.message.send",
		status = "freshness_hold",
		arguments = {
			target = canonical_target,
			shown = shown,
			total = hold.newer_message_total,
			draft_replaced = hold.draft_replaced,
		},
	})
end

function Messages:hold(scope, hold, target, sk)
	self:observe_freshness(scope, target.thread.id, hold.current_inbound_seq, sk)
	self:audit_freshness_hold(target.thread.id, target.canonical_target, hold)
	local out = copy_table(hold)
	out.target = target.display_target
	return out
end

local function format_hold(hold)
	local projections = hold.target_projections or EMPTY
	local serialized = {
		target = hold.target,
		newer_message_total = hold.newer_message_total,
		messages = serialize_messages(hold.messages, projections),
		referenced_messages = serialize_messages(hold.referenced_messages, projections),
	}
	return bcn.native(".bcc", "format.freshness_hold", serialized)
end

function Messages:transmit(scope, outbound, channel_session, opts)
	local opening = opts ~= nil and opts.opening
	local reply_to = opts ~= nil and opts.reply_to_provider_message_id or nil
	local delivery_handle = opts ~= nil and opts.delivery_handle or nil
	local persisted = {}
	local by_path = {}
	local by_rel = {}
	local by_sha = {}
	local chan_attachments
	if outbound.attachments ~= nil then
		local n = #outbound.attachments
		chan_attachments = table.create(n)
		for i = 1, n do
			local item = outbound.attachments[i]
			local full_path = bcn.path.join(self.agent.workspace, item.relative_path)
			by_path[full_path] = item
			by_rel[item.relative_path] = item
			if item.sha256 ~= nil then by_sha[item.sha256] = item end
			chan_attachments[i] = {
				name = item.name,
				path = full_path,
				relative_path = item.relative_path,
				media_type = item.media_type,
				size_bytes = item.size_bytes,
				sha256 = item.sha256,
			}
		end
	else
		chan_attachments = {}
	end

	local function on_message(delivery)
		local part_result = from_receipt(delivery.receipt)
		if not reached_the_peer(part_result) then
			return
		end
		local now = bcn.now()
		if opening and #persisted == 0 then
			local cs = copy_table(channel_session)
			cs.provider_thread_id = part_result.provider_thread_id or cs.provider_thread_id
			cs.created_at_ms = now
			cs.updated_at_ms = now
			cs.last_outbound_at_ms = now
			channel_session = cs
			self.db(scope, "save_channel_session", cs)
			self.db(scope, "save_thread", {
				id = outbound.thread_id,
				channel_session_id = cs.id,
				workspace_id = self.agent.id,
				created_at_ms = now,
				updated_at_ms = now,
				metadata = {},
			})
		end
		local part_atts = {}
		local msg_atts = delivery.message and delivery.message.attachments
		if msg_atts ~= nil then
			for i, item in ipairs(msg_atts) do
				local orig = (item.path and by_path[item.path])
					or (item.relative_path and by_rel[item.relative_path])
					or (item.sha256 and by_sha[item.sha256])
				if orig ~= nil then
					local copy = copy_table(orig)
					if item.name ~= nil then copy.name = item.name end
					if item.media_type ~= nil then copy.media_type = item.media_type end
					part_atts[i] = copy
				else
					part_atts[i] = copy_table(item)
				end
			end
		end
		local msg = copy_table(outbound)
		if #persisted > 0 then
			msg.message_id = bcn.uuid.v7()
		end
		if delivery.message and delivery.message.body ~= nil then
			msg.body = delivery.message.body
		end
		msg.attachments = part_atts
		local meta = copy_table(outbound.metadata)
		meta.outbound_send_id = outbound.message_id
		meta.outbound_part = { index = delivery.index, id = delivery.id }
		msg.metadata = meta
		if part_result.state == "queued" and (msg.provider_attempted_at_ms == nil or now > msg.provider_attempted_at_ms) then
			msg.provider_attempted_at_ms = now
		end
		local saved = self.db(scope, "save_message", answered(msg, part_result, now))
		persisted[#persisted + 1] = saved
	end

	local send_req = {
		actor_id = outbound.thread_id,
		target = {
			kind = channel_session.target_kind,
			thread_id = channel_session.provider_thread_id,
			reply_to_message_id = reply_to,
		},
		body = outbound.body,
		attachments = chan_attachments,
		delivery_handle = delivery_handle,
		channel = channel_session.channel,
		channel_identity = channel_session.channel_identity,
		channel_metadata = scope,
	}
	local raw_receipt = self.channels:send(send_req, send_policy, on_message)
	local delivery_result = from_receipt(raw_receipt)
	outbound = answered(outbound, delivery_result, bcn.now())
	if #persisted > 0 then
		local first = copy_table(persisted[1])
		local meta = copy_table(first.metadata)
		meta.outbound_delivery = {
			state = delivery_result.state,
			error_kind = delivery_result.error_kind,
			error_message = delivery_result.error_message,
			receipt = copy_table(delivery_result.receipt),
		}
		first.metadata = meta
		first = self.db(scope, "save_message", first)
		outbound.seq = first.seq
		outbound.provider_message_id = first.provider_message_id
		outbound.provider_receipt_ref = first.provider_receipt_ref
		outbound.provider_thread_id = first.provider_thread_id
	end
	return outbound, delivery_result
end

function Messages:dm_opening(scope, actor, raw_target)
	if bcn.actor.is_thread(actor) or raw_target:find("dm:@", 1, true) ~= 1 or #raw_target == 4 then
		return nil
	end
	local token = raw_target:sub(5)
	local known = self.db(scope, "find_known_sender", token)
	if known == nil then
		return nil
	end
	local address = self.channels:dm_address {
		sender_id = known.sender and known.sender.id,
		sender_name = known.sender and known.sender.name,
		sender_kind = known.sender_kind,
		channel = known.channel,
		channel_identity = known.channel_identity,
		channel_metadata = scope,
	}
	if address == nil then
		return nil
	end
	local handle = (known.sender and known.sender.name) or token
	return { address = address, channel = known.channel, handle = handle }
end

function Messages:open_dm(scope, raw_target, opening, body, attachments, created_at_ms, session)
	local address = opening.address
	local now = bcn.now()
	local canonical = "dm:" .. address.channel_session_id
	local channel_session = {
		id = address.channel_session_id,
		channel = opening.channel,
		channel_identity = address.channel_identity,
		provider_thread_id = address.provider_thread_id,
		created_at_ms = now,
		updated_at_ms = now,
		target_kind = "dm",
		following = true,
		target_handle = opening.handle,
		review = "approved",
		metadata = {},
	}
	local outbound = {
		direction = "outbound",
		seq = 0,
		message_id = bcn.uuid.v7(),
		thread_id = address.thread_id,
		channel_session_id = channel_session.id,
		target = canonical,
		body = body,
		attachments = attachments,
		message_type = "text",
		target_kind = "dm",
		delivery_state = "pending",
		created_at_ms = created_at_ms,
		provider_attempted_at_ms = now,
		metadata = {},
	}
	local audit_context = self:correlation({
		thread_id = address.thread_id,
		channel = channel_session.channel,
		channel_session_id = channel_session.id,
		outbound_message_id = outbound.message_id,
		session = session,
	})
	self:publish("channel.outbound.pending", "started", audit_context, {
		reply_to_message_id = outbound.reply_to_message_id,
	})
	local delivery_result
	outbound, delivery_result = self:transmit(scope, outbound, channel_session, {
		delivery_handle = address.delivery_handle,
		opening = true,
	})
	if outbound.delivery_state == nil then
		error("outbound message has no delivery state")
	end
	if not reached_the_peer(delivery_result) then
		self:record_delivery(audit_context, outbound, delivery_result, raw_target)
		return { { message = outbound, target = raw_target } }
	end
	self:record_delivery(audit_context, outbound, delivery_result, canonical)
	local resolved = self.db(scope, "resolve_target", canonical)
	return { { message = outbound, target = resolved.display_target } }
end

function Messages:deliver_one(scope, item, session)
	local target = item.target
	local outbound = item.outbound
	local channel_session = item.materialized.channel_session
	local audit_context = self:correlation({
		thread_id = target.thread.id,
		channel = channel_session.channel,
		channel_session_id = channel_session.id,
		inbound_seq = item.expected_seq,
		outbound_message_id = outbound.message_id,
		session = session,
	})
	self:publish("bcc.send.fresh_check.passed", "completed", audit_context)
	self:publish("channel.outbound.pending", "started", audit_context, {
		reply_to_message_id = outbound.reply_to_message_id,
	})
	local delivery_result
	outbound, delivery_result = self:transmit(scope, outbound, channel_session, {
		reply_to_provider_message_id = item.materialized.reply_to_provider_message_id,
	})
	if outbound.delivery_state == nil then
		error("outbound message has no delivery state")
	end
	self:record_delivery(audit_context, outbound, delivery_result, target.canonical_target)
	return outbound
end

-- with_thread_queues acquires every scoped thread queue in sorted thread_id order before running fn.
local function with_thread_queues(sk, thread_ids, fn)
	if #thread_ids == 1 then
		return bcn.queue(scope_mod.scoped(sk, bcn.actor.thread(thread_ids[1])))(fn)
	end
	local function run(index)
		if index > #thread_ids then
			return fn()
		end
		return bcn.queue(scope_mod.scoped(sk, bcn.actor.thread(thread_ids[index])))(run, index + 1)
	end
	return run(1)
end

function Messages:deliver(scope, staged, session, raw_target, sk)
	sk = sk or scope_mod.key(scope)
	local n_staged = #staged
	local ids = table.create(n_staged)
	for i = 1, n_staged do
		ids[i] = staged[i].target.thread.id
	end
	table.sort(ids)
	return with_thread_queues(sk, ids, function()
		-- Recheck contact approval for every staged target while holding all thread
		-- queues, before materializing or transmitting any outbound message.
		for i = 1, n_staged do
			local item = staged[i]
			local current = self.db(scope, "resolve_target", item.target.canonical_target)
			require_approved(current.channel_session, raw_target or item.target.canonical_target)
			item.target = current
		end
		local prepared = table.create(n_staged)
		for i = 1, n_staged do
			local item = staged[i]
			local mat = self.db(scope, "materialize", bcn.actor.thread(item.target.thread.id),
				item.expected_seq, item.payload, bcn.now())
			if mat.hold ~= nil then
				return nil, self:hold(scope, mat.hold, item.target, sk)
			end
			require_approved(mat.channel_session, raw_target or item.target.canonical_target)
			prepared[i] = {
				target = item.target,
				expected_seq = item.expected_seq,
				outbound = mat.outbound,
				materialized = mat,
			}
		end
		if #prepared == 1 then
			return { self:deliver_one(scope, prepared[1], session) }, nil
		end
		-- Deliver to multiple conversations on different bots concurrently.
		local results, errs = {}, {}
		local remaining = #prepared
		local co = coroutine.running()
		for i, item in ipairs(prepared) do
			bcn.fork(function()
				local ok, res = pcall(self.deliver_one, self, scope, item, session)
				if ok then
					results[i] = res
				else
					errs[i] = res
				end
				remaining = remaining - 1
				if remaining == 0 then
					bcn.wakeup(co)
				end
			end)
		end
		bcn.wait(co)
		for i = 1, #prepared do
			if errs[i] ~= nil then
				error(errs[i], 0)
			end
		end
		return results, nil
	end)
end

local function finish_send_deliveries(deliveries)
	local reached = {}
	local failure
	for _, delivery in ipairs(deliveries) do
		local refused = send_failure(delivery)
		if refused ~= nil and failure == nil then
			failure = refused
		end
		if is_reached_state(delivery.message.delivery_state) then
			reached[#reached + 1] = delivery.target
		end
	end
	if failure == nil then
		local first = deliveries[1]
		local text = bcn.native(".bcc", "format.send_result", first.message.delivery_state, first.target, first.message.message_id)
		return { ok = true, result = { text = text } }
	end
	if #reached > 0 then
		fail(failure.code,
			failure.message .. " Already reached " .. table.concat(reached, ", ") .. ".",
			{ next_action = failure.next_action .. " A resend reaches the conversations already reached again." })
	end
	fail(failure.code, failure.message, { next_action = failure.next_action })
end

function Messages:handle_check(scope, actor, sk)
	sk = sk or scope_mod.key(scope)
	local scope_actor = bcn.actor.is_thread(actor) and actor or nil
	local thread_ids = self.db(scope, "thread_ids", scope_actor)
	local drained = self.db(scope, "check", thread_ids)
	local projections = {}
	local all_messages = {}
	local all_refs = {}
	local raw_thread_ids = {}
	for i, res in ipairs(drained) do
		local tid = bcn.actor.id(thread_ids[i])
		raw_thread_ids[i] = tid
		self:observe_freshness(scope, tid, res.snapshot_seq, sk)
		if res.target_projections ~= nil then
			for k, v in pairs(res.target_projections) do
				projections[k] = v
			end
		end
		if res.messages ~= nil then
			for _, m in ipairs(res.messages) do
				all_messages[#all_messages + 1] = m
			end
		end
		if res.referenced_messages ~= nil then
			for _, r in ipairs(res.referenced_messages) do
				all_refs[#all_refs + 1] = r
			end
		end
	end
	if #all_messages > 1 then
		table.sort(all_messages, compare_messages)
	end
	self:publish("tool.bcc.message.check.completed", "completed", self:correlation({ actor = actor }), {
		kind = "tool_call",
		operation = "bcc.message.check",
		status = "completed",
		arguments = {
			actor_id = bcn.actor.id(actor),
			thread_ids = bcn.json.array(raw_thread_ids),
		},
	})
	return {
		ok = true,
		result = {
			messages = serialize_messages(all_messages, projections),
			referenced_messages = serialize_messages(all_refs, projections),
		},
	}
end

function Messages:handle_inbox_check(scope, actor)
	local scope_actor = bcn.actor.is_thread(actor) and actor or nil
	local res = self.db(scope, "inbox_catalog", nil, 0, "approved", scope_actor, true)
	self:publish("tool.bcc.inbox.check.completed", "completed", self:correlation({ actor = actor }), {
		kind = "tool_call",
		operation = "bcc.inbox.check",
		status = "completed",
		arguments = { actor_id = bcn.actor.id(actor) },
	})
	return {
		ok = true,
		result = {
			targets = bcn.json.array(res.targets or {}),
		},
	}
end

function Messages:handle_read(scope, actor, req, sk)
	local res = self.db(scope, "read_history", req.target, req.around_message_id or "", req.limit, "approved")
	self:require_in_reach(actor, res.thread.id, req.target)
	self:observe_freshness(scope, res.thread.id, res.snapshot_seq, sk)
	self:publish("tool.bcc.message.read.completed", "completed", self:correlation({ thread_id = res.thread.id }), {
		kind = "tool_call",
		operation = "bcc.message.read",
		status = "completed",
		arguments = {
			actor_id = bcn.actor.id(actor),
			source_thread_id = res.thread.id,
			target = req.target,
			around_message_id = req.around_message_id,
			limit = req.limit,
		},
	})
	local projections = res.target_projections or EMPTY
	return {
		ok = true,
		result = {
			messages = serialize_messages(res.messages, projections),
			referenced_messages = serialize_messages(res.referenced_messages, projections),
			snapshot_seq = res.snapshot_seq,
			first_seq = res.first_seq,
			last_seq = res.last_seq,
		},
	}
end

function Messages:handle_search(scope, actor, req)
	local scope_actor = bcn.actor.is_thread(actor) and actor or nil
	local res = self.db(scope, "search", {
		query = req.query,
		raw_target = req.target,
		sender = req.sender,
		after_ms = req.after_ms,
		before_ms = req.before_ms,
		sort = req.sort,
		limit = req.limit,
		offset = req.offset,
		query_budget = req.query_budget,
	}, scope_actor, "approved")
	res.messages = bcn.json.array(res.messages or {})
	for _, hit in ipairs(res.messages) do
		hit.actor_id = self.agent.mode == "session" and hit.thread_id or self.agent.id
		if type(hit.parts) == "table" then
			bcn.json.array(hit.parts)
		end
	end
	self:publish("tool.bcc.message.search.completed", "completed", self:correlation({
		actor = actor,
		thread_id = scope_actor and bcn.actor.id(scope_actor) or nil,
	}), {
		kind = "tool_call",
		operation = "bcc.message.search",
		status = "completed",
		arguments = {
			actor_id = bcn.actor.id(actor),
			thread_id = scope_actor and bcn.actor.id(scope_actor) or nil,
			query = req.query,
			target = req.target,
			sender = req.sender,
			after_ms = req.after_ms,
			before_ms = req.before_ms,
			sort = res.sort,
			limit = req.limit,
			offset = req.offset,
			review = "approved",
			shown = res.shown,
		},
	})
	return { ok = true, result = res }
end

function Messages:handle_unfollow(scope, actor, req, sk)
	local target = self.db(scope, "resolve_target", req.target)
	local thread_id = target.thread.id
	self:require_in_reach(actor, thread_id, req.target)
	require_approved(target.channel_session, req.target)
	local session, changed, canonical_target, display_target = bcn.queue(scope_mod.scoped(sk or scope_mod.key(scope), bcn.actor.thread(thread_id)))(function()
		local current = self.db(scope, "resolve_target", target.canonical_target)
		require_approved(current.channel_session, req.target)
		if not self.db(scope, "has_inbound", bcn.actor.thread(thread_id), current.canonical_target) then
			fail("INVALID_COMMAND", "Thread target is not found: " .. req.target)
		end
		local cs = copy_table(current.channel_session)
		local did_change = cs.target_kind == "group" and cs.following == true
		if did_change then
			cs.following = false
			cs.updated_at_ms = bcn.now()
			self.db(scope, "save_channel_session", cs)
		end
		return cs, did_change, current.canonical_target, current.display_target
	end)
	self:publish("tool.bcc.thread.unfollow.completed", "completed", self:correlation({
		thread_id = thread_id,
		channel = session.channel,
		channel_session_id = session.id,
	}), {
		kind = "tool_call",
		operation = "bcc.thread.unfollow",
		status = "completed",
		arguments = {
			thread_id = thread_id,
			target = canonical_target,
			changed = changed,
		},
	})
	return {
		ok = true,
		result = {
			target = display_target,
			changed = changed,
		},
	}
end

function Messages:handle_send(scope, actor, req, session, sk)
	local attachments = {}
	if #req.attachment_paths > 0 and not req.send_draft then
		attachments = bcn.native(".bcc", "attachments.resolve", self.agent.workspace, req.attachment_paths)
	end
	if req.send_draft and (req.body ~= "" or #req.attachment_paths > 0 or req.reply_to_message_id ~= nil) then
		fail("INVALID_COMMAND", "send_draft cannot be combined with body, reply, or attachments")
	end
	if not req.send_draft and bcn.text.is_blank(req.body) and #attachments == 0 then
		fail("INVALID_COMMAND", "outbound message must not be empty")
	end

	local targets = self.db(scope, "resolve_targets", req.target)
	if #targets == 0 then
		local opening = self:dm_opening(scope, actor, req.target)
		if opening == nil or req.send_draft then
			fail("INVALID_COMMAND", "inbox target does not resolve to an owned session")
		end
		sk = sk or scope_mod.key(scope)
		local deliveries, held = bcn.queue(scope_mod.scoped(sk, bcn.actor.thread(opening.address.thread_id)))(function()
			local existing = self.db(scope, "find_channel_session", opening.channel, opening.address.channel_identity, opening.address.provider_thread_id)
			if existing == nil then
				existing = self.db(scope, "get_channel_session", opening.address.channel_session_id)
			end
			if existing ~= nil and self.db(scope, "find_thread", existing.id) ~= nil then
				return nil, existing
			end
			return self:open_dm(scope, req.target, opening, req.body, attachments, req.created_at_ms, session), nil
		end)
		if deliveries ~= nil then
			return finish_send_deliveries(deliveries)
		end
		targets = { self.db(scope, "resolve_target", held.canonical_target) }
	end

	local bots = {}
	local sorted_ids = table.create(#targets)
	for i, target in ipairs(targets) do
		self:require_in_reach(actor, target.thread.id, req.target)
		require_approved(target.channel_session, req.target)
		local ch = target.channel_session.channel
		local id_key = target.channel_session.channel_identity
		if id_key == nil then
			id_key = nil_identity
		end
		local by_id = bots[ch]
		if by_id == nil then
			by_id = {}
			bots[ch] = by_id
		elseif by_id[id_key] then
			fail("INVALID_COMMAND", "inbox target resolves to more than one conversation on one bot")
		end
		by_id[id_key] = true
		sorted_ids[i] = target.thread.id
	end
	table.sort(sorted_ids)
	sk = sk or scope_mod.key(scope)
	local draft_key = scope_mod.scoped(sk, table.concat(sorted_ids, "\0"))

	local draft
	local draft_replaced = false
	if req.send_draft then
		draft = self.drafts[draft_key]
		if draft == nil then
			fail("INVALID_COMMAND", "no active draft for target: " .. req.target)
		end
	else
		draft_replaced = self.drafts[draft_key] ~= nil
		draft = {
			target = targets[1].canonical_target,
			thread_id = targets[1].thread.id,
			body = req.body,
			attachments = attachments,
			reply_to_message_id = req.reply_to_message_id,
			created_at_ms = req.created_at_ms,
		}
		self.drafts[draft_key] = draft
	end

	local staged = {}
	local first_hold
	for _, target in ipairs(targets) do
		local payload = copy_table(draft)
		payload.target = target.canonical_target
		payload.thread_id = target.thread.id
		local tid = target.thread.id
		local fresh_key = scope_mod.scoped(sk, tid)
		local settled_seq, hold = bcn.queue(scope_mod.scoped(sk, bcn.actor.thread(tid)))(function()
			local current = self.db(scope, "resolve_target", target.canonical_target)
			require_approved(current.channel_session, req.target)
			local current_seq, h = self.db(scope, "check_freshness", bcn.actor.thread(tid),
				self.freshness[fresh_key], payload, draft_replaced)
			if h ~= nil then
				return nil, self:hold(scope, h, current, sk)
			end
			return current_seq, nil
		end)
		if hold ~= nil then
			first_hold = first_hold or hold
		else
			staged[#staged + 1] = { target = target, payload = payload, expected_seq = settled_seq }
		end
	end
	if first_hold ~= nil then
		if #targets > 1 then
			first_hold = copy_table(first_hold)
			first_hold.target = req.target
		end
		return { ok = true, result = { text = format_hold(first_hold) } }
	end

	local delivered, hold = self:deliver(scope, staged, session, req.target, sk)
	if hold ~= nil then
		if #targets > 1 then
			hold = copy_table(hold)
			hold.target = req.target
		end
		return { ok = true, result = { text = format_hold(hold) } }
	end

	local deliveries = table.create(#staged)
	local all_settled = true
	for i, item in ipairs(staged) do
		local outbound = delivered[i]
		deliveries[i] = { message = outbound, target = item.target.display_target }
		if outbound.delivery_state ~= "sent" and outbound.delivery_state ~= "queued" then
			all_settled = false
		end
	end
	if self.drafts[draft_key] == draft and all_settled then
		self.drafts[draft_key] = nil
	end
	return finish_send_deliveries(deliveries)
end

local supported_routes = {
	message = { check = true, search = true, read = true, send = true },
	inbox = { check = true },
	thread = { unfollow = true },
}

function Messages:resolve_actor(actor_id)
	if self.agent.mode == "dangerous_individual" then
		if actor_id ~= self.agent.id then
			fail("SESSION_NOT_FOUND", "unknown actor: " .. actor_id)
		end
		return bcn.actor.agent(self.agent.id)
	end
	return bcn.actor.thread(actor_id)
end

function Messages:validate_binding(actor, raw)
	if raw.agent_id ~= self.agent.id then
		fail("SESSION_BINDING_FAILED", "Agent binding is invalid")
	end
	local binding
	if type(raw.runtime_session_id) == "string" and raw.runtime_session_id ~= "" then
		local candidate = self.bindings_by_session[raw.runtime_session_id]
		if candidate ~= nil and candidate.actor == actor then
			binding = candidate
		end
	end
	local scope = binding and binding.scope or nil
	if bcn.actor.is_thread(actor) and self.db(scope, "get_thread", actor) == nil then
		fail("SESSION_NOT_FOUND", "unknown thread: " .. bcn.actor.id(actor))
	end
	if binding == nil or raw.runtime_session_id ~= binding.session_id then
		fail("SESSION_BINDING_FAILED", "runtime session binding is invalid")
	end
	local cap = raw.session_capability
	if type(cap) ~= "string" or not bcn.constant_time_equal(cap, binding.capability) then
		fail("SESSION_BINDING_FAILED", "session capability is invalid")
	end
	return { id = binding.session_id, turn_id = binding.turn_id, scope = scope, scope_key = binding.scope_key }
end

local function parse_route_request(resource, command, raw, actor)
	if resource == "message" and command == "check" then
		return nil
	elseif resource == "inbox" and command == "check" then
		return nil
	elseif resource == "thread" and command == "unfollow" then
		if not is_non_empty_string(raw.target) then
			fail("TARGET_REQUIRED", "target must be a non-empty string")
		end
		return { target = raw.target }
	elseif resource == "message" and command == "read" then
		if not is_non_empty_string(raw.target) then
			fail("TARGET_REQUIRED", "target must be a non-empty string")
		end
		if raw.around_message_id ~= nil and type(raw.around_message_id) ~= "string" then
			fail("INVALID_AROUND_MESSAGE", "around_message_id must be a string")
		end
		local limit = DEFAULT_READ_LIMIT
		if raw.limit ~= nil then
			local n = strict_int(raw.limit)
			if n == nil or n <= 0 then
				fail("INVALID_LIMIT", "limit must be a positive integer")
			end
			limit = n
		end
		return {
			target = raw.target,
			around_message_id = raw.around_message_id,
			limit = limit,
		}
	elseif resource == "message" and command == "search" then
		if raw.target ~= nil and not is_non_empty_string(raw.target) then
			fail("TARGET_REQUIRED", "target must be a non-empty string")
		end
		local query = ""
		if raw.query ~= nil then
			if type(raw.query) ~= "string" then
				fail("INVALID_QUERY", "query must be text")
			end
			query = raw.query
		end
		local sender = raw.sender
		if sender ~= nil then
			if not is_non_empty_string(sender) then
				fail("INVALID_SENDER", "sender must be a handle, id, or self")
			end
		end
		local after_ms
		if raw.after_ms ~= nil then
			after_ms = strict_int(raw.after_ms)
			if after_ms == nil then
				fail("INVALID_TIME", "after_ms must be an integer timestamp")
			end
		end
		local before_ms
		if raw.before_ms ~= nil then
			before_ms = strict_int(raw.before_ms)
			if before_ms == nil then
				fail("INVALID_TIME", "before_ms must be an integer timestamp")
			end
		end
		local sort_mode = "time"
		if raw.sort ~= nil then
			if raw.sort ~= "time" and raw.sort ~= "relevance" then
				fail("INVALID_SORT", "sort must be time or relevance")
			end
			sort_mode = raw.sort
		end
		local limit = DEFAULT_SEARCH_LIMIT
		if raw.limit ~= nil then
			local n = strict_int(raw.limit)
			if n == nil or n < 1 or n > MAX_SEARCH_LIMIT then
				fail("INVALID_LIMIT", "search limit must be between 1 and 50")
			end
			limit = n
		end
		local offset = 0
		if raw.offset ~= nil then
			local n = strict_int(raw.offset)
			if n == nil or n < 0 then
				fail("INVALID_OFFSET", "offset must be a non-negative integer")
			end
			offset = n
		end
		local query_budget = raw.query_budget
		if query_budget ~= nil then
			if type(query_budget) ~= "number" or query_budget ~= query_budget or query_budget == math.huge or query_budget <= 0 then
				fail("INVALID_COMMAND", "command request is invalid")
			end
		end
		-- Truncate query to the first 5 whitespace-separated terms.
		query = normalize_query(query)
		if sender ~= nil then
			sender = bcn.text.trim(sender)
			if sender == "" or sender == "@" then
				fail("INVALID_SENDER", "sender must be a handle, id, or self")
			end
		end
		if after_ms ~= nil and before_ms ~= nil and after_ms > before_ms then
			fail("INVALID_TIME_RANGE", "after must be at or before before")
		end
		if not bcn.actor.is_thread(actor) and query == "" and raw.target == nil and sender == nil and after_ms == nil and before_ms == nil then
			fail("SEARCH_FILTER_REQUIRED", "Search requires a query, target, sender, or time filter")
		end
		return {
			target = raw.target,
			query = query,
			sender = sender,
			after_ms = after_ms,
			before_ms = before_ms,
			sort = sort_mode,
			limit = limit,
			offset = offset,
			query_budget = query_budget,
		}
	elseif resource == "message" and command == "send" then
		if not is_non_empty_string(raw.target) then
			fail("TARGET_REQUIRED", "target must be a non-empty string")
		end
		if type(raw.body) ~= "string" then
			fail("BODY_REQUIRED", "body must be text")
		end
		local attachment_paths = EMPTY
		if raw.attachment_paths ~= nil then
			local list = raw.attachment_paths
			if type(list) ~= "table" then
				fail("INVALID_ATTACHMENTS", "attachment_paths must be a list of non-empty strings")
			end
			local count, max_idx = 0, 0
			for k, v in pairs(list) do
				if type(k) ~= "number" or k < 1 or k ~= math.floor(k) or k == math.huge or not is_non_empty_string(v) then
					fail("INVALID_ATTACHMENTS", "attachment_paths must be a list of non-empty strings")
				end
				count = count + 1
				if k > max_idx then
					max_idx = k
				end
			end
			if max_idx ~= count then
				fail("INVALID_ATTACHMENTS", "attachment_paths must be a list of non-empty strings")
			end
			attachment_paths = list
		end
		if raw.reply_to_message_id ~= nil and not is_non_empty_string(raw.reply_to_message_id) then
			fail("INVALID_REPLY_TO", "reply_to_message_id must be a non-empty string")
		end
		local send_draft = false
		if raw.send_draft ~= nil then
			if type(raw.send_draft) ~= "boolean" then
				fail("INVALID_COMMAND", "command request is invalid")
			end
			send_draft = raw.send_draft
		end
		local created_at_ms = bcn.now()
		if raw.created_at_ms ~= nil then
			local n = strict_int(raw.created_at_ms)
			if n == nil or n < 0 then
				fail("INVALID_CREATED_AT", "created_at_ms must be non-negative")
			end
			created_at_ms = n
		end
		return {
			target = raw.target,
			body = raw.body,
			attachment_paths = attachment_paths,
			reply_to_message_id = raw.reply_to_message_id,
			send_draft = send_draft,
			created_at_ms = created_at_ms,
		}
	end
	fail("INVALID_COMMAND", "command request is invalid")
end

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

function Messages:dispatch_inner(raw)
	if type(raw) ~= "table" or raw.kind ~= "command" then
		fail("INVALID_COMMAND", "request kind is not supported")
	end
	if not is_non_empty_string(raw.resource) then
		fail("RESOURCE_REQUIRED", "resource must be a non-empty string")
	end
	if not is_non_empty_string(raw.command) then
		fail("COMMAND_REQUIRED", "command must be a non-empty string")
	end
	local group = supported_routes[raw.resource]
	if group == nil then
		fail("UNKNOWN_RESOURCE", "unsupported command resource: " .. raw.resource)
	end
	if not group[raw.command] then
		fail("UNKNOWN_COMMAND", "unsupported " .. raw.resource .. " command: " .. raw.command)
	end
	if not is_non_empty_string(raw.actor_id) then
		fail("SESSION_REQUIRED", "actor_id must be a non-empty string")
	end
	local actor = self:resolve_actor(raw.actor_id)
	local session = self:validate_binding(actor, raw)
	local req = parse_route_request(raw.resource, raw.command, raw, actor)
	local scope, sk = session.scope, session.scope_key

	if raw.resource == "message" and raw.command == "check" then
		return self:handle_check(scope, actor, sk)
	elseif raw.resource == "message" and raw.command == "read" then
		return self:handle_read(scope, actor, req, sk)
	elseif raw.resource == "message" and raw.command == "search" then
		return self:handle_search(scope, actor, req)
	elseif raw.resource == "message" and raw.command == "send" then
		return self:handle_send(scope, actor, req, session, sk)
	elseif raw.resource == "inbox" and raw.command == "check" then
		return self:handle_inbox_check(scope, actor)
	elseif raw.resource == "thread" and raw.command == "unfollow" then
		return self:handle_unfollow(scope, actor, req, sk)
	end
	error("validated command route has no handler")
end

function Messages:dispatch(raw)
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

return messages
