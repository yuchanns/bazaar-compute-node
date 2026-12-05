-- .supervisor runs one agent service per configured agent and applies configuration
-- changes sequentially.
local spacenet = require "spacenet"
local bcn = require "bcn"
local provider = require "agent.provider"

local agents = {}
local host_notices = {}
local host_notice_seqs = {}
local reminder_addr
local starlink
local stopped = false
local ready = false
local db_enabled = bcn.getenv("bcn_db") == "on"
local ephemeral_seq = 0

local DEFAULT_INSPECT_TIMEOUT_MS <const> = 60000

local changes = bcn.queue("configuration")
local agent_retries = {}

local function cancel_agent_retry(id)
	local slot = agent_retries[id]
	if slot ~= nil then
		agent_retries[id] = nil
		if slot.timer ~= nil then
			slot.timer()
		end
	end
end

local function apply_agent(id, agent, agent_json)
	local running = agents[id]
	local is_new = not running
	if is_new then
		running = {
			address = bcn.newservice("agent", id),
			config = agent,
			json = agent_json,
		}
		for k, text in pairs(host_notices) do
			pcall(bcn.send, running.address, "set_notice", k, text, host_notice_seqs[k] or 0)
		end
	end
	-- an agent applies provider priority changes in place without restarting
	local ok, providers = pcall(bcn.call, running.address, "configure", agent)
	if not ok then
		if is_new then
			pcall(bcn.call, running.address, "quit")
		end
		error(providers, 0)
	end
	running.config = agent
	running.json = agent_json
	if is_new then
		agents[id] = running
		if reminder_addr ~= nil then
			pcall(bcn.send, reminder_addr, "agent_ready", id)
		end
	end
	return providers
end

local function retry_agent(id, name, config, agent_json, err)
	if stopped then
		return
	end
	local slot = agent_retries[id] or {}
	if slot.timer ~= nil then
		slot.timer()
	end
	slot.delay = provider.retry_delay(slot.delay)
	slot.config, slot.json = config, agent_json
	agent_retries[id] = slot
	bcn.log.error("supervisor could not apply agent %s, retrying in %dms: %s", name, slot.delay, tostring(err))
	slot.timer = bcn.timeout(slot.delay, function()
		changes(function()
			if stopped or agent_retries[id] ~= slot then
				return
			end
			local ok, failure = pcall(apply_agent, id, slot.config, slot.json)
			if ok then
				agent_retries[id] = nil
			else
				retry_agent(id, slot.config.name or id, slot.config, slot.json, failure)
			end
		end)
	end)
end

local function apply(list, json_by_id, target_id)
	local wanted = {}
	for _, agent in ipairs(list) do
		wanted[agent.id] = agent
	end
	for id in pairs(agent_retries) do
		if not wanted[id] then
			cancel_agent_retry(id)
		end
	end
	for id, running in pairs(agents) do
		if not wanted[id] then
			agents[id] = nil
			pcall(bcn.call, running.address, "quit")
		end
	end
	local failures = {}
	for id, agent in pairs(wanted) do
		local running = agents[id]
		local pending = agent_retries[id]
		local unchanged = id ~= target_id and (
			(pending ~= nil and provider.same(pending.config, agent))
			or (pending == nil and running ~= nil and provider.same(running.config, agent))
		)
		if not unchanged then
			if pending ~= nil then
				cancel_agent_retry(id)
			end
			local name = agent.name or id
			local agent_json = json_by_id and json_by_id[id] or nil
			local ok, result = pcall(apply_agent, id, agent, agent_json)
			if ok then
				cancel_agent_retry(id)
				for _, failure in ipairs(result) do
					failures[#failures + 1] = name .. ": " .. tostring(failure)
				end
			else
				failures[#failures + 1] = name .. ": " .. tostring(result)
				retry_agent(id, name, agent, agent_json, result)
			end
		end
	end
	return failures
end

local function queued_update(...)
	if stopped then
		bcn.error("NODE_STOPPING", "node is stopping")
	end
	local agent, list, agent_json, list_json = bcn.native(".config", "update", ...)
	local ok, failures = pcall(apply, list, list_json, type(agent) == "table" and agent.id or nil)
	if not ok then
		bcn.error("CONFIG_APPLY_FAILED", "configuration saved but not applied: " .. tostring(failures))
	end
	if #failures > 0 then
		bcn.error("CONFIG_APPLY_FAILED", "configuration saved but not applied: " .. table.concat(failures, "; "))
	end
	return agent_json or bcn.json.encode(agent)
end

-- update saves through .config first; only a saved configuration is applied
local function update(...)
	return changes(queued_update, ...)
end

local function by_agent_name(a, b)
	return a.config.name < b.config.name
end

local function listing()
	return changes(function()
		local entries = {}
		for _, running in pairs(agents) do
			entries[#entries + 1] = running
		end
		if #entries > 1 then
			table.sort(entries, by_agent_name)
		end
		local parts = table.create(#entries)
		for i = 1, #entries do
			parts[i] = entries[i].json or bcn.json.encode(entries[i].config)
		end
		return "[" .. table.concat(parts, ",") .. "]"
	end)
end

-- the agent that owns thread answers; the others return nothing
local function owner(thread, scope)
	for _, running in pairs(agents) do
		local owned, ambiguous = bcn.call(running.address, "owns", thread, scope)
		if ambiguous then
			bcn.error("AMBIGUOUS_THREAD", "thread exists in multiple metadata scopes; specify metadata to review it")
		end
		if owned then
			return running
		end
	end
	bcn.error("NOT_FOUND", "conversation not found: " .. bcn.actor.id(thread))
end

local function agent(id)
	local running = agents[id]
	if not running then
		bcn.error("AGENT_NOT_AVAILABLE", "Agent is not available")
	end
	return running
end

local function bind_args(spec, pos_args, pos_n, kwargs)
	local params = spec.params
	local n_params = #params
	local required = spec.required or n_params
	local n_pos = pos_n or (pos_args and #pos_args or 0)
	if n_pos > n_params then
		bcn.error("INVALID_ARGUMENTS", "too many positional arguments")
	end
	if kwargs == nil then
		if n_pos < required then
			bcn.error("INVALID_ARGUMENTS", "missing required argument: " .. params[n_pos + 1])
		end
		return pos_args, n_pos
	end
	local bound = table.create(n_params)
	local present = table.create(n_params)
	for i = 1, n_pos do
		bound[i] = pos_args[i]
		present[i] = true
	end
	local index = spec.index
	if not index then
		index = {}
		for i = 1, n_params do
			index[params[i]] = i
		end
		spec.index = index
	end
	for k, v in pairs(kwargs) do
		local idx = index[k]
		if not idx then
			bcn.error("INVALID_ARGUMENTS", "unexpected keyword argument: " .. tostring(k))
		end
		if present[idx] then
			bcn.error("INVALID_ARGUMENTS", "multiple values for argument: " .. tostring(k))
		end
		bound[idx] = v
		present[idx] = true
	end
	for i = 1, required do
		if not present[i] then
			bcn.error("INVALID_ARGUMENTS", "missing required argument: " .. params[i])
		end
	end
	return bound, n_params
end

local function agent_request(command, payload)
	if type(payload) ~= "table" or type(payload.agent_id) ~= "string" or payload.agent_id == "" then
		return bcn.json.encode({ ok = false, code = "AGENT_REQUIRED", error = "agent_id must be a non-empty string" })
	end
	local running = agents[payload.agent_id]
	if not running then
		return bcn.json.encode({ ok = false, code = "AGENT_NOT_AVAILABLE", error = "Agent is not available" })
	end
	return bcn.call(running.address, command, payload)
end

local function require_db()
	if not db_enabled then
		bcn.error("DB_UNAVAILABLE", "database is not configured")
	end
end

local function validate_metadata(meta)
	if meta == nil or meta == bcn.json.null then
		return nil
	end
	if type(meta) ~= "table" then
		bcn.error("INVALID_ARGUMENTS", "metadata must be an object")
	end
	for k, v in pairs(meta) do
		if type(k) ~= "string" or type(v) ~= "string" then
			bcn.error("INVALID_ARGUMENTS", "metadata keys and values must be strings")
		end
	end
	return meta
end

local function format_error(err)
	if type(err) == "table" and type(err.code) == "string" and err.code ~= "" then
		return "error", tostring(err.message or err), err.code
	end
	return "error", tostring(err)
end

local function open_starlink(entry)
	local resolved = bcn.native(".plugins", "options", entry.id, entry.options)
	bcn.call(entry.address, "start", resolved)
end

local function stop_starlink()
	local current = starlink
	if current == nil then
		return
	end
	starlink = nil
	pcall(bcn.native, ".plugins", "stop", current.id)
end

local function start_starlink(cfg)
	if type(cfg) ~= "table" or type(cfg.kind) ~= "string" or cfg.kind == "" then
		return
	end
	local id = "node/starlink:" .. cfg.kind
	local entry = {
		id = id,
		kind = cfg.kind,
		options = provider.options(cfg),
	}
	local ok_start, addr = pcall(bcn.native, ".plugins", "start", id, cfg.kind, "", "")
	if not ok_start then
		bcn.log.error("supervisor could not start starlink %s: %s", cfg.kind, tostring(addr))
		return
	end
	entry.address = addr
	local ok_open, err = pcall(open_starlink, entry)
	if not ok_open then
		pcall(bcn.native, ".plugins", "stop", id)
		bcn.log.error("supervisor could not initialize starlink %s: %s", cfg.kind, tostring(err))
		return
	end
	starlink = entry
end

local function normalize_inspection(res)
	if type(res) ~= "table" then
		return res
	end
	if type(res.models) == "table" then
		bcn.json.array(res.models)
		for i = 1, #res.models do
			local m = res.models[i]
			if type(m) == "table" and type(m.efforts) == "table" then
				bcn.json.array(m.efforts)
			end
		end
	end
	if type(res.skills) == "table" then
		bcn.json.array(res.skills)
	end
	if type(res.mcp_servers) == "table" then
		bcn.json.array(res.mcp_servers)
		for i = 1, #res.mcp_servers do
			local srv = res.mcp_servers[i]
			if type(srv) == "table" and type(srv.tools) == "table" then
				bcn.json.array(srv.tools)
			end
		end
	end
	return res
end

local function find_agent_config(selector)
	local match
	for id, slot in pairs(agent_retries) do
		local cfg = slot.config
		if id == selector or cfg.name == selector then
			if match ~= nil then
				bcn.error("AMBIGUOUS_AGENT", "Agent selector is ambiguous: " .. tostring(selector))
			end
			match = cfg
		end
	end
	for id, running in pairs(agents) do
		if agent_retries[id] == nil then
			local cfg = running.config
			if id == selector or cfg.name == selector then
				if match ~= nil then
					bcn.error("AMBIGUOUS_AGENT", "Agent selector is ambiguous: " .. tostring(selector))
				end
				match = cfg
			end
		end
	end
	return match
end

local function with_ephemeral(prefix, plugin_name, expected_kind, agent_id, workspace, fn)
	if stopped then
		bcn.error("NODE_STOPPING", "node is stopping")
	end
	ephemeral_seq = ephemeral_seq + 1
	local id = "node/" .. prefix .. ":" .. tostring(ephemeral_seq) .. ":" .. plugin_name
	local addr, effective_ws = bcn.native(".plugins", "start_ephemeral", id, plugin_name, expected_kind, agent_id or "", workspace or "")
	local ok, r1, r2 = pcall(fn, addr, id, effective_ws)
	pcall(bcn.native, ".plugins", "stop", id)
	if not ok then
		error(r1, 0)
	end
	return r1, r2
end

local function inspect_harness(kind, agent_id, timeout_ms)
	if stopped then
		bcn.error("NODE_STOPPING", "node is stopping")
	end
	if type(kind) ~= "string" or kind == "" then
		bcn.error("INVALID_ARGUMENTS", "kind must be a non-empty string")
	end
	local timeout = DEFAULT_INSPECT_TIMEOUT_MS
	if timeout_ms ~= nil and timeout_ms ~= bcn.json.null then
		if type(timeout_ms) ~= "number" or timeout_ms <= 0 then
			bcn.error("INVALID_ARGUMENTS", "timeout_ms must be a positive number")
		end
		timeout = math.floor(timeout_ms)
	end
	local target_agent_id, workspace = "", ""
	if agent_id ~= nil and agent_id ~= bcn.json.null then
		if type(agent_id) ~= "string" or agent_id == "" then
			bcn.error("INVALID_ARGUMENTS", "agent_id must be a non-empty string")
		end
		local info = find_agent_config(agent_id)
		if info == nil then
			bcn.error("AGENT_NOT_FOUND", "Agent not found: " .. agent_id)
		end
		target_agent_id = info.id or agent_id
		workspace = info.workspace or ""
	end
	local res = with_ephemeral("inspect", kind, "harness", target_agent_id, workspace, function(addr, _, effective_ws)
		return bcn.call(addr, "inspect", effective_ws, timeout)
	end)
	return bcn.json.encode(normalize_inspection(res))
end

local function agent_channel_configs(agent_id)
	local slot = agent_retries[agent_id]
	local running = agents[agent_id]
	local cfg = (slot ~= nil and slot.config) or (running ~= nil and running.config)
	return cfg ~= nil and cfg.channel or nil
end

local function hydrate_conversations(agent_id, items)
	if type(items) ~= "table" or #items == 0 then
		return false
	end
	local groups = {}
	local kinds = {}
	for i = 1, #items do
		local conv = items[i]
		if type(conv) == "table"
			and type(conv.channel) == "string" and conv.channel ~= ""
			and type(conv.provider_thread_id) == "string" and conv.provider_thread_id ~= ""
		then
			local bucket = groups[conv.channel]
			if bucket == nil then
				bucket = {}
				groups[conv.channel] = bucket
				kinds[#kinds + 1] = conv.channel
			end
			bucket[#bucket + 1] = conv
		end
	end
	if #kinds == 0 then
		return false
	end
	local all_channels = agent_channel_configs(agent_id)
	local changed = false
	for k = 1, #kinds do
		local channel_kind = kinds[k]
		local ok, hydrated = pcall(with_ephemeral, "conversation-key", channel_kind, "channel", agent_id, "", function(addr, eid)
			local configs = {}
			if type(all_channels) == "table" then
				for i = 1, #all_channels do
					local entry = all_channels[i]
					if type(entry) == "table" and entry.kind == channel_kind then
						local raw_opts = provider.options(entry)
						local ok_opts, resolved_opts = pcall(bcn.native, ".plugins", "options", eid, raw_opts, true)
						if ok_opts and type(resolved_opts) == "table" then
							raw_opts = resolved_opts
						end
						configs[#configs + 1] = raw_opts
					end
				end
			end
			local bucket = groups[channel_kind]
			local updated = false
			local target = {}
			for i = 1, #bucket do
				local conv = bucket[i]
				target.kind = conv.kind
				target.thread_id = conv.provider_thread_id
				local ok_key, key, supported = pcall(bcn.call, addr, "conversation_key", target, configs)
				if ok_key then
					if supported == false then
						break
					end
					if type(key) == "string" and key ~= "" then
						conv.conversation_key = key
						updated = true
					end
				end
			end
			return updated
		end)
		if ok and hydrated then
			changed = true
		end
	end
	return changed
end

local function hydrate_page(agent_id, raw)
	local page = bcn.json.decode(raw)
	if type(page) ~= "table" or not hydrate_conversations(agent_id, page.conversations) then
		return raw
	end
	return bcn.json.encode(page)
end

local function hydrate_detail(agent_id, raw)
	local detail = bcn.json.decode(raw)
	if type(detail) ~= "table" or type(detail.conversation) ~= "table" then
		return raw
	end
	if not hydrate_conversations(agent_id, { detail.conversation }) then
		return raw
	end
	return bcn.json.encode(detail)
end

local remotes = {
	["agent-configuration"] = {
		list = {
			params = {},
			raw_json = true,
			fn = listing,
		},
		revision = {
			params = {},
			fn = function()
				return bcn.native(".config", "revision")
			end,
		},
		inspect = {
			params = { "kind", "agent_id", "timeout_ms" },
			required = 1,
			raw_json = true,
			fn = inspect_harness,
		},
		add = {
			params = { "values" },
			raw_json = true,
			fn = function(values)
				return update("add", values)
			end,
		},
		edit = {
			params = { "selector", "values", "expected_revision" },
			required = 2,
			raw_json = true,
			fn = function(selector, values, expected_revision)
				return update("edit", selector, values, expected_revision)
			end,
		},
		remove = {
			params = { "selector" },
			raw_json = true,
			fn = function(selector)
				return update("remove", selector)
			end,
		},
	},
	collaboration = {
		pending_contacts = {
			params = { "agent_id" },
			raw_json = true,
			fn = function(id)
				local items = bcn.call(agent(id).address, "pending_contacts")
				if type(items) ~= "table" then
					items = {}
				end
				return bcn.json.encode(bcn.json.array(items))
			end,
		},
		review_contact = {
			params = { "thread_id", "decision", "metadata" },
			required = 2,
			fn = function(thread_id, decision, metadata)
				local scope = validate_metadata(metadata)
				local thread = bcn.actor.thread(thread_id)
				return bcn.call(owner(thread, scope).address, "review_contact", thread, decision, scope)
			end,
		},
		setting = {
			params = { "agent_id", "key" },
			fn = function(id, key)
				return bcn.call(agent(id).address, "setting", key)
			end,
		},
		set_setting = {
			params = { "agent_id", "key", "value" },
			fn = function(id, key, value)
				return bcn.call(agent(id).address, "set_setting", key, value)
			end,
		},
	},
	messages = {
		request = {
			params = { "request" },
			raw_json = true,
			fn = function(payload)
				return agent_request("messages_request", payload)
			end,
		},
	},
	reminder = {
		request = {
			params = { "request" },
			raw_json = true,
			fn = function(payload)
				return agent_request("reminder_request", payload)
			end,
		},
	},
	["agent-activity"] = {
		agents = {
			params = {},
			raw_json = true,
			fn = function()
				local result = {}
				local req <close> = bcn.request()
				local calls = {}
				for id, running in pairs(agents) do
					calls[req:add(running.address, "activity", true)] = id
				end
				if next(calls) == nil then
					return bcn.json.encode(result)
				end
				for call, answer in req:select() do
					local id = calls[call]
					if answer ~= false and type(answer) == "table" and answer[1] ~= nil then
						local snap = answer[1]
						if type(snap) == "table" then
							if type(snap.turns) == "table" then bcn.json.array(snap.turns) end
							if type(snap.channels) == "table" then bcn.json.array(snap.channels) end
							if type(snap.runtimes) == "table" then
								bcn.json.array(snap.runtimes)
								for _, rt in ipairs(snap.runtimes) do
									if type(rt) == "table" and type(rt.quota) == "table" and type(rt.quota.windows) == "table" then
										bcn.json.array(rt.quota.windows)
									end
								end
							end
						end
						result[id] = snap
					end
				end
				return bcn.json.encode(result)
			end,
		},
	},
	conversation = {
		conversations = {
			params = { "agent_id", "review", "offset", "limit", "metadata" },
			required = 2,
			raw_json = true,
			fn = function(agent_id, review, offset, limit, metadata)
				require_db()
				local raw = bcn.db.conversation.page(validate_metadata(metadata), agent_id, review, offset, limit)
				return hydrate_page(agent_id, raw)
			end,
		},
		conversation = {
			params = { "agent_id", "thread_id", "metadata" },
			required = 2,
			raw_json = true,
			fn = function(agent_id, thread_id, metadata)
				require_db()
				local raw = bcn.db.conversation.detail(validate_metadata(metadata), agent_id, thread_id)
				return hydrate_detail(agent_id, raw)
			end,
		},
		history = {
			params = { "agent_id", "thread_id", "around", "limit", "metadata" },
			required = 2,
			raw_json = true,
			fn = function(agent_id, thread_id, around, limit, metadata)
				require_db()
				return bcn.db.conversation.history(validate_metadata(metadata), agent_id, thread_id, around, limit)
			end,
		},
		timeline = {
			params = { "agent_id", "thread_id", "position", "side", "limit", "around", "metadata" },
			required = 2,
			raw_json = true,
			fn = function(agent_id, thread_id, position, side, limit, around, metadata)
				require_db()
				return bcn.db.conversation.timeline(validate_metadata(metadata), agent_id, thread_id, position, side, limit, around)
			end,
		},
		search = {
			params = { "agent_id", "query", "sort", "thread_id", "sender", "after_ms", "before_ms", "offset", "limit", "metadata" },
			required = 3,
			raw_json = true,
			fn = function(agent_id, query, sort, thread_id, sender, after_ms, before_ms, offset, limit, metadata)
				require_db()
				return bcn.db.conversation.search(validate_metadata(metadata), agent_id, query, sort, thread_id, sender, after_ms, before_ms, offset, limit)
			end,
		},
		attachment = {
			params = { "agent_id", "attachment_id", "offset", "metadata" },
			required = 2,
			raw_json = true,
			fn = function(agent_id, attachment_id, offset, metadata)
				require_db()
				return bcn.db.conversation.attachment(validate_metadata(metadata), agent_id, attachment_id, offset)
			end,
		},
		reminders = {
			params = { "agent_id", "thread_id", "metadata" },
			required = 1,
			raw_json = true,
			fn = function(agent_id, thread_id, metadata)
				require_db()
				return bcn.db.conversation.reminders(validate_metadata(metadata), agent_id, thread_id)
			end,
		},
	},
	["system-service-readiness"] = {
		ready = {
			params = {},
			fn = function()
				return ready
			end,
		},
	},
}

local quit = bcn.quit
bcn.quit = function()
	changes(function()
		stopped = true
		ready = false
		for id in pairs(agent_retries) do
			cancel_agent_retry(id)
		end
		stop_starlink()
		if reminder_addr ~= nil then
			local addr = reminder_addr
			reminder_addr = nil
			pcall(bcn.call, addr, "quit")
		end
		local req <close> = bcn.request()
		local count = 0
		for id, running in pairs(agents) do
			agents[id] = nil
			req:add(running.address, "quit")
			count = count + 1
		end
		if count > 0 then
			for _ in req:select() do
			end
		end
	end)
	quit()
end

bcn.start({
	-- remote(service, method, args, argc, kwargs) is a call that came in through .ipc;
	-- it binds positional and keyword arguments and answers ("ok", value),
	-- ("ok_json", json) or ("error", message[, type]).
	remote = function(service, method, pos_args, pos_n, kwargs)
		local spec = remotes[service] and remotes[service][method]
		if not spec then
			return "error", "unknown remote " .. tostring(service) .. "." .. tostring(method), "LookupError"
		end
		local ok, bound, n = pcall(bind_args, spec, pos_args, pos_n, kwargs)
		if not ok then
			return format_error(bound)
		end
		local call_ok, value
		if n == 0 then
			call_ok, value = pcall(spec.fn)
		elseif n == 1 then
			call_ok, value = pcall(spec.fn, bound[1])
		else
			call_ok, value = pcall(spec.fn, table.unpack(bound, 1, n))
		end
		if not call_ok then
			return format_error(value)
		end
		if spec.raw_json then
			return "ok_json", value
		end
		return "ok", value
	end,
	set_notice = function(key, text, seq)
		changes(function()
			if stopped or type(key) ~= "string" or key == "" then
				return
			end
			seq = tonumber(seq) or 0
			local prev_seq = host_notice_seqs[key] or 0
			if seq > 0 and seq < prev_seq then
				return
			end
			host_notice_seqs[key] = seq
			if type(text) == "string" and text ~= "" then
				host_notices[key] = text
			else
				host_notices[key] = nil
			end
			local first_addr
			local packed
			for _, running in pairs(agents) do
				if first_addr == nil then
					first_addr = running.address
				else
					if packed == nil then
						packed = spacenet.packstring("set_notice", key, text, seq)
						pcall(spacenet.rawsend, first_addr, "lua", packed)
					end
					pcall(spacenet.rawsend, running.address, "lua", packed)
				end
			end
			if first_addr ~= nil and packed == nil then
				pcall(bcn.send, first_addr, "set_notice", key, text, seq)
			end
		end)
	end,
	-- plugin(id, address) is .plugins reporting that a node-level plugin instance
	-- (starlink) stopped or restarted after Node.Apply.
	plugin = function(id, address)
		changes(function()
			if stopped then
				if address ~= nil then
					pcall(bcn.native, ".plugins", "stop", id)
				end
				return
			end
			if starlink == nil or starlink.id ~= id then
				return
			end
			if address == nil then
				starlink = nil
				return
			end
			starlink.address = address
			local ok, err = pcall(open_starlink, starlink)
			if not ok then
				starlink = nil
				pcall(bcn.native, ".plugins", "stop", id)
				bcn.log.error("supervisor could not reopen starlink %s: %s", id, tostring(err))
			end
		end)
	end,
}, function()
	bcn.register(".supervisor")
	changes(function()
		if stopped then
			return
		end
		local list, list_json = bcn.native(".config", "agents")
		apply(list, list_json)
		if db_enabled then
			reminder_addr = bcn.newservice("reminder")
		end
		local sl_cfg = bcn.native(".config", "starlink")
		if sl_cfg ~= nil then
			start_starlink(sl_cfg)
		end
		if not stopped then
			ready = true
		end
	end)
end)
