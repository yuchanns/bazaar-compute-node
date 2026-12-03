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
local starlink_retry
local stopped = false
local ready = false
local db_enabled = bcn.getenv("bcn_db") == "on"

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

local changes = bcn.queue("configuration")

-- agent_retries holds the agents that could not start or take their configuration,
-- each waiting for its next attempt.
local agent_retries = {}

local function cancel_agent_retry(id)
	local retry = agent_retries[id]
	if retry ~= nil then
		agent_retries[id] = nil
		if retry.timer ~= nil then
			retry.timer()
		end
	end
end

-- retry_agent schedules another attempt at an agent whose last one failed with err;
-- it fails alone and is retried for as long as it stays configured.
local function retry_agent(id, name, config, agent_json, err)
	local retry = agent_retries[id] or {}
	if retry.timer ~= nil then
		retry.timer()
	end
	retry.delay = provider.retry_delay(retry.delay)
	retry.config = config
	retry.json = agent_json
	agent_retries[id] = retry
	bcn.log.error("supervisor could not apply agent %s, retrying in %dms: %s", name, retry.delay, tostring(err))
	retry.timer = bcn.timeout(retry.delay, function()
		changes(function()
			if stopped or agent_retries[id] ~= retry then
				return
			end
			local ok, failure = pcall(apply_agent, id, retry.config, retry.json)
			if ok then
				agent_retries[id] = nil
			else
				retry_agent(id, retry.config.name or id, retry.config, retry.json, failure)
			end
		end)
	end)
end

-- apply runs the configured agents; one that fails is retried on its own while the
-- others start. It returns what could not start now, agents and providers alike.
local function apply(list, json_by_id)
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
		local pending = agent_retries[id]
		if pending == nil or not provider.same(pending.config, agent) then
			if pending ~= nil then
				cancel_agent_retry(id)
			end
			local name = agent.name or id
			local agent_json = json_by_id and json_by_id[id] or nil
			local ok, result = pcall(apply_agent, id, agent, agent_json)
			if ok then
				cancel_agent_retry(id)
				-- its channels and harnesses that could not start are retried by the agent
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
	local ok, failures = pcall(apply, list, list_json)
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

local function cancel_starlink_retry()
	local retry = starlink_retry
	if retry ~= nil then
		starlink_retry = nil
		if retry.timer ~= nil then
			retry.timer()
		end
	end
end

local function open_starlink(entry, deadline)
	local resolved = bcn.native(".plugins", "options", entry.id, entry.options)
	local timeout_ms = deadline and provider.remaining_ms(deadline) or provider.ATTEMPT_TIMEOUT_MS
	bcn.call_within(timeout_ms, entry.address, "start", resolved)
end

local function stop_starlink()
	cancel_starlink_retry()
	local current = starlink
	if current == nil then
		return
	end
	starlink = nil
	provider.stop_instance(current.id)
end

local start_starlink
local function retry_starlink(cfg, err)
	if stopped then
		cancel_starlink_retry()
		return
	end
	local retry = starlink_retry or {}
	if retry.timer ~= nil then
		retry.timer()
	end
	retry.delay = provider.retry_delay(retry.delay)
	retry.cfg = cfg
	starlink_retry = retry
	bcn.log.error("supervisor could not start starlink %s, retrying in %dms: %s", cfg.kind, retry.delay, tostring(err))
	retry.timer = bcn.timeout(retry.delay, function()
		changes(function()
			if stopped or starlink_retry ~= retry then
				return
			end
			start_starlink(retry.cfg)
		end)
	end)
end

start_starlink = function(cfg)
	if stopped or type(cfg) ~= "table" or type(cfg.kind) ~= "string" or cfg.kind == "" then
		return
	end
	local id = "node/starlink:" .. cfg.kind
	local entry = {
		id = id,
		kind = cfg.kind,
		cfg = cfg,
		options = provider.options(cfg),
	}
	local deadline = bcn.monotonic_ms() + provider.ATTEMPT_TIMEOUT_MS
	local ok_start, addr = pcall(bcn.native_within, provider.ATTEMPT_TIMEOUT_MS, ".plugins", "start", id, cfg.kind, "", "")
	if not ok_start then
		if type(addr) == "table" and addr.code == "TIMEOUT" then
			pcall(bcn.native, ".plugins", "kill", id)
		end
		retry_starlink(cfg, addr)
		return
	end
	entry.address = addr
	local ok_open, err = pcall(open_starlink, entry, deadline)
	if not ok_open then
		provider.stop_instance(id)
		retry_starlink(cfg, err)
		return
	end
	starlink_retry = nil
	starlink = entry
end

local remotes = {
	["agent-configuration"] = {
		list = {
			params = {},
			raw_json = true,
			fn = listing,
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
				return bcn.db.conversation.page(validate_metadata(metadata), agent_id, review, offset, limit)
			end,
		},
		conversation = {
			params = { "agent_id", "thread_id", "metadata" },
			required = 2,
			raw_json = true,
			fn = function(agent_id, thread_id, metadata)
				require_db()
				return bcn.db.conversation.detail(validate_metadata(metadata), agent_id, thread_id)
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
					provider.stop_instance(id)
				end
				return
			end
			if starlink == nil or starlink.id ~= id then
				return
			end
			local current = starlink
			if address == nil then
				starlink = nil
				retry_starlink(current.cfg, "starlink instance stopped")
				return
			end
			current.address = address
			local ok, err = pcall(open_starlink, current)
			if not ok then
				starlink = nil
				provider.stop_instance(id)
				retry_starlink(current.cfg, err)
			end
		end)
	end,
}, function()
	bcn.register(".supervisor")
	changes(function()
		if stopped then
			return
		end
		local ok_agents, list, list_json = pcall(bcn.native, ".config", "agents")
		if not ok_agents then
			bcn.record_fatal("config", list)
			error(list, 0)
		end
		apply(list, list_json)
		if db_enabled then
			local ok_rem, addr = pcall(bcn.newservice, "reminder")
			if not ok_rem then
				bcn.record_fatal("reminder", addr)
				error(addr, 0)
			end
			reminder_addr = addr
		end
		local ok_sl, sl_cfg = pcall(bcn.native, ".config", "starlink")
		if not ok_sl then
			bcn.record_fatal("config", sl_cfg)
			error(sl_cfg, 0)
		end
		if sl_cfg ~= nil then
			start_starlink(sl_cfg)
		end
		if not stopped then
			ready = true
		end
	end)
end)
