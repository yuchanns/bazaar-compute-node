-- .supervisor runs one agent service per configured agent and applies configuration
-- changes sequentially.
local spacenet = require "spacenet"
local bcn = require "bcn"
local provider = require "agent.provider"

local agents = {}
local host_notices = {}
local host_notice_seqs = {}
local reminder_addr
local starlinks = {}
local starlink_gen = {}
local stopped = false
local ready = false
local db_enabled = bcn.getenv("bcn_db") == "on"
local has_reminder_dispatch <const> = bcn.getenv("bcn_reminder_dispatch") == "on"
local ephemeral_seq = 0
local key_workers = {}
local active_ephemerals = {}

local INSPECT_TIMEOUT_MS <const> = 15000
local INSPECT_GUARD_MS <const> = 6000
local QUOTA_TIMEOUT_MS <const> = 60000
local QUOTA_GUARD_MS <const> = 5000
local QUOTA_CACHE_TTL_MS <const> = 300000
local CONVERSATION_KEY_TIMEOUT_MS <const> = 5000
local KEY_WORKER_PREFIX <const> = "node/conversation-key:"
local EMPTY_LIST <const> = {}

local changes = bcn.queue("configuration")
local agent_retries = {}
local quota_cache = {}    -- scope_key -> { kind = string, value = table|nil, expires_at = int }
local quota_inflight = {} -- scope_key -> { kind = string, gen = int, kind_gen = int, done = bool, value = table|nil, waiters = { co, ... } }
local quota_gen = 0
local quota_kind_gen = {} -- kind -> int

local function invalidate_quota_cache(kind)
	if kind == nil then
		quota_gen = quota_gen + 1
		for k in pairs(quota_cache) do
			quota_cache[k] = nil
		end
		for k in pairs(quota_inflight) do
			quota_inflight[k] = nil
		end
		return
	end
	quota_kind_gen[kind] = (quota_kind_gen[kind] or 0) + 1
	for k, entry in pairs(quota_cache) do
		if entry.kind == kind then
			quota_cache[k] = nil
		end
	end
	for k, flight in pairs(quota_inflight) do
		if flight.kind == kind then
			quota_inflight[k] = nil
		end
	end
end

local function wake_quota_waiters(flight)
	local waiters = flight.waiters
	if waiters ~= nil then
		flight.waiters = nil
		for i = 1, #waiters do
			bcn.wakeup(waiters[i])
		end
	end
end

local function invalidate_key_configs(id)
	for _, worker in pairs(key_workers) do
		worker.configs[id] = nil
	end
end

local function cancel_agent_retry(id)
	local slot = agent_retries[id]
	if slot ~= nil then
		agent_retries[id] = nil
		if slot.timer ~= nil then
			slot.timer()
		end
	end
end

local function uses_plugin(agent, kind, name)
	local list <const> = agent[kind]
	if list == nil then
		return false
	end
	for i = 1, #list do
		if list[i].kind == name then
			return true
		end
	end
	return false
end

local function apply_agent(id, agent, agent_json, target_plugin)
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
	local ok, providers = pcall(bcn.call, running.address, "configure", agent, not is_new and target_plugin or nil)
	if not ok then
		if is_new then
			pcall(bcn.call, running.address, "quit")
		end
		error(providers, 0)
	end
	running.config = agent
	running.json = agent_json
	invalidate_key_configs(id)
	invalidate_quota_cache()
	if is_new then
		agents[id] = running
		if reminder_addr ~= nil and not has_reminder_dispatch then
			pcall(bcn.send, reminder_addr, "report", id)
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
	invalidate_key_configs(id)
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

local function apply(list, json_by_id, target_id, target_plugin)
	local wanted = {}
	for _, agent in ipairs(list) do
		wanted[agent.id] = agent
	end
	for id in pairs(agent_retries) do
		if not wanted[id] then
			cancel_agent_retry(id)
			invalidate_key_configs(id)
		end
	end
	for id, running in pairs(agents) do
		if not wanted[id] then
			agents[id] = nil
			invalidate_key_configs(id)
			invalidate_quota_cache()
			pcall(bcn.call, running.address, "quit")
		end
	end
	local failures = {}
	for id, agent in pairs(wanted) do
		local running = agents[id]
		local pending = agent_retries[id]
		local unchanged
		if target_plugin ~= nil then
			unchanged = not uses_plugin(agent, target_plugin.kind, target_plugin.name)
		else
			unchanged = id ~= target_id and (
				(pending ~= nil and provider.same(pending.config, agent))
				or (pending == nil and running ~= nil and provider.same(running.config, agent))
			)
		end
		if not unchanged then
			if pending ~= nil then
				cancel_agent_retry(id)
			end
			local name = agent.name or id
			local agent_json = json_by_id and json_by_id[id] or nil
			local ok, result = pcall(apply_agent, id, agent, agent_json, target_plugin)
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

local function check_applied(ok, failures)
	if not ok then
		bcn.error("CONFIG_APPLY_FAILED", "configuration saved but not applied: " .. tostring(failures))
	end
	if #failures > 0 then
		bcn.error("CONFIG_APPLY_FAILED", "configuration saved but not applied: " .. table.concat(failures, "; "))
	end
end

local function queued_update(...)
	if stopped then
		bcn.error("NODE_STOPPING", "node is stopping")
	end
	local agent, list, agent_json, list_json = bcn.native(".config", "update", ...)
	check_applied(pcall(apply, list, list_json, type(agent) == "table" and agent.id or nil))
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
	local resolved <const> = bcn.native(".plugins", "options", entry.id, entry.options)
	bcn.call(entry.address, "start", resolved)
end

local function start_starlink(id, kind, options)
	local entry <const> = { id = id, options = options }
	local ok_start, addr = pcall(bcn.native, ".plugins", "start", id, kind, "", "", "starlink")
	starlink_gen[id] = (starlink_gen[id] or 0) + 1
	if not ok_start then
		bcn.log.error("supervisor could not start starlink %s: %s", id, tostring(addr))
		return id .. ": " .. tostring(addr)
	end
	entry.address = addr
	local ok_open, err = pcall(open_starlink, entry)
	if not ok_open then
		pcall(bcn.native, ".plugins", "stop", id)
		starlink_gen[id] = (starlink_gen[id] or 0) + 1
		bcn.log.error("supervisor could not initialize starlink %s: %s", id, tostring(err))
		return id .. ": " .. tostring(err)
	end
	starlinks[id] = entry
	return nil
end

local function start_starlinks(configs)
	local count <const> = #configs
	if count == 0 then
		return
	end
	local positions = {}
	for i = 1, count do
		local cfg <const> = configs[i]
		local kind <const> = cfg.kind
		local position <const> = positions[kind] or 0
		positions[kind] = position + 1
		start_starlink("node/starlink:" .. kind .. ":" .. position, kind, provider.options(cfg))
	end
end

local function apply_starlink(name, cfg)
	local id <const> = "node/starlink:" .. name .. ":0"
	local options <const> = provider.options(cfg)
	local running <const> = starlinks[id]
	if running ~= nil then
		if provider.same(running.options, options) then
			return {}
		end
		starlinks[id] = nil
		pcall(bcn.native, ".plugins", "stop", id)
		starlink_gen[id] = (starlink_gen[id] or 0) + 1
	end
	if stopped then
		return {}
	end
	local err = start_starlink(id, name, options)
	return err ~= nil and { err } or {}
end

local function queued_plugin_update(kind, name, values)
	if stopped then
		bcn.error("NODE_STOPPING", "node is stopping")
	end
	if kind == "starlink" then
		local entry = bcn.native(".config", "plugin", kind, name, values)
		check_applied(pcall(apply_starlink, name, entry))
		return true
	end
	local list, list_json = bcn.native(".config", "plugin", kind, name, values)
	check_applied(pcall(apply, list, list_json, nil, { kind = kind, name = name }))
	return true
end

local function normalize_inspection(res)
	if res.models ~= nil then
		bcn.json.array(res.models)
		for i = 1, #res.models do
			local efforts <const> = res.models[i].efforts
			if efforts ~= nil then
				bcn.json.array(efforts)
			end
		end
	end
	if res.skills ~= nil then
		bcn.json.array(res.skills)
	end
	if res.mcp_servers ~= nil then
		bcn.json.array(res.mcp_servers)
		for i = 1, #res.mcp_servers do
			local tools <const> = res.mcp_servers[i].tools
			if tools ~= nil then
				bcn.json.array(tools)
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

local function call_with_timeout(address, timeout_ms, ...)
	local req <close> = bcn.request()
	req:add(address, ...)
	for _, resp in req:select(timeout_ms) do
		if not resp then
			return false, "remote call failed"
		end
		return true, table.unpack(resp, 1, resp.n)
	end
	return false, "timeout"
end

local function fetch_quota_flight(scope_key, kind, address, flight)
	local call_ok, ok, val = pcall(call_with_timeout, address, QUOTA_TIMEOUT_MS + QUOTA_GUARD_MS, "read_quota", QUOTA_TIMEOUT_MS)
	local result = nil
	if call_ok and ok and type(val) == "table" then
		if type(val.windows) == "table" then
			bcn.json.array(val.windows)
		end
		result = val
	elseif (not call_ok or not ok) and not stopped then
		bcn.log.warning("runtime quota read failed for %s: %s", kind, tostring(call_ok and val or ok))
	end
	flight.value = result
	flight.done = true
	if quota_inflight[scope_key] == flight then
		quota_inflight[scope_key] = nil
	end
	if not stopped and quota_gen == flight.gen and (quota_kind_gen[kind] or 0) == flight.kind_gen then
		quota_cache[scope_key] = {
			kind = kind,
			value = result,
			expires_at = bcn.monotonic_ms() + QUOTA_CACHE_TTL_MS,
		}
	end
	wake_quota_waiters(flight)
end

local function start_or_join_quota(scope_key, kind, address, now_mono, snap_gen, snap_kind_gen)
	local cached = quota_cache[scope_key]
	if cached ~= nil and cached.expires_at > now_mono then
		return true, cached.value
	end
	local flight = quota_inflight[scope_key]
	if flight ~= nil then
		return false, flight
	end
	if quota_gen ~= snap_gen or (quota_kind_gen[kind] or 0) ~= snap_kind_gen then
		return true, nil
	end
	flight = {
		kind = kind,
		gen = snap_gen,
		kind_gen = snap_kind_gen,
		done = false,
		value = nil,
		waiters = {},
	}
	quota_inflight[scope_key] = flight
	bcn.fork(fetch_quota_flight, scope_key, kind, address, flight)
	return false, flight
end

local function inspect_harness(kind, agent_id)
	if stopped then
		bcn.error("NODE_STOPPING", "node is stopping")
	end
	if type(kind) ~= "string" or kind == "" then
		bcn.error("INVALID_ARGUMENTS", "kind must be a non-empty string")
	end
	local target_agent_id, workspace = "", ""
	if agent_id ~= nil and agent_id ~= bcn.json.null then
		if type(agent_id) ~= "string" or agent_id == "" then
			bcn.error("INVALID_ARGUMENTS", "agent_id must be a non-empty string")
		end
		local info <const> = find_agent_config(agent_id)
		if info == nil then
			bcn.error("AGENT_NOT_FOUND", "Agent not found: " .. agent_id)
		end
		target_agent_id = info.id
		workspace = info.workspace or ""
	end
	ephemeral_seq = ephemeral_seq + 1
	local id <const> = "node/inspect:" .. tostring(ephemeral_seq) .. ":" .. kind
	local addr, effective_ws = bcn.native(".plugins", "start", id, kind, target_agent_id, workspace, "harness", true)
	if stopped then
		pcall(bcn.native, ".plugins", "stop", id)
		bcn.error("NODE_STOPPING", "node is stopping")
	end
	active_ephemerals[id] = true
	local ok, out = call_with_timeout(addr, INSPECT_TIMEOUT_MS + INSPECT_GUARD_MS, "inspect", effective_ws, INSPECT_TIMEOUT_MS)
	active_ephemerals[id] = nil
	pcall(bcn.native, ".plugins", "stop", id)
	if not ok then
		if out == "timeout" then
			bcn.error("INSPECT_TIMEOUT", "harness inspect timed out")
		end
		bcn.error("INSPECT_FAILED", "harness inspect failed")
	end
	return bcn.json.encode(normalize_inspection(out))
end

local function agent_channel_configs(agent_id)
	local entry <const> = agent_retries[agent_id] or agents[agent_id]
	if entry == nil then
		return nil
	end
	return entry.config.channel
end

local function ensure_key_worker(channel_kind)
	local worker = key_workers[channel_kind]
	if worker ~= nil then
		return worker
	end
	return bcn.queue("key-worker:" .. channel_kind)(function()
		local existing = key_workers[channel_kind]
		if existing ~= nil or stopped then
			return existing
		end
		local id <const> = KEY_WORKER_PREFIX .. channel_kind
		local ok, addr = pcall(bcn.native, ".plugins", "start", id, channel_kind, "", "", "channel")
		if not ok then
			return nil
		end
		if stopped then
			pcall(bcn.native, ".plugins", "stop", id)
			return nil
		end
		local created = { id = id, address = addr, unsupported = false, configs = {} }
		key_workers[channel_kind] = created
		return created
	end)
end

local function resolved_channel_configs(worker, agent_id, channel_kind)
	local cached = worker.configs[agent_id]
	if cached ~= nil then
		return cached
	end
	local all_channels <const> = agent_channel_configs(agent_id)
	if all_channels == nil then
		return EMPTY_LIST
	end
	local configs = {}
	for i = 1, #all_channels do
		local entry <const> = all_channels[i]
		if entry.kind == channel_kind then
			local raw_opts = provider.options(entry)
			local ok_opts, resolved_opts = pcall(bcn.native, ".plugins", "options", worker.id, raw_opts, true)
			configs[#configs + 1] = ok_opts and resolved_opts or raw_opts
		end
	end
	worker.configs[agent_id] = configs
	return configs
end

local function resolve_channel_keys(agent_id, channel_kind, arg)
	local worker <const> = ensure_key_worker(channel_kind)
	if worker == nil or worker.unsupported then
		return nil
	end
	local configs <const> = resolved_channel_configs(worker, agent_id, channel_kind)
	local ok, result, supported = call_with_timeout(worker.address, CONVERSATION_KEY_TIMEOUT_MS, "conversation_key", arg, configs)
	if not ok then
		if result == "timeout" and key_workers[channel_kind] == worker then
			key_workers[channel_kind] = nil
			pcall(bcn.native, ".plugins", "stop", worker.id)
		end
		return nil
	end
	if supported == false then
		worker.unsupported = true
		return nil
	end
	return result
end

local function hydrate_page(agent_id, raw)
	if not raw:find('"kind":"group"', 1, true) then
		return raw
	end
	local page <const> = bcn.json.decode(raw)
	local items <const> = page.conversations
	local groups
	local kinds
	for i = 1, #items do
		local conv <const> = items[i]
		if conv.kind == "group" and conv.channel ~= "" and conv.provider_thread_id ~= "" then
			if groups == nil then
				groups = {}
				kinds = {}
			end
			local ch <const> = conv.channel
			local bucket = groups[ch]
			if bucket == nil then
				bucket = {}
				groups[ch] = bucket
				kinds[#kinds + 1] = ch
			end
			bucket[#bucket + 1] = conv
		end
	end
	if kinds == nil then
		return raw
	end
	local changed = false
	for k = 1, #kinds do
		local ch <const> = kinds[k]
		local bucket <const> = groups[ch]
		local count <const> = #bucket
		local targets = table.create(count)
		for i = 1, count do
			targets[i] = { kind = "group", thread_id = bucket[i].provider_thread_id }
		end
		local keys <const> = resolve_channel_keys(agent_id, ch, targets)
		if keys ~= nil then
			for i = 1, count do
				local key = keys[i]
				if key ~= nil then
					bucket[i].conversation_key = key
					changed = true
				end
			end
		end
	end
	if not changed then
		return raw
	end
	return bcn.json.encode(page)
end

local function hydrate_detail(agent_id, raw)
	if not raw:find('"kind":"group"', 1, true) then
		return raw
	end
	local detail <const> = bcn.json.decode(raw)
	local conv <const> = detail.conversation
	if conv.kind ~= "group" or conv.channel == "" or conv.provider_thread_id == "" then
		return raw
	end
	local key <const> = resolve_channel_keys(agent_id, conv.channel, { kind = "group", thread_id = conv.provider_thread_id })
	if key == nil then
		return raw
	end
	conv.conversation_key = key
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
			params = { "kind", "agent_id" },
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
	["plugin-configuration"] = {
		set = {
			params = { "kind", "name", "values" },
			required = 3,
			fn = function(kind, name, values)
				return changes(queued_plugin_update, kind, name, values)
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
		deliver = {
			params = { "agent_id", "metadata" },
			required = 1,
			fn = function(agent_id, metadata)
				require_db()
				if type(agent_id) ~= "string" or agent_id == "" then
					bcn.error("INVALID_ARGUMENTS", "agent_id must be a non-empty string")
				end
				local scope = validate_metadata(metadata)
				local running = agent(agent_id)
				local call_ok, ok, a, b = pcall(bcn.call, running.address, "reminder_deliver", scope)
				if not call_ok then
					if stopped or agents[agent_id] ~= running then
						bcn.error("AGENT_NOT_AVAILABLE", "Agent is not available")
					end
					error(ok, 0)
				end
				if not ok then
					if type(a) == "string" and a ~= "" then
						bcn.error(a, b)
					end
					error(b, 0)
				end
				return a
			end,
		},
	},
	["agent-activity"] = {
		agents = {
			params = {},
			raw_json = true,
			fn = function()
				local result = {}
				local snap_gen <const> = quota_gen
				local snap_kind_gen = nil
				if next(quota_kind_gen) ~= nil then
					snap_kind_gen = {}
					for k, v in pairs(quota_kind_gen) do
						snap_kind_gen[k] = v
					end
				end
				local req <close> = bcn.request()
				local calls = {}
				for id, running in pairs(agents) do
					calls[req:add(running.address, "activity")] = id
				end
				if next(calls) == nil then
					return bcn.json.encode(result)
				end
				local scopes = nil
				local bindings = nil
				for call, answer in req:select() do
					local id = calls[call]
					if answer ~= false and answer[1] ~= nil then
						local snap = answer[1]
						local targets = answer[2]
						-- SpaceNet RPC strips Lua metatables across actors; re-mark arrays for JSON encoding.
						bcn.json.array(snap.turns)
						bcn.json.array(snap.channels)
						bcn.json.array(snap.runtimes)
						if targets ~= nil then
							for i = 1, #targets do
								local target = targets[i]
								local scope_key = target.quota_key ~= nil
									and ("s\0" .. target.kind .. "\0" .. target.quota_key)
									or ("i\0" .. id .. "\0" .. target.key)
								if scopes == nil then
									scopes = {}
									bindings = {}
								end
								if scopes[scope_key] == nil then
									scopes[scope_key] = { kind = target.kind, address = target.address }
								end
								bindings[#bindings + 1] = { rt = snap.runtimes[target.index], scope_key = scope_key }
							end
						end
						result[id] = snap
					end
				end
				if scopes ~= nil then
					local now_mono = bcn.monotonic_ms()
					local resolved = {}
					local pending = nil
					for scope_key, rep in pairs(scopes) do
						local kind_gen = snap_kind_gen ~= nil and (snap_kind_gen[rep.kind] or 0) or 0
						local hit, val_or_flight = start_or_join_quota(scope_key, rep.kind, rep.address, now_mono, snap_gen, kind_gen)
						if hit then
							resolved[scope_key] = val_or_flight
						else
							if pending == nil then
								pending = {}
							end
							pending[#pending + 1] = { scope_key = scope_key, flight = val_or_flight }
						end
					end
					if pending ~= nil then
						local co = coroutine.running()
						for i = 1, #pending do
							local item = pending[i]
							local flight = item.flight
							while not flight.done and not stopped do
								local waiters = flight.waiters
								waiters[#waiters + 1] = co
								bcn.wait(co)
							end
							resolved[item.scope_key] = flight.value
						end
					end
					for i = 1, #bindings do
						local b = bindings[i]
						b.rt.quota = resolved[b.scope_key]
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
		sync = {
			params = { "agent_id", "after_ms", "after_thread_id", "limit", "until_ms", "metadata" },
			required = 1,
			raw_json = true,
			fn = function(agent_id, after_ms, after_thread_id, limit, until_ms, metadata)
				require_db()
				local raw = bcn.db.conversation.sync(validate_metadata(metadata), agent_id, after_ms, after_thread_id, limit, until_ms)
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
		for k, flight in pairs(quota_inflight) do
			quota_inflight[k] = nil
			flight.done = true
			flight.value = nil
			wake_quota_waiters(flight)
		end
		invalidate_quota_cache()
		for id in pairs(agent_retries) do
			cancel_agent_retry(id)
		end
		local plugin_stops <close> = bcn.request()
		local plugin_stop_count = 0
		for kind, worker in pairs(key_workers) do
			key_workers[kind] = nil
			plugin_stops:add(".plugins", "stop", worker.id)
			plugin_stop_count = plugin_stop_count + 1
		end
		for id in pairs(active_ephemerals) do
			active_ephemerals[id] = nil
			plugin_stops:add(".plugins", "stop", id)
			plugin_stop_count = plugin_stop_count + 1
		end
		if plugin_stop_count > 0 then
			for _ in plugin_stops:select(5000) do
			end
		end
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
		-- starlinks stop after the agents so they still receive what the agents
		-- publish while stopping
		local starlink_stops <close> = bcn.request()
		local starlink_count = 0
		for id in pairs(starlinks) do
			starlinks[id] = nil
			starlink_stops:add(".plugins", "stop", id)
			starlink_count = starlink_count + 1
		end
		if starlink_count > 0 then
			for _ in starlink_stops:select(5000) do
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
	invalidate_quota = invalidate_quota_cache,
	-- plugin(id, address) is .plugins reporting that a node-level plugin instance
	-- (starlink or a lazy-resident conversation-key worker) stopped or restarted after Node.Apply.
	plugin = function(id, address)
		if id:sub(1, #KEY_WORKER_PREFIX) == KEY_WORKER_PREFIX then
			local kind <const> = id:sub(#KEY_WORKER_PREFIX + 1)
			bcn.queue("key-worker:" .. kind)(function()
				if stopped then
					key_workers[kind] = nil
					if address ~= nil then
						pcall(bcn.native, ".plugins", "stop", id)
					end
					return
				end
				if address == nil then
					key_workers[kind] = nil
				else
					key_workers[kind] = { id = id, address = address, unsupported = false, configs = {} }
				end
			end)
			return
		end
		local gen <const> = starlink_gen[id] or 0
		changes(function()
			if stopped then
				if address ~= nil then
					pcall(bcn.native, ".plugins", "stop", id)
				end
				return
			end
			if (starlink_gen[id] or 0) ~= gen then
				return
			end
			local entry <const> = starlinks[id]
			if entry == nil then
				return
			end
			if address == nil then
				starlinks[id] = nil
				return
			end
			entry.address = address
			local ok, err = pcall(open_starlink, entry)
			if not ok then
				starlinks[id] = nil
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
		start_starlinks(bcn.native(".config", "starlink"))
		if not stopped then
			ready = true
		end
	end)
end)
