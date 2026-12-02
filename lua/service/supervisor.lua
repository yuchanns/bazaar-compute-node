-- .supervisor runs one agent service per configured agent and applies configuration
-- changes one at a time, as 0.3's agent registry does under its lock.
local bcn = require "bcn"

local agents = {}
local reminder_addr
local stopped = false

local function apply(list, json_by_id)
	local wanted = {}
	for _, agent in ipairs(list) do
		wanted[agent.id] = agent
	end
	for id, running in pairs(agents) do
		if not wanted[id] then
			agents[id] = nil
			pcall(bcn.call, running.address, "quit")
		end
	end
	for id, agent in pairs(wanted) do
		local running = agents[id]
		local is_new = not running
		local agent_json = json_by_id and json_by_id[id] or nil
		if is_new then
			running = {
				address = bcn.newservice("agent", id),
				config = agent,
				json = agent_json,
			}
		end
		-- an agent applies a new order in place: 0.3 changes priorities without restarting
		local ok, err = pcall(bcn.call, running.address, "configure", agent)
		if not ok then
			if is_new then
				pcall(bcn.call, running.address, "quit")
			end
			error(err, 0)
		end
		running.config = agent
		running.json = agent_json
		if is_new then
			agents[id] = running
			if reminder_addr ~= nil then
				pcall(bcn.send, reminder_addr, "agent_ready", id)
			end
		end
	end
end

local changes = bcn.queue("configuration")

-- update saves through .config first; only a saved configuration is applied
local function update(...)
	local args = table.pack(...)
	return changes(function()
		if stopped then
			bcn.error("NODE_STOPPING", "node is stopping")
		end
		local agent, list, agent_json, list_json = bcn.native(".config", "update", table.unpack(args, 1, args.n))
		local ok, err = pcall(apply, list, list_json)
		if not ok then
			bcn.error("CONFIG_APPLY_FAILED", "configuration saved but not applied: " .. tostring(err))
		end
		return agent_json or bcn.json.encode(agent)
	end)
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
		local parts = {}
		for i = 1, #entries do
			parts[i] = entries[i].json or bcn.json.encode(entries[i].config)
		end
		return "[" .. table.concat(parts, ",") .. "]"
	end)
end

-- the agent that owns thread answers; the others return nothing
local function owner(thread)
	for _, running in pairs(agents) do
		if bcn.call(running.address, "owns", thread) then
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
	local bound = {}
	local present = {}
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
		return { ok = false, code = "AGENT_REQUIRED", error = "agent_id must be a non-empty string" }
	end
	local running = agents[payload.agent_id]
	if not running then
		return { ok = false, code = "AGENT_NOT_AVAILABLE", error = "Agent is not available" }
	end
	return bcn.call(running.address, command, payload)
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
			fn = function(id)
				return bcn.call(agent(id).address, "pending_contacts")
			end,
		},
		review_contact = {
			params = { "thread_id", "decision" },
			fn = function(thread_id, decision)
				local thread = bcn.actor.thread(thread_id)
				return bcn.call(owner(thread).address, "review_contact", thread, decision)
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
			fn = function(payload)
				return agent_request("messages_request", payload)
			end,
		},
	},
	reminder = {
		request = {
			params = { "request" },
			fn = function(payload)
				return agent_request("reminder_request", payload)
			end,
		},
	},
	["agent-activity"] = {
		agents = {
			params = {},
			fn = function()
				local result = {}
				local req <close> = bcn.request()
				local calls = {}
				for id, running in pairs(agents) do
					calls[req:add(running.address, "activity", true)] = id
				end
				if next(calls) == nil then
					return result
				end
				for call, answer in req:select() do
					local id = calls[call]
					if answer ~= false and type(answer) == "table" and answer[1] ~= nil then
						result[id] = answer[1]
					end
				end
				return result
			end,
		},
	},
}

local quit = bcn.quit
bcn.quit = function()
	changes(function()
		stopped = true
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
	-- ("ok_json", json) or ("error", message).
	remote = function(service, method, pos_args, pos_n, kwargs)
		local spec = remotes[service] and remotes[service][method]
		if not spec then
			return "error", "unknown remote " .. tostring(service) .. "." .. tostring(method)
		end
		local ok, bound, n = pcall(bind_args, spec, pos_args, pos_n, kwargs)
		if not ok then
			return "error", tostring(bound)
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
			return "error", tostring(value)
		end
		if spec.raw_json then
			return "ok_json", value
		end
		return "ok", value
	end,
}, function()
	bcn.register(".supervisor")
	changes(function()
		if stopped then
			return
		end
		local list, list_json = bcn.native(".config", "agents")
		apply(list, list_json)
		if bcn.getenv("bcn_db") == "on" then
			reminder_addr = bcn.newservice("reminder")
		end
	end)
end)
