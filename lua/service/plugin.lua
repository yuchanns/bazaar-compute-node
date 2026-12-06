-- One plugin instance. The package's code runs in an environment of its own that holds
-- the safe part of Lua, the plugin template and the host modules its grant allows;
-- the node's own services and libraries stay out of reach.
local bcn = require "bcn"
local audit_core = require "bcn.audit.core"
local sandbox = require "bcn.sandbox"

local id = ...
local spec = sandbox.spec(id)

local default_connection
if spec.kind == "channel" then
	default_connection = spec.id:match("/channel:(.+)$") or spec.id:match("/login:(.+)$")
elseif spec.kind == "harness" then
	default_connection = spec.id:match("/harness:(.+)$")
end

local function publish_audit(event_name, ctx, payload, occurred_at_ms, err)
	if spec.kind == "channel" or spec.kind == "harness" then
		local merged = {}
		if type(ctx) == "table" then
			for k, v in pairs(ctx) do
				merged[k] = v
			end
		end
		if merged.agent_id == nil and spec.agent ~= "" then
			merged.agent_id = spec.agent
		end
		if spec.kind == "channel" and merged.channel == nil and spec.plugin ~= "" then
			merged.channel = spec.plugin
		elseif spec.kind == "harness" and merged.harness == nil and spec.plugin ~= "" then
			merged.harness = spec.plugin
		end
		if merged.connection == nil and default_connection ~= nil then
			merged.connection = default_connection
		end
		ctx = merged
	end
	return bcn.audit.publish(event_name, ctx, payload, occurred_at_ms, err)
end

-- bcn.kv keeps a channel's own values, such as login credentials, in the node
-- database under its agent and connection; values are byte strings.
local kv
if spec.kind == "channel" then
	local agent = ".agent." .. spec.agent
	kv = {
		get = function(name) return bcn.call(agent, "kv_get", name) end,
		set = function(name, value) bcn.call(agent, "kv_set", name, value) end,
		delete = function(name) bcn.call(agent, "kv_delete", name) end,
		list = function(prefix) return bcn.call(agent, "kv_list", prefix) end,
	}
end

local audit_api = { publish = publish_audit }
if spec.kind == "starlink" then
	audit_api.subscribe = bcn.audit.subscribe
	audit_api.unsubscribe = bcn.audit.unsubscribe
end

local template = {
	audit = audit_api,
	kv = kv,
	locale = sandbox.locale(id),
	instance = {
		plugin = spec.plugin,
		version = spec.version,
		kind = spec.kind,
		id = spec.id,
		agent = spec.agent,
		workspace = spec.workspace,
	},
}
-- the plugin replaces template.quit; a quit message runs whichever is there now
template.quit = bcn.quit
bcn.quit = function()
	return template.quit()
end
for _, name in ipairs {
	"start", "fork", "wait", "wakeup", "queue", "newqueue", "sleep", "timeout",
	"json", "yaml", "uuid", "now", "monotonic_ms", "monotonic_ns", "timer_max_delay_ms",
	"crypto", "log", "actor", "self", "exit", "caller", "error", "dirsep",
	"random_token", "random_int", "constant_time_equal", "base64", "hex", "xml", "zlib", "url", "mime", "time",
	"path", "text",
} do
	template[name] = bcn[name]
end
if spec.kind == "channel" then
	local function unsupported_conversation_key()
		return nil, false
	end
	template.start = function(commands, init)
		local wrapped = {}
		for k, v in pairs(commands) do
			wrapped[k] = v
		end
		local single <const> = commands.conversation_key
		if single == nil then
			wrapped.conversation_key = unsupported_conversation_key
		else
			wrapped.conversation_key = function(arg, configs)
				if arg.kind ~= nil then
					local ok, key = pcall(single, arg, configs)
					return (ok and key ~= nil and key ~= "") and key or nil, true
				end
				local n <const> = #arg
				local out = table.create(n)
				for i = 1, n do
					local ok, key = pcall(single, arg[i], configs)
					if ok and key ~= nil and key ~= "" then
						out[i] = key
					end
				end
				return out, true
			end
		end
		return bcn.start(wrapped, init)
	end
end

local function check_message(address, ...)
	local denied = sandbox.call(id, address, ...)
	if denied then
		bcn.error("GRANT_DENIED", denied)
	end
end

function template.call(address, ...)
	check_message(address, ...)
	return bcn.call(address, ...)
end

function template.send(address, ...)
	check_message(address, ...)
	return bcn.send(address, ...)
end

local hosts = {
	["bcn.process"] = true,
	["bcn.http"] = true,
	["bcn.websocket"] = true,
	["bcn.tcp"] = true,
	["bcn.fs"] = true,
	["bcn.attachments"] = true,
}

for name in pairs(sandbox.modules) do
	hosts[name] = true
end

local function copy(t, names)
	local out = {}
	for _, name in ipairs(names) do
		out[name] = t[name]
	end
	return out
end

local function all(t)
	local out = {}
	for k, v in pairs(t) do
		out[k] = v
	end
	return out
end

local env = {
	string = all(string),
	table = all(table),
	math = all(math),
	utf8 = all(utf8),
	coroutine = all(coroutine),
	os = copy(os, { "time", "clock", "date", "difftime" }),
}
for _, name in ipairs {
	"assert", "error", "ipairs", "next", "pairs", "pcall", "xpcall", "select", "tonumber",
	"tostring", "type", "rawequal", "rawlen", "rawget", "rawset", "setmetatable", "getmetatable",
} do
	env[name] = _G[name]
end
env._G = env
env._VERSION = _VERSION
if bcn.log.enabled("info") then
	function env.print(...)
		local info = debug.getinfo(2, "Sl")
		audit_core.print(SERVICE_NAME, info and info.short_src or "", info and info.currentline or 0, ...)
	end
else
	function env.print() end
end

local function run(path, ...)
	local src = sandbox.source(id, path)
	if not src then
		return nil
	end
	local chunk = assert(load(src, "@" .. spec.plugin .. "/" .. path, "t", env))
	return true, chunk(...)
end

local loaded = { bcn = template }

function env.require(name)
	local module = loaded[name]
	if module ~= nil then
		return module
	end
	if hosts[name] then
		local denied = sandbox.module(id, name)
		if denied then
			error(denied, 2)
		end
		module = require(name)
	else
		local base = name:gsub("%.", "/")
		local found
		found, module = run(base .. ".lua", name)
		if not found then
			found, module = run(base .. "/init.lua", name)
		end
		if not found then
			error("module '" .. name .. "' not found in " .. spec.plugin, 2)
		end
		if module == nil then
			module = true
		end
	end
	loaded[name] = module
	return module
end

-- strings share one metatable with the node's code; the plugin may use it, not change it
getmetatable("").__metatable = false

assert(run(spec.main), "main file " .. spec.main .. " not found in " .. spec.plugin)
