-- The template every bcn Lua service starts from.
local spacenet = require "spacenet"
require "spacenet.manager"
local newqueue = require "spacenet.queue"
local core = require "bcn.core"
local audit_core = require "bcn.audit.core"
local events_core = require "bcn.events.core"

-- SpaceNet's TIMEOUT command takes signed int32 centiseconds (10ms ticks).
-- Reserve 1 tick for upward partial-tick rounding so positive delays never fire early.
local MAX_DELAY_MS <const> = (0x7fffffff - 1) * 10

local bcn = {
	json = core.json,
	yaml = core.yaml,
	base64 = core.base64,
	hex = core.hex,
	url = core.url,
	mime = core.mime,
	time = core.time,
	path = core.path,
	text = core.text,
	uuid = core.uuid,
	now = core.now,
	monotonic_ms = function()
		return spacenet.hpc() // 1000000
	end,
	monotonic_ns = spacenet.hpc,
	crypto = core.crypto,
	constant_time_equal = core.constant_time_equal,
	random_token = core.random_token,
	random_int = core.random_int,
	host_path = core.host_path,
	pathsep = core.pathsep,
	dirsep = core.dirsep,
	timer_max_delay_ms = MAX_DELAY_MS,
	fork = spacenet.fork,
	wait = spacenet.wait,
	wakeup = spacenet.wakeup,
	self = spacenet.self,
	exit = spacenet.exit,
	launch = spacenet.launch,
	newservice = spacenet.newservice,
	kill = spacenet.kill,
	register = spacenet.register,
	localname = spacenet.localname,
	getenv = spacenet.getenv,
	newqueue = newqueue,
}

local error_mt = {
	__tostring = function(e)
		return e.message
	end,
}

-- bcn.error raises a structured error table (level 0, without Lua file:line prefixing)
-- so callers read e.code / e.message directly instead of parsing error strings.
function bcn.error(code, message, opts)
	local err = { code = code, message = message }
	if opts then
		for k, v in pairs(opts) do
			err[k] = v
		end
	end
	error(setmetatable(err, error_mt), 0)
end

function bcn.call(address, ...)
	return spacenet.call(address, "lua", ...)
end

local function ms_to_cs(ms)
	if type(ms) ~= "number" or ms ~= ms or ms < 0 or ms > MAX_DELAY_MS or ms ~= math.floor(ms) then
		bcn.error("INVALID_DELAY", "timer delay out of range")
	end
	local delay = math.tointeger(ms)
	if delay == 0 then
		return 0
	end
	return (delay + 9) // 10 + 1
end

local Request = {}
Request.__index = Request

function Request:add(address, ...)
	local call = table.pack(address, "lua", ...)
	self.req:add(call)
	self.active = true
	return call
end

function Request:select(timeout_ms)
	if timeout_ms ~= nil then
		return self.req:select(ms_to_cs(timeout_ms))
	end
	return self.req:select()
end

function Request:close()
	if self.active then
		self.active = false
		self.req:close()
	end
end

Request.__close = Request.close

-- bcn.request() gathers calls, in bcn.call's protocol, to make at once:
-- add(address, ...) returns the call, select() then yields each call with its
-- answer as it comes, a table of the returned values or false if the call failed.
-- Closing it (or leaving its loop) drops the calls not answered yet.
function bcn.request()
	return setmetatable({ req = spacenet.request(), active = false }, Request)
end

function bcn.send(address, ...)
	return spacenet.send(address, "lua", ...)
end

-- Weak values allow idle per-thread queues to be collected once no coroutine holds them.
local queues = setmetatable({}, { __mode = "v" })

-- bcn.queue(key)(fn, ...) runs fn after every earlier fn queued under the same key.
function bcn.queue(key)
	local q = queues[key]
	if not q then
		q = newqueue()
		queues[key] = q
	end
	return q
end

-- bcn.sleep(ms[, token]) yields on SpaceNet's timing wheel for at least ms milliseconds,
-- returning "BREAK" if woken early via bcn.wakeup(token).
function bcn.sleep(ms, token)
	return spacenet.sleep(ms_to_cs(ms), token)
end

local function cancel_timeout(self)
	if self[1] ~= nil then
		self[1] = nil
		spacenet.wakeup(self)
	end
end

local function timeout_index(self, key)
	if key == "cancel" then
		return self
	end
end

local timeout_mt = {
	__call = cancel_timeout,
	__index = timeout_index,
	__metatable = false,
}

-- bcn.timeout(ms, fn) runs fn in its own coroutine after ms unless the handle is canceled.
function bcn.timeout(ms, fn)
	local ti = ms_to_cs(ms)
	local handle = setmetatable({ fn }, timeout_mt)
	if fn == nil then
		return handle
	end
	if ti == 0 then
		spacenet.timeout(0, function()
			local cb = handle[1]
			if cb ~= nil then
				handle[1] = nil
				cb()
			end
		end)
		return handle
	end
	spacenet.fork(function()
		if handle[1] == nil then
			return
		end
		if spacenet.sleep(ti, handle) == "BREAK" then
			return
		end
		local cb = handle[1]
		if cb ~= nil then
			handle[1] = nil
			cb()
		end
	end)
	return handle
end

-- The node passes the lowest level its logger records as bcn_log_level ("debug",
-- "info", "warning", "error" or "off"), read once here; without it every level logs.
local LOG_LEVELS = { debug = 1, info = 2, warning = 3, error = 4, off = 5 }
local min_log_level = LOG_LEVELS[spacenet.getenv("bcn_log_level") or "debug"] or 1

-- a disabled level returns before formatting the message or reading the caller
local function noop() end

local function log(level)
	if LOG_LEVELS[level] < min_log_level then
		return noop
	end
	return function(fmt, ...)
		local message = select("#", ...) > 0 and string.format(fmt, ...) or fmt
		local info = debug.getinfo(2, "Sl")
		audit_core.log(level, SERVICE_NAME, info and info.short_src or "", info and info.currentline or 0, message)
	end
end

bcn.log = {
	debug = log "debug",
	info = log "info",
	warning = log "warning",
	error = log "error",
	-- enabled(level) is whether level ("debug", "info", "warning", "error") is logged,
	-- so a caller can skip building log arguments that would be discarded.
	enabled = function(level)
		local n = LOG_LEVELS[level]
		return n ~= nil and n < 5 and n >= min_log_level
	end,
}

bcn.audit = {
	publish = audit_core.publish,
	subscribe = function(mode, agent_id)
		if agent_id ~= nil then
			spacenet.call(".audit", "lua", "subscribe", mode, agent_id)
		elseif mode ~= nil then
			spacenet.call(".audit", "lua", "subscribe", mode)
		else
			spacenet.call(".audit", "lua", "subscribe")
		end
	end,
	unsubscribe = function()
		spacenet.call(".audit", "lua", "unsubscribe")
	end,
}

-- bcn.events carries transient events, such as streamed output, to whoever
-- subscribed; publishing one nobody subscribed to does nothing. A subscriber gets
-- event(record) with record = {event_name, context, payload, occurred_at_ms}.
bcn.events = {
	publish = events_core.publish,
	subscribed = events_core.subscribed,
	-- subscribe(pattern[, agent_id]): an event name, or a prefix ending in "."
	subscribe = function(pattern, agent_id)
		spacenet.call(".events", "lua", "subscribe", pattern, agent_id)
	end,
	-- unsubscribe([pattern]) drops one subscription, or all of the caller's
	unsubscribe = function(pattern)
		spacenet.call(".events", "lua", "unsubscribe", pattern)
	end,
}

local function unwrap_reply(status, ...)
	if status == "ok" then
		return ...
	end
	local message, code = ...
	if code ~= nil then
		bcn.error(code, message)
	end
	error(message, 3)
end

-- bcn.native(address, ...) calls a native service that answers ("ok", ...) or
-- ("error", message[, code]), raising the message or structured error table.
function bcn.native(address, ...)
	return unwrap_reply(spacenet.call(address, "lua", ...))
end

-- bcn.actor names whoever a runtime answers for: one conversation, or the agent
-- itself. An id becomes an actor where it enters the node, and services pass the
-- actor on as it is; bcn.actor.id(a) takes the id back out where it leaves.
bcn.actor = {
	thread = function(id)
		return "thread:" .. id
	end,
	agent = function(id)
		return "agent:" .. id
	end,
	is_thread = function(a)
		return a:find("thread:", 1, true) == 1
	end,
	id = function(a)
		return a:sub(a:find(":", 1, true) + 1)
	end,
}

local empty_table = {}

local storage_mt
storage_mt = {
	__index = function(self, key)
		local prefix = rawget(self, 1)
		local child = setmetatable({ prefix and (prefix .. "." .. key) or key }, storage_mt)
		rawset(self, key, child)
		return child
	end,
	__call = function(self, metadata, ...)
		return unwrap_reply(spacenet.call(".db", "lua", rawget(self, 1), metadata or empty_table, ...))
	end,
}

-- bcn.db.messages.record_inbound(metadata, ...) runs the storage operation of that
-- dotted name; metadata is the channel's string table, or nil. Nodes are cached on first access.
bcn.db = setmetatable({}, storage_mt)

local background = require "bcn.background"

-- bcn.background(job) lists the metadata sets a background job runs once for each of,
-- or returns nil when the embedder set no hook: the job runs once with no metadata.
bcn.background = background.sets

local callers = setmetatable({}, { __mode = "k" })

-- bcn.caller() is the address that sent the command being handled.
function bcn.caller()
	return callers[coroutine.running()]
end

local quitting = false
local quit_responses

local function reply_quit(ok)
	local list = quit_responses
	if list == nil then
		return
	end
	quit_responses = nil
	for i = 1, #list do
		list[i](ok)
	end
end

-- bcn.quit() is what a quit message runs; it answers any pending quit callers
-- and exits. A service that has to finish something first replaces it, as with
-- ltask.quit:
--
--	local quit = bcn.quit
--	bcn.quit = function() ...; quit() end
--
-- one that never calls the quit it replaced does not exit.
bcn.quit = function()
	reply_quit(true)
	spacenet.exit()
end

-- bcn.start(commands, init) dispatches each Lua message to commands[name]; a call is
-- answered with the function's return values. init runs once the service is up; a
-- quit message runs bcn.quit and is answered once bcn.quit completes (just before exit).
function bcn.start(commands, init)
	spacenet.start(function()
		spacenet.dispatch("lua", function(session, source, name, ...)
			if name == "quit" then
				if session ~= 0 then
					local resp = spacenet.response()
					if quit_responses == nil then
						quit_responses = { resp }
					else
						quit_responses[#quit_responses + 1] = resp
					end
				end
				if quitting then
					return
				end
				quitting = true
				local ok, err = pcall(bcn.quit)
				quitting = false
				if not ok then
					reply_quit(false)
					error(err, 0)
				end
				reply_quit(true)
				return
			end
			local fn = commands[name]
			if not fn then
				error("unknown command " .. tostring(name))
			end
			callers[coroutine.running()] = source
			if session == 0 then
				fn(...)
			else
				spacenet.retpack(fn(...))
			end
		end)
		if init then
			local ok, err = pcall(init)
			if not ok then
				if SERVICE_NAME == "supervisor" or SERVICE_NAME == "reminder" then
					pcall(spacenet.setenv, "bcn_fatal", SERVICE_NAME .. ": " .. tostring(err))
				end
				error(err, 0)
			end
		end
	end)
end

return bcn
