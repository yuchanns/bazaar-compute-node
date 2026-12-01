-- The plugin side of .io: requests, and the events .io sends about open handles,
-- queued per handle and kind until a coroutine takes them.
local spacenet = require "spacenet"
local bcn = require "bcn"
local core = require "bcn.io.core"

local io = {}

local handles = {}
local opening = 0
local closed = {}

-- .io answers ("ok", values...) or ("error", message, code[, opts]); a failure is
-- raised as bcn.error(code, message, opts), so callers branch on e.code rather than the message.
local function unwrap(status, ...)
	if status ~= "ok" then
		local message, code, opts = ...
		if code ~= nil then
			bcn.error(code, message, opts)
		end
		error(message, 3)
	end
	return ...
end

-- io.call(op, ...) runs one .io operation, raising its structured error.
function io.call(op, ...)
	return unwrap(spacenet.call(".io", "lua", op, ...))
end

-- io.send(op, ...) sends a non-yielding fire-and-forget .io operation (safe in __gc).
function io.send(op, ...)
	spacenet.send(".io", "lua", op, ...)
end

-- io.open(op, ...) opens a handle and starts queueing its events.
function io.open(op, ...)
	opening = opening + 1
	local ok, id = pcall(io.call, op, ...)
	opening = opening - 1
	if not ok then
		if opening == 0 and next(closed) ~= nil then
			closed = {}
		end
		error(id, 0)
	end
	handles[id] = handles[id] or { queues = {}, waiting = {} }
	if opening == 0 and next(closed) ~= nil then
		closed = {}
	end
	return id
end

function io.event(id, kind, ...)
	local h = handles[id]
	if not h then
		-- Buffer early events only while an io.open is in flight and this id was not
		-- forgotten; drop late events for already-closed/forgotten handles without
		-- allocating or retaining any entry.
		if opening == 0 or closed[id] then
			return
		end
		h = { queues = {}, waiting = {} }
		handles[id] = h
	end
	local q = h.queues[kind]
	if not q then
		q = { head = 1, tail = 0, n = {}, v1 = {}, v2 = {} }
		h.queues[kind] = q
	end
	local tail = q.tail + 1
	q.tail = tail
	local argc = select("#", ...)
	q.n[tail] = argc
	if argc == 1 then
		q.v1[tail] = ...
	elseif argc == 2 then
		local a, b = ...
		q.v1[tail] = a
		q.v2[tail] = b
	elseif argc > 2 then
		local extra = q.extra
		if not extra then
			extra = {}
			q.extra = extra
		end
		extra[tail] = table.pack(...)
	end
	local co = h.waiting[kind]
	if co then
		h.waiting[kind] = nil
		spacenet.wakeup(co)
	end
end

-- events come on a protocol of their own, so no command name is taken by them
spacenet.register_protocol {
	name = "io",
	id = core.protocol,
	unpack = spacenet.unpack,
	dispatch = function(_, _, id, kind, ...)
		io.event(id, kind, ...)
	end,
}

-- io.next(id, kind) waits for the next event of kind on id and returns its values,
-- or nil once the handle has been forgotten.
function io.next(id, kind)
	local co = coroutine.running()
	while true do
		local h = handles[id]
		if not h then
			return nil
		end
		local q = h.queues[kind]
		if q and q.head <= q.tail then
			local head = q.head
			local argc = q.n[head]
			q.n[head] = nil
			if argc == 0 then
				if head == q.tail then
					q.head, q.tail = 1, 0
				else
					q.head = head + 1
				end
				return
			elseif argc == 1 then
				local a = q.v1[head]
				q.v1[head] = nil
				if head == q.tail then
					q.head, q.tail = 1, 0
				else
					q.head = head + 1
				end
				return a
			elseif argc == 2 then
				local a, b = q.v1[head], q.v2[head]
				q.v1[head], q.v2[head] = nil, nil
				if head == q.tail then
					q.head, q.tail = 1, 0
				else
					q.head = head + 1
				end
				return a, b
			else
				local extra = q.extra
				local e = extra[head]
				extra[head] = nil
				if head == q.tail then
					q.head, q.tail = 1, 0
				else
					q.head = head + 1
				end
				return table.unpack(e, 1, e.n)
			end
		end
		h.waiting[kind] = co
		spacenet.wait(co)
	end
end

-- io.peek(id, kind) reports whether an event of kind is waiting on id.
function io.peek(id, kind)
	local h = handles[id]
	if not h then
		return false
	end
	local q = h.queues[kind]
	return q ~= nil and q.head <= q.tail
end

-- io.forget(id) releases all queued events for id, wakes any waiting coroutines,
-- and prevents late events from recreating an entry.
function io.forget(id)
	local h = handles[id]
	handles[id] = nil
	if opening > 0 then
		closed[id] = true
	end
	if h then
		for kind, co in pairs(h.waiting) do
			h.waiting[kind] = nil
			spacenet.wakeup(co)
		end
	end
end

return io
