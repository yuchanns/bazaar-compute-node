-- Bazaar Compute idiomatic Lua 5.5 coroutine task scheduler.
-- Inspired by Cloudwu's ltask / Skynet cooperative coroutine scheduling and
-- OpenResty cosocket non-blocking I/O.
--
-- Runs inside each plugin's moelua.State (embedded via //go:embed).
-- Go interacts solely through the returned control table:
--   dispatch(fn, call_id, ...)      -- run an exported plugin entrypoint in a task coroutine
--   resume_op(op_id, ok, ...)       -- resume a coroutine suspended on a Go async host op
--   make_async(start_fn)            -- wrap a Go async starter into a yielding Lua function
--   bind_timers(timers_tbl)         -- wire bazaar.timers for sleep / timeout / wait deadlines
--   close()                         -- close all active/pooled coroutines on VM teardown
--   task                            -- public bazaar.task module table

local go_finish_call, go_report_error, go_set_active_call, go_release_ctx = ...

local raw_create = coroutine.create
local raw_resume = coroutine.resume
local raw_yield = coroutine.yield
local raw_close = coroutine.close
local raw_running = coroutine.running
local raw_status = coroutine.status
local raw_isyieldable = coroutine.isyieldable

local table_pack = table.pack
local table_unpack = table.unpack
local table_remove = table.remove
local select = select
local type = type
local error = error
local pcall = pcall
local xpcall = xpcall
local tostring = tostring
local getmetatable = getmetatable
local setmetatable = setmetatable
local pairs = pairs

-- Unforgeable private yield tags internal to this scheduler.
local YIELD_DONE = {}
local YIELD_OP = {}
local YIELD_WAIT = {}
local YIELD_USER = {}

-- Wrap global coroutine so user-created coroutines (generators/iterators)
-- transparently forward scheduler yields (YIELD_OP / YIELD_WAIT) up to the
-- scheduler while isolating user coroutine.yield(...) calls, following ltask.
do
	local user_coros = setmetatable({}, { __mode = "kv" })
	local user_co = {}

	local function unlock_coro(co, ...)
		user_coros[co] = true
		return ...
	end

	local function resume_user_loop(co, ok, ...)
		if not ok then
			user_coros[co] = nil
			return false, ...
		end
		if raw_status(co) == "dead" then
			user_coros[co] = nil
			return true, ...
		end
		local tag = ...
		if tag == YIELD_USER then
			return true, select(2, ...)
		end
		user_coros[co] = false
		return resume_user_loop(co, unlock_coro(co, raw_resume(co, raw_yield(...))))
	end

	function user_co.create(fn)
		local co = raw_create(fn)
		user_coros[co] = true
		return co
	end

	function user_co.resume(co, ...)
		local st = user_coros[co]
		if not st then
			if st == false then
				return false, "cannot resume a coroutine blocked in host I/O"
			end
			if raw_status(co) == "dead" then
				return raw_resume(co, ...)
			end
			return false, "cannot resume scheduler-managed coroutine"
		end
		return resume_user_loop(co, raw_resume(co, ...))
	end

	function user_co.status(co)
		local st = raw_status(co)
		if st == "suspended" and user_coros[co] == false then
			return "blocked"
		end
		return st
	end

	function user_co.yield(...)
		return raw_yield(YIELD_USER, ...)
	end

	do
		local function unwrap_co(ok, ...)
			if ok then
				return ...
			end
			error(..., 2)
		end

		function user_co.wrap(fn)
			local co = user_co.create(fn)
			return function(...)
				return unwrap_co(user_co.resume(co, ...))
			end
		end
	end

	function user_co.close(co)
		user_coros[co] = nil
		return raw_close(co)
	end

	user_co.running = raw_running
	user_co.isyieldable = raw_isyieldable

	_G.coroutine = user_co
end

-- Scheduler state (all rooted in Lua tables traced natively by MoeLua's generational GC).
local running_thread = nil
local closed = false
local timers_api = nil

local coroutine_pool = setmetatable({}, { __mode = "kv" })
local active_tasks = {} -- [co] = true while in-flight
local call_ids = {} -- [co] = go_call_id for Go-initiated Instance.Call root tasks
local ctx_ids = {} -- [co] = go_call_id inherited by root and forked child tasks
local ctx_refs = {} -- [ctx_id] = live task count referencing ctx_id
local pending_ops = {} -- [op_id] = co suspended on Go async host op
local waiting = {} -- [token] = co for single-waiter bazaar.task.wait
local multi_waiting = {} -- [token] = { co1, co2, ... } for bazaar.task.multi_wait
local wait_cleanup = {} -- [co] = fn() invoked if co is canceled/closed while waiting

-- O(1) FIFO wakeup queue preserving nil varargs via table.pack.
local wakeup_queue = {}
local wakeup_head = 1
local wakeup_tail = 0

local function enqueue_wakeup(co, ...)
	if closed then
		return
	end
	wakeup_tail = wakeup_tail + 1
	wakeup_queue[wakeup_tail] = table_pack(co, ...)
end

local function is_callable(fn)
	if type(fn) == "function" then
		return true
	end
	local mt = getmetatable(fn)
	return mt ~= nil and mt.__call ~= nil
end

local function assert_callable(fn, name)
	if not is_callable(fn) then
		error(name .. ": callable function is required", 3)
	end
end

local function assert_task_coro(name)
	local co = running_thread
	if co == nil then
		error(name .. ": must be called inside a task coroutine", 3)
	end
	return co
end

local function assert_timers(name)
	if timers_api == nil then
		local ok, mod = pcall(require, "bazaar.timers")
		if ok and type(mod) == "table" then
			timers_api = mod
		end
	end
	if timers_api == nil then
		error(name .. ": bazaar.timers is not configured", 3)
	end
	return timers_api
end

-- Pooled task coroutine allocator (ltask new_thread pattern).
-- Completed tasks clear their function reference and park in coroutine_pool.
local function new_thread(fn)
	local co = table_remove(coroutine_pool)
	if co == nil then
		co = raw_create(function(...)
			fn(...)
			while true do
				fn = nil
				fn = raw_yield(YIELD_DONE)
				fn(raw_yield())
			end
		end)
	else
		raw_resume(co, fn)
	end
	return co
end

local function clear_wait_cleanup(co)
	local fn = wait_cleanup[co]
	if fn ~= nil then
		wait_cleanup[co] = nil
		pcall(fn)
	end
end

local function attach_ctx(co, ctx_id)
	if ctx_id == nil then
		return
	end
	ctx_ids[co] = ctx_id
	ctx_refs[ctx_id] = (ctx_refs[ctx_id] or 0) + 1
end

local function release_ctx(co, notify_go)
	local ctx_id = ctx_ids[co]
	if ctx_id == nil then
		return false
	end
	ctx_ids[co] = nil
	local rem = (ctx_refs[ctx_id] or 1) - 1
	if rem > 0 then
		ctx_refs[ctx_id] = rem
		return true
	end
	ctx_refs[ctx_id] = nil
	if notify_go and go_release_ctx ~= nil then
		go_release_ctx(ctx_id)
	end
	return false
end

local function finish_task_error(co, err)
	local cid = call_ids[co]
	call_ids[co] = nil
	active_tasks[co] = nil
	clear_wait_cleanup(co)
	pcall(raw_close, co)
	local msg = type(err) == "string" and err or tostring(err)
	if cid ~= nil then
		local keep_ctx = release_ctx(co, false)
		go_finish_call(cid, false, keep_ctx, msg)
	else
		release_ctx(co, true)
		go_report_error(msg)
	end
end

local function step_task(co, ...)
	if closed or not active_tasks[co] then
		return
	end
	local ctx_id = ctx_ids[co] or 0
	if ctx_id ~= 0 and go_set_active_call ~= nil then
		go_set_active_call(ctx_id, call_ids[co] == nil)
	end
	running_thread = co
	local ok, tag, a1 = raw_resume(co, ...)
	running_thread = nil
	if ctx_id ~= 0 and go_set_active_call ~= nil then
		go_set_active_call(0, false)
	end

	if not ok then
		finish_task_error(co, tag)
		return
	end

	if tag == YIELD_DONE then
		active_tasks[co] = nil
		release_ctx(co, true)
		if closed then
			pcall(raw_close, co)
		else
			coroutine_pool[#coroutine_pool + 1] = co
		end
		return
	end

	if tag == YIELD_OP then
		pending_ops[a1] = co
		return
	end

	if tag == YIELD_WAIT then
		return
	end

	-- A task coroutine exited raw (should not happen with pooled threads) or called
	-- bare coroutine.yield() outside a user coroutine.
	if raw_status(co) == "dead" then
		active_tasks[co] = nil
		release_ctx(co, true)
		return
	end
	finish_task_error(co, "luatask: unexpected coroutine.yield inside plugin task")
end

-- Bound per-pass wakeup draining so a continuously yielding loop cannot starve
-- queued Go async I/O completions or incoming Instance.Call requests.
local MAX_DRAIN_STEPS = 256

local function drain_wakeups()
	local steps = 0
	while not closed and wakeup_head <= wakeup_tail and steps < MAX_DRAIN_STEPS do
		local item = wakeup_queue[wakeup_head]
		wakeup_queue[wakeup_head] = nil
		wakeup_head = wakeup_head + 1
		if wakeup_head > wakeup_tail then
			wakeup_head = 1
			wakeup_tail = 0
		end
		steps = steps + 1
		step_task(item[1], table_unpack(item, 2, item.n))
	end
	return not closed and wakeup_head <= wakeup_tail
end

local function finish_dispatch(co, ...)
	local cid = call_ids[co]
	call_ids[co] = nil
	local keep_ctx = release_ctx(co, false)
	if cid ~= nil then
		go_finish_call(cid, true, keep_ctx, ...)
	end
end

local function dispatch_wrapper(fn, ...)
	local co = running_thread
	finish_dispatch(co, fn(...))
end

-- Async Go I/O wrapper helpers.
-- `anchor` keeps the receiver (e.g. a temporary timer/ws/process userdata in `obj:wait()`)
-- live on the suspended coroutine stack across `raw_yield` so __gc cannot finalize it mid-op,
-- while proper tail calls preserve exact caller file:line in `error(..., 2)` and zero-alloc varargs.
local function finish_op(_anchor, ok, ...)
	if ok then
		return ...
	end
	local err = ...
	error(err, 2)
end

local function wait_op(anchor, op_id)
	return finish_op(anchor, raw_yield(YIELD_OP, op_id))
end

local function handle_async_start(anchor, op_id, ...)
	if op_id == nil then
		local err = ...
		error(err or "async host operation failed", 2)
	end
	if op_id == 0 then
		return ...
	end
	return wait_op(anchor, op_id)
end

---------------- Public bazaar.task API (ltask / Skynet inspired) ----------------

local task = {}

function task.running()
	return running_thread
end

function task.fork(fn, ...)
	assert_callable(fn, "bazaar.task.fork")
	if closed then
		return nil
	end
	local co = new_thread(fn)
	active_tasks[co] = true
	if running_thread ~= nil then
		attach_ctx(co, ctx_ids[running_thread])
	end
	enqueue_wakeup(co, ...)
	return co
end

function task.yield()
	local co = assert_task_coro("bazaar.task.yield")
	enqueue_wakeup(co)
	raw_yield(YIELD_WAIT)
end

function task.sleep(ms)
	assert_task_coro("bazaar.task.sleep")
	if ms == nil or ms <= 0 then
		task.yield()
		return
	end
	assert_timers("bazaar.task.sleep").sleep(ms)
end

function task.timeout(ms, fn, ...)
	assert_callable(fn, "bazaar.task.timeout")
	local t = assert_timers("bazaar.task.timeout").create(ms)
	local args = table_pack(...)
	task.fork(function()
		local ok = pcall(t.wait, t)
		if ok then
			fn(table_unpack(args, 1, args.n))
		end
	end)
	return t
end

local function finish_wait(co, state, ok, ...)
	if co ~= nil then
		wait_cleanup[co] = nil
	end
	if state ~= nil then
		state.done = true
		if state.timer ~= nil then
			state.timer:cancel()
			state.timer = nil
		end
	end
	if ok then
		return ...
	end
	local err = ...
	error(err, 2)
end

function task.wait(token, timeoutMs)
	local co = assert_task_coro("bazaar.task.wait")
	if token == nil then
		token = co
	end
	if waiting[token] ~= nil then
		error("bazaar.task.wait: token already has a waiting task", 2)
	end
	local state
	if timeoutMs ~= nil then
		local t = assert_timers("bazaar.task.wait").create(timeoutMs)
		state = { done = false, timer = t }
		wait_cleanup[co] = function()
			state.done = true
			if state.timer ~= nil then
				state.timer:cancel()
				state.timer = nil
			end
		end
	end
	waiting[token] = co
	if state ~= nil then
		local t = state.timer
		task.fork(function()
			if state.done then
				return
			end
			local ok = pcall(t.wait, t)
			if ok and not state.done and waiting[token] == co then
				state.done = true
				state.timer = nil
				waiting[token] = nil
				wait_cleanup[co] = nil
				enqueue_wakeup(co, false, "timeout")
			end
		end)
	end
	return finish_wait(co, state, raw_yield(YIELD_WAIT))
end

function task.wakeup(token, ...)
	if token == nil then
		return false
	end
	local co = waiting[token]
	if co == nil then
		return false
	end
	waiting[token] = nil
	enqueue_wakeup(co, true, ...)
	return true
end

function task.interrupt(token, err)
	if token == nil then
		return false
	end
	local co = waiting[token]
	if co == nil then
		return false
	end
	waiting[token] = nil
	enqueue_wakeup(co, false, err or "interrupted")
	return true
end

function task.multi_wait(token)
	local co = assert_task_coro("bazaar.task.multi_wait")
	if token == nil then
		token = co
	end
	local list = multi_waiting[token]
	if list ~= nil then
		list[#list + 1] = co
	else
		multi_waiting[token] = { co }
	end
	return finish_wait(co, nil, raw_yield(YIELD_WAIT))
end

function task.multi_wakeup(token, ...)
	if token == nil then
		return false
	end
	local list = multi_waiting[token]
	if list == nil then
		return false
	end
	multi_waiting[token] = nil
	for i = 1, #list do
		enqueue_wakeup(list[i], true, ...)
	end
	return true
end

function task.multi_interrupt(token, err)
	if token == nil then
		return false
	end
	local list = multi_waiting[token]
	if list == nil then
		return false
	end
	multi_waiting[token] = nil
	local msg = err or "interrupted"
	for i = 1, #list do
		enqueue_wakeup(list[i], false, msg)
	end
	return true
end

-- ltask.parallel equivalent: execute { {fn, arg1, ...}, ... } concurrently and
-- iterate (req, resp) in completion order.
function task.parallel(tasks)
	if type(tasks) ~= "table" then
		error("bazaar.task.parallel: tasks table is required", 2)
	end
	local n = #tasks
	if n == 0 then
		return function() end
	end
	local ret_head = 0
	local ret_tail = 0
	local ret = {}
	local token = nil

	local function rethrow(res)
		error(res.error, 2)
	end

	local function record(t, ok, ...)
		local res
		if ok then
			res = table_pack(...)
		else
			res = { error = (...), rethrow = rethrow }
		end
		ret_tail = ret_tail + 1
		ret[ret_tail] = { t, res }
		if token ~= nil then
			local tok = token
			token = nil
			task.wakeup(tok)
		end
	end

	for i = 1, n do
		local t = tasks[i]
		task.fork(function()
			record(t, xpcall(t[1], tostring, table_unpack(t, 2)))
		end)
	end

	return function()
		if ret_tail == n and ret_head == ret_tail then
			return nil
		end
		while ret_head == ret_tail do
			token = {}
			task.wait(token)
		end
		ret_head = ret_head + 1
		local entry = ret[ret_head]
		ret[ret_head] = nil
		return entry[1], entry[2]
	end
end

-- Pure-Lua cooperative FIFO channel with optional bounded capacity & Lua 5.5 <close>.
do
	local Channel = {}
	Channel.__index = Channel

	local function compact_recv_head(self)
		local q = self._recv_q
		while self._recv_head <= self._recv_tail and q[self._recv_head] == nil do
			self._recv_head = self._recv_head + 1
		end
		if self._recv_head > self._recv_tail then
			self._recv_head = 1
			self._recv_tail = 0
		end
	end

	local function compact_send_head(self)
		local q = self._send_q
		while self._send_head <= self._send_tail and q[self._send_head] == nil do
			self._send_head = self._send_head + 1
		end
		if self._send_head > self._send_tail then
			self._send_head = 1
			self._send_tail = 0
		end
	end

	local function pop_live_recv_waiter(self)
		local q = self._recv_q
		while self._recv_head <= self._recv_tail do
			local w = q[self._recv_head]
			q[self._recv_head] = nil
			self._recv_head = self._recv_head + 1
			if self._recv_head > self._recv_tail then
				self._recv_head = 1
				self._recv_tail = 0
			end
			if w ~= nil and not w.state.done then
				if active_tasks[w.co] then
					return w
				end
				w.state.done = true
				wait_cleanup[w.co] = nil
				if w.state.timer ~= nil then
					w.state.timer:cancel()
					w.state.timer = nil
				end
			end
		end
		return nil
	end

	local function pop_send_waiter(self)
		local q = self._send_q
		while self._send_head <= self._send_tail do
			local sw = q[self._send_head]
			q[self._send_head] = nil
			self._send_head = self._send_head + 1
			if self._send_head > self._send_tail then
				self._send_head = 1
				self._send_tail = 0
			end
			if sw ~= nil and not sw.done then
				if active_tasks[sw.co] then
					return sw
				end
				sw.done = true
				wait_cleanup[sw.co] = nil
			end
		end
		return nil
	end

	function Channel:len()
		if self._buf_head > self._buf_tail then
			return 0
		end
		return self._buf_tail - self._buf_head + 1
	end

	function Channel:closed()
		return self._closed
	end

	function Channel:try_send(val)
		if self._closed then
			return false, "closed"
		end
		local w = pop_live_recv_waiter(self)
		if w ~= nil then
			w.state.done = true
			wait_cleanup[w.co] = nil
			if w.state.timer ~= nil then
				w.state.timer:cancel()
				w.state.timer = nil
			end
			enqueue_wakeup(w.co, true, val, true)
			return true
		end
		if self._cap > 0 and self:len() >= self._cap then
			return false, "full"
		end
		self._buf_tail = self._buf_tail + 1
		self._buf[self._buf_tail] = val
		return true
	end

	function Channel:send(val)
		local ok, reason = self:try_send(val)
		if ok then
			return true
		end
		if reason == "closed" then
			error("channel closed", 2)
		end
		local co = assert_task_coro("channel:send")
		self._send_tail = self._send_tail + 1
		local slot = self._send_tail
		local sw = { co = co, val = val, done = false }
		self._send_q[slot] = sw
		wait_cleanup[co] = function()
			if not sw.done then
				sw.done = true
				self._send_q[slot] = nil
				compact_send_head(self)
			end
		end
		local wok, werr = raw_yield(YIELD_WAIT)
		wait_cleanup[co] = nil
		sw.done = true
		if not wok then
			error(werr or "channel closed", 2)
		end
		return true
	end

	function Channel:try_recv()
		if self._buf_head <= self._buf_tail then
			local val = self._buf[self._buf_head]
			self._buf[self._buf_head] = nil
			self._buf_head = self._buf_head + 1
			if self._buf_head > self._buf_tail then
				self._buf_head = 1
				self._buf_tail = 0
			end
			local sw = pop_send_waiter(self)
			if sw ~= nil then
				sw.done = true
				wait_cleanup[sw.co] = nil
				self._buf_tail = self._buf_tail + 1
				self._buf[self._buf_tail] = sw.val
				enqueue_wakeup(sw.co, true)
			end
			return val, true
		end
		return nil, false
	end

	function Channel:recv(timeoutMs)
		local val, ok = self:try_recv()
		if ok then
			return val, true
		end
		if self._closed then
			return nil, false
		end
		local co = assert_task_coro("channel:recv")
		local state = { done = false, timer = nil }
		if timeoutMs ~= nil then
			state.timer = assert_timers("channel:recv").create(timeoutMs)
		end
		self._recv_tail = self._recv_tail + 1
		local slot = self._recv_tail
		self._recv_q[slot] = { co = co, state = state }
		wait_cleanup[co] = function()
			if not state.done then
				state.done = true
				if state.timer ~= nil then
					state.timer:cancel()
					state.timer = nil
				end
				self._recv_q[slot] = nil
				compact_recv_head(self)
			end
		end
		if state.timer ~= nil then
			local t = state.timer
			task.fork(function()
				if state.done then
					return
				end
				local tok = pcall(t.wait, t)
				if tok and not state.done then
					state.done = true
					state.timer = nil
					wait_cleanup[co] = nil
					self._recv_q[slot] = nil
					compact_recv_head(self)
					enqueue_wakeup(co, true, nil, "timeout")
				end
			end)
		end
		return finish_wait(co, state, raw_yield(YIELD_WAIT))
	end

	function Channel:close()
		if self._closed then
			return
		end
		self._closed = true
		while true do
			local w = pop_live_recv_waiter(self)
			if w == nil then
				break
			end
			w.state.done = true
			wait_cleanup[w.co] = nil
			if w.state.timer ~= nil then
				w.state.timer:cancel()
				w.state.timer = nil
			end
			enqueue_wakeup(w.co, true, nil, false)
		end
		while true do
			local sw = pop_send_waiter(self)
			if sw == nil then
				break
			end
			sw.done = true
			wait_cleanup[sw.co] = nil
			enqueue_wakeup(sw.co, false, "channel closed")
		end
	end

	Channel.__close = Channel.close

	function Channel:iter()
		return function()
			local val, ok = self:recv()
			if not ok then
				return nil
			end
			return val
		end
	end

	function task.channel(capacity)
		local cap = 0
		if capacity ~= nil then
			if type(capacity) ~= "number" or capacity < 0 or capacity ~= math.floor(capacity) then
				error("bazaar.task.channel: capacity must be a non-negative integer", 2)
			end
			cap = capacity
		end
		return setmetatable({
			_cap = cap,
			_closed = false,
			_buf = {},
			_buf_head = 1,
			_buf_tail = 0,
			_recv_q = {},
			_recv_head = 1,
			_recv_tail = 0,
			_send_q = {},
			_send_head = 1,
			_send_tail = 0,
		}, Channel)
	end
end

---------------- Go ↔ Lua Control Interface ----------------

local control = {
	task = task,
}

function control.bind_timers(tbl)
	timers_api = tbl
end

function control.make_async(start_fn)
	return function(...)
		if running_thread == nil then
			error("async host operation must be called inside a task coroutine", 2)
		end
		local anchor = ...
		return handle_async_start(anchor, start_fn(...))
	end
end

function control.dispatch(fn, call_id, ...)
	if closed then
		go_finish_call(call_id, false, false, "luatask: scheduler is closed")
		return false
	end
	local co = new_thread(dispatch_wrapper)
	active_tasks[co] = true
	call_ids[co] = call_id
	attach_ctx(co, call_id)
	step_task(co, fn, ...)
	return drain_wakeups()
end

function control.resume_op(op_id, ok, ...)
	if closed then
		return false
	end
	local co = pending_ops[op_id]
	if co == nil then
		return false
	end
	pending_ops[op_id] = nil
	step_task(co, ok, ...)
	return drain_wakeups()
end

function control.drain()
	if closed then
		return false
	end
	return drain_wakeups()
end

function control.cancel_call(call_id, err_msg)
	if closed then
		return false
	end
	local target_co = nil
	for co, cid in pairs(call_ids) do
		if cid == call_id then
			target_co = co
			break
		end
	end
	if target_co == nil then
		return false
	end
	call_ids[target_co] = nil
	active_tasks[target_co] = nil
	clear_wait_cleanup(target_co)
	for op_id, co in pairs(pending_ops) do
		if co == target_co then
			pending_ops[op_id] = nil
		end
	end
	for tok, co in pairs(waiting) do
		if co == target_co then
			waiting[tok] = nil
		end
	end
	for tok, list in pairs(multi_waiting) do
		for i = #list, 1, -1 do
			if list[i] == target_co then
				table_remove(list, i)
			end
		end
		if #list == 0 then
			multi_waiting[tok] = nil
		end
	end
	pcall(raw_close, target_co)
	local keep_ctx = release_ctx(target_co, false)
	go_finish_call(call_id, false, keep_ctx, err_msg or "context canceled")
	return drain_wakeups()
end

function control.close()
	if closed then
		return
	end
	closed = true

	-- Collect pending Go calls and active coroutines before closing threads.
	local pending_calls = {}
	for co, cid in pairs(call_ids) do
		pending_calls[#pending_calls + 1] = cid
		call_ids[co] = nil
	end
	for co in pairs(ctx_ids) do
		ctx_ids[co] = nil
	end
	for cid in pairs(ctx_refs) do
		ctx_refs[cid] = nil
	end

	local to_close = {}
	for co in pairs(active_tasks) do
		to_close[#to_close + 1] = co
		active_tasks[co] = nil
	end
	for i = 1, #coroutine_pool do
		local co = coroutine_pool[i]
		if co ~= nil then
			to_close[#to_close + 1] = co
		end
		coroutine_pool[i] = nil
	end

	for k in pairs(pending_ops) do
		pending_ops[k] = nil
	end
	for k in pairs(waiting) do
		waiting[k] = nil
	end
	for k in pairs(multi_waiting) do
		multi_waiting[k] = nil
	end
	for co in pairs(wait_cleanup) do
		clear_wait_cleanup(co)
	end
	for i = wakeup_head, wakeup_tail do
		wakeup_queue[i] = nil
	end
	wakeup_head = 1
	wakeup_tail = 0

	for i = 1, #to_close do
		pcall(raw_close, to_close[i])
	end
	for i = 1, #pending_calls do
		go_finish_call(pending_calls[i], false, false, "luatask: scheduler is closed")
	end
end

return control
