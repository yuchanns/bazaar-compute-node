-- node_bridge: isolated per-computer SpaceNet actor.
-- Owns generation fencing, in-flight RPC multiplexing, per-RPC timeouts with RPC_CANCEL,
-- and automatic agent snapshot synchronization on connect/reconnect.
local skynet = require "spacenet"

local computer_id = ...

local active_gen = 0
local online = false
local plugin_version = ""
local local_seq = 0 -- even IDs (2, 4, 6...) reserved for bridge-internal RPCs
local sync_rev = 0
local sync_running = false
local sync_pending = false
local pending = {}  -- [req_id] = { gen, co, done, ok, payload, err_type, err_msg }

local function wake_entry(entry)
	if entry.waiting then
		entry.waiting = false
		skynet.wakeup(entry.co)
	end
end

local function fail_generation(gen, err_type, err_msg)
	for id, entry in pairs(pending) do
		if gen == nil or entry.gen == gen then
			if not entry.done then
				entry.done = true
				entry.ok = false
				entry.err_type = err_type
				entry.err_msg = err_msg
				pending[id] = nil
				wake_entry(entry)
			end
		end
	end
end

local function do_rpc(req_id, service, method, args_json, kwargs_json, timeout_ms)
	if not online or active_gen == 0 then
		return false, "", "Offline", "computer is offline"
	end
	local gen = active_gen
	if req_id == nil or req_id == 0 then
		local_seq = local_seq + 2
		req_id = local_seq
	end
	if pending[req_id] ~= nil then
		return false, "", "ValueError", "duplicate request id"
	end
	local limit_ms = tonumber(timeout_ms) or 30000
	if limit_ms <= 0 then
		limit_ms = 30000
	end

	local entry = {
		gen = gen,
		co = coroutine.running(),
		waiting = false,
		done = false,
		ok = false,
		payload = "",
		err_type = "",
		err_msg = "",
	}
	pending[req_id] = entry

	local send_ok, send_err = skynet.call(".bcs_edge", "lua", "send_rpc", computer_id, gen, req_id, service, method, args_json or "", kwargs_json or "", limit_ms)
	if not send_ok then
		if entry.done then
			return entry.ok, entry.payload, entry.err_type, entry.err_msg
		end
		if pending[req_id] == entry then
			pending[req_id] = nil
		end
		return false, "", "TransportError", tostring(send_err or "failed to send rpc")
	end

	if entry.done then
		return entry.ok, entry.payload, entry.err_type, entry.err_msg
	end

	-- SpaceNet timer ticks at 100 Hz (10ms per tick).
	local ticks = math.floor((limit_ms + 9) / 10)
	if ticks < 1 then
		ticks = 1
	end
	skynet.timeout(ticks, function()
		if not entry.done and pending[req_id] == entry then
			entry.done = true
			entry.ok = false
			entry.err_type = "TimeoutError"
			entry.err_msg = "rpc timed out"
			pending[req_id] = nil
			pcall(skynet.send, ".bcs_edge", "lua", "send_cancel", computer_id, gen, req_id)
			wake_entry(entry)
		end
	end)

	while not entry.done do
		entry.waiting = true
		skynet.wait(entry.co)
		entry.waiting = false
	end
	return entry.ok, entry.payload, entry.err_type, entry.err_msg
end

local function run_one_sync(gen, rev)
	if not online or active_gen ~= gen then
		return
	end
	local ok_cfg, cfg_payload = do_rpc(0, "agent-configuration", "list", "[]", "", 15000)
	if not ok_cfg or not online or active_gen ~= gen then
		return
	end
	local ok_act, act_payload = do_rpc(0, "agent-activity", "agents", "[]", "", 15000)
	if not online or active_gen ~= gen then
		return
	end
	if not ok_act then
		act_payload = ""
	end
	pcall(skynet.send, ".bcs_edge", "lua", "sync_agents", computer_id, gen, rev, cfg_payload or "", act_payload or "")
end

-- Coalesce overlapping refreshes per computer so at most one sync runs in flight
-- and each emitted snapshot carries a strictly increasing revision number.
local function schedule_sync()
	if not online or active_gen == 0 then
		return
	end
	if sync_running then
		sync_pending = true
		return
	end
	sync_running = true
	skynet.fork(function()
		while true do
			sync_pending = false
			local gen = active_gen
			if not online or gen == 0 then
				break
			end
			sync_rev = sync_rev + 1
			pcall(run_one_sync, gen, sync_rev)
			if not sync_pending or not online then
				break
			end
		end
		sync_running = false
	end)
end

local CMD = {}

function CMD.connect(gen, version)
	gen = tonumber(gen) or 0
	if gen <= active_gen then
		return false
	end
	local prev = active_gen
	active_gen = gen
	online = true
	plugin_version = tostring(version or "")
	if prev > 0 then
		fail_generation(prev, "ConnectionLost", "computer reconnected on newer generation")
	end
	schedule_sync()
	return true
end

function CMD.disconnect(gen)
	gen = tonumber(gen) or 0
	if gen ~= active_gen then
		return false
	end
	online = false
	fail_generation(gen, "ConnectionLost", "computer disconnected")
	return true
end

function CMD.rpc(req_id, service, method, args_json, kwargs_json, timeout_ms)
	return do_rpc(tonumber(req_id) or 0, service, method, args_json, kwargs_json, timeout_ms)
end

function CMD.cancel(req_id)
	req_id = tonumber(req_id) or 0
	local entry = pending[req_id]
	if entry ~= nil and not entry.done then
		entry.done = true
		entry.ok = false
		entry.err_type = "Cancelled"
		entry.err_msg = "rpc cancelled"
		pending[req_id] = nil
		pcall(skynet.send, ".bcs_edge", "lua", "send_cancel", computer_id, entry.gen, req_id)
		wake_entry(entry)
		return true
	end
	return false
end

function CMD.rpc_result(gen, req_id, ok, payload, err_type, err_msg)
	gen = tonumber(gen) or 0
	req_id = tonumber(req_id) or 0
	local entry = pending[req_id]
	if entry == nil or entry.gen ~= gen or entry.done then
		return false
	end
	entry.done = true
	entry.ok = ok == true
	entry.payload = payload or ""
	entry.err_type = err_type or ""
	entry.err_msg = err_msg or ""
	pending[req_id] = nil
	wake_entry(entry)
	return true
end

function CMD.trigger_sync()
	if online and active_gen > 0 then
		schedule_sync()
		return true
	end
	return false
end

function CMD.status()
	local n = 0
	for _ in pairs(pending) do
		n = n + 1
	end
	return online, active_gen, plugin_version, n
end

function CMD.shutdown()
	online = false
	fail_generation(nil, "Shutdown", "computer removed")
	skynet.exit()
end

skynet.start(function()
	skynet.dispatch("lua", function(_, session, cmd, ...)
		local fn = CMD[cmd]
		if fn == nil then
			error("node_bridge: unknown command " .. tostring(cmd))
		end
		if session == 0 then
			fn(...)
		else
			skynet.retpack(fn(...))
		end
	end)
end)
