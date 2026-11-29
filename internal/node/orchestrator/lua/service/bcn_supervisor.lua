-- bcn_supervisor.lua: SpaceNet snlua supervisor owning the live
-- (agentID, actorID) -> actorHandle registry for all BCN orchestrator actors.

local spacenet = require "spacenet"
require "spacenet.manager"

local actors = {}          -- [agentID] = { [actorID] = handle }
local agent_configs = {}   -- [agentID] = { idleTimeoutSec, steerDebounceMs, turnTimeoutMs }
local spawning = {}        -- [agentID .. "\0" .. actorID] = { waiters = { co, ... } }
local pending_spawns = {}  -- [spawnID] = { co = co, handle = nil }
local stopping_agents = {} -- [agentID] = true
local spawn_seq = 0

local function actor_key(agent_id, actor_id)
	return agent_id .. "\0" .. actor_id
end

local function wake_waiters(list)
	if not list then
		return
	end
	for _, co in ipairs(list) do
		spacenet.wakeup(co)
	end
end

local function get_or_spawn_actor(agent_id, actor_id, scope_id)
	if stopping_agents[agent_id] then
		return nil
	end
	local by_agent = actors[agent_id]
	if by_agent and by_agent[actor_id] then
		return by_agent[actor_id]
	end

	local key = actor_key(agent_id, actor_id)
	while spawning[key] do
		local gate = spawning[key]
		gate.waiters[#gate.waiters + 1] = coroutine.running()
		spacenet.wait()
		if stopping_agents[agent_id] then
			return nil
		end
		by_agent = actors[agent_id]
		if by_agent and by_agent[actor_id] then
			return by_agent[actor_id]
		end
	end

	local gate = { waiters = {} }
	spawning[key] = gate

	spawn_seq = spawn_seq + 1
	local sid = spawn_seq
	pending_spawns[sid] = { co = coroutine.running(), handle = nil }

	local h = spacenet.launch("snlua", "bcn_agent_actor", tostring(sid))
	if not h then
		pending_spawns[sid] = nil
		spawning[key] = nil
		wake_waiters(gate.waiters)
		return nil
	end

	-- Wait until the newly launched snlua actor registers its lua dispatcher.
	if pending_spawns[sid] and not pending_spawns[sid].ready then
		spacenet.wait()
	end
	pending_spawns[sid] = nil

	local ok = pcall(spacenet.call, h, "lua", "init", agent_id, actor_id, scope_id, agent_configs[agent_id])
	if not ok or stopping_agents[agent_id] then
		pcall(spacenet.call, h, "lua", "stop")
		spawning[key] = nil
		wake_waiters(gate.waiters)
		return nil
	end

	if not actors[agent_id] then
		actors[agent_id] = {}
	end
	actors[agent_id][actor_id] = h
	spawning[key] = nil
	wake_waiters(gate.waiters)
	return h
end

local CMD = {}

function CMD.actor_ready(spawn_id, handle)
	local p = pending_spawns[spawn_id]
	if p then
		p.ready = true
		p.handle = handle
		spacenet.wakeup(p.co)
	end
end

function CMD.update_agent_config(agent_id, cfg)
	if not agent_id or agent_id == "" then
		return false
	end
	agent_configs[agent_id] = cfg
	local by_agent = actors[agent_id]
	if by_agent then
		for _, h in pairs(by_agent) do
			pcall(spacenet.send, h, "lua", "update_config", cfg)
		end
	end
	return true
end

function CMD.wake(agent_id, actor_id, scope_id, item)
	local h = get_or_spawn_actor(agent_id, actor_id, scope_id)
	if not h then
		return false
	end
	local ok, accepted = pcall(spacenet.call, h, "lua", "enqueue", item)
	if not ok then
		-- Actor exited unexpectedly; drop stale entry.
		if actors[agent_id] and actors[agent_id][actor_id] == h then
			actors[agent_id][actor_id] = nil
		end
		return false
	end
	return accepted == true
end

function CMD.session_expired(agent_id, slot_gen, session_id, preserve_thread)
	local by_agent = actors[agent_id]
	if not by_agent then
		return
	end
	local handles = {}
	for _, h in pairs(by_agent) do
		handles[#handles + 1] = h
	end
	if #handles == 0 then
		return
	end

	if preserve_thread == true then
		for _, h in ipairs(handles) do
			pcall(spacenet.call, h, "lua", "expire_slot_binding", slot_gen, true, session_id)
		end
		return
	end

	if session_id and session_id ~= "" then
		local matched = false
		for _, h in ipairs(handles) do
			local ok, hit = pcall(spacenet.call, h, "lua", "matches_binding", slot_gen, session_id)
			if ok and hit then
				matched = true
				break
			end
		end
		if not matched then
			return
		end
	end

	for _, h in ipairs(handles) do
		pcall(spacenet.call, h, "lua", "expire_slot_binding", slot_gen, false)
	end
end

function CMD.snapshot_agent(agent_id)
	local by_agent = actors[agent_id]
	local turns = {}
	local in_use_slots = {}
	local earliest_since = 0
	local earliest_conv = ""
	local any_busy = false

	if by_agent then
		local handles = {}
		for _, h in pairs(by_agent) do
			handles[#handles + 1] = h
		end
		for _, h in ipairs(handles) do
			local ok, snap = pcall(spacenet.call, h, "lua", "snapshot")
			if ok and snap then
				if snap.boundSlotId and snap.boundSlotId ~= "" then
					in_use_slots[snap.boundSlotId] = true
				end
				if snap.activeTurnId and snap.activeTurnId ~= "" then
					turns[#turns + 1] = snap.activeTurnId
				end
				if snap.busy then
					any_busy = true
				end
				if snap.workingSinceMs and snap.workingSinceMs > 0 then
					if earliest_since == 0 or snap.workingSinceMs < earliest_since then
						earliest_since = snap.workingSinceMs
						earliest_conv = snap.workingOn or ""
					end
				end
			end
		end
	end

	local in_use_list = {}
	for slot_id in pairs(in_use_slots) do
		in_use_list[#in_use_list + 1] = slot_id
	end
	return {
		turns = turns,
		inUseSlots = in_use_list,
		workingSinceMs = earliest_since,
		workingOn = earliest_conv,
		busy = any_busy,
	}
end

function CMD.is_agent_busy(agent_id)
	local by_agent = actors[agent_id]
	if not by_agent then
		return false
	end
	local handles = {}
	for _, h in pairs(by_agent) do
		handles[#handles + 1] = h
	end
	for _, h in ipairs(handles) do
		local ok, busy = pcall(spacenet.call, h, "lua", "is_agent_busy")
		-- 0.3 parity (F03): query error MUST fail safe as busy, never idle.
		if (not ok) or busy then
			return true
		end
	end
	return false
end

function CMD.is_harness_busy(agent_id, slot_gen)
	local by_agent = actors[agent_id]
	if not by_agent then
		return false
	end
	local handles = {}
	for _, h in pairs(by_agent) do
		handles[#handles + 1] = h
	end
	for _, h in ipairs(handles) do
		local ok, busy = pcall(spacenet.call, h, "lua", "is_harness_busy", slot_gen)
		if (not ok) or busy then
			return true
		end
	end
	return false
end

function CMD.is_channel_busy(agent_id, channel_id, channel_gen)
	local by_agent = actors[agent_id]
	if not by_agent then
		return false
	end
	local handles = {}
	for _, h in pairs(by_agent) do
		handles[#handles + 1] = h
	end
	for _, h in ipairs(handles) do
		local ok, busy = pcall(spacenet.call, h, "lua", "is_channel_busy", channel_id, channel_gen)
		if (not ok) or busy then
			return true
		end
	end
	return false
end

function CMD.actor_count(agent_id)
	local by_agent = actors[agent_id]
	if not by_agent then
		return 0
	end
	local n = 0
	for _ in pairs(by_agent) do
		n = n + 1
	end
	return n
end

function CMD.stop_agent(agent_id)
	stopping_agents[agent_id] = true

	-- Wait for any in-flight spawns belonging to agent_id to finish cleanly.
	local prefix = agent_id .. "\0"
	while true do
		local gate_found = nil
		for key, gate in pairs(spawning) do
			if string.sub(key, 1, #prefix) == prefix then
				gate_found = gate
				break
			end
		end
		if not gate_found then
			break
		end
		gate_found.waiters[#gate_found.waiters + 1] = coroutine.running()
		spacenet.wait()
	end

	local by_agent = actors[agent_id]
	actors[agent_id] = nil

	if by_agent then
		local handles = {}
		for _, h in pairs(by_agent) do
			handles[#handles + 1] = h
		end
		local remaining = #handles
		if remaining > 0 then
			local waiter = coroutine.running()
			for _, h in ipairs(handles) do
				spacenet.fork(function()
					pcall(spacenet.call, h, "lua", "stop")
					remaining = remaining - 1
					if remaining == 0 then
						spacenet.wakeup(waiter)
					end
				end)
			end
			while remaining > 0 do
				spacenet.wait()
			end
		end
	end

	agent_configs[agent_id] = nil
	stopping_agents[agent_id] = nil
	return true
end

spacenet.start(function()
	spacenet.dispatch("lua", function(session, _source, cmd, ...)
		local f = CMD[cmd]
		if not f then
			if session ~= 0 then
				error("bcn_supervisor: unknown command " .. tostring(cmd))
			end
			return
		end
		if session ~= 0 then
			spacenet.ret(spacenet.pack(f(...)))
		else
			f(...)
		end
	end)
	spacenet.register(".bcn_supervisor")
	spacenet.send(".bcn_host", "lua", "supervisor_ready")
end)
