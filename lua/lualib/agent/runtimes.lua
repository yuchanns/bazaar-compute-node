-- One agent's harness runtimes: the plugin instances its configuration names,
-- priority-ordered selection with monotonic ban cooldowns, in-place priority updates,
-- and graceful retirement.
local bcn = require "bcn"
local provider_util = require "agent.provider"

local STARTUP_TIMEOUT_SEC <const> = 60
local SHUTDOWN_TIMEOUT_SEC <const> = 5

local runtimes = {}

local Runtimes = {}
Runtimes.__index = Runtimes

function runtimes.new(agent)
	return setmetatable({
		agent = agent,
		configured = {}, -- ordered list of { key, kind, priority }
		runtimes = {}, -- key -> runtime
		retries = {}, -- key -> retry state of a harness that could not start
		addresses = {}, -- handle -> runtime
	}, Runtimes)
end

provider_util.manage(Runtimes, {
	kind = "harness",
	active = "runtimes",
	create = function(entry)
		return {
			key = entry.key,
			name = entry.kind,
			kind = entry.kind,
			options = entry.options,
			priority = entry.priority,
			state = "starting",
			pending = 0,
			banned_until_ms = 0,
			capabilities = {},
		}
	end,
	cleanup = function(runtime)
		runtime.address = nil
	end,
})

function Runtimes:open(runtime)
	local id = self:instance(runtime.key)
	local resolved = bcn.native(".plugins", "options", id, runtime.options)
	local input = {
		agent_id = self.agent.id,
		agent_name = self.agent.name,
		workspace = self.agent.workspace,
		startup_timeout = STARTUP_TIMEOUT_SEC,
		shutdown_timeout = SHUTDOWN_TIMEOUT_SEC,
	}
	local caps = bcn.call(runtime.address, "start", input, resolved)
	if type(caps) == "table" then
		runtime.capabilities = caps
	else
		runtime.capabilities = {}
	end
	runtime.state = "running"
end

-- select picks the best runtime: prefer the actor loop's bound runtime if still
-- running and not banned/excluded; otherwise pick the lowest-priority running unbanned
-- candidate, or if all candidates are banned, the one whose ban expires soonest.
function Runtimes:select(binding, exclude)
	local now_ms = bcn.monotonic_ms()
	if binding ~= nil
		and binding.runtime ~= nil
		and binding.runtime.state == "running"
		and (exclude == nil or not exclude[binding.runtime])
		and (binding.runtime.banned_until_ms or 0) <= now_ms then
		return binding.runtime
	end
	local best_unbanned = nil
	local best_banned = nil
	for _, runtime in pairs(self.runtimes) do
		if runtime.state == "running" and (exclude == nil or not exclude[runtime]) then
			local banned_until = runtime.banned_until_ms or 0
			if banned_until <= now_ms then
				if best_unbanned == nil
					or runtime.priority < best_unbanned.priority
					or (runtime.priority == best_unbanned.priority and runtime.key < best_unbanned.key) then
					best_unbanned = runtime
				end
			elseif best_unbanned == nil then
				if best_banned == nil then
					best_banned = runtime
				else
					local prev_ban = best_banned.banned_until_ms or 0
					if banned_until < prev_ban
						or (banned_until == prev_ban and (runtime.priority < best_banned.priority
							or (runtime.priority == best_banned.priority and runtime.key < best_banned.key))) then
						best_banned = runtime
					end
				end
			end
		end
	end
	return best_unbanned or best_banned
end

return runtimes
