-- bcn.process: child processes started through .io.
local io = require "bcn.io"

local Process = {}
Process.__index = Process

local process = {}

-- process.spawn{command, args, dir, env, trim_newline} starts command, a bare
-- executable name, in the workspace or dir relative to it; env holds extra environment
-- variables. With trim_newline, read_line and read_error_line return lines without
-- their trailing "\n" or "\r\n", trimmed by the host.
function process.spawn(opts)
	return setmetatable({ id = io.open("process.spawn", opts) }, Process)
end

-- process.run{command, args, dir, env, stdin, timeout_ms, max_output_bytes} runs
-- command to completion and returns {code, stdout, stderr, truncated}.
function process.run(opts)
	return io.call("process.run", opts)
end

local function maybe_forget(self)
	if self.code ~= nil and self.stdout_done and self.stderr_done and not self.forgotten then
		self.forgotten = true
		io.forget(self.id)
	end
end

-- read_line() is the next stdout line, newline included unless the process was
-- spawned with trim_newline, or nil once stdout ended.
function Process:read_line()
	if self.stdout_done then
		return nil
	end
	local line = io.next(self.id, "stdout")
	if line == nil then
		self.stdout_done = true
		maybe_forget(self)
	end
	return line
end

-- read_error_line() is the next stderr line, newline included unless the process was
-- spawned with trim_newline, or nil once stderr ended.
function Process:read_error_line()
	if self.stderr_done then
		return nil
	end
	local line = io.next(self.id, "stderr")
	if line == nil then
		self.stderr_done = true
		maybe_forget(self)
	end
	return line
end

function Process:write(data)
	io.call("process.write", self.id, data)
end

function Process:write_line(data)
	io.call("process.write_line", self.id, data)
end

function Process:close_stdin()
	io.call("process.close_stdin", self.id)
end

-- kill() ends the process and every process it started.
function Process:kill()
	io.call("process.kill", self.id)
end

-- wait() is the exit code once the process and its output have ended.
function Process:wait()
	if self.code == nil then
		self.code = io.next(self.id, "exit")
		maybe_forget(self)
	end
	return self.code
end

-- close() releases the Lua event queues idempotently and kills the process if it
-- has not exited yet.
function Process:close()
	if self.forgotten then
		return
	end
	self.forgotten = true
	self.stdout_done = true
	self.stderr_done = true
	io.forget(self.id)
	if self.code == nil then
		pcall(io.call, "process.kill", self.id)
	end
end

Process.__close = Process.close

function Process:__gc()
	if not self.forgotten then
		self.forgotten = true
		self.stdout_done = true
		self.stderr_done = true
		io.forget(self.id)
		if self.code == nil then
			io.send("process.kill", self.id)
		end
	end
end

return process
