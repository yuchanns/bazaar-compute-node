-- bcn.fs: reading and watching files through .io; a relative path is in the workspace.
local io = require "bcn.io"

local Watcher = {}
Watcher.__index = Watcher

local fs = {}

function fs.read(path, opts)
	return io.call("fs.read", path, opts)
end

-- fs.list(path) is the names in a directory, sorted.
function fs.list(path)
	return io.call("fs.list", path)
end

-- fs.stat(path) is {size, dir, modified_ms}.
function fs.stat(path)
	return io.call("fs.stat", path)
end

-- fs.watch(paths) watches one or more file paths (relative paths resolve against the
-- workspace; "~" expands to the user's home directory) and returns a Watcher handle.
function fs.watch(paths)
	return setmetatable({ id = io.open("fs.watch", paths) }, Watcher)
end

-- next() waits for the next watch event and returns:
--   path, "change"           when a watched target changed
--   "", "overflow", message  when the OS event queue overflowed (caller should resync)
--   path, "error", message   when a watch error occurred (path may be "" for global errors)
--   nil                      once the watcher has closed
function Watcher:next()
	if self.closed then
		return nil
	end
	local path, kind, detail = io.next(self.id, "event")
	if path == nil then
		self.closed = true
		io.forget(self.id)
		return nil
	end
	return path, kind, detail
end

-- close() stops watching idempotently and wakes any coroutine waiting in next().
function Watcher:close()
	if self.closed then
		return
	end
	self.closed = true
	io.forget(self.id)
	io.call("close", self.id)
end

Watcher.__close = Watcher.close

function Watcher:__gc()
	if not self.closed then
		self.closed = true
		io.forget(self.id)
		io.send("close", self.id)
	end
end

return fs
