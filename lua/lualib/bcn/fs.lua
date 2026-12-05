-- bcn.fs: reading and watching files through .io; a relative path is in the workspace.
local io = require "bcn.io"

local Watcher = {}
Watcher.__index = Watcher

local fs = {}

function fs.read(path, opts)
	return io.call("fs.read", path, opts)
end

-- fs.list(path[, opts]) is the names in a directory, sorted.
-- Pass { stat = true } to skip symlinks and return {name, dir, size, modified_ms} entries.
function fs.list(path, opts)
	return io.call("fs.list", path, opts)
end

-- fs.stat(path) is {size, dir, modified_ms}.
function fs.stat(path)
	return io.call("fs.stat", path)
end

-- fs.watch(paths) watches file paths (relative to workspace or "~") and returns a Watcher.
function fs.watch(paths)
	return setmetatable({ id = io.open("fs.watch", paths) }, Watcher)
end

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
