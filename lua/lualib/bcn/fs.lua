-- bcn.fs: reading files through .io; a relative path is in the workspace.
local io = require "bcn.io"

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

function fs.sqlite_select(opts)
 return io.call("fs.sqlite_select", opts)
end

return fs
