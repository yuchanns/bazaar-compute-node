-- bcn.attachments: streaming files between a provider and the workspace through .io.
local io = require "bcn.io"

local attachments = {}

-- attachments.download{url, headers, attachment_id, name, media_type, timeout_ms,
-- connect_timeout_ms, sock_connect_timeout_ms, read_timeout_ms} saves an inbound
-- attachment the agent asked for at attachments/<attachment_id><suffix> in the
-- workspace, and is {relative_path, size_bytes, name, media_type}.
function attachments.download(opts)
	return io.call("attachments.download", opts)
end

-- attachments.inspect{path, max_bytes} is what a channel checks before it sends a
-- workspace file: {inside, symlink, regular, too_large, size_bytes, sha256, md5, stamp}.
function attachments.inspect(opts)
	return io.call("attachments.inspect", opts)
end

-- attachments.release(stamp) drops an inspection stamp once a send finishes.
function attachments.release(stamp)
	io.call("close", stamp)
end

-- attachments.upload{path, url, method, headers, field, fields, name, content_type,
-- stamp, timeout_ms, connect_timeout_ms, sock_connect_timeout_ms} sends a file, as
-- form part field (of content_type) when given and as the body otherwise; with the
-- stamp inspect gave, a file changed since is refused. It is {status, headers, body}.
function attachments.upload(opts)
	return io.call("attachments.upload", opts)
end

function attachments.read_chunk(opts)
	return io.call("attachments.read_chunk", opts)
end

return attachments
