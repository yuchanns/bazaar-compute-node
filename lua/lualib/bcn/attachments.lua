-- bcn.attachments: streaming files between a provider and the workspace through .io.
local io = require "bcn.io"

local attachments = {}

-- attachments.download{url, headers, name, timeout_ms} saves the body under the
-- workspace's .bcn/attachments and is {path, size, sha256, content_type}.
function attachments.download(opts)
	return io.call("attachments.download", opts)
end

-- attachments.upload{path, url, method, headers, field, fields, name, timeout_ms} sends
-- a file, as form part field when given and as the body otherwise; it is
-- {status, headers, body}.
function attachments.upload(opts)
	return io.call("attachments.upload", opts)
end

return attachments
