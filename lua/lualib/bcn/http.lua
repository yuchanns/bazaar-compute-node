-- bcn.http: HTTP requests through .io.
local io = require "bcn.io"

local http = {}

-- http.request{method, url, headers, body, timeout_ms, connect_timeout_ms,
-- sock_connect_timeout_ms, read_timeout_ms} is {status, headers, body}; response
-- header names are lower case.
function http.request(opts)
	return io.call("http.request", opts)
end

return http
