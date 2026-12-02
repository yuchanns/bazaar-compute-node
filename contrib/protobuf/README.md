# Protobuf

Lua bindings for Buf's `.proto` compiler and Google's protobuf codec.

```lua
local protobuf = require "bcn.protobuf"
local codec = protobuf.compile({["frame.proto"] = schema}, "frame.proto")
local bytes = codec.encode("transport.Frame", frame)
local decoded = codec.decode("transport.Frame", bytes)
```

[API reference](../../docs/plugin-host.md#protobuf).
