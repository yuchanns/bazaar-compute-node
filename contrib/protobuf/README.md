# Protobuf for BCN Lua plugins

This optional Go module provides `require "bcn.protobuf"`. It compiles `.proto`
source maps with Buf protocompile and encodes/decodes messages with Google's
protobuf runtime. The core SDK does not depend on either library.

```go
import (
    bcn "github.com/yuchanns/bazaar-compute-node"
    "github.com/yuchanns/bazaar-compute-node/contrib/protobuf"
)

node, err := bcn.New(bcn.WithLuaModule(protobuf.ModuleName, protobuf.Load))
```

The `bcn` command supplies this module by default. Lua usage, field mappings and
error behavior are documented in [Plugin host APIs](../../docs/plugin-host.md#protobuf).

This module shares the SDK version series and is tagged `contrib/protobuf/vX.Y.Z`.
Publish the SDK first and pin its released version before releasing this module;
then pin both released modules in `cmd/bcn` before releasing the command. The
workspace uses local `v0.0.0` replacements during development.
