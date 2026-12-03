# Plugin host APIs

The SDK receives packages through `WithPlugin`; the `bcn` command owns discovery,
installation and approval. Core helpers below are available in the Lua plugin sandbox; optional modules
are supplied by the embedding application. Value codecs run in the calling VM, without an actor round trip.

## Encoding and time

```lua
local bcn = require "bcn"
local token = bcn.random_token(18) -- 18 random bytes, 24 Base64URL characters
local index = bcn.random_int(10) -- cryptographic random integer in [0, 10)
local encoded = bcn.base64.encode(binary, "standard")
local binary = bcn.base64.decode(encoded, "standard")
local escaped = bcn.url.quote("a/b + 中") -- percent encoding, including / and +
local original = bcn.url.unquote(escaped) -- a literal + remains +
local query = bcn.url.query_encode({key={"first", "second"}, token="value"})
local values = bcn.url.query_decode(query) -- key -> array of strings, preserves repeats
local url = bcn.url.parse("https://example.com/path?key=value#part")
local milliseconds = bcn.time.parse("2026-12-02T16:30:00.123+08:00")
local content_type = bcn.mime.type("photo.jpeg")
local extension = bcn.mime.extension("image/jpeg") -- .jpg
local header = bcn.mime.parse("attachment; filename*=UTF-8''photo.jpeg")
-- header.type, header.parameters.filename
local doc = bcn.yaml.decode("name: demo # comment\ntags: []\n")
local text = bcn.yaml.encode(doc)
local is_arr = bcn.json.is_array(doc.tags) -- true; matches encode array rules
local clean = bcn.json.decode('{"a":1,"b":null,"c":[1,null,2]}', {omit_null=true})
local stripped = bcn.json.strip_nulls({a=1, b=bcn.json.null, c={1, bcn.json.null, 2}})
```

Base64 variants: `standard`, `raw` (unpadded standard alphabet), `url` (padded URL
alphabet), `rawurl`. Decode errors, invalid queries, invalid YAML and invalid RFC 3339 timestamps
raise Lua errors. `bcn.yaml.decode` parses a single YAML document into Lua tables
(array-marked for sequences, `bcn.yaml.null` / `bcn.json.null` for null scalars, `nil` for an empty document);
`bcn.yaml.encode` serializes Lua values using the same table, `bcn.yaml.array()` and
`bcn.yaml.null` rules as `bcn.json.encode` (`bcn.yaml.null == bcn.json.null`).
`bcn.json.is_array(v)` (also exposed on `bcn.yaml`) reports whether `v` encodes as an
array (an array-marked table, including empty, or a non-empty `1..n` integer sequence).
`bcn.json.decode(str, {omit_null=true})` omits `null` object keys and compacts `null`
elements out of arrays while preserving array marking (top-level `null` decodes to `nil`);
without `omit_null=true`, `null` decodes to `bcn.json.null` as before.
`bcn.json.strip_nulls(v)` (also exposed on `bcn.yaml`) applies the same copy-on-write
null removal and array compaction to an existing Lua value, returning clean subtrees
unchanged (depth-bounded to 64).
MIME lookup returns an empty string for unknown types/extensions.
URL parsing returns `scheme`, `host`, `hostname`, `port`, decoded `path`,
`raw_query` and decoded `fragment`. Query encoding accepts strings or string lists.
`bcn.constant_time_equal(a, b)` is also exported.

## Text and paths

```lua
local bcn = require "bcn"
local trimmed = bcn.text.trim(" \u{3000}hello\t\n") -- "hello"
local blank = bcn.text.is_blank("\t\u{00a0}\r\n") -- true
local replaced = bcn.text.replace("a%1b", "%1", "$") -- "a$b" (literal)
local lines = bcn.text.splitlines("a\r\nb\nc\n") -- {"a", "b", "c"} (array-marked)

local joined = bcn.path.join(workspace, ".agents", "AGENTS.md")
local cleaned = bcn.path.clean(joined)
local base = bcn.path.base(cleaned)
local dir = bcn.path.dir(cleaned)
local ext = bcn.path.ext(cleaned)
local uri = bcn.path.to_file_uri(cleaned)
```

`bcn.text.trim` and `bcn.text.is_blank` match Unicode whitespace plus ASCII separators
`U+001C`..`U+001F` (all 29 Python `str.isspace()` codepoints); clean strings are returned
unchanged without copying, and invalid UTF-8 bytes are preserved untouched.
`bcn.text.replace(s, old, new)` performs literal non-overlapping replacement and returns `s`
unchanged when `old == ""` or `old` does not appear.
`bcn.text.splitlines(s)` splits on `\r\n`, `\n`, `\r`, `\v`, `\f`, `U+001C`..`U+001E`,
`U+0085`, `U+2028`, and `U+2029` (not `U+001F`), omits a single trailing empty entry after
a trailing line break, and returns an array-marked Lua table.

`bcn.path.{join, clean, base, dir, ext}` perform pure lexical host-platform `filepath`
operations without workspace or `~` resolution (use `bcn.fs` for workspace/home-aware I/O).
`bcn.path.to_file_uri(path)` converts an absolute POSIX path, Windows drive path
(`C:\...` / `C:/...`), or UNC path (`\\server\share\...`) into an RFC 8089 `file://` URI
with percent-encoded segments, preserving literal backslashes inside POSIX filenames and
rejecting empty or relative paths without consulting the process working directory.

## Protobuf

Protobuf lives in the separate `contrib/protobuf` Go module. The `bcn` command
injects it; SDK embedders opt in explicitly:

```go
import (
    bcn "github.com/yuchanns/bazaar-compute-node"
    "github.com/yuchanns/bazaar-compute-node/contrib/protobuf"
)

node, err := bcn.New(bcn.WithLuaModule(protobuf.ModuleName, protobuf.Load))
```

`WithLuaModule(name, loader)` also accepts an application's own MoeLua module
loader. Plugins load it with `require(name)` under their existing module grant.
The core SDK does not import or require either protobuf dependency.

Compile a package-owned schema once, outside the message handler. Buf's
`protocompile` compiles the source map; Google's protobuf library handles the wire
format. Imports resolve only from that map and the standard protobuf definitions.

```lua
local protobuf = require "bcn.protobuf"
local codec = protobuf.compile({["frame.proto"] = [[
syntax = "proto2";
package transport;
message Header { required string key = 1; required string value = 2; }
message Frame {
  required uint64 seq_id = 1;
  repeated Header headers = 5;
  optional bytes payload = 8;
}
]]}, "frame.proto")
local bytes = codec.encode("transport.Frame", {
  seq_id=123, headers={{key="type", value="event"}}, payload=binary,
})
local frame = codec.decode("transport.Frame", bytes)
```

This example is illustrative; a provider must supply its published schema, field
numbers and required fields. Lua tables use the original proto field names,
sequences for repeated fields, tables for maps and binary strings for bytes.
Enum inputs accept a declared name or number; decode returns numbers. Signed
64-bit values remain exact Lua integers. Unsigned values exceeding `int64` use
decimal strings. Absent fields are omitted; unknown wire fields are accepted.
Invalid wire data, missing required fields, unknown encode fields and out-of-range
integers raise errors. Encoding is deterministic and uses the protobuf library’s default recursion limit.

## Attachments

```lua
local attachments = require "bcn.attachments"
local saved = attachments.download{
  url=resource_url, headers=headers, attachment_id=id,
  name="image", kind="image", timeout_ms=30000,
  follow_redirects=false, -- optional; default follows redirects
}
-- saved.relative_path, size_bytes, name, media_type
```

Downloads read `Content-Type` and RFC 2231 `Content-Disposition` filename metadata
before choosing the stored suffix. An explicit filename extension takes precedence;
otherwise a response filename, then the host MIME table supplies it. `kind` provides
a fallback basename, and unnamed audio without a MIME extension uses `.mp3`.
Generic octet-stream headers do not replace a known content type. The channel must
return the whole result from its `download` handler: the agent stores the resolved
name and MIME alongside the path and size. Download still streams to a temporary
file and publishes it only after success. `bcn.http.request` and attachment upload
also accept `follow_redirects=false`; grants still govern every connection.

For encrypted media, add `decrypt={algorithm="aes-cbc", key=binary_key,
iv=binary_iv, padding_block_size=32}`. AES keys and IVs are binary strings; callers
decode provider encodings with `bcn.base64`. The default PKCS#7 block size is 16;
32 supports WeCom media. Decryption uses `crypto/aes`, `crypto/cipher` and
`crypt2go/padding`, streams with bounded buffering and rejects invalid padding or
truncated ciphertext before publishing the file. The provider chooses the IV
(WeCom uses the first 16 key bytes).

```lua
local facts = attachments.inspect{path=path, max_bytes=limit}
-- inside, relative_path (when inside), symlink, regular, too_large, size_bytes, sha256, md5, stamp
local chunk = attachments.read_chunk{
  stamp=facts.stamp, offset=0, size=512*1024, encoding="base64",
}
-- chunk.data, chunk.size_bytes, chunk.eof (short read)
attachments.release(facts.stamp)
```

MD5 is a provider interoperability checksum, computed in the same pass as SHA256.
When `inside` is true, `relative_path` reports the slash-normalized workspace-relative
path computed during containment validation (matching `download.relative_path`); rejected
paths (`symlink`, non-`regular`, `too_large`) still omit `stamp`.
Chunks have a positive size and a nonnegative offset; omit `encoding` for binary
data. Inspection stamps belong to their instance, expire after ten minutes, and
reject replacement/size/modification-time changes before each read.
Release a stamp when done. Sent-file echoes can reference the original workspace
relative path directly.

## Processes

```lua
local process = require "bcn.process"
local res = process.run{
  command="claude", args={"--version"}, dir=workspace,
  env={NO_COLOR="1"}, stdin=nil, timeout_ms=5000, max_output_bytes=1024*1024,
}
-- res.code, res.stdout, res.stderr, res.truncated

local proc = process.spawn{command="claude", args={"-p"}, trim_newline=true}
proc:write_line(bcn.json.encode(payload))
```

`process.run` executes a bare approved executable name to completion, concurrently
draining `stdout` and `stderr` up to `max_output_bytes` per stream (default 10 MiB;
excess bytes are drained and `res.truncated` is set true so children never deadlock on
full pipes). When `stdin` is omitted or empty, standard input is closed immediately;
otherwise `stdin` is written and closed before completion. `timeout_ms` (0 or omitted
means bounded only by owner exit/node shutdown; callers should pass an explicit timeout
budget) bounds stdin writes, output draining, and process wait, terminating the entire
process tree and raising `bcn.error` with code `"timeout"` on expiry. Missing
executables, invalid directories, and exec grant refusals raise structured errors
(`"not_found"`, `"invalid_argument"`, `"grant_denied"`).

`Process:write_line(data)` appends a single `\n` on the host side without allocating a
concatenated Lua string and serializes concurrent `write` / `write_line` calls on the
same process so frames never interleave.

## Read-only files and watches

`bcn.fs` expands `~` through the host's home-directory API, then applies the usual
read grant to the resolved path. Relative paths still use the agent workspace.

```lua
local fs = require "bcn.fs"
local tail = fs.read("~/.example/transcript.jsonl", {
  max_bytes=256*1024, tail=true, no_follow=true,
})

local watcher <close> = fs.watch({"AGENTS.md", ".agents/AGENTS.md", "~/.claude/CLAUDE.md"})
while true do
  local path, kind, detail = watcher:next()
  if path == nil then break end
  -- kind is "change" (path is the caller-supplied entry), "overflow", or "error"
end
```

`max_bytes` caps reads; `tail=true` requires a positive cap. `no_follow` refuses
paths whose resolution traverses a symlink. Existing `fs.read(path)` remains an
unbounded read. Missing files produce errors a caller can handle with `pcall`.

`fs.watch(paths)` accepts a non-empty list of file paths (checked against the instance's
read grant, including symlink targets) and monitors parent and ancestor directories via
`fsnotify`, so atomic rename-replace, initially missing files, missing multi-level parent
directories, and parent directory delete/rename-recreate are observed without polling.
Unrelated sibling files are filtered out. `watcher:next()` returns `path, "change"` for
target changes, `"", "overflow", message` on OS event queue overflow, `path, "error", message`
on watch errors, or `nil` once closed. `watcher:close()` is idempotent and wakes blocked
`next()` calls; watchers close automatically on owner exit or node shutdown.

## Language and catalogs

The optional top-level `lang` setting selects the node's language:

```toml
version = "6"
lang = "zh-CN"
```

When omitted, BCN uses the machine language through `go-locale`; unavailable system
preferences fall back to English. Tags use BCP 47 matching via `go-i18n`/`x/text`.
Changing the node preference takes effect on restart. SDK embedders can override it
with `WithLanguage`. The core remains unversioned; the command-owned v6 format
accepts this optional setting. Migration preserves old `[node].lang` through every
intermediate step, including resumable v5/v6 documents.

Executable plugins add catalogs to `plugin.toml`:

```toml
[locales]
en = "locales/en.json"
zh-CN = "locales/zh-CN.json"
```

```json
{
  "plugin.description": "插件介绍",
  "options.app_id.description": "应用 ID",
  "approval.request": "{{.Name}} 请求执行 {{.Command}}"
}
```

```lua
local lang = bcn.locale.current()
local title = bcn.locale.t("approval.request", {Name=name, Command=command})
local label = bcn.locale.t("approval.approve")
```

Plugin catalogs take precedence for their own calls. Missing translations fall
back to the plugin's English catalog; absent keys then use the shared catalog.
Supply English translations for every plugin-specific key. Missing keys in both
catalogs raise errors. The shared English/Chinese catalog includes `approval.title`,
`approval.approve`, `approval.deny` and `approval.expired`. Interpolation and plurals
use go-i18n: `t(key, values, count)`; with no values, the count template field is
`{{.PluralCount}}`. Do not translate stored IDs, protocol values or option keys.
`bcn plugin show NAME` resolves descriptions and option descriptions in the same
configured/system language, retaining the original defaults and requirements.

A separate data-only language package uses `kind="locale"`, `name`, `version` and
the same `[locales]` map. It has no `main`, options or permissions. Installed language
packages add/override shared text; conflicts resolve in package-name order. They
use the ordinary package installer and SDK `WithPlugin` injection. Install/update/
remove refreshes shared translations through `Apply` without executing package
code or restarting unaffected plugins. Runtime code never discovers repositories.

Library references: [Go standard library](https://pkg.go.dev/std),
[Buf protocompile](https://pkg.go.dev/github.com/bufbuild/protocompile),
[Google protobuf](https://pkg.go.dev/google.golang.org/protobuf),
[go-i18n](https://pkg.go.dev/github.com/nicksnyder/go-i18n/v2/i18n),
[go-locale](https://pkg.go.dev/github.com/jeandeaual/go-locale),
[crypt2go padding](https://pkg.go.dev/github.com/andreburgaud/crypt2go/padding),
[yaml/v3](https://pkg.go.dev/go.yaml.in/yaml/v3),
[fsnotify](https://pkg.go.dev/github.com/fsnotify/fsnotify).
