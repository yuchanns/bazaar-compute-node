# Plugin host APIs

The SDK receives packages through `WithPlugin`; the `bcn` command owns discovery,
installation and approval. All helpers below are available in the actual Lua
plugin sandbox. Value codecs run in the calling VM, without an actor round trip.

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
```

Base64 variants: `standard`, `raw` (unpadded standard alphabet), `url` (padded URL
alphabet), `rawurl`. Decode errors, invalid queries and invalid RFC 3339 timestamps
raise Lua errors. MIME lookup returns an empty string for unknown types/extensions.
URL parsing returns `scheme`, `host`, `hostname`, `port`, decoded `path`,
`raw_query` and decoded `fragment`. Query encoding accepts strings or string lists.
`bcn.constant_time_equal(a, b)` is also exported.

## Protobuf

Compile a package-owned schema once, outside the message handler. Buf's
`protocompile` compiles the source map; Google's protobuf library handles the wire
format. Imports resolve only from that map and the standard protobuf definitions.

```lua
local codec = bcn.protobuf.compile({["frame.proto"] = [[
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
integers raise errors. Encoding is deterministic; message nesting is limited to 64.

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
-- inside, symlink, regular, too_large, size_bytes, sha256, md5, stamp
local chunk = attachments.read_chunk{
  stamp=facts.stamp, offset=0, size=512*1024, encoding="base64",
}
-- chunk.data, chunk.size_bytes, chunk.eof (short read)
local saved = attachments.copy{
  stamp=facts.stamp, attachment_id=id, name=name, media_type=content_type,
}
attachments.release(facts.stamp)
```

MD5 is a provider interoperability checksum, computed in the same pass as SHA256.
Chunks may be 1..1048576 bytes, with a nonnegative offset; omit `encoding` for binary
data. Inspection stamps belong to their instance, expire after ten minutes, and
reject replacement/size/modification-time changes before each read or copy.
Release a stamp when done. Copy streams an inspected workspace file into the
attachment directory, for sent-file echoes without another network download.

## Read-only files and SQLite

`bcn.fs` expands `~` through the host's home-directory API, then applies the usual
read grant to the resolved path. Relative paths still use the agent workspace.

```lua
local fs = require "bcn.fs"
local tail = fs.read("~/.example/transcript.jsonl", {
  max_bytes=256*1024, tail=true, no_follow=true,
})
local rows = fs.sqlite_select{
  path="~/.example/conversations/session.db", table="steps",
  columns={"idx", "step_type", "step_payload"},
  where={{"idx", ">", previous_index}, {"step_type", "=", 17}},
  order_by="idx", descending=true, limit=1,
  text_limits={step_payload=65536}, timeout_ms=5000,
}
```

`max_bytes` caps reads; `tail=true` requires a positive cap. `no_follow` refuses
paths whose resolution traverses a symlink. Existing `fs.read(path)` remains an
unbounded read. SQLite uses the existing host driver, a read-only connection and
quoted identifiers with bound filter values. It exposes table selection rather
than arbitrary SQL or database attachment. Comparisons are `=`, `!=`, `>`, `>=`,
`<`, `<=`. The default row limit is 100, maximum 10000. `text_limits` uses SQLite
`substr` semantics. A latest-index query is `columns={"idx"}, order_by="idx",
descending=true, limit=1`. Missing files/tables produce errors a caller can handle
with `pcall`.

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
[crypt2go padding](https://pkg.go.dev/github.com/andreburgaud/crypt2go/padding).
