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
local hex = bcn.hex.encode(bcn.crypto.sha256(data)) -- sha256 returns the 32 raw bytes
local raw = bcn.hex.decode(hex)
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
local is_arr = bcn.json.is_array(doc.tags)
local clean = bcn.json.strip_nulls({a=1, b=bcn.json.null, c={1, bcn.json.null, 2}})
local trimmed = bcn.text.trim(" \u{3000}hello\t")
local blank = bcn.text.is_blank("\t\u{00a0}\r\n")
local first = bcn.text.first_non_space("\u{3000}- item", 1) -- 4 (1-based byte index)
local space = bcn.text.first_space("hello\u{3000}world", 1) -- 6 (1-based byte index)
local at_space = bcn.text.is_space_at("-\u{00a0}item", 2) -- true
local last_end = bcn.text.last_space_end("ab\u{3000}cd", 1, 7) -- 6 (1-based byte after space)
local replaced = bcn.text.replace("a%1b", "%1", "$")
local lines = bcn.text.splitlines("a\r\nb\n")
local full = bcn.path.join(workspace, ".agents", "AGENTS.md")
local uri = bcn.path.to_file_uri(bcn.path.clean(full))
```

Base64 variants: `standard`, `raw` (unpadded standard alphabet), `url` (padded URL
alphabet), `rawurl`. Decode errors, invalid queries, invalid YAML and invalid RFC 3339 timestamps
raise Lua errors. `bcn.yaml.decode` parses a single YAML document into Lua tables
(array-marked for sequences, `bcn.yaml.null` / `bcn.json.null` for null scalars, `nil` for an empty document);
`bcn.yaml.encode` serializes Lua values using the same table, `bcn.yaml.array()` and
`bcn.yaml.null` rules as `bcn.json.encode` (`bcn.yaml.null == bcn.json.null`).
`bcn.json.is_array(v)` matches `bcn.json.encode`'s array rule (array-marked table or
non-empty `1..n` sequence); `bcn.json.strip_nulls(v)` removes `nil`/`bcn.json.null` object
fields and compacts arrays copy-on-write (depth limit 64).
`bcn.text.{trim, is_blank, first_non_space, first_space, is_space_at, last_space_end}` match all 29 Unicode
whitespace codepoints without altering invalid UTF-8 bytes (`first_non_space(s [, pos])`
and `first_space(s [, pos])` return the 1-based byte index at or after `pos` or `nil`; `is_space_at(s, pos)` checks the
single rune at 1-based byte `pos`; `last_space_end(s [, i [, j]])` returns the 1-based byte
index immediately after the last whitespace rune within `[i, j]`, or `nil`); `bcn.text.replace` performs literal replacement (returning
input unchanged when `old == ""`); `bcn.text.splitlines` splits Unicode line breaks
(excluding `U+001F`) into an array-marked list.
`bcn.path.{join, clean, base, dir, ext}` wrap host-platform `filepath`;
`bcn.path.to_file_uri` converts absolute POSIX, Windows drive, or UNC paths to RFC 8089 URIs.
MIME lookup returns an empty string for unknown types/extensions.
URL parsing returns `scheme`, `host`, `hostname`, `port`, decoded `path`,
`raw_query` and decoded `fragment`. Query encoding accepts strings or string lists.
`bcn.hex.decode` raises a Lua error on invalid hex.
`bcn.constant_time_equal(a, b)` is also exported.

## Cryptography

Every input and output is a raw byte string.

```lua
local c = bcn.crypto
local digest = c.sha256(data) -- 32 bytes; c.md5(data) is 16
local mac = c.hmac_sha256(key, data)
local nonce = c.random_bytes(12)
local ciphertext, tag = c.aes_gcm_seal(key, nonce, plaintext [, aad]) -- 16-byte tag
local plaintext = c.aes_gcm_open(key, nonce, ciphertext, tag [, aad])
local cbc = c.aes_cbc_encrypt(key, iv, data [, "pkcs7" | "none"])
local plain = c.aes_cbc_decrypt(key, iv, cbc [, "pkcs7" | "none"])
local ecb = c.aes_ecb_encrypt(key, data [, "pkcs7" | "none"])
local plain = c.aes_ecb_decrypt(key, ecb [, "pkcs7" | "none"])
local private, public = c.ecdh_generate("p256") -- or "p224"
local shared = c.ecdh_shared("p256", private, peer_public)
local ok = c.ecdsa_verify(public_key_pem, data, der_signature)
local private_pem, public_pem = c.rsa_generate(2048)
```

AES keys are 16, 24 or 32 bytes and GCM nonces 12. Padding defaults to PKCS#7;
`"none"` requires whole 16-byte blocks. ECDH public keys are uncompressed SEC 1
points; the shared secret is the x coordinate at full field width, and a peer
key off the curve raises an error. `ecdsa_verify` checks the signature over
SHA-256 of `data` with a PEM SubjectPublicKeyInfo key. `rsa_generate` returns a
PKCS #8 private key and a SubjectPublicKeyInfo public key, both PEM. Failed GCM
authentication and malformed input raise Lua errors.

## XML

```lua
local doc = bcn.xml.decode('<msg type="1"><item>a</item><item>b</item></msg>')
-- {name="msg", attrs={type="1"}, text="", children={{name="item", text="a", ...}, ...}}
local text = bcn.xml.encode(doc)
```

An element is `{name, attrs, children, text}`: names keep their prefix as written
(`"x:y"`), `children` is an array of elements in document order (repeated names
stay separate) and `text` is the element's own character data, CDATA included.
`encode` writes attributes sorted by name and `text` before the children, omits
the XML declaration, and treats missing `attrs`, `children` and `text` as empty.
Malformed documents and tables of the wrong shape raise Lua errors.

## Compression

```lua
local packed = bcn.zlib.compress(data [, level]) -- level -2..9, default -1
local data = bcn.zlib.decompress(packed)
```

`decompress` raises a Lua error on malformed input or when the output would
exceed the plugin VM memory limit (64 MiB).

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

## Channel values

```lua
local token = bcn.kv.get("token") -- nil when unset
bcn.kv.set("token", bytes)
bcn.kv.delete("token")
local names = bcn.kv.list("session:") -- sorted names with that prefix; all when omitted
```

A channel keeps its own byte-string values, such as credentials from a login, in
the node database. They belong to the agent and the channel connection
(`telegram:0`) the instance serves, so another agent or connection never sees
them. Only channel instances have `bcn.kv`, and it needs the node database.

## Channel login

A channel that needs an interactive login, such as scanning a QR code, adds two
commands. `bcn channel login AGENT [CHANNEL]` runs them in a separate instance of
the agent's channel connection, so `bcn.kv` there is the connection's own:

```lua
bcn.start({
	login_start = function(input, options)
		-- input: agent_id, agent_name, workspace, headless
		return { qrcode_png = png_bytes, url = link, message = text } -- each optional
	end,
	login_wait = function()
		-- block until the user finished or the code expired; store what connect needs
		bcn.kv.set("token", token)
		return { identity = { id = bot_id, name = bot_name } }
	end,
	-- connect, prepare_send, ...
})
```

`login_wait` decides how long a login may take. When it returns, the login instance
stops and the connection reconnects at once, so `connect` reads what the login
stored. Raising an error from either command fails the login.

## TCP

```lua
local tcp = require "bcn.tcp"
local conn <close> = tcp.connect("example.com:80", { timeout_ms = 10000 })
conn:write(bytes [, timeout_ms])
local chunk, reason = conn:read() -- whatever arrived next; nil, "eof" | "closed" | error at the end
local frame, reason = conn:read_exact(16) -- exactly 16 bytes, or nil and the reason
conn:close()
```

Plain TCP only. `bcn.tcp` needs the same `network`/`private_hosts` approval as
`bcn.http`, and every resolved address is checked against it. One coroutine may
read while others write; writes are serialized. `timeout_ms` on `connect` bounds
resolving and connecting. Connections close when the instance exits.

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

When the channel has to fetch or decode the bytes itself, it writes the
attachment piece by piece instead:

```lua
local w <close> = attachments.create{attachment_id=id, name="photo.jpg"}
w:write(piece) -- as many times as needed
local saved = w:commit() -- same table as download
```

`create` takes the same `name`, `media_type` and `kind` metadata as `download`.
The pieces go to a temporary file that `commit` publishes; closing the writer
first, or the instance exiting, discards it.

```lua
local facts = attachments.inspect{path=path, max_bytes=limit}
-- inside, relative_path (when inside), symlink, regular, too_large, size_bytes, sha256, md5, stamp
local chunk = attachments.read_chunk{
  stamp=facts.stamp, offset=0, size=512*1024, encoding="base64",
}
-- chunk.data, chunk.size_bytes, chunk.eof (short read)
attachments.release(facts.stamp)
```

`attachments.thumbnail{stamp=facts.stamp, max_side=1280, quality=75}` re-encodes an
inspected JPEG, PNG, GIF (first frame) or WebP image as a JPEG whose longer side is
at most `max_side`, never enlarging it, transparency flattened onto white.
`quality` (1–100) defaults to the encoder's 75. It returns `{data, width, height,
source_width, source_height}`; a file that is not a supported image raises
`invalid_argument`.

MD5 is a provider interoperability checksum, computed in the same pass as SHA256.
When `inside` is true, `relative_path` reports the slash-normalized workspace-relative path.
Chunks have a positive size and a nonnegative offset; omit `encoding` for binary
data. Inspection stamps belong to their instance, expire after ten minutes, and
reject replacement/size/modification-time changes before each read.
Release a stamp when done. Sent-file echoes can reference the original workspace
relative path directly.

## Processes and read-only files

`bcn.process.run{command, args, dir, env, timeout_ms, max_output_bytes}` runs a bare
approved executable with closed stdin, draining `stdout` and `stderr` concurrently up to
`max_output_bytes` per stream (default 10 MiB; sets `truncated=true` past the cap), and
terminates the process tree on timeout or owner exit; `Process:write_line(data)` appends
`\n` on the host serialized with `Process:write`.

`bcn.fs` expands `~` through the host's home-directory API, then applies the usual
read grant to the resolved path. Relative paths still use the agent workspace.

```lua
local fs = require "bcn.fs"
local tail = fs.read("~/.example/transcript.jsonl", {
  max_bytes=256*1024, tail=true, no_follow=true,
})
local watcher <close> = fs.watch({"AGENTS.md", ".agents/AGENTS.md", "~/.claude/CLAUDE.md"})
local path, kind, detail = watcher:next() -- path, "change" | "", "overflow"|"error", detail | nil
```

`max_bytes` caps reads; `tail=true` requires a positive cap. `no_follow` refuses
paths whose resolution traverses a symlink. Existing `fs.read(path)` remains an
unbounded read. Missing files produce errors a caller can handle with `pcall`.
`fs.watch(paths)` watches parent or deepest existing ancestor directories via `fsnotify`
for fixed config paths (supporting atomic rename-replace and initially missing files or
parent directories), enforces read grants, and closes automatically with its owner.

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
