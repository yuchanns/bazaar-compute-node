# Bazaar Compute Plugin Development Guide (Agent & Developer Reference)

[← Back to README](../README.md) · [简体中文](plugin-development.zh-CN.md) · [Plugin Architecture Specification](plugin-architecture.md)

This guide is a self-contained, exact specification so both human developers and AI coding agents (Claude Code, Codex, Antigravity, Cursor, etc.) can scaffold, test, package, validate, and publish Bazaar Compute Node (`bcn`) plugins without guesswork.

---

## 1. Distribution & Packaging Contract

Bazaar Compute discovers plugins directly from GitHub via topic **`bazaar-compute-plugin`** (`bcn plugin search`), or installs them explicitly by `owner/repo`, direct archive URL, or local `plugin.zip` path (`bcn plugin install`). Every archive is validated strictly before any plugin code executes.

| Rule | Enforced by `internal/plugin/` |
| --- | --- |
| **GitHub Topic** | Add topic `bazaar-compute-plugin` to a non-archived public repository so it appears in `bcn plugin search`. |
| **Release Asset** | Upload an asset named strictly **`plugin.zip`** to a GitHub Release (recommended alongside `SHA256SUMS.txt`). |
| **Archive Limits** | Compressed zip ≤ **16 MiB**, ≤ **256** entries, single file ≤ **4 MiB**, total uncompressed ≤ **16 MiB**. |
| **Archive Layout** | `plugin.toml` must sit at the **root** of `plugin.zip` (no outer wrapper directory). Symlinks, `..` traversal, backslashes, control characters, and case-colliding paths are rejected. |
| **Version Match** | Release tag must match `plugin.toml` `version` (e.g., tag `v1.0.0` ↔ `version = "1.0.0"`, strict SemVer). |
| **Strict Manifest Parsing** | `plugin.toml` is decoded strictly and rejects unknown keys. |
| **Static Verification** | Every `.lua` file is statically compiled with Lua 5.5 (`moelua`) before installation. Precompiled binary bytecode (`\x1bLua`), external `require()` paths outside the archive, unknown `bazaar.*` modules, and missing required exports are rejected without executing code. |
| **Integrity & Provenance** | The host records the archive SHA-256 digest and binds plugin `id` to its origin source. Upgrades cannot change `kind`; permission expansions stage as `pending_approval` until explicitly approved. |

### Common `plugin.toml` Header Fields

```toml
id = "channel-example"
name = "Example Channel"
description = "Short summary of what this plugin connects."
kind = "channel"
version = "0.1.0"
api_version = 1
min_host_version = "0.4.0"
license = "Apache-2.0"
main = "index.lua"
capabilities = ["typing", "interactive_prompt"]

[permissions]
network = ["api.example.com"]

[config_schema]
type = "object"
additional_properties = false
required = ["token"]

[config_schema.properties.token]
type = "string"
title = "Bot Token"
description = "API token (stored as a redacted secret)"
write_only = true
```

Field constraints:
- `id`: matches `^[a-z0-9][a-z0-9-]{1,62}$` (2–63 lowercase ASCII letters, digits, or hyphens).
- `kind`: for Node (`bcn`), one of `"channel"`, `"harness"`, `"bridge"`.
- `version` / `min_host_version`: strict SemVer (`MAJOR.MINOR.PATCH[-prerelease][+build]`).
- `api_version`: currently `1`.
- `main`: required for all Lua plugin kinds; clean relative `.lua` path inside `plugin.zip` (typically `"index.lua"`).
- `config_schema`: supported configuration schema subset (`type = "object"`, `additional_properties`, `required`, and per-property `type`, `title`, `description`, `default`, `enum`, `write_only`, `x_inspect`).
  - Marking a property `write_only = true` tells the host to treat it as a secret: it is exposed via `bazaar.secrets.get("<key>")` and automatically redacted from logs, errors, and audit events.
  - `x_inspect` hints dynamic discovery fields for harness config UIs (e.g. `"models"`, `"efforts"`).
- `collections`: optional table of declared document collections (`^[a-z][a-z0-9_]{0,62}$`) with typed `indexes` (`string` | `number` | `boolean`) for `bazaar.collections`.
- Include a `LICENSE` file at the archive root when publishing.

---

## 2. Sandbox Runtime & Host Modules (`moelua` Lua 5.5)

Plugins execute inside isolated Lua 5.5.1 VMs powered by [`moelua`](https://github.com/yuchanns/moelua) hosted as native actors on [`spacenet`](https://github.com/yuchanns/spacenet).

### Sandbox Guarantees

- Standard safe Lua libraries (`base` without `load`/`loadfile`/`dofile`, `table`, `string`, `math`, `utf8`, `coroutine`) plus a sandboxed `require()` loader.
- **No `os`, `io`, `debug`, `package.loadlib`, or dynamic bytecode loading.**
- `require("./helper")` or `require("sub.mod")` resolves **strictly inside `plugin.zip`** (`helper.lua`, `sub/mod.lua`, or `sub/mod/init.lua`).
- Host capabilities are loaded via `require("bazaar.<module>")`. Unapproved modules are never registered in the plugin VM.
- The main entrypoint file must return an exports table whose keys match all required exports for the plugin's `kind` and `capabilities`.

### Built-in & Policy-Gated `bazaar.*` Modules

| Module | Permission Required | Key Functions |
| --- | --- | --- |
| `bazaar.task` | Always available | Cooperative concurrency: `fork(fn)`, `wait(token, timeoutMs?)`, `wakeup(token, val?)`, `interrupt(token, err)`, `multi_wait(token, timeoutMs?)`, `multi_wakeup(token, val?)`, `channel(cap?)` (`send`/`try_send`/`recv`/`close`/`closed`), `sleep(ms)`. |
| `bazaar.timers` | Always available | Shared hierarchical timer wheel: `nowMs()`, `maxDelayMs`, `sleep(ms)`, `create(ms)` returning a handle with `:wait()`, `:cancel()`, and `<close>` support (up to 1024 active timers per instance). |
| `bazaar.json` | Always available | `encode(val)`, `decode(str)`, `array(tbl?)` (marks empty or sequential Lua tables to serialize as JSON `[]`), `null` sentinel. |
| `bazaar.url` | Always available | `parse(rawUrl)`, `encodeQuery(tbl)`, `encodeComponent(str)`, `decodeComponent(str)`. |
| `bazaar.time` | Always available | `nowMs()` (UTC epoch milliseconds), `isoNow()` (RFC 3339 UTC timestamp). |
| `bazaar.log` | Always available | Structured host logging with automatic secret redaction: `debug(msg, fields?)`, `info(msg, fields?)`, `warn(msg, fields?)`, `error(msg, fields?)`. |
| `bazaar.secrets` | Always available | `get(name)` reads configured `write_only` secret values; `register(val)` adds dynamic secret tokens (len ≥ 4) to the runtime redactor. |
| `bazaar.crypto` | Always available | Binary-safe Lua string primitives: `sha256(data)`, `hmacSha1(key, data)`, `hmacSha256(key, data)`, `aesGcmEncrypt(key, nonce, pt, aad?)`, `aesGcmDecrypt(key, nonce, ct, aad?)`, `aesCbcEncrypt(key, iv, pt)`, `aesCbcDecrypt(key, iv, ct)`, `base64Encode(data)`, `base64Decode(str)`, `hexEncode(data)`, `hexDecode(str)`, `randomBytes(n)`. |
| `bazaar.compress` | Always available | `gzipCompress(data)`, `gzipDecompress(data)`, `zlibCompress(data)`, `zlibDecompress(data)` (16 MiB decompression limit). |
| `bazaar.kv` | Always available | Instance-scoped persistent key-value store: `get(key)`, `set(key, value, { ttlMs? })`, `delete(key)`, `list(prefix?, limit?)`. |
| `bazaar.collections` | Declared in `manifest.collections` | Dialect-agnostic document store (SQLite / Postgres / MySQL): `put(col, id, doc)`, `get(col, id)`, `delete(col, id)`, `query(col, { where?, orderBy?, desc?, limit?, cursor? })`, `count(col, { where? })`. Every `where` and `orderBy` field must be indexed in `manifest.collections`. |
| `bazaar.http` | `permissions.network` | Policy-guarded HTTP client: `request({ url, method?, headers?, body?, timeoutMs?, maxResponseBytes?, followRedirects? })` → `{ status, ok, headers, body }`. Default response cap 8 MiB (hard cap 16 MiB). Redirects are re-checked against the allowlist and SSRF guard. |
| `bazaar.ws` | `permissions.network` | Policy-guarded RFC 6455 WebSocket client: `connect(url, { headers?, timeoutMs?, pingIntervalMs? })` → socket handle with `:recv(timeoutMs?)`, `:send(data, isBinary?)`, `:close(code?, reason?)`, `:closed()`, and `<close>` support. |
| `bazaar.attachments` | `permissions.attachments = true` | Opaque attachment transfer without exposing host disk paths: `download({ url, headers?, filename?, contentType?, timeoutMs? })` → `{ attachmentId, filename, contentType, size, sha256 }`; `upload({ attachmentId, url, method?, headers?, fieldName?, fields?, filename?, contentType?, timeoutMs? })`; `stat(attachmentId)`. Default cap 64 MiB. |
| `bazaar.process` | `permissions.exec` | Bare-executable subprocess API (no shell interpolation): `exec({ command, args?, cwd?, env?, stdin?, timeoutMs?, maxOutputBytes? })` → `{ code, signal, stdout, stderr, timedOut }`; `spawn({ command, args?, cwd?, env? })` → handle with `:readLine(maxBytes?)`, `:readStderrLine(maxBytes?)`, `:writeStdin(data)`, `:closeStdin()`, `:signal(sig)`, `:kill()`, `:wait()`, `:hasDetachedChildren()`, and `<close>`. |
| `bazaar.fs` | `permissions.fs_read` | Read-only filesystem access confined to approved roots (and agent workspace): `readFile(path)`, `readFileTail(path, maxBytes)`, `readDir(path)`, `stat(path)`, `lstat(path)` (8 MiB read cap). |
| `bazaar.api` | `permissions.host_api` | Host control RPC for bridges: `call(method, params?)`. Every `method` must match an approved scope pattern in `permissions.host_api`. |

### Per-Kind Permission Boundaries

The manifest validator rejects permissions that do not belong to a plugin's domain:

| Kind | `network` / `private_hosts` | `attachments` | `webhook` | `exec` | `fs_read` | `host_api` |
| --- | :---: | :---: | :---: | :---: | :---: | :---: |
| `channel` | Allowed | Allowed | Allowed | Forbidden | Forbidden | Forbidden |
| `harness` | Allowed | Forbidden | Forbidden | Allowed | Allowed | Forbidden |
| `bridge` | Allowed | Forbidden | Forbidden | Forbidden | Forbidden | Allowed |

> **Network allowlist rules (`permissions.network`)**: Use exact hostnames (`api.telegram.org`) or single-level wildcards (`*.feishu.cn`). Private, loopback, and link-local IPs are blocked by default against DNS rebinding and SSRF unless explicitly approved via `permissions.private_hosts` or local `receipts.json` overrides.

---

## 3. Building a Channel Plugin (`kind: "channel"`)

A channel plugin connects an external chat platform (e.g., Telegram, Lark, Slack, Discord) to Bazaar Compute's conversation store and agent orchestrator. Channels are domain-neutral: they never import or know about specific AI harnesses.

### Capabilities ↔ Required Exports

| Always Required | Capability | Additional Export(s) |
| --- | --- | --- |
| `connect(ctx, config, emit)` | `typing` | `setTyping(target, active, meta?)` |
| `send(request)` | `interactive_prompt` | `promptInteraction(prompt)`, optional `cancelInteraction(promptId, reason)` |
| `disconnect()` | `dm_resolve` | `resolveDM(query, contact?)` |
| | `conversation_key` | `conversationKey(target)` |
| | `webhook` | `handleWebhook(req)` |

### Inbound Events (`emit(event)`)

Inside `connect(ctx, config, emit)`, verify credentials first, emit `{ type = "connected", identity = { id, name, username? } }`, and start background receive loops via `bazaar.task.fork`.

Event types:
- `connected`: `{ type = "connected", identity = { id = "...", name = "...", username = "..." } }`
- `message`:
  ```lua
  emit({
    type = "message",
    target = "group:12345",               -- provider delivery target
    conversationKey = "example:bot1:12345", -- stable canonical key
    parentConversationKey = "",           -- optional parent group key for threads/topics
    parentTarget = "",                    -- optional parent delivery target
    parentDisplayName = "",               -- optional parent group title
    kind = "group",                       -- "dm" | "group" | "thread"
    displayName = "Engineering",
    providerMsgId = "msg-99",
    senderId = "u-1",
    senderHandle = "alice",
    senderName = "Alice",
    senderType = "human",                 -- "human" | "agent" | "unknown"
    body = "Hello!",
    replyToId = "",
    editOfId = "",
    editVersion = 0,
    mentionsAgent = true,
    silent = false,                       -- true for historical/quoted backfill
    timestampMs = time.nowMs(),
    attachments = json.array(),           -- from bazaar.attachments.download
  })
  ```
- `interaction_response`: `{ type = "interaction_response", promptId, actionId, responderId, target }` — emitted when the user clicks an approval button presented via `promptInteraction`. Verify `responderId == prompt.allowedActorId` fail-closed inside the plugin as well.
- `disconnected` / `error`: `{ type = "disconnected" | "error", error = "..." }`.

### Outbound `send(request)`

`request` contains `{ target, body, replyToId?, attachmentIds?, attachmentPaths? }`.
Return `{ status = "sent" | "queued" | "partial" | "unknown" | "failed", ids = json.array({ ... }), error = "" }`.

> Use `"partial"` or `"unknown"` whenever delivery outcome is ambiguous (for example, a transport timeout after writing a request or partial multi-chunk failure) so callers never blindly duplicate messages.

### Minimal Channel Skeleton (`index.lua`)

```lua
local task = require("bazaar.task")
local timers = require("bazaar.timers")
local http = require("bazaar.http")
local json = require("bazaar.json")
local secrets = require("bazaar.secrets")

local stopping = false
local token = ""

local function connect(_ctx, config, emit)
  token = secrets.get("token") or (config and config.token) or ""
  assert(token ~= "", "token is required")
  secrets.register(token)
  stopping = false

  emit({
    type = "connected",
    identity = { id = "bot-1", name = "Example Bot", username = "example_bot" },
  })

  task.fork(function()
    while not stopping do
      -- Long-poll or read WebSocket frames and emit({ type = "message", ... })
      timers.sleep(1000)
    end
  end)
end

local function send(req)
  local res = http.request({
    url = "https://api.example.com/messages",
    method = "POST",
    headers = {
      ["Authorization"] = "Bearer " .. token,
      ["Content-Type"] = "application/json",
    },
    body = json.encode({ target = req.target, text = req.body }),
  })
  if not res.ok then
    return { status = "failed", error = "HTTP " .. tostring(res.status) }
  end
  return { status = "sent", ids = json.array({ "m-1" }) }
end

local function disconnect()
  stopping = true
end

return {
  connect = connect,
  send = send,
  disconnect = disconnect,
}
```

---

## 4. Building a Harness Plugin (`kind: "harness"`)

A harness plugin bridges an AI agent CLI or runtime (e.g., Codex, Claude Code, Antigravity) into Bazaar Compute's session orchestrator. The host injects `bcc` session environment variables (`BCN_IPC_ENDPOINT`, `BCN_SESSION_TOKEN`, `PATH`) into `openSession(..., input, emit)` via `input.env` — pass `input.env` through to your spawned CLI process.

### Capabilities ↔ Required Exports

| Always Required | Capability | Additional Export |
| --- | --- | --- |
| `openSession(ctx, config, input, emit)` | `inspect` | `inspect(ctx, config)` |
| `startTurn(sessionId, input)` | `steer` | `steerTurn(sessionId, turnId, inputText)` |
| `cancelTurn(sessionId, turnId)` | `approval` | `respondApproval(sessionId, requestId, decision)` |
| `closeSession(sessionId)` | `background_check` | `hasBackgroundJob(sessionId)` |
| | `quota` | `readQuota(ctx, config)` |

### Lifecycle & Event Contract

1. **`openSession(ctx, config, input, emit)`**:
   - `input`: `{ sessionId, resumeSessionId?, workspace, instructions, sandboxPolicy ("workspace-write" | "danger-full-access"), env, startupTimeoutMs?, shutdownTimeoutMs? }`.
   - Spawn your CLI via `bazaar.process.spawn({ command = "<bare-name>", args = ..., cwd = input.workspace, env = env })`.
   - Emit `{ type = "session_started", sessionId = ..., providerThreadId = ..., model = ... }` and return `{ sessionId = ..., providerThreadId = ..., model = ... }`.
2. **`startTurn(sessionId, input)`**:
   - `input`: `{ turnId, inputText, attachments?, attachmentDetails? }`.
   - Stream unified harness events via `emit`:
     - `turn_started`, `model_updated`, `content_delta`, `thought_delta`, `tool_started`, `tool_completed`, `tool_failed`, `usage_updated`, `approval_requested`, `session_expired`, and terminal `turn_completed` / `turn_failed` / `turn_cancelled`.
   - Block (cooperatively via `bazaar.task.wait`) until the turn reaches a terminal state.
3. **`respondApproval(sessionId, requestId, decision)`**:
   - Triggered when the plugin emits `{ type = "approval_requested", sessionId, turnId, requestId, title, description, action, allowedScopes = json.array({ "once", "session", "always" }), details }`.
   - `decision` is `"approve:once"`, `"approve:session"`, `"approve:always"`, or `"deny"` (optionally `"deny:<reason>"`).
4. **`inspect(ctx, config)`**:
   - Return `{ available = true/false, version = "...", models = json.array({ { id = "...", name = "...", efforts = json.array(), default = true } }), skills = json.array(), mcpServers = json.array(), error = "" }`.
5. **`readQuota(ctx, config)`**:
   - Return `nil` when unavailable (e.g., API-key mode) or `{ observedAtMs = time.nowMs(), windows = json.array({ { key = "...", label = "...", remainingPercent = 82.5, durationSeconds = 18000, resetsAtMs = ... } }) }`.
6. **Clean shutdown (`closeSession`)**:
   - Always close stdin first, escalate to `SIGTERM`, then `kill()` within the shutdown budget so no orphaned CLI or child processes survive `bcn run` exit.

---

## 5. Building a Bridge Plugin (`kind: "bridge"`)

A bridge plugin synchronizes node state, events, and remote control commands with an external server or observability sink.

- **Required exports**: `start(ctx, config)` and `stop()`.
- Declare required host RPC scopes in `permissions.host_api` (e.g., `["node.info", "agents.*", "events.*", "reviews.*", "plugins.*"]`) and call them via `require("bazaar.api").call(method, params)`.
- Never block inside `start()`: initialize state and spawn background sync/report loops using `bazaar.task.fork` and `bazaar.timers`.

---

## 6. Embedding BCN as a Go SDK (`package bcn`)

Rather than configuring infrastructure plugins via `bootstrap.toml`, services that need custom configuration backends, external or multi-tenant databases, compile-time embedded plugins, or custom Go-backed Lua modules embed the root Go package `github.com/yuchanns/bazaar-compute-node`:

- **Zero bundled SQL drivers in core**: supply any `*sql.DB` pool and `bcn.Dialect` (built-in zero-driver `SQLiteDialect`, `PostgresDialect`, `MySQLDialect`, `NoMigrate(d)`, or a custom `Dialect` / `TextSearchDialect`) via `bcn.WithDBSource`.
- **Multi-tenant routing**: channels may attach arbitrary routing metadata to `emit({ type = "message", ..., meta = { tenant = "acme" } })`. BCN propagates `RouteMeta` across conversation storage, SpaceNet actors, `bcc` IPC sessions, and outbound `send(req)` (`req.meta`), allowing `DBSource.DB(ctx)` to route per tenant via `bcn.RouteMetaFromContext(ctx)` and `bcn.DBScopeFromContext(ctx)` (returning `bcn.ErrRouteRequired` when no route is bound).
- **Pluggable plugin sources (`bcn.WithPluginSource`)**: supply any `PluginSource` resolving plugin specs by ID—use `bcn.MemoryPluginSource(specs...)` for pure in-memory Lua plugins with zero `plugin.toml` or filesystem dependency, `bcn.FSPluginSource(embedFS)` for `//go:embed` / `os.DirFS` trees, `bcn.CombinePluginSources(...)` to layer sources, or your own custom implementation. When omitted, the SDK defaults to an empty in-memory source (never reading `~/.bcn/plugins/` from disk).
- **Optional unified permission policy (`bcn.WithAccessChecker`)**: by default, embedded SDK plugins have no mandatory install-approval or `[permissions]` boilerplate. Provide a `bcn.AccessChecker` function to enforce custom startup, module import, network, private IP, exec, fs read, HostAPI, webhook, or env rules (the standalone `bcn` CLI injects its strict `receipts.json` + manifest checker).
- **Custom host Lua modules (`bcn.WithHostModule`)**: expose Go functions to Lua plugins via `require("<module>")` (non-`bazaar.*` namespace), supporting both synchronous (`Sync`) and coroutine-suspending asynchronous (`Async`) bindings, governed uniformly by `WithAccessChecker` (`AccessModule`) or callback logic using `PluginInfo`.

---

## 7. Publishing & Verification

### Packaging `plugin.zip`

Package only runtime files at the archive root (exclude `tests/`, `docs/`, `.github/`, `README.md`, and dot-files):

```sh
zip -r plugin.zip plugin.toml index.lua LICENSE
shasum -a 256 plugin.zip > SHA256SUMS.txt
```

### Local Validation with `bcn`

```sh
# 1. Static manifest, archive, bytecode, require(), and export validation (executes zero plugin code)
bcn plugin inspect --dry-run ./plugin.zip

# 2. Install into an isolated test home using the printed Approval Hash
bcn --home /tmp/bcn-dev plugin install ./plugin.zip --approve-hash <64-hex-hash>

# 3. Verify plugin registration
bcn --home /tmp/bcn-dev plugin list
```

### GitHub Release Checklist

Before tagging a release:
1. Repository has GitHub topic **`bazaar-compute-plugin`** and is not archived.
2. `plugin.toml` `version` matches the git tag without the leading `v` (e.g., tag `v0.1.0` ↔ `version = "0.1.0"`).
3. `bcn plugin inspect --dry-run ./plugin.zip` exits `0` with expected exports and minimal permissions.
4. No secret tokens are hard-coded; all credential config fields declare `write_only = true` and register dynamically loaded secrets via `bazaar.secrets.register`.
5. No test files, `.git/`, or wrapper directories exist inside `plugin.zip`.
6. GitHub Release uploads `plugin.zip` (and `SHA256SUMS.txt`).
7. End-to-end tests verify the plugin inside a real `bcn` binary on Linux, macOS, and Windows.
