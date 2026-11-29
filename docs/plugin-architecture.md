# Bazaar Compute Plugin Architecture Specification

[← Back to README](../README.md) · [Plugin Development Guide](plugin-development.md) ([中文](plugin-development.zh-CN.md))

This document specifies the internal architecture of Bazaar Compute 0.4's plugin system (`internal/plugin/`, `internal/node/`): its runtime execution model, package integrity & permission state machine, sandbox boundaries, network and secret isolation, dialect-agnostic storage, and domain adapter contracts.

---

## 1. Design Principles

1. **Single static Go binary, zero external runtime dependencies.** The host binary (`bcn`) embeds the pure-Go [`moelua`](https://github.com/yuchanns/moelua) Lua 5.5.1 VM and the [`spacenet`](https://github.com/yuchanns/spacenet) actor runtime. Installing a plugin requires no Python, Node.js, or native shared libraries.
2. **Zero plugin-to-plugin coupling.** Channels, harnesses, bridges, config sources, and database resolvers communicate strictly with the Go host through typed contracts — never directly with one another.
3. **Fail-closed security before execution.** Every `plugin.zip` is staged, parsed, statically compiled, checked for forbidden `require()` targets and missing exports, and matched against explicit user-approved permissions (`approval_hash`) before a single line of plugin Lua executes.
4. **Decentralized distribution.** Plugins are discovered directly from GitHub (`topic:bazaar-compute-plugin`) or installed by `owner/repo`, URL, or local archive without a centralized gatekeeper.
5. **High-density, low-GC multi-VM execution.** Resident plugin VMs clone from a pre-compiled `moelua.Template` noscan Arena snapshot and share SpaceNet's bounded worker pool and BCN's shared hierarchical `TimerWheel`.

---

## 2. Runtime Execution Model (SpaceNet + MoeLua 5.5)

```mermaid
flowchart TB
    subgraph GoHost["Go Host (bcn)"]
        Store["PackageStore (receipts.json, SHA-256, ApprovalHash)"]
        Orch["Orchestrator & Agent Actors (SpaceNet snlua kernel)"]
        Wheel["Shared Hierarchical TimerWheel (10ms tick)"]
        Guard["NetworkGuard + Redactor + Opaque AttachmentStore"]
    end

    subgraph SpaceNetPool["SpaceNet Bounded Worker Pool"]
        Svc1["bcn_plugin Actor: channel-*"]
        Svc2["bcn_plugin Actor: harness-*"]
        Svc3["bcn_plugin Actor: bridge-*"]
    end

    Store -->|Verified CompiledModule| Svc1
    Store -->|Verified CompiledModule| Svc2
    Store -->|Verified CompiledModule| Svc3
    Orch <-->|Typed Adapter Calls & Events| Svc1
    Orch <-->|Typed Adapter Calls & Events| Svc2
    Orch <-->|bazaar.api & Audit EventBus| Svc3
    Svc1 & Svc2 & Svc3 -->|Async ops| Guard
    Svc1 & Svc2 & Svc3 -->|Timers| Wheel
```

### Native `bcn_plugin` SpaceNet Service (`internal/plugin/spacenet.go`)

- `plugin.SpaceNetContrib()` statically registers a native Go `runtime.ServiceHandler` named `"bcn_plugin"` alongside SpaceNet's built-in services.
- Plugin VMs bypass `snlua` completely: **`skynet.core` is never exposed to plugin code**, while plugins still share the node's bounded SpaceNet worker pool, actor mailboxes, lifecycle monitor, and memory accounting.
- Every plugin VM is instantiated by cloning a process-wide `*moelua.Template` (`getPluginTemplate()`) that:
  - Loads only `moelua.LibSafe | moelua.LibPackageSafe` with `moelua.WithNoEnv()`.
  - Runs embedded `bootstrap.lua` to remove `load`, `loadfile`, and `dofile` and enable Lua 5.5 generational GC.
  - Pre-bakes stateless `bazaar.*` modules (`bazaar.json`, `bazaar.url`, `bazaar.time`, `bazaar.crypto`, `bazaar.compress`) into `package.loaded` inside the compacted Arena snapshot with zero `_G` pollution.
- Stateful and policy-gated modules (`bazaar.task`, `bazaar.timers`, `bazaar.log`, `bazaar.secrets`, `bazaar.kv`, `bazaar.collections`, `bazaar.http`, `bazaar.ws`, `bazaar.attachments`, `bazaar.process`, `bazaar.fs`, `bazaar.api`) are lazily preloaded via `package.preload` **only when permitted** by the plugin's approved permissions and overrides.

### Cooperative Concurrency (`internal/plugin/luatask/`)

- Each plugin instance runs a single-threaded cooperative Lua coroutine scheduler (`luatask.Loop`) driven on its SpaceNet actor mailbox.
- Blocking host I/O (HTTP, WebSocket, SQLite/Postgres/MySQL KV & collections, subprocess reads/waits, timer waits, attachment transfers, `bazaar.api.call`) yields the calling Lua coroutine, executes asynchronously in Go, and posts its completion callback back onto the actor mailbox.
- Long-running plugins (e.g., Telegram long polling, Lark WebSockets, Starlink reporting loops) spawn lightweight coroutines via `bazaar.task.fork(...)` without blocking incoming `send` / `disconnect` / `stop` calls on the same VM.

---

## 3. Package Integrity, Static Verification & Permission Approval

### Verification Pipeline (`internal/plugin/archive.go`, `manifest.go`, `verify.go`, `store.go`)

1. **TOCTOU-Safe Staging**: `PackageStore.Install` copies the candidate archive into `<home>/plugins/.staging/` before reading or hashing.
2. **Archive Hygiene (`ArchiveLimits`)**:
   - Enforces max compressed size (**16 MiB**), max entries (**256**), max single file size (**4 MiB**), and max total uncompressed size (**16 MiB**).
   - Rejects symlinks, `..` segments, leading slashes, backslashes, NUL/control characters, duplicate paths, and case-insensitive path collisions (cross-OS safety on macOS/Windows).
3. **Strict Manifest Decoding (`ParseManifest`)**:
   - Decodes root `plugin.toml` strictly and rejects unknown keys (`md.Undecoded()`).
   - Validates `id`, SemVer `version` & `min_host_version` against the running host version, `api_version == 1`, valid `kind` for `HostKind`, allowed `capabilities`, and per-kind permission boundaries.
4. **Zero-Execution Static Compilation (`CompileAndVerifyArchive`)**:
   - Rejects any `.lua` entry starting with `\x1bLua` (precompiled binary bytecode).
   - Compiles every `.lua` file in the archive with `moelua.Compile` under a bounded compile timeout (`10s`).
   - Lexically extracts all bare `require(...)` specifiers: allows only known `bazaar.*` built-in module names or modules resolved strictly inside the archive (`ResolveArchiveLuaModule`).
   - Verifies that every statically required export name for `(kind, capabilities)` appears in the compiled module's string constants.
   - At runtime startup (`VerifyRuntimeExports`), additionally checks that the table returned by `main` contains callable Lua functions for every required export.

### Permission Approval & Upgrade State Machine (`receipts.json`)

```mermaid
stateDiagram-v2
    [*] --> PendingApproval : Install without matching approval
    [*] --> Approved : Install with interactive confirm or --approve-hash
    PendingApproval --> Approved : bcn plugin approve (matching hash)
    Approved --> Approved : Update with equal or narrower permissions
    Approved --> StagedPending : Update expands permissions (PendingRelease)
    StagedPending --> Approved : bcn plugin approve (replaces active plugin.zip)
```

- **`approval_hash`**: Deterministic SHA-256 digest over the canonicalized `Permissions` structure. Non-TTY installs fail closed unless `--approve-hash <hash>` matches the archive's `approval_hash`.
- **Origin & Kind Binding**: `receipts.json` binds each plugin `id` to its normalized `source` and `kind`. Attempting to overwrite an installed plugin from a mismatched source (`ErrSourceMismatch`) or with a different `kind` (`ErrKindMismatch`) is rejected.
- **Startup Reconciliation**: Before loading any installed package, the host re-verifies the on-disk `plugin.zip` SHA-256 digest and permission hash against `receipts.json`.
- **Local Overrides (`receipts.json` `overrides`)**: Operators can explicitly grant local overrides (`execOverrides`, additional `network` hosts, or `privateHosts`) per installed plugin without modifying the signed/hashed `plugin.zip`.

---

## 4. Security Boundaries & Isolation Controls

### NetworkGuard & SSRF Defense (`internal/plugin/host/network.go`)

- Every `bazaar.http.request` and `bazaar.ws.connect` call passes through `NetworkGuard`:
  - Restricts schemes to `http`/`https` (HTTP) and `ws`/`wss` (WebSocket).
  - Matches destination hostnames strictly against approved `permissions.network` + `overrides.network` (exact host or single-label wildcard `*.example.com`).
  - Resolves DNS at dial time and blocks loopback, RFC 1918 private networks, CGNAT, link-local (`169.254.0.0/16`, `fe80::/10`), and multicast IP ranges unless explicitly listed in `permissions.private_hosts` / `overrides.privateHosts`, preventing DNS rebinding.
  - Re-validates every HTTP redirect hop against the same host and IP policy and strips sensitive headers across cross-origin redirects.

### Secret Isolation & Redaction (`internal/plugin/host/stdlib.go`)

- Properties marked `write_only = true` in `[config_schema.properties.<key>]` are extracted into an instance-scoped secret table (`ExtractWriteOnlySecrets`) and pre-registered in a copy-on-write `Redactor`.
- Plugins can register dynamic credentials (e.g., refreshed OAuth/tenant tokens or `BCN_SESSION_TOKEN`) via `bazaar.secrets.register(val)`.
- The host scrubs all registered secret values (longest-first) across `bazaar.log` output, returned errors, channel/harness events, and adapter error strings.

### Subprocess & Read-Only Filesystem Confinement (`process.go`, `fs.go`)

- `permissions.exec` accepts **only bare executable names** (`^[A-Za-z0-9._+-]+$`) — no paths, arguments, or shell metacharacters. Spawning never invokes a shell.
- `bazaar.process` caps pipe buffering (256 KiB backpressure, 16 MiB line/exec cap), tracks OS process trees for clean staged shutdown and detached-child inspection (`hasDetachedChildren()`), and exposes explicit `closeStdin`/`signal`/`kill`/`wait`.
- `bazaar.fs` resolves symlinks safely (`lstat` / root containment checks) and confines reads exclusively to approved `permissions.fs_read` prefixes plus the agent's workspace directory (8 MiB per-read cap).

### Opaque Attachments (`attachments.go`)

- Channel plugins never read or write arbitrary host filesystem paths.
- Inbound media downloaded via `bazaar.attachments.download` is streamed directly through `NetworkGuard` into BCN's content-addressed attachment store (`64 MiB` default cap) and returned to Lua as an opaque `attachmentId` + `sha256`.
- Only after a conversation is approved does the Go orchestrator materialize attachments into `<workspace>/.bcn/attachments/<msg-id>/<att-id>/` for the agent harness.

---

## 5. Dialect-Agnostic Plugin Storage

BCN 0.4 supports SQLite (default), PostgreSQL, and MySQL via fixed host tables without allowing plugins to execute raw SQL:

- **`bazaar.kv`**: Key-value store partitioned by `(plugin_id, instance_id, key)` with optional `ttlMs` expiration and prefix listing.
- **`bazaar.collections`**: Document store partitioned by `(plugin_id, instance_id, collection, doc_id)`. Plugins declare collection names and typed `indexes` statically in `plugin.toml`; `query` and `count` reject any `where` or `orderBy` field not declared in the manifest index map, guaranteeing predictable indexed lookups across all SQL dialects.

---

## 6. Domain Adapter Contracts

```mermaid
sequenceDiagram
    participant User as External Chat
    participant Ch as Channel Plugin
    participant Orch as Go Orchestrator + SpaceNet Actor
    participant Har as Harness Plugin
    participant Br as Bridge Plugin

    User->>Ch: Inbound message
    Ch->>Orch: emit({type="message", ...})
    Orch->>Orch: ConversationStore.RecordInbound + Review check
    Orch->>Har: openSession / startTurn(input + bcc env)
    Har-->>Orch: emit({type="approval_requested", ...})
    Orch->>Ch: promptInteraction(prompt)
    User->>Ch: Click Approve / Deny
    Ch->>Orch: emit({type="interaction_response", ...})
    Orch->>Har: respondApproval(sessionId, reqId, "approve:once")
    Har-->>Orch: emit({type="turn_completed"})
    Orch-->>Br: EventBus buffers in-memory audit events (polled via bazaar.api)
```

| Plugin Kind | Go Adapter Package | Core Exports | Host Integration |
| --- | --- | --- | --- |
| `channel` | `internal/node/channel` | `connect`, `send`, `disconnect`, + optional capabilities | Streams `InboundEvent`s (including optional `meta` for multi-tenant routing) into `ConversationStore` and `Orchestrator`; sends outbound replies and generic `InteractionPrompt` cards. |
| `harness` | `internal/node/harness` | `openSession`, `startTurn`, `cancelTurn`, `closeSession`, + optional capabilities | Bound to per-conversation SpaceNet agent actors (`bcn_agent_actor.lua`); receives `bcc` IPC credentials via `input.env`; reports unified turn, tool, usage, approval, and quota events. |
| `bridge` | `internal/node/bridge` | `start`, `stop` | Runs node-wide with scoped `bazaar.api.call` access (`node.*`, `agents.*`, `events.*`, `reviews.*`, `plugins.*`) backed by `EventBus` and orchestrator control methods. |

> Custom configuration sources, external/multi-tenant databases, pluggable plugin loaders (in-memory, `//go:embed` `fs.FS`, or custom backends, optionally implementing `PluginAccessChecker` and `PluginUpdateChecker`), and custom Go-backed Lua modules are integrated in Go via the root `package bcn` SDK (`WithConfigSource`, `WithDBSource`, `WithPluginSource`, `WithHostModule`), keeping the core runtime free of bundled SQL drivers, ORM dependencies, and hardcoded disk plugin assumptions.
>
> Server-host plugin kinds (`theme`, `auth`, `extension`, `relay`) share the same manifest schema, archive verifier, and permission model (`HostKind = "server"`).
