# Bazaar Compute 插件开发指南（面向 Agent 与开发者）

[← 返回 README](../README.md) · [English](plugin-development.md) · [插件架构规范](plugin-architecture.md)

本指南按**自包含、无歧义的契约文档**编写，既方便开发者查阅，也适合直接交给 AI 编程助手（Claude Code、Codex、Antigravity、Cursor 等）按步骤完成 Bazaar Compute Node（`bcn`）插件的脚手架搭建、测试、打包、校验与发布。

---

## 1. 分发与打包契约

Bazaar Compute 支持直接通过 GitHub Topic **`bazaar-compute-plugin`**（`bcn plugin search`）发现插件，或通过 `owner/repo`、归档 URL 与本地 `plugin.zip` 路径显式安装（`bcn plugin install`）。所有插件包在执行任何插件代码之前都会经过严格的静态校验。

| 约束项 | `internal/plugin/` 实际校验规则 |
| --- | --- |
| **GitHub Topic** | 为未归档的公开仓库添加 Topic `bazaar-compute-plugin`，即可出现在 `bcn plugin search` 发现列表中。 |
| **Release 附件** | 在 GitHub Release 中上传文件名严格为 **`plugin.zip`** 的附件（建议同时附带 `SHA256SUMS.txt`）。 |
| **压缩包配额** | 压缩包 ≤ **16 MiB**、文件条目 ≤ **256**、单文件 ≤ **4 MiB**、解压总大小 ≤ **16 MiB**。 |
| **压缩包结构** | `plugin.toml` 必须位于 `plugin.zip` **根目录**（不要再套一层外层目录）；拒绝软链接、`..` 路径穿越、反斜杠、控制字符及大小写冲突路径。 |
| **版本一致** | Release 标签必须与 `plugin.toml` 的 `version` 一致（例如 tag `v1.0.0` ↔ `version = "1.0.0"`，严格语义化版本）。 |
| **严格清单解析** | `plugin.toml` 严格解码，拒绝未定义字段。 |
| **静态编译校验** | 安装前使用 Lua 5.5（`moelua`）静态编译包内全部 `.lua` 文件；拒绝预编译二进制字节码（`\x1bLua`）、包外 `require()` 路径、未知 `bazaar.*` 模块及缺失必需导出函数，全过程不执行插件代码。 |
| **完整性与来源绑定** | 宿主持久化压缩包 SHA-256 摘要，并将插件 `id` 绑定到原始来源；升级不可更改 `kind`，若新增权限则会以 `pending_approval` 状态暂存，等待人工批准。 |

### 通用 `plugin.toml` 头部字段

```toml
id = "channel-example"
name = "Example Channel"
description = "一句话说明该插件接入的平台或能力。"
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
description = "API 凭据（自动作为脱敏密钥管理）"
write_only = true
```

字段约束说明：
- `id`：匹配 `^[a-z0-9][a-z0-9-]{1,62}$`（2–63 位小写字母、数字或连字符）。
- `kind`：Node（`bcn`）支持 `"channel"`、`"harness"`、`"bridge"`。
- `version` / `min_host_version`：严格 SemVer（`MAJOR.MINOR.PATCH[-prerelease][+build]`）。
- `api_version`：当前为 `1`。
- `main`：所有 Lua 插件必填，为 `plugin.zip` 内的相对 `.lua` 路径（通常为 `"index.lua"`）。
- `config_schema`：支持的配置模式子集（`type = "object"`、`additional_properties`、`required`，以及属性级 `type`、`title`、`description`、`default`、`enum`、`write_only`、`x_inspect`）。
  - 标记 `write_only = true` 的配置字段会由宿主作为密钥管理：通过 `bazaar.secrets.get("<key>")` 读取，并在日志、错误与审计事件中自动脱敏。
  - `x_inspect` 用于为运行时配置界面标注动态发现字段（如 `"models"`、`"efforts"`）。
- `collections`：可选的文档集合声明（名称匹配 `^[a-z][a-z0-9_]{0,62}$`）及其索引字段类型（`string` | `number` | `boolean`），供 `bazaar.collections` 查询使用。
- 建议在压缩包根目录附带 `LICENSE` 文件。

---

## 2. 沙箱运行时与宿主模块（`moelua` Lua 5.5）

插件运行在纯 Go [`moelua`](https://github.com/yuchanns/moelua) 提供的独立 Lua 5.5.1 虚拟机中，并作为原生 Actor 调度在 [`spacenet`](https://github.com/yuchanns/spacenet) 工作线程池之上。

### 沙箱边界保证

- 仅暴露安全标准库（移除 `load` / `loadfile` / `dofile` 的 `base`，以及 `table`、`string`、`math`、`utf8`、`coroutine`）与沙箱化 `require()`。
- **禁止 `os`、`io`、`debug`、`package.loadlib` 及动态字节码加载。**
- `require("./helper")` 或 `require("sub.mod")` 严格限制在 `plugin.zip` 内部解析（`helper.lua`、`sub/mod.lua` 或 `sub/mod/init.lua`）。
- 宿主能力统一通过 `require("bazaar.<module>")` 按需加载；未获批权限对应的模块不会注册到插件虚拟机。
- 入口文件必须返回导出表，并包含当前 `kind` 及所声明 `capabilities` 对应的全部必需导出函数。

### 内置与权限门控的 `bazaar.*` 模块

| 模块 | 所需权限 | 主要接口 |
| --- | --- | --- |
| `bazaar.task` | 默认可用 | 协作式协程并发：`fork(fn)`、`wait(token, timeoutMs?)`、`wakeup(token, val?)`、`interrupt(token, err)`、`multi_wait(token, timeoutMs?)`、`multi_wakeup(token, val?)`、`channel(cap?)`（`send`/`try_send`/`recv`/`close`/`closed`）、`sleep(ms)`。 |
| `bazaar.timers` | 默认可用 | 共享分层时间轮：`nowMs()`、`maxDelayMs`、`sleep(ms)`、`create(ms)`（返回支持 `:wait()`、`:cancel()` 与 `<close>` 的定时器句柄，单实例上限 1024 个活跃定时器）。 |
| `bazaar.json` | 默认可用 | `encode(val)`、`decode(str)`、`array(tbl?)`（将空表或顺序表显式标记为 JSON 数组 `[]`）、`null` 哨兵值。 |
| `bazaar.url` | 默认可用 | `parse(rawUrl)`、`encodeQuery(tbl)`、`encodeComponent(str)`、`decodeComponent(str)`。 |
| `bazaar.time` | 默认可用 | `nowMs()`（UTC 毫秒时间戳）、`isoNow()`（RFC 3339 UTC 时间字符串）。 |
| `bazaar.log` | 默认可用 | 带自动密钥脱敏的结构化宿主日志：`debug(msg, fields?)`、`info(msg, fields?)`、`warn(msg, fields?)`、`error(msg, fields?)`。 |
| `bazaar.secrets` | 默认可用 | `get(name)` 读取已配置的 `write_only` 密钥；`register(val)` 将运行期动态获取的令牌（长度 ≥ 4）注册到脱敏器。 |
| `bazaar.crypto` | 默认可用 | 二进制安全的加密原语：`sha256`、`hmacSha1`、`hmacSha256`、`aesGcmEncrypt`、`aesGcmDecrypt`、`aesCbcEncrypt`、`aesCbcDecrypt`、`base64Encode`、`base64Decode`、`hexEncode`、`hexDecode`、`randomBytes`。 |
| `bazaar.compress` | 默认可用 | `gzipCompress`、`gzipDecompress`、`zlibCompress`、`zlibDecompress`（解压上限 16 MiB）。 |
| `bazaar.kv` | 默认可用 | 插件实例级持久化键值存储：`get(key)`、`set(key, value, { ttlMs? })`、`delete(key)`、`list(prefix?, limit?)`。 |
| `bazaar.collections` | 需在 `manifest.collections` 中声明 | 方言无关文档集合存储（SQLite / Postgres / MySQL）：`put(col, id, doc)`、`get(col, id)`、`delete(col, id)`、`query(col, { where?, orderBy?, desc?, limit?, cursor? })`、`count(col, { where? })`。所有 `where` 和 `orderBy` 字段必须预先在清单中声明索引。 |
| `bazaar.http` | `permissions.network` | 受网络策略保护的 HTTP 客户端：`request({ url, method?, headers?, body?, timeoutMs?, maxResponseBytes?, followRedirects? })` → `{ status, ok, headers, body }`。默认响应上限 8 MiB（硬上限 16 MiB），每次重定向都会重新校验白名单与 SSRF 策略。 |
| `bazaar.ws` | `permissions.network` | 受策略保护的 RFC 6455 WebSocket 客户端：`connect(url, { headers?, timeoutMs?, pingIntervalMs? })` → 支持 `:recv(timeoutMs?)`、`:send(data, isBinary?)`、`:close(code?, reason?)`、`:closed()` 与 `<close>`。 |
| `bazaar.attachments` | `permissions.attachments = true` | 不暴露宿主磁盘路径的不透明附件传输：`download({ url, headers?, filename?, contentType?, timeoutMs? })` → `{ attachmentId, filename, contentType, size, sha256 }`；`upload({ attachmentId, url, method?, headers?, fieldName?, fields?, filename?, contentType?, timeoutMs? })`；`stat(attachmentId)`。默认上限 64 MiB。 |
| `bazaar.process` | `permissions.exec` | 仅允许白名单裸命令名的子进程接口（无 shell 拼接）：`exec({ command, args?, cwd?, env?, stdin?, timeoutMs?, maxOutputBytes? })` → `{ code, signal, stdout, stderr, timedOut }`；`spawn(...)` → 支持 `:readLine`、`:readStderrLine`、`:writeStdin`、`:closeStdin`、`:signal`、`:kill`、`:wait`、`:hasDetachedChildren` 与 `<close>`。 |
| `bazaar.fs` | `permissions.fs_read` | 仅限已批准根目录（及智能体工作区）内的只读文件访问：`readFile(path)`、`readFileTail(path, maxBytes)`、`readDir(path)`、`stat(path)`、`lstat(path)`（单次读取上限 8 MiB）。 |
| `bazaar.api` | `permissions.host_api` | 供桥接插件调用宿主控制 RPC：`call(method, params?)`，`method` 必须匹配 `permissions.host_api` 中已批准的作用域模式。 |

### 各类型插件权限边界矩阵

清单校验器会拒绝超出插件领域边界的权限声明：

| 插件类型 | `network` / `private_hosts` | `attachments` | `webhook` | `exec` | `fs_read` | `host_api` |
| --- | :---: | :---: | :---: | :---: | :---: | :---: |
| `channel` | 允许 | 允许 | 允许 | 禁止 | 禁止 | 禁止 |
| `harness` | 允许 | 禁止 | 禁止 | 允许 | 允许 | 禁止 |
| `bridge` | 允许 | 禁止 | 禁止 | 禁止 | 禁止 | 允许 |

> **网络白名单规则（`permissions.network`）**：支持精确域名（如 `api.telegram.org`）或单级泛域名（如 `*.feishu.cn`）。默认拦截回环、内网与链路本地地址以防范 DNS 重绑定与 SSRF，除非通过 `permissions.private_hosts` 或本地 `receipts.json` 覆盖显式放行。

---

## 3. 开发渠道插件（`kind: "channel"`）

渠道插件将外部聊天平台（如 Telegram、飞书/Lark、Slack、Discord 等）接入 Bazaar Compute 的会话存储与智能体编排器。渠道插件保持领域中立，不直接感知或依赖任何具体 AI 运行时。

### 能力声明 ↔ 必需导出函数

| 始终必需 | 可选能力（`capabilities`） | 额外导出函数 |
| --- | --- | --- |
| `connect(ctx, config, emit)` | `typing` | `setTyping(target, active, meta?)` |
| `send(request)` | `interactive_prompt` | `promptInteraction(prompt)`，可选 `cancelInteraction(promptId, reason)` |
| `disconnect()` | `dm_resolve` | `resolveDM(query, contact?)` |
| | `conversation_key` | `conversationKey(target)` |
| | `webhook` | `handleWebhook(req)` |

### 入站事件（`emit(event)`）

在 `connect(ctx, config, emit)` 中先验证凭据、发送 `{ type = "connected", identity = { id, name, username? } }`，再通过 `bazaar.task.fork` 启动后台消息接收循环。

支持的事件类型：
- `connected`：`{ type = "connected", identity = { id = "...", name = "...", username = "..." } }`
- `message`：
  ```lua
  emit({
    type = "message",
    target = "group:12345",                 -- 平台投递目标
    conversationKey = "example:bot1:12345", -- 稳定的规范会话键
    parentConversationKey = "",             -- 可选：话题/子线程所属父群键
    parentTarget = "",                      -- 可选：父群投递目标
    parentDisplayName = "",                 -- 可选：父群名称
    kind = "group",                         -- "dm" | "group" | "thread"
    displayName = "研发群",
    providerMsgId = "msg-99",
    senderId = "u-1",
    senderHandle = "alice",
    senderName = "Alice",
    senderType = "human",                   -- "human" | "agent" | "unknown"
    body = "你好！",
    replyToId = "",
    editOfId = "",
    editVersion = 0,
    mentionsAgent = true,
    silent = false,                         -- 历史消息或引用回填设为 true
    timestampMs = time.nowMs(),
    attachments = json.array(),             -- 来自 bazaar.attachments.download
  })
  ```
- `interaction_response`：`{ type = "interaction_response", promptId, actionId, responderId, target }` —— 用户响应 `promptInteraction` 展示的审批卡片时触发；插件侧也必须按失败关闭原则校验 `responderId == prompt.allowedActorId`。
- `disconnected` / `error`：`{ type = "disconnected" | "error", error = "..." }`。

### 出站发送（`send(request)`）

`request` 包含 `{ target, body, replyToId?, attachmentIds?, attachmentPaths? }`。
返回 `{ status = "sent" | "queued" | "partial" | "unknown" | "failed", ids = json.array({ ... }), error = "" }`。

> 当投递结果不确定（如请求发出后超时或分片消息部分成功）时，务必返回 `"partial"` 或 `"unknown"`，避免调用方盲目重复发送。

### 最小渠道插件骨架（`index.lua`）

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
      -- 长轮询或读取 WebSocket 消息并调用 emit({ type = "message", ... })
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

## 4. 开发运行时插件（`kind: "harness"`）

运行时插件将 AI Agent CLI 或本地执行器（如 Codex、Claude Code、Antigravity）接入 Bazaar Compute 的会话编排器。宿主会通过 `openSession(..., input, emit)` 的 `input.env` 注入 `bcc` 会话环境变量（`BCN_IPC_ENDPOINT`、`BCN_SESSION_TOKEN`、`PATH`），插件需将其透传给启动的子进程。

### 能力声明 ↔ 必需导出函数

| 始终必需 | 可选能力（`capabilities`） | 额外导出函数 |
| --- | --- | --- |
| `openSession(ctx, config, input, emit)` | `inspect` | `inspect(ctx, config)` |
| `startTurn(sessionId, input)` | `steer` | `steerTurn(sessionId, turnId, inputText)` |
| `cancelTurn(sessionId, turnId)` | `approval` | `respondApproval(sessionId, requestId, decision)` |
| `closeSession(sessionId)` | `background_check` | `hasBackgroundJob(sessionId)` |
| | `quota` | `readQuota(ctx, config)` |

### 生命周期与事件契约

1. **`openSession(ctx, config, input, emit)`**：
   - `input`：`{ sessionId, resumeSessionId?, workspace, instructions, sandboxPolicy ("workspace-write" | "danger-full-access"), env, startupTimeoutMs?, shutdownTimeoutMs? }`。
   - 使用 `bazaar.process.spawn({ command = "<裸命令名>", args = ..., cwd = input.workspace, env = env })` 启动 CLI。
   - 发出 `{ type = "session_started", sessionId = ..., providerThreadId = ..., model = ... }` 并返回 `{ sessionId = ..., providerThreadId = ..., model = ... }`。
2. **`startTurn(sessionId, input)`**：
   - `input`：`{ turnId, inputText, attachments?, attachmentDetails? }`。
   - 通过 `emit` 流式上报统一事件：`turn_started`、`model_updated`、`content_delta`、`thought_delta`、`tool_started`、`tool_completed`、`tool_failed`、`usage_updated`、`approval_requested`、`session_expired`，以及终态事件 `turn_completed` / `turn_failed` / `turn_cancelled`。
   - 通过 `bazaar.task.wait` 协作式等待直至轮次结束。
3. **`respondApproval(sessionId, requestId, decision)`**：
   - 当插件发出 `{ type = "approval_requested", sessionId, turnId, requestId, title, description, action, allowedScopes = json.array({ "once", "session", "always" }), details }` 后，由宿主在用户决策后回调。
   - `decision` 为 `"approve:once"`、`"approve:session"`、`"approve:always"` 或 `"deny"`（可附带 `"deny:<原因>"`）。
4. **`inspect(ctx, config)`**：
   - 返回 `{ available = true/false, version = "...", models = json.array({ { id = "...", name = "...", efforts = json.array(), default = true } }), skills = json.array(), mcpServers = json.array(), error = "" }`。
5. **`readQuota(ctx, config)`**：
   - 不可用时（例如 API Key 模式）返回 `nil`；否则返回 `{ observedAtMs = time.nowMs(), windows = json.array({ { key = "...", label = "...", remainingPercent = 82.5, durationSeconds = 18000, resetsAtMs = ... } }) }`。
6. **优雅关闭（`closeSession`）**：
   - 在关闭预算内按 `closeStdin()` → `SIGTERM` → `kill()` 逐级回收子进程，确保 `bcn run` 退出后无残留进程。

---

## 5. 开发桥接插件（`kind: "bridge"`）

桥接插件用于将节点状态、审计事件与远程控制命令同步到外部服务端或可观测平台。

- **必需导出**：`start(ctx, config)` 与 `stop()`。
- 在 `permissions.host_api` 中声明所需宿主 RPC 作用域（如 `["node.info", "agents.*", "events.*", "reviews.*", "plugins.*"]`），并通过 `require("bazaar.api").call(method, params)` 调用。
- 不要在 `start()` 中阻塞：初始化状态后通过 `bazaar.task.fork` 与 `bazaar.timers` 运行后台上报和同步循环。

---

## 6. 作为 Go SDK 嵌入宿主服务（`package bcn`）

需要自定义配置中心、外部/多租户数据库、编译期嵌入插件或自定义 Go 宿主模块的服务，可直接引入根模块 `github.com/yuchanns/bazaar-compute-node`（不再通过 `bootstrap.toml` 加载基础设施插件）：

- **核心零 SQL 驱动绑定**：通过 `bcn.WithDBSource` 注入任意 `*sql.DB` 连接池与 `bcn.Dialect`（内置零驱动 `SQLiteDialect`、`PostgresDialect`、`MySQLDialect`、`NoMigrate(d)`，或自定义 `Dialect` / `TextSearchDialect`）。
- **多租户路由透传**：渠道插件可在 `emit({ type = "message", ..., meta = { tenant = "acme" } })` 中附带路由元数据，BCN 会沿会话存储、SpaceNet Actor、`bcc` IPC 会话到出站 `send(req)`（`req.meta`）全链路透传；`DBSource.DB(ctx)` 可通过 `bcn.RouteMetaFromContext(ctx)` 与 `bcn.DBScopeFromContext(ctx)` 按租户动态选库（无路由时返回 `bcn.ErrRouteRequired`）。
- **可插拔插件源（`bcn.WithPluginSource`）**：传入任意 `PluginSource` 实现按插件 ID 提供 Lua 代码与元数据——开箱提供 `bcn.MemoryPluginSource(specs...)`（纯内存零 `plugin.toml`/零磁盘）、`bcn.FSPluginSource(embedFS)`（支持 `//go:embed`、`os.DirFS` 等任意 `io/fs.FS`）与 `bcn.CombinePluginSources(...)`，也可自定义加载器；省略时默认空内存源，绝不隐式读取 `~/.bcn/plugins/`。
- **可选统一权限检查器（`bcn.WithAccessChecker`）**：SDK 模式下默认不强加安装审批与 `[permissions]` 样板；需要精细鉴权时注入一个 `bcn.AccessChecker` 函数即可统一管控启动、模块导入、网络域名、私网 IP、子进程、文件读取、HostAPI、Webhook 与环境变量（独立 `bcn` CLI 会显式注入基于 `receipts.json` 与清单的严格检查器）。
- **自定义 Go 宿主 Lua 模块（`bcn.WithHostModule`）**：向 Lua 插件通过 `require("<module>")` 暴露 Go 函数（禁止占用保留命名空间 `bazaar.*`），支持同步（`Sync`）与协程挂起异步（`Async`）绑定；访问控制统一通过 `WithAccessChecker`（`AccessModule`）或在回调内根据 `PluginInfo` 判断。

---

## 7. 打包、校验与发布

### 打包 `plugin.zip`

仅将运行时必需文件打包在压缩包根目录（排除 `tests/`、`docs/`、`.github/`、`README.md` 及点前缀文件）：

```sh
zip -r plugin.zip plugin.toml index.lua LICENSE
shasum -a 256 plugin.zip > SHA256SUMS.txt
```

### 使用 `bcn` 本地校验

```sh
# 1. 静态校验清单、压缩包、字节码、require() 与导出函数（不执行任何插件代码）
bcn plugin inspect --dry-run ./plugin.zip

# 2. 使用输出的 Approval Hash 安装到隔离测试目录
bcn --home /tmp/bcn-dev plugin install ./plugin.zip --approve-hash <64-hex-hash>

# 3. 确认插件已注册并启用
bcn --home /tmp/bcn-dev plugin list
```

### GitHub Release 发布检查清单

打标签发布前请逐项确认：
1. 仓库已添加 GitHub Topic **`bazaar-compute-plugin`** 且未归档。
2. `plugin.toml` 的 `version` 与 Git 标签去掉前缀 `v` 后完全一致（例如 `v0.1.0` ↔ `version = "0.1.0"`）。
3. `bcn plugin inspect --dry-run ./plugin.zip` 返回 `0`，导出函数与最小权限集合符合预期。
4. 代码中无硬编码密钥；敏感配置均标注 `write_only = true`，动态令牌通过 `bazaar.secrets.register` 注册脱敏。
5. `plugin.zip` 内不含测试文件、`.git/` 或外层包裹目录。
6. GitHub Release 上传 `plugin.zip`（及 `SHA256SUMS.txt`）。
7. 端到端测试在真实 `bcn` 二进制下覆盖 Linux、macOS 与 Windows。
