# 0.4 架构：基于 SpaceNet 的服务划分与通信

## 状态

- 模式：Plan
- 基线：`main` 的 `7af498d1`（`v0.3.0rc35`），工作分支 `0.4`
- 范围：本文件只定架构，即功能拆成哪些 SpaceNet 服务、每个服务的职责与状态、服务之间如何通信。
  各模块的逐行翻译另写任务计划。

## 目标

0.4 用 Go + SpaceNet + MoeLua 重写 0.3，运行行为以 0.3 代码为准。

0.3 跑在 asyncio 单线程事件循环上：没有数据竞争，`asyncio.Lock` 只用来保证同一会话内跨 `await`
的一串操作不被插入。0.4 沿用这个模型：有状态的协调逻辑放进 SpaceNet 的 Lua 服务，每个服务一个
虚拟机、单线程、协程协作式调度；服务之间只通过 SpaceNet 消息通信。Go 承担阻塞 I/O 和需要并行的
工作，以原生服务（`runtime.ServiceHandler`）的形式提供给 Lua 服务调用。

## 进程与模块

- 根模块 `github.com/yuchanns/bazaar-compute-node` 是可嵌入的 SDK（`package bcn`）：创建一个
  SpaceNet 节点，以 `spacenet.WithContrib` 静态组装下文所有服务，提供启动与停止。
- `cmd/bcn` 是独立 Go 模块：命令行、系统服务安装、自升级、日志滚动、SQLite 驱动。
- `cmd/bcn-migrate` 是独立 Go 模块：0.3 `config.toml` 到 0.4 配置的转换。
- 三个模块用 `go.work` 串联。
- 一个 bcn 进程只有一个 SpaceNet 节点；节点的 worker 线程数由 SpaceNet 默认值决定。

## 服务一览

| 服务 | 实现 | 实例 | 对应 0.3 |
| --- | --- | --- | --- |
| `.supervisor` | Lua | 每节点 1 个 | agent `registry.py`、agent-execution、config 的 apply |
| `.agent.<agent_id>` | Lua | 每个 agent 1 个 | agent `loop.py`（ActorLoop）、messages、collaboration、reminder 的命令部分、agent-activity |
| `.reminder` | Lua | 每节点 1 个 | reminder `scheduler.py` |
| 渠道插件 | Lua（沙箱） | 每个渠道实例 1 个 | telegram、lark、wecom 的 Channel |
| 运行时插件 | Lua（沙箱） | 每个运行时实例 1 个 | codex、claude-code、antigravity 的 Harness |
| starlink 插件 | Lua（沙箱） | 每节点至多 1 个 | starlink、starlink-conversation |
| `.db` | Go | 每节点 1 个 | storage、sqlite、schema |
| `.ipc` | Go | 每节点 1 个 | sidecar、sidecar-unix、invoke 的远程调用 |
| `.plugins` | Go | 每节点 1 个 | manager 的 contrib 加载 |
| `.timer` | Go | 每节点 1 个 | timer-wheel |
| `.audit` | Go | 每节点 1 个 | audit、logging |
| `.io` | Go | 每节点 1 个 | 插件所需的进程、HTTP、WebSocket、文件与附件流 |

## 服务职责与状态

### `.supervisor`

- 读取业务配置，按配置为每个 agent 启动一个 `.agent.<agent_id>` 服务，并为该 agent 的每个渠道、
  运行时实例启动插件服务，把插件服务地址交给对应 agent 服务。
- 处理配置变更：agent 的增加、删除、渠道与运行时的增删改、优先级调整，以及插件热重载。
  0.3 `registry.py` 用 `self.lock` 串行化这些操作；在 `.supervisor` 中按到达顺序逐条处理，同一时刻
  只有一个配置变更在执行。
- 停机时按依赖反序停止：先停 `.ipc` 的接入，再让各 agent 服务排空，最后停插件服务与 Go 原生服务。
- 状态：agent 列表及每个 agent 的服务地址、插件实例地址与生命周期状态。

### `.agent.<agent_id>`

一个 agent 的全部协调逻辑都在这个服务里，0.3 中按 agent 归属的状态集中于此：

- ActorLoop：会话启动与关闭、steer、空闲超时、runtime 优先级与故障切换、恢复、inbox notice、
  turn 生命周期，翻译自 0.3 `agent/loop.py`。
- 消息：入站记录、check、read、search、send、thread unfollow、inbox check；草稿与 freshness 快照
  是本服务内存中的表，翻译自 messages `NodeMessageService` 与 `MessageStore`。
- 提醒命令：schedule、list、snooze、update、cancel；触发时写系统消息并唤醒 ActorLoop，
  翻译自 reminder 的 dispatch 与 service。
- 审核与设置：联系人审核、`review.reply` 等 agent 设置，翻译自 collaboration。
- 审批：等待中的审批请求表，审批结果回到对应 turn。
- 渠道路由：turn 与渠道目标的对应表、pending 计数，翻译自 agent `routing.py`。
- activity：本 agent 的活动摘要，翻译自 agent-activity。

0.3 中以下三处按 thread 加锁，在本服务中改为按 thread 的协作式队列（SpaceNet `queue`），同一
thread 的这些操作按到达顺序执行，不同 thread 之间可在 yield 点交错：

| 0.3 位置 | 被串行化的操作 |
| --- | --- |
| agent `loop.py` `for_thread` | 入站接收、唤醒与 turn 启动 |
| messages `ThreadLockRegistry` | check、send（freshness 检查到写出站）、入站记录 |
| reminder `ThreadLockRegistry` | schedule、snooze、update、cancel、触发 |

### `.reminder`

- 持有全节点的提醒 frontier（下一次触发时间），在 `.timer` 上登记唯一一个最近的到期点。
- agent 服务在提醒变更后向 `.reminder` 报告该 agent 的下一次触发时间；到期时 `.reminder` 向对应
  agent 服务 send `reminder_due`，由 agent 服务完成触发与写库。
- 对应 0.3 `scheduler.py` 的 frontier 与 `poke` Event。

### 插件服务

- 插件由嵌入方交给核心：Lua 包（清单与文件）或 Go 实现，`.plugins` 按名字启动实例，实例地址交给
  启动它的服务。Lua 实例运行在独立的环境里，只有 Lua 的安全子集、插件模板与宿主模块；插件值可选实现
  `Granter`，实例的每个宿主模块与 I/O 动作都先问它给出的 `Grant`。发现、安装与批准属于 `cmd/bcn`。
- 渠道插件实现 0.3 Channel 契约：`get_identity`、`dm_address`、`prepare_send` 及发送、
  `request_approval`，以及入站消息流。
- 运行时插件实现 0.3 Harness 契约：`start_session`、`reconcile_session`、`start_turn` 及事件流、
  `steer_turn`、`has_background_job`、`stop_session`、`receive_event`，以及可选的 `read_quota`。
- starlink 插件：长轮询服务端，把收到的调用按 `.ipc` 相同的路由转给对应服务，并订阅 `.audit` 的
  事件批量上报。
- 插件内部状态只存在于插件自己的虚拟机里；需要持久保存的身份与显示名随入站消息交给 agent 服务，
  由核心写入 `channel_sessions`。

### `.db`

- SDK 只依赖 `database/sql`，与方言无关：嵌入方传入 `*sql.DB` 和一个方言实现，方言负责占位符
  改写、upsert 语句与全文检索谓词；建表也由嵌入方负责。
- 渠道元数据：一组字符串键值（同 gRPC metadata，只支持字符串），用于标记多租户信息。多租户的嵌入方
  实现自己的渠道，在每条入站消息上带上元数据；之后代表这个会话发生的数据访问（入站记录、出站发送、
  会话上的 check / read / search、提醒）都沿用它交给 `.db`；`.db` 按元数据向嵌入方的连接解析接口取得
  `*sql.DB`，单租户的嵌入方忽略元数据，始终返回同一个连接。元数据同样随调用传给该会话的渠道插件与
  相关运行时插件。
- 后台任务的元数据：不由渠道请求触发、需要扫描数据库的后台任务，通过嵌入方注入的钩子取得元数据。
  钩子形如 `BackgroundMetadata(job string) []map[string]string`，返回该任务需要覆盖的元数据集合，任务对
  每一组元数据各执行一次，执行结果（触发的提醒、恢复的唤醒）带着这组元数据继续流转。任务有三个，
  对应 0.3 中同样的三处扫描：
  - `reminder.frontier`：刷新提醒前哨（0.3 `scheduler.py` 的 `get_next_scheduled_owned_reminder`），
    `.reminder` 为每组元数据各维护一个前哨，在 `.timer` 上登记其中最近的一个。
  - `unread.recover`：启动时恢复有未读消息的会话（0.3 `list_unread_message_owners`）。
  - `attachments.reconcile`：启动时核对已就绪附件（0.3 `AttachmentMaterializer.reconcile`）。
  未注入钩子时返回一组空元数据，即单租户。
- `cmd/bcn` 是 SQLite 的嵌入方：打开 0.3 正在使用的库文件，表结构采用 0.3 当前库的最终形态，
  提供 SQLite 方言（FTS5 trigram 检索）。
- 用 `db.Conn` 取得唯一一个写连接并独占，写请求在服务内按到达顺序逐个执行，每个请求是一个事务；读请求从读连接池中
  取连接并行执行。对应 0.3 sqlite 的单写连接加读连接池。
- 对外暴露领域操作：每个操作对应 0.3 `MessageStore`、reminder `store`、
  collaboration `store` 中的一个方法，在 Go 中实现查询与事务边界。agent 服务只发送操作名与参数。
- 等待数据库期间，调用方的协程挂起，所在服务继续处理其他消息。

### `.ipc`

- 在 `$BCN_HOME/sidecar.sock`（Windows 上为命名管道）接受 `bcc` 与 `bcn` 命令行的连接，协议沿用
  0.3 sidecar：按行分隔的 JSON，`call` / `cancel` 帧与 `response` 帧，一个连接上多路并发。
- 按 0.3 remotes 的服务名路由：`messages`、`reminder` 的请求按 `agent_id` 转给
  `.agent.<agent_id>`；`agent-configuration`、`configuration`、`node`、`system-service` 等转给
  `.supervisor`；`contrib-status` 由 `.supervisor` 汇总回答。
- 每个连接由一个 goroutine 读、一个 goroutine 写；请求转为 SpaceNet 消息，回复按 `id` 写回连接。

### `.timer`

- 使用 BCN 自己的分层时间轮（11-28 定）。
- `create(delay_ms, token)` 在到期时向调用方地址 send `timer(token)`；`cancel(token)` 取消。
- 时间轮推进在 Go 内部进行，与各服务之间只通过消息交互。
- 全部定时都走这个时间轮，与 0.3 所有超时、退避、空闲、轮询都经 timer 模块一致：
  - Lua 服务（agent、supervisor、reminder、插件）的超时、重试退避、空闲计时、轮询间隔，都向
    `.timer` 登记，到期消息唤醒等待的协程。
  - Go 原生服务中阻塞调用的时限（HTTP 请求、子进程、连接读写），由时间轮到期回调取消该调用的
    `context`。

### `.audit`

- 接收各服务的审计事件，交给日志写入（日志滚动由 `cmd/bcn` 注入），并转发给订阅者（starlink 插件、
  agent 服务的 activity）。对应 0.3 audit 的 `publish` 与 `audit.event`。

### `.io`

- 为插件提供阻塞 I/O：子进程（启动、按行读写管道、按进程树终止）、HTTP 请求、WebSocket、
  工作区内的文件读写、附件的流式下载与上传。
- 每个 I/O 句柄归属于发起它的插件服务；插件服务退出时，`.io` 关闭其名下所有句柄。
- 长连接和管道上的数据以消息推送给句柄所属的插件服务。

## Lua 服务模板

参照 ltask 为所有服务提供基础 service 模板的做法，所有 Lua 服务（含插件）都从同一个模板启动，
基础能力是模板里开箱即用的普通 Lua 函数，调用方式与本地函数一致。

- 模板由 `contrib.WithFS` 嵌入的 lualib 与 `contrib.WithPreload` 注册的 Go 函数组成，服务入口统一为
  `local bcn = require "bcn"`。
- 服务骨架：`bcn.start(commands)` 注册 Lua 协议的命令表，按命令名分派到对应函数，函数返回值作为
  回复；`bcn.call`、`bcn.send`、`bcn.fork`、`bcn.wait`、`bcn.wakeup`，以及按键的协作式队列
  `bcn.queue(key)`。
- 定时：`bcn.sleep(ms)`、`bcn.timeout(ms, fn)` 返回可取消的句柄，背后是 `.timer`。
- 存储：`bcn.db.<操作名>(...)`，背后是对 `.db` 的 call，操作名即 `.db` 暴露的领域操作。
- 审计与日志：`bcn.audit.publish(name, context, payload)`、`bcn.log.<level>(...)`，背后是 `.audit`。
- 纯计算能力由 Go 函数直接提供，调用不经过消息：`bcn.json`、`bcn.uuid`（v5、v7）、`bcn.now()`、
  `bcn.hash`。
- 插件 I/O：`bcn.process`、`bcn.http`、`bcn.websocket`、`bcn.fs`、`bcn.attachments`，背后是 `.io`，
  句柄是 Lua userdata，读写方法挂在句柄上。
- 插件实例使用同一个模板的子集，`bcn.db` 等节点能力只提供给核心服务；宿主模块在 require 时由实例的
  `Grant` 决定是否可用。

## 通信

### 方式

| 方向 | 机制 |
| --- | --- |
| Lua → Lua | `spacenet.call`（等待回复）与 `spacenet.send`（不等待），Lua 协议，lua-seri 编码 |
| Lua → Go | 同上；Go 服务用 `UnpackGoValues` 解码，在 goroutine 中完成阻塞工作，以 `PTypeResponse` 加原 session 回复 |
| Go → Lua 推送 | Go 服务向登记过的地址 send Lua 协议消息（入站数据、时间轮到期、进程输出、审计事件） |
| Go → Go | `Message.Payload` 直接携带 Go 值 |

### 地址

- 节点级服务使用固定名字：`.supervisor`、`.reminder`、`.db`、`.ipc`、`.timer`、`.audit`、`.io`。
- agent 服务使用 `.agent.<agent_id>`。
- 插件实例的地址由 `.supervisor` 启动时取得，交给需要它的 agent 服务。

### 主要流程

- **入站消息**：渠道插件 send `inbound(message)` 给 agent 服务 → agent 服务在该 thread 的队列中
  call `.db` 记录入站 → 判定是否唤醒 → ActorLoop 决定启动 turn 或 steer。
- **启动 turn**：agent 服务 call 运行时插件 `start_turn` → 插件把事件逐条 send 回 agent 服务 →
  agent 服务按 0.3 规则更新 turn 状态，并把对外可见的事件 send 给相关渠道插件。
- **审批**：运行时插件 call agent 服务 `request_approval` → agent 服务记入等待表并 call 渠道插件
  `request_approval` → 结果回到运行时插件的那次 call。
- **bcc 发送**：`bcc` 连接 `.ipc` → `.ipc` call `.agent.<agent_id>` 的 `messages.request` → agent 服务
  在该 thread 的队列中完成 freshness 检查，通过则 call `.db` 写出站，再 call 渠道插件发送，结果写回
  `.db` → 回复经 `.ipc` 写回 `bcc`。
- **提醒**：bcc 的 reminder 命令按上面的路径到 agent 服务 → 写库后向 `.reminder` 报告下一次触发
  时间 → `.reminder` 在 `.timer` 上登记 → 到期 send `reminder_due` 给 agent 服务 → agent 服务写系统
  消息并唤醒 ActorLoop。
- **配置变更**：`bcn agent` 或 starlink 经 `.ipc` 到 `.supervisor` → `.supervisor` 保存配置，按差异
  启停 agent 服务与插件服务，或通知 agent 服务更新 runtime 优先级。
- **停机**：`.supervisor` 让 `.ipc` 停止接入 → 各 agent 服务完成当前操作并关闭会话 → 停止插件服务
  → 停止 Go 原生服务 → 节点退出。

## CI 与发版

0.3 的 `.github` 已随 0.3 代码移入 `legacy/`，0.4 在根目录重写。

### CI（`pull-request.yml`）

- 触发：向 `0.4` 与 `main` 的 pull request，以及这两个分支的 push。
- 矩阵：`ubuntu-latest`、`macos-latest`、`windows-latest` 三个系统独立执行。
- 对 `go.work` 中的三个模块（根模块、`cmd/bcn`、`cmd/bcn-migrate`）逐个执行
  `go vet ./...` 与 `go test -race ./...`；system 类测试（系统服务安装）只在隔离 runner 上以单独
  的 job 执行。

### 发版（`release.yml`）

- 触发：`workflow_dispatch`，输入两项：模块（`sdk`、`cmd/bcn`、`cmd/bcn-migrate` 三选一）与版本号。
- 版本号按严格 SemVer 校验（`X.Y.Z` 或 `X.Y.Z-rc.N`，各段无前导零）。
- tag 按模块区分，符合 Go 多模块仓库的版本约定：
  - `sdk` → `vX.Y.Z[-rc.N]`
  - `cmd/bcn` → `cmd/bcn/vX.Y.Z[-rc.N]`
  - `cmd/bcn-migrate` → `cmd/bcn-migrate/vX.Y.Z[-rc.N]`
- 流程：先在三系统上跑完该模块的测试 → 对 `cmd/*` 构建 `linux/amd64`、`darwin/arm64`、
  `windows/amd64` 三个平台的二进制，版本号以 `-ldflags -X` 注入 → 打 tag → 创建 GitHub Release，
  附 `bcn_<os>_<arch>.tar.gz`（Windows 为 `.zip`）与 `SHA256SUMS`；`sdk` 只打 tag 并创建 Release。
- 版本号含 `-rc.` 时 Release 标为 pre-release。
- `cmd/*` 发版前，其 `go.mod` 对根模块的依赖须指向已发布的 SDK 版本；发版检查这一点，不满足则失败。
- `bcn` 的自升级按 `cmd/bcn/v*` 的 tag 查找新版本并下载对应平台的 Release 附件。
