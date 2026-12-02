# 0.4 实现任务

## 状态

- 模式：Plan
- 架构依据：`plans/2026-11-30-0.4-architecture/plan.md`
- 行为基准：`legacy/` 下的 0.3 代码，以及 0.3 外部 contrib 的已安装版本（telegram rc7、lark rc5、
  codex rc9、claude-code rc7、antigravity rc6、starlink rc3、starlink-conversation rc3、sqlite rc10、
  sidecar-unix rc11、system-service rc3、logging rc10、config-filesystem rc10）
- 工作方式：按顺序逐个完成 Task，一个 Task 一个提交；每个 Task 完成并通过 CI 后停下等 review，
  review 意见修改进该 Task 的提交

## 通用要求

- 每个 Task 开始前，逐行阅读对应的 0.3 源文件，在提交说明中列出翻译时遇到的 0.3 行为要点。
- 命名采用 0.4 自己的名字；0.3 的类名、字段名只在对应关系说明中出现。
- 测试走真实路径：核心逻辑用真实的 SpaceNet 节点与真实 SQLite 临时库；渠道与运行时只用真实 E2E，
  在插件仓库的 CI 中执行。测试不读写真实的 `~/.bcn`。
- 核心代码使用 SpaceNet 消息与 `bcn.queue` 维持顺序。
- `cmd/bcn` 的终端输出用 lipgloss v2（`charm.land/lipgloss/v2`、`lipgloss/table`）配合 `colorprofile`：
  交互终端输出带样式的表格、状态标记与卡片；管道、脚本与 `NO_COLOR` 下去掉 ANSI，保留按显示宽度
  对齐的列（含中日韩字符）。

## Task

### Task 1：仓库骨架与 CI

- `go.work` 串联根模块、`cmd/bcn`、`cmd/bcn-migrate`。
- 根模块 `package bcn`：`New(options...)` 创建 SpaceNet 节点并以 `spacenet.WithContrib` 组装服务，
  `Run(ctx)`、`Close()`；此时组装列表为空。
- `cmd/bcn`：`bcn run` 启动节点并等待 SIGINT / SIGTERM，`bcn --version` 输出以 `-ldflags -X` 注入的
  版本号。
- `cmd/bcn-migrate`：`bcn-migrate --version`。
- `.github/workflows/pull-request.yml` 与 `release.yml`，按架构计划「CI 与发版」一节实现。
- 验收：三系统 CI 全绿；在 fork 的临时 tag 上手动触发一次 `cmd/bcn` 的 release 试跑，产物与
  `SHA256SUMS` 齐全后删除该 tag 与 Release。

### Task 2：时间轮与 `.timer`

- 0.3 来源：`legacy/contrib/timer`（`wheel/wheel.py`、`timeouts.py`）。
- 算法沿用旧 0.4 分支 `internal/timerwheel` 的分层时间轮（10ms tick，256 槽近轮加 4 级 64 槽，
  约 497 天跨度），改为由 `.timer` 原生服务的驱动 goroutine 独占全部状态：登记、取消、推进都在这一个
  goroutine 内完成，外部请求经由 SpaceNet 消息进入。
- `.timer` 接口：`create(delay_ms, token)` 到期向调用方 send `timer(token)`；`cancel(token)`。
- 提供给 Go 原生服务的到期回调接口，用于到期时取消阻塞调用的 `context`。
- 验收：Lua 服务中登记、到期、取消，Go 服务中到期取消 `context`，覆盖跨级联的长延时。

### Task 3：Lua 服务模板、`.audit` 与日志

- 0.3 来源：`legacy/contrib/audit`、logging rc10。
- `require "bcn"` 模板：`start`、`call`、`send`、`fork`、`wait`、`wakeup`、`queue`、`sleep`、`timeout`、
  `json`、`uuid`（v5、v7）、`now`、`hash`、`log`、`audit.publish`，按架构计划「Lua 服务模板」一节实现。
- `.audit`：接收事件，交给日志写入，转发给订阅者；`subscribe(address)`、`unsubscribe(address)`。
- `cmd/bcn` 注入按天加大小滚动的日志文件写入，级别与格式（text / json）沿用 0.3 logging 的配置项。
- 验收：一个测试 Lua 服务用模板完成命令分派、队列、定时、审计发布，日志文件按规则滚动。

### Task 4：`.db` 与 0.3 表结构

- 0.3 来源：`legacy/contrib/storage`、`legacy/contrib/schema`、sqlite rc10（`database.py`、`executor.py`）、
  各 contrib 的 `schema/definitions.py`。
- SDK 的 `.db` 只依赖 `database/sql`：`New` 接收 `*sql.DB` 与方言接口（`Rebind`、`Upsert`、
  `TextSearch`），SQL 一律用 `?` 占位符书写，经方言改写后执行。
- 连接解析接口：`Resolve(metadata map[string]string) (*sql.DB, error)`；每个领域操作携带渠道元数据，
  写连接按解析结果分别独占。`cmd/bcn` 的实现忽略元数据，返回唯一的 SQLite 连接。
- 元数据由渠道随入站消息带上，Task 8 的渠道契约中落地，并随渠道调用传给插件。
- SDK 选项 `WithBackgroundMetadata(func(job string) []map[string]string)`，按架构计划「后台任务的元数据」
  一节实现；三个任务分别在 Task 5（`unread.recover`、`attachments.reconcile`）与 Task 10
  （`reminder.frontier`）中接入。
- `cmd/bcn` 实现 SQLite 方言与建表，注入 modernc SQLite 驱动，打开固定的 `<home>/node.sqlite3`。
- 连接参数照 0.3 sqlite：WAL、`synchronous = NORMAL`、`busy_timeout` 5000ms；读连接池最多空闲 2 个，
  空闲 60 秒回收。
- `cmd/bcn` 建表采用 0.3 当前库的最终形态（`channel_sessions`、`threads`、`messages` 及 `message_search`、
  `inbound_attachments`、`consumer_cursors`、`reminders`、`runtime_attempts`、`settings`），全部用
  `CREATE ... IF NOT EXISTS`；0.3 的迁移账本表保持原样。
- `.db` 骨架：用 `db.Conn` 独占的单写连接按到达顺序逐个执行写操作，每个操作一个事务；读操作在读连接池中并行；领域操作
  以名字注册，由后续 Task 逐步加入。
- 验收：对 0.3 正在使用的库文件的副本启动，表结构不变；并发读写下顺序与结果正确。

### Task 5：消息存储操作

- 0.3 来源：`legacy/contrib/messages/src/bazaar_contrib_messages/node/repository/`、`node/operations.py`、
  `node/store.py`、`models.py`、`states.py`。
- 在 `.db` 中实现 0.3 `MessageStore` 的全部操作：会话与 thread 的查找和保存、入站记录（含去重、编辑、
  reply 解析、附件、`notification_requested` 与 `activate_pending_inbound`）、check、unread summary、
  read history、inbox 目录、目标解析、出站 freshness 检查、出站物化与送达结果、search（FTS5 trigram 与
  0.3 的相关度排序）、未读归属。
- id 规则照 0.3：agent 本地 id 为 `uuid5(NAMESPACE_URL, "bcn:<agent>:<kind>:<id>")`，编辑消息 id 为
  `uuid5(NAMESPACE_URL, "<id>:edit:<version>")`，seq 全局递增。
- 验收：以 0.3 库文件副本为数据，对同一组输入比对 0.3 与 0.4 的读结果。

### Task 6：配置、`.supervisor`、`.ipc` 与审核

- 0.3 来源：`legacy/contrib/config`、`legacy/contrib/agent`（`registry.py`、`command/`、`models.py`）、
  `legacy/contrib/collaboration`。
- 一份配置（`version = "6"`）：agents（id、name、mode、sandbox、idle_timeout、harness、channel，渠道与
  运行时各项为 kind 加插件自己的选项）与 `[logging]`；校验照 0.3（id、name 不重复，每个 agent 至少一个
  渠道和一个运行时）；工作区为 `<home>/workspaces/<id>`。
- SDK 以 `bcn.WithConfigSource(source)` 接收配置源（`Load`、带修订号的 `Save`），配置从哪来由嵌入方实现；
  `cmd/bcn` 的文件源读写 `<home>/config.toml`，修订号为内容的 sha256，写入经临时文件 rename 并加文件锁，
  照 config-filesystem。
- `.ipc` 的传输层与路由（Unix socket，Windows 为命名管道；0.3 sidecar 的按行 JSON 协议，`call` / `cancel`
  帧与 `response` 帧；按服务名路由），供 `bcn agent` 连到运行中的节点；节点未运行时 `add` / `edit` /
  `remove` 经配置源的 `Save` 写入，照 0.3。
- `.supervisor`：按配置启停 agent 服务，处理配置变更与停机顺序。
- `bcn agent list / add / edit / remove / review list / approve / deny`；联系人审核与 `review.reply`。
- 验收：配置变更后服务按差异启停；审核状态写入 `channel_sessions.review`。

### Task 7：插件宿主与 `.io`

- 核心只接收调用方给出的插件，不负责发现、下载与批准：`bcn.WithPlugin` 接收 `*LuaPlugin`（清单与
  `fs.FS`）或 `*GoPlugin`（Go 实现，核心包装成原生服务），agent 服务与两者之间的消息相同；
  `Node.Apply` 替换整个插件集合，已移除插件的实例停止，Revision 或 kind 变化的插件的实例重新启动，
  并通知启动它的服务新地址。
- 停止照 ltask 的 quit：`.plugins` call 实例的 `quit`，模板回复后调用 `bcn.quit()`，默认实现即退出；
  插件以 `local quit = bcn.quit; bcn.quit = function() ...; quit() end` 覆盖它来等待手头的调用、断开
  连接，不调用原来的 `quit` 就不退出；Go 插件对应 `Handler.Close()`。agent 服务也由 `.supervisor` 以
  `quit` 停止。`.timer` 的到期与 `.io` 的事件各走注册的独立协议，不占用命令名。旧实例退出
  之后才启动新实例；Lua 实例照 `skynet.newservice` 经 `.launcher` 启动，`bcn.start` 跑完后才拿到地址。
- `.plugins` 原生服务按插件名与实例 id 启停实例；Lua 实例运行在独立环境中，只有 Lua 的安全子集、插件
  模板（`require "bcn"` 去掉 `db`、`native`、`launch` 等节点能力）与宿主模块，包内文件可以 `require`。
- 执行时鉴权：插件值可选实现 `Granter`，实例启动时调用 `Grant(Instance)` 得到 `Grant`，之后
  require 宿主模块、建立连接（DNS 解析后的地址，含重定向）、启动进程、读文件、调用节点接口都先问
  `Grant`；未实现时全部放行，Go 插件不经过 `Grant`。
- `.io`：子进程（按行读写，Unix 进程组、Windows 挂起启动后加入 Job Object，结束时终止整棵进程树）、
  HTTP、WebSocket、工作区内读文件、附件下载到工作区与上传，时限由 `.timer` 取消 `context`；句柄归属
  发起它的实例，实例服务退出时全部关闭。
- `bcn.WithRemote(service, handler)`：`.ipc` 上的某个服务由嵌入方在 Go 中应答。
- `cmd/bcn` 负责安装时鉴权与发现，照 MikuTV：GitHub topic `bazaar-compute-plugin`（排除已归档）、
  按 `owner/repo` 或本地 `plugin.zip` 安装、Release 附件 `plugin.zip`、tag 与清单 version 一致、
  按 GitHub 记录的 digest 校验；包流式写入磁盘并按 sha256 命名，运行时按需从 zip 读取条目，不整包读入
  内存；插件名绑定来源，升级不能改变 kind。`plugin.toml` 的 `[permissions]`
  （network、private_hosts、exec、fs_read、attachments、host_api）按 kind 限定，批准结果以权限
  hash 记入安装记录，升级新增权限时等待 `bcn plugin approve`；`cmd/bcn` 按已批准权限实现 `Grant`，
  启动时把已安装插件交给核心，命令改动后经 `.ipc` 的 `plugins.apply` 让运行中的节点 apply。
- 命令：`bcn plugin search / install / update / remove / list / show / approve`。
- 验收：测试插件在沙箱中使用各类 I/O，未授权模块与动作被拒绝，插件服务退出后句柄全部关闭；`bcn plugin`
  对运行中的节点完成安装、待批准升级、批准与移除。

### Task 8：渠道契约与 telegram 插件

- 0.3 来源：`legacy/contrib/channel`、agent `routing.py`、`loop.py` 的 receive 与 accept、collaboration 的
  `record_inbound` 与 `answer_unreviewed`。
- 渠道插件的命令与 0.3 Channel 契约一一对应（Lua 插件的 `bcn.start` 命令表与 Go 插件的 `Handler.Call`
  相同）：`connect(input, options)`（0.3 的启动与 get_identity）、`identity`、`dm_address`、
  `backfill_provider_thread_id`、`prepare_send` 拆为 `prepare_send` / `send_part` / `release`（回调不能
  跨服务）、`request_approval`、`turn`（0.3 CHANNEL_TURN）、`reviewed`（0.3 CONTACT_REVIEWED）、
  `attachment(ref, opts)`；失败以 0.3 `ChannelErrorDetail` 作为返回值。
- 插件向 `.agent.<id>` send `inbound(message)`，字段照 0.3 `InboundMessage`，另有字符串键值的
  `channel_metadata` 交给 `.db` 解析连接；入站附件只带插件认得的 `ref`，会话审核通过后 agent 才经
  `attachment` 下载到 0.3 materializer 的位置 `attachments/<id><后缀>`；插件读会话审核状态经 agent 的
  `channel_session`。
- agent 服务：按配置启动渠道实例并 connect（同一 bot 配置两次即报错，配置变化只替换变化的渠道）；
  入站照 0.3 记录、审核门控与 `review.reply` 自动回复；发送照 0.3 `ChannelSender` 的重试策略（30 秒超时、
  3 次、250ms 到 4 秒退避）与回执聚合；渠道路由、turn 与渠道目标映射、审批转发。
- 0.3 的 `token_env`：用户在配置里写 `<字段>_env = "<变量名>"`，节点在 connect 前读出该变量，以 `<字段>` 交给插件；
  插件只能对 `[permissions] env` 里列出的选项字段这样取值，自身没有读取环境变量的接口。
- 主仓库以 Go 与 Lua 两种测试渠道插件验证契约，照 0.3 workbench 的测试渠道：Lua 版经 `bcn.http` 与测试里
  的平台服务通信。
- 本 Task 同时翻译 telegram 插件（0.3 来源：telegram rc7）到 `open-bazaar/plugin-channel-telegram`。插件
  仓库的真实 E2E 照 0.3（驱动 bot、测试运行时、真实 bcc），经共用的 `open-bazaar/test-bazaar-plugin`
  执行，依赖 Task 9 的 bcc 与 Task 11 的运行时契约，在 Task 11 之后补上并验收。

### Task 9：`bcc` 与消息命令

- 0.3 来源：`legacy/contrib/sidecar`、sidecar-unix rc11、`legacy/contrib/agent/src/bazaar_contrib_agent/`
  的 `bcc.py`、`wrapper.py`、`cli/`、`resources/bcc.*`，messages `node/dispatch.py`、`node/service.py`。
- 在 Task 6 的 `.ipc` 上接入 `messages`、`reminder` 两个服务名，按 `agent_id` 转给 agent 服务。
- `bcc`：内核自带参数解析与输出格式化（不依赖 `cmd/bcn` 二进制），每个 agent 启动时在
  `<workspace>/.bcn/bin/` 写入纯脚本垫片（Unix 为 `bcc`，Windows 为 `bcc.cmd` 与 `.ps1`）、退出时清理；
  垫片按 `BCN_ENDPOINT`（照 0.2）直连 `.ipc`（Unix 经 `curl --unix-socket`、Windows 经
  `NamedPipeClientStream`），输出格式、错误码、`Next action` 与退出码照 0.3。
- agent 服务中实现 message check / read / search / send、thread unfollow、inbox check，含草稿与
  freshness 保留。
- 验收：真实 `bcc` 进程对运行中的节点执行全部消息命令，输出与 0.3 一致。
- 渠道在 Task 8 已就绪，send 一次做完：物化后交给渠道插件发送，并按 0.3 写回投递结果。

### Task 10：提醒

- 0.3 来源：`legacy/contrib/reminder`。
- `.reminder` 服务（frontier 与唤醒）、`.db` 中的提醒操作、agent 服务中的 schedule / list / snooze /
  update / cancel 与触发后的系统消息，重复规则与时区照 0.3 `reminder_schedule.py`。
- 验收：一次性与重复提醒的触发、snooze、update、cancel，节点重启后 frontier 恢复。

### Task 11：运行时契约、ActorLoop 与 codex 插件

- 0.3 来源：`legacy/contrib/harness`、agent `loop.py`、`activity.py`、`notice.py`、`instruction.py`、
  `events.py`、`states.py`。
- 运行时插件导出的函数与 0.3 Harness 契约一一对应，事件 payload 照 0.3 `HarnessOutput`。
- agent 服务中翻译 ActorLoop：会话启停、steer、空闲超时、优先级与故障切换、恢复、inbox notice、
  `runtime_attempts` 记录、审批、activity。
- 验收：在插件仓库以真实 codex 完成多轮对话、steer、审批、会话恢复的 E2E。
- 本 Task 同时翻译 codex 插件（0.3 来源：codex rc9），运行时契约以它的真实 E2E 验收。

### Task 12：starlink

- 0.3 来源：starlink rc3、starlink-conversation rc3。
- starlink 插件长轮询服务端，调用按 `.ipc` 的路由转发；订阅 `.audit` 批量上报；会话查询操作在 `.db`
  中实现。
- 验收：对真实 Bazaar 服务端完成调用转发与事件上报。

### Task 13：系统服务

- 0.3 来源：system-service rc3（`service.py`、`supervisor.py`、`resources/`）。
- `bcn system-service install / start / stop / restart / uninstall / status`，macOS launchd、Linux
  systemd user unit、Windows 计划任务的文件内容与命令照 0.3；supervisor 循环把 bcn 可执行文件复制为
  `bcn.running` 后运行，退出后 1 秒重启，用于 Windows 上替换正在运行的程序。
- 验收：三系统 CI 的 system job 完成安装、启动、重启、停止、卸载。

### Task 14：自升级

- 0.3 来源：`legacy/contrib/node-management`、manager `install_host`。
- `bcc node version`、`bcc node upgrade --message-id`：按 `cmd/bcn/v*` tag 查找版本，下载对应平台
  Release 附件并校验 `SHA256SUMS`，替换 bcn 可执行文件，经系统服务重启；Windows 前台运行时拒绝，
  照 0.3 `foreground()` 的判断。
- 验收：从一个已发布的 rc 升级到下一个 rc。

### Task 15：bcn-migrate

- `bcn-migrate --home <dir>` 将配置 v1–v5 转成 v6；无 `version` 按 v1 处理。字段映射以
  `legacy/contrib/config-versions` 为准，v1 先读取旧 `node_state.workspace_id`，保持原工作区身份。
- 命令层按顺序注册各版配置，通过 `1→2→3→4→5→6→finish` 的相邻转换推进。各版本保留自己的
  结构体；未来追加 V7 及 V6→V7 转换即可，V6 类型继续留在原处。
- 配置只迁移现有 codex、claudecode、antigravity 与 telegram、lark、wecom 的设置，以及 logging、
  starlink、SQLite 文件名；V5→V6 读取 `enabled[].config`。字节大小使用 `go-humanize`。
- SQL 复用 `v0.2.3` 已发布的 32 版 SQLite 语句，并接续 0.3 messages v2 的编辑索引变更；
  读取历史账本决定起点，在事务中执行未执行的版本，保留原账本。v18 时间重排与 v27 多别名 DM 合并
  按实际未读消息计算游标，避免迁移越过未读消息。
- 停止旧节点后运行；先转换配置并保留身份，checkpoint 后把旧库改名为 `node.sqlite3`，保存 v6 配置，
  再执行 SQL 事务。配置文件写入复用命令层公共写入函数；0.4 读取 v1–v5 时提示运行 `bcn-migrate`。
- 配置版本只属于命令层：文件源读取时检查并剥离版本，保存时补上。核心库只使用当前配置类型，
  不识别配置版本，也不负责升级。
- 验收：配置 v1–v6、六个 provider 配置、历史数据库代表版本、已有 0.3 账本、WAL 数据、
  消息搜索、工作区身份、两类未读游标、各中间版本接续与重复执行。使用临时目录，复用现有 CI 的共享 test action。

### Task 16：其余插件

每个插件仓库一个 PR，按对应 0.3 contrib 翻译，顺序：lark、wecom、claudecode、antigravity。每个插件以真实 E2E 在其仓库
CI 中验收。starlink 插件在 Task 12 中完成。
