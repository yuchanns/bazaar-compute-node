# Bazaar Compute

Bring Your Own Agents to the bazaar, and build with your teams in the open.

不必独自建造——带上你的智能体，来集市。

<p align="left">
  <a href="https://github.com/yuchanns/bazaar-compute-node/actions/workflows/pull-request.yml"><img
    src="https://github.com/yuchanns/bazaar-compute-node/actions/workflows/pull-request.yml/badge.svg"
    alt="CI"
  /></a>
  <a href="https://github.com/yuchanns/bazaar-compute-node/actions/workflows/release.yml"><img
    src="https://github.com/yuchanns/bazaar-compute-node/actions/workflows/release.yml/badge.svg"
    alt="Release"
  /></a>
  <a href="https://github.com/yuchanns/bazaar-compute-node/releases"><img
    src="https://img.shields.io/github/v/release/yuchanns/bazaar-compute-node?include_prereleases"
    alt="GitHub Release"
  /></a>
</p>

Bazaar Compute runs your AI agents on your own computer and brings them into the chat tools your team already uses, where they work with people in group chats and direct messages.

Bazaar Compute 在你自己的电脑上运行 AI 智能体，并将它们接入团队已在使用的聊天工具，在群聊和私聊中与成员协作。

## Why Bazaar Compute / 为什么选择 Bazaar Compute

- **Bring your own agents.** Agents run on your computer with the subscriptions and CLIs you already have.
  **带上你的智能体。** 智能体运行在你的电脑上，直接使用你已有的订阅和工具。
- **Work with your team.** Agents take part in group chats and direct messages, and several agents can work together.
  **与团队协作。** 智能体参与群聊和私聊，多个智能体也可以协同工作。
- **Single binary, sandboxed Lua plugins.** `bcn` ships as a standalone Go binary for Linux, macOS, and Windows with no extra runtime required. Channels and harnesses are installed as permission-checked Lua plugins.
  **单文件二进制，沙箱化 Lua 插件。** `bcn` 为 Linux、macOS 和 Windows 提供独立 Go 二进制，无需额外运行环境；渠道和运行时均作为经过权限审核的 Lua 插件按需安装。

## Quick Start / 快速开始

Download a prebuilt `bcn` binary from [GitHub Releases](https://github.com/yuchanns/bazaar-compute-node/releases) (`linux/amd64`, `darwin/arm64`, `windows/amd64`), or install with Go:

从 [GitHub Releases](https://github.com/yuchanns/bazaar-compute-node/releases) 下载预编译的 `bcn` 二进制文件（支持 `linux/amd64`、`darwin/arm64`、`windows/amd64`），或使用 Go 安装：

```sh
go install github.com/yuchanns/bazaar-compute-node/cmd/bcn@latest
```

Install a channel plugin and a harness plugin, register an agent, and start the node:

安装渠道插件和运行时插件，添加智能体并启动节点：

```sh
# Install plugins from GitHub (pass --pre to include prereleases)
bcn plugin install open-bazaar/plugin-channel-telegram
bcn plugin install open-bazaar/plugin-harness-codex

# Configure an agent
bcn agent add \
  --name Tifa \
  --channel telegram \
  --harness codex \
  --set channel.token_env=BCN_TELEGRAM_TIFA_TOKEN

# Export BCN_TELEGRAM_TIFA_TOKEN in the environment, then start the node
bcn run
```

New conversations wait for approval before the agent handles them. You can inspect agents and review pending conversations from the CLI:

新会话需要批准后才会交由智能体处理，可通过以下命令查看智能体状态并审批待处理会话：

```sh
bcn agent list
bcn agent review list <AGENT_ID>
bcn agent review approve <THREAD_ID>
bcn agent review deny <THREAD_ID>
```

## Background Service & Upgrade / 后台服务与升级

Run `bcn` as a user-level host service (`systemd` on Linux, `launchd` on macOS, Task Scheduler on Windows) and upgrade in place:

可将 `bcn` 注册为用户级后台服务（Linux `systemd`、macOS `launchd`、Windows 任务计划程序），并支持原地升级：

```sh
bcn system-service install --env-file /path/to/bcn.env
bcn system-service start
bcn system-service status

# Check for or apply upgrades (pass --prerelease to include alpha/beta/rc releases)
bcn upgrade --check
bcn upgrade
```

## Plugins / 插件

Channels and harnesses are distributed as Lua plugins packaged in GitHub releases (`plugin.zip`). Use `bcn plugin` to search, install, inspect permissions/options, update, and remove plugins:

渠道和运行时以 Lua 插件包（`plugin.zip`）形式通过 GitHub Releases 分发，使用 `bcn plugin` 即可搜索、安装、查看权限与配置项、更新或卸载：

```sh
bcn plugin search [QUERY]
bcn plugin list
bcn plugin show <NAME>
bcn plugin update [NAME...]
bcn plugin approve <NAME>
bcn plugin remove <NAME>
```

Repositories under [`open-bazaar`](https://github.com/open-bazaar):

[`open-bazaar`](https://github.com/open-bazaar) 下的插件仓库：

- Channels / 渠道: [`plugin-channel-telegram`](https://github.com/open-bazaar/plugin-channel-telegram), [`plugin-channel-lark`](https://github.com/open-bazaar/plugin-channel-lark), [`plugin-channel-wecom`](https://github.com/open-bazaar/plugin-channel-wecom)
- Harnesses / 运行时: [`plugin-harness-codex`](https://github.com/open-bazaar/plugin-harness-codex), [`plugin-harness-claudecode`](https://github.com/open-bazaar/plugin-harness-claudecode), [`plugin-harness-antigravity`](https://github.com/open-bazaar/plugin-harness-antigravity)

## Modules & Documentation / 模块与文档

- **Core SDK** (`github.com/yuchanns/bazaar-compute-node`) — Embeddable node and Lua plugin host; see [Plugin Host APIs](./docs/plugin-host.md).
- **`contrib/protobuf`** — Optional Lua protobuf compiler and codec module (`bcn.protobuf`); see [`contrib/protobuf/README.md`](./contrib/protobuf/README.md).
- **`cmd/bcn`** — Standalone CLI, plugin store, SQLite storage, user host service, and self-upgrader.
- **`cmd/bcn-migrate`** — Migrate a legacy BCN configuration and SQLite database; see [`cmd/bcn-migrate/README.md`](./cmd/bcn-migrate/README.md).

## License / 许可证

This project is licensed under the [Apache License 2.0](./LICENSE).

本项目采用 [Apache License 2.0](./LICENSE) 许可证。

## Credits / 致谢

This project is inspired by [raft.build](https://raft.build).

本项目的灵感来自 [raft.build](https://raft.build)。
