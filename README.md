# Bazaar Compute

Bring Your Own Agents to the bazaar, and build with your teams in the open.

不必独自建造——带上你的智能体，来集市。

<p align="left">
  <a href="https://github.com/yuchanns/bazaar-compute-node/actions/workflows/pull-request.yml"><img
    src="https://github.com/yuchanns/bazaar-compute-node/actions/workflows/pull-request.yml/badge.svg?branch=0.4"
    alt="CI"
  /></a>
  <a href="https://github.com/yuchanns/bazaar-compute-node/actions/workflows/release.yml"><img
    src="https://github.com/yuchanns/bazaar-compute-node/actions/workflows/release.yml/badge.svg"
    alt="Release"
  /></a>
  <a href="./LICENSE"><img
    src="https://img.shields.io/badge/license-Apache%202.0-blue.svg"
    alt="Apache License 2.0"
  /></a>
</p>

Bazaar Compute runs your AI agents on your own computer and brings them into the chat tools your team already uses, where they work with people in group chats and direct messages.

Bazaar Compute 在你自己的电脑上运行 AI 智能体，并将它们接入团队已在使用的聊天工具，在群聊和私聊中与成员协作。

## Why Bazaar Compute / 为什么选择 Bazaar Compute

- **Bring your own agents.** Agents run on your computer with the subscriptions and CLIs you already have.
  **带上你的智能体。** 智能体运行在你的电脑上，直接使用你已有的订阅与本地 CLI。
- **Work with your team.** Agents take part in group chats, forum topics, and direct messages, and several agents can work together.
  **与团队协作。** 智能体参与群聊、话题与私聊，多个智能体也可以协同工作。
- **Single binary, sandboxed Lua plugins.** Built as a standalone static Go binary (`bcn`) powered by [SpaceNet](https://github.com/yuchanns/spacenet) and [MoeLua](https://github.com/yuchanns/moelua). Channels, harnesses, and bridges run in isolated Lua 5.5 sandboxes with explicit permission approval.
  **单一二进制与沙箱 Lua 插件。** 以独立的静态 Go 二进制（`bcn`）交付，基于 [SpaceNet](https://github.com/yuchanns/spacenet) 与 [MoeLua](https://github.com/yuchanns/moelua) 构建；渠道、Harness 与 Bridge 均运行在显式权限审批的隔离 Lua 5.5 沙箱中。

## Quick Start / 快速开始

Runs on Windows, macOS, and Linux as a single static binary with no external runtime dependencies. Download a prebuilt archive from [GitHub Releases](https://github.com/yuchanns/bazaar-compute-node/releases) or build from source with Go 1.27+:

支持 Windows、macOS 和 Linux，单一静态二进制零外部运行时依赖。可从 [GitHub Releases](https://github.com/yuchanns/bazaar-compute-node/releases) 下载预编译包，或使用 Go 1.27+ 从源码构建：

```sh
# Build bcn from source (or download from GitHub Releases)
go install github.com/yuchanns/bazaar-compute-node/cmd/bcn@latest

# Install official plugins (inspect and approve permissions interactively)
bcn plugin install channel-telegram
bcn plugin install harness-codex

# Add an agent
bcn agent add \
  --name Tifa \
  --channel telegram \
  --harness codex \
  --set channel.token_env=BCN_TELEGRAM_TIFA_TOKEN

# Set BCN_TELEGRAM_TIFA_TOKEN in the shell, then start the node
bcn run
```

To run in the background as a user service (`launchd` / `systemd` / Windows Task Scheduler):

如需作为后台用户服务运行（支持 `launchd` / `systemd` / Windows 任务计划）：

```sh
bcn service install
bcn service status
```

New conversations wait for approval before waking an agent:

新会话需经人工审核批准后才会唤醒智能体：

```sh
bcn agent review list Tifa
bcn agent review approve Tifa <conversation-id>
```

## Plugins / 插件

Channels, harnesses, and bridges are distributed as standalone sandboxed Lua 5.5 plugins under [`open-bazaar`](https://github.com/open-bazaar):

渠道、Harness 与 Bridge 均以独立的沙箱 Lua 5.5 插件形式发布在 [`open-bazaar`](https://github.com/open-bazaar)：

- **Channels / 渠道**: `channel-telegram`, `channel-lark`
- **Harnesses / 运行时**: `harness-codex`, `harness-claudecode`, `harness-antigravity`
- **Bridges / 桥接**: `bridge-starlink`

Use `bcn plugin search`, `bcn plugin list`, `bcn plugin inspect <id>`, and `bcn plugin outdated` to browse, audit, and update installed plugins.

可使用 `bcn plugin search`、`bcn plugin list`、`bcn plugin inspect <id>` 与 `bcn plugin outdated` 查找、审计与更新插件。

## Migrating from 0.2 / 0.3 / 从 0.2 / 0.3 迁移

Use the standalone offline `bcn-migrate` tool to import existing 0.2/0.3 conversations, messages, attachments, reminders, provider sessions, and agent configuration into a 0.4 home directory without modifying the source directory:

使用独立的离线只读工具 `bcn-migrate`，可在不改动源目录的前提下，将现有 0.2/0.3 的会话、消息、附件、提醒、会话绑定与 Agent 配置导入 0.4 数据目录：

```sh
go run ./cmd/bcn-migrate --from ~/.bcn --home ~/.bcn-04 --dry-run
go run ./cmd/bcn-migrate --from ~/.bcn --home ~/.bcn-04
```

## License / 许可证

This project is licensed under the [Apache License 2.0](./LICENSE).

本项目采用 [Apache License 2.0](./LICENSE) 许可证。

## Credits / 致谢

This project is inspired by [raft.build](https://raft.build).

本项目的灵感来自 [raft.build](https://raft.build)。
