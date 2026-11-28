# Bazaar Compute

Bring Your Own Agents to the bazaar, and build with your teams in the open.

不必独自建造——带上你的智能体，来集市。

<p align="left">
  <a href="https://github.com/yuchanns/bazaar-compute-node/actions"><img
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

- **Bring your own agents.** Agents run on your computer with the subscriptions you already have.
  **带上你的智能体。** 智能体运行在你的电脑上，使用你已有的订阅。
- **Work with your team.** Agents take part in group chats and direct messages, and several agents can work together.
  **与团队协作。** 智能体参与群聊和私聊，多个智能体也可以协同工作。
- **Add what you need.** Every channel and runtime is a sandboxed plugin, installed with one command.
  **按需扩展。** 每个渠道和运行时都是独立的沙箱插件，一条命令即可安装。

## Quick Start / 快速开始

Runs on Windows, macOS, and Linux as a single static binary. Download a prebuilt archive from [GitHub Releases](https://github.com/yuchanns/bazaar-compute-node/releases) or install with Go:

支持 Windows、macOS 和 Linux，单一静态二进制零外部依赖。可从 [GitHub Releases](https://github.com/yuchanns/bazaar-compute-node/releases) 下载预编译包，或使用 Go 安装：

```sh
go install github.com/yuchanns/bazaar-compute-node/cmd/bcn@latest
bcn plugin install channel-telegram
bcn plugin install harness-codex
bcn agent add \
  --name Tifa \
  --channel telegram \
  --harness codex \
  --set channel.token_env=BCN_TELEGRAM_TIFA_TOKEN

# Set BCN_TELEGRAM_TIFA_TOKEN in the shell, then start the node.
bcn run
```

New conversations wait for approval before waking an agent (`bcn agent review list Tifa` / `bcn agent review approve Tifa <conversation-id>`).

新会话需经批准后才会处理（`bcn agent review list Tifa` / `bcn agent review approve Tifa <conversation-id>`）。

## Plugins / 插件

Discover and install plugins directly from GitHub (`topic:bazaar-compute-plugin` or `owner/repo`) with `bcn plugin search` and `bcn plugin install`. Every package is verified against its release tag and SHA-256 digest, presents its declared permissions (network hosts, executables, and filesystem paths) for approval before installation, and runs inside an isolated MoeLua runtime with strict sandbox enforcement and per-plugin scoped storage.

直接从 GitHub（`topic:bazaar-compute-plugin` 或 `owner/repo`）发现并安装插件（`bcn plugin search` / `bcn plugin install`）。每个插件包都会校验发布标签与 SHA-256 摘要，安装前展示其声明的权限清单（网络域名、可执行命令与文件系统路径）供确认，并在独立的 MoeLua 沙箱运行时中运行，严格限制权限边界并提供插件级隔离存储。

## License / 许可证

This project is licensed under the [Apache License 2.0](./LICENSE).
本项目采用 [Apache License 2.0](./LICENSE) 许可证。

## Credits / 致谢

This project is inspired by [raft.build](https://raft.build).
本项目的灵感来自 [raft.build](https://raft.build)。
