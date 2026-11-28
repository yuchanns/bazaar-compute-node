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

Channels, harnesses, and bridges are standalone sandboxed plugins discovered directly from GitHub (`topic:bazaar-compute-plugin`) or installed via `owner/repo`, URL, or a local archive. Anyone can publish a plugin by adding the `bazaar-compute-plugin` topic to their repository and publishing a GitHub Release; run `bcn plugin search` to browse discoverable plugins.

渠道、运行时与桥接均为独立的沙箱插件，支持直接通过 GitHub Topic（`topic:bazaar-compute-plugin`）发现，或通过 `owner/repo`、URL 与本地压缩包安装。任何开发者都可以为仓库添加 `bazaar-compute-plugin` topic 并发布 GitHub Release 来分发插件；运行 `bcn plugin search` 即可浏览可发现的插件。

## License / 许可证

This project is licensed under the [Apache License 2.0](./LICENSE).
本项目采用 [Apache License 2.0](./LICENSE) 许可证。

## Credits / 致谢

This project is inspired by [raft.build](https://raft.build).
本项目的灵感来自 [raft.build](https://raft.build)。
