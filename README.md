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
- **Sandboxed plugin ecosystem.** Discover and install channel, harness, and bridge plugins directly from GitHub (`topic:bazaar-compute-plugin` or `owner/repo`) with `bcn plugin search` and `bcn plugin install`. Every package is verified against its release tag and SHA-256 digest, presents its declared permissions (network hosts, executables, and filesystem paths) for approval before installation, and runs inside an isolated MoeLua runtime with strict sandbox enforcement and per-plugin scoped storage.
  **沙箱化插件生态。** 直接从 GitHub（`topic:bazaar-compute-plugin` 或 `owner/repo`）发现并安装渠道、运行时与桥接插件（`bcn plugin search` / `bcn plugin install`）。每个插件包都会校验发布标签与 SHA-256 摘要，安装前展示其声明的权限清单（网络域名、可执行命令与文件系统路径）供确认，并在独立的 MoeLua 沙箱运行时中运行，严格限制权限边界并提供插件级隔离存储。
- **Embeddable Go SDK.** Import `github.com/yuchanns/bazaar-compute-node` directly into your own Go service (`bcn.New(...)`) with zero bundled SQL drivers or dialects in core. Bring any `*sql.DB` / `Dialect` (single or multi-tenant `RouteMeta` routing via `bcn.WithDBSource`), custom `bcn.WithConfigSource`, pluggable `bcn.WithPluginSource` (`MemoryPluginSource`, `FSPluginSource`, or custom loaders optionally implementing `PluginAccessChecker` / `PluginUpdateChecker`), and Go-backed Lua host modules (`bcn.WithHostModule`).
  **可嵌入 Go SDK。** 直接将 `github.com/yuchanns/bazaar-compute-node` 作为 Go 库嵌入自有服务（`bcn.New(...)`），核心模块零 SQL 驱动与具体方言绑定。支持任意 `*sql.DB` 与方言（单库或基于 `RouteMeta` 的多租户动态路由 `bcn.WithDBSource`）、自定义配置源 `bcn.WithConfigSource`、可插拔插件源 `bcn.WithPluginSource`（支持 `MemoryPluginSource`、`FSPluginSource` 或自定义实现，可选实现 `PluginAccessChecker` / `PluginUpdateChecker`）以及宿主侧 Go 扩展 Lua 模块（`bcn.WithHostModule`）。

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

## Documentation / 文档

| Guide / 文档 | Overview / 说明 |
| --- | --- |
| **[Plugin Development Guide](docs/plugin-development.md)** ([中文](docs/plugin-development.zh-CN.md)) | Agent-ready reference for authoring, packaging, validating, and publishing Bazaar Compute plugins (`plugin.toml`, `moelua` sandbox API, capabilities, permissions, and GitHub Releases). / 面向开发者与 AI 助手的插件开发参考（`plugin.toml`、`moelua` 沙箱接口、能力与权限契约、打包校验与 GitHub Release 发布）。 |
| **[Plugin Architecture Specification](docs/plugin-architecture.md)** | Deep architectural specification for the MoeLua + SpaceNet plugin runtime, fail-closed permission model, network guard, storage isolation, and domain contracts. / MoeLua + SpaceNet 插件运行时、安全沙箱、权限审批模型、网络隔离、存储与领域契约架构规范。 |
| **[Migrating from 0.3](cmd/bcn-migrate/README.md)** | In-place migration tool (`bcn-migrate`) for moving an existing 0.3 home directory to 0.4. / 将现有 0.3 目录平滑迁移至 0.4 的独立工具说明（`bcn-migrate`）。 |

## Let Your AI Assistant Help / 让 AI 助手帮你开发

The Plugin Development Guide is written so terminal coding agents (Claude Code, Codex, Antigravity, Cursor, etc.) can follow it step by step:

插件开发指南按自包含契约编写，可直接交给终端 AI 编程助手（Claude Code、Codex、Antigravity、Cursor 等）按步骤完成开发与验证：

> Read https://github.com/yuchanns/bazaar-compute-node/blob/HEAD/docs/plugin-development.md and build a Bazaar Compute plugin for `<describe your channel, harness, or bridge>`. Follow the exact `plugin.toml` manifest, `moelua` sandbox contract, and packaging checklist, validate the resulting `plugin.zip` with `bcn plugin inspect --dry-run`, and prepare a GitHub Release tagged `v0.1.0` with topic `bazaar-compute-plugin`.

## License / 许可证

This project is licensed under the [Apache License 2.0](./LICENSE).
本项目采用 [Apache License 2.0](./LICENSE) 许可证。

## Credits / 致谢

This project is inspired by [raft.build](https://raft.build).
本项目的灵感来自 [raft.build](https://raft.build)。
