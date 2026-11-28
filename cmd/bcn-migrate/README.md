# bcn-migrate

Offline, read-only migration tool for importing existing Bazaar Compute data (conversations, messages, attachments, reminders, runtime sessions, and agent configuration) in place into the current storage format without modifying the original database.

离线只读迁移工具，可将已有 Bazaar Compute 的会话、消息、附件、提醒、运行时会话与智能体配置原地导入当前存储格式，不改写原始数据库。

## Usage / 用法

```sh
go install github.com/yuchanns/bazaar-compute-node/cmd/bcn-migrate@latest

# Preview what will be imported
bcn-migrate --dry-run

# Import in place (defaults to ~/.bcn)
bcn-migrate
```

Run `bcn-migrate --help` for optional flags such as `--from`, `--home`, `--env-file`, and `--db-only`.

运行 `bcn-migrate --help` 可查看 `--from`、`--home`、`--env-file`、`--db-only` 等可选参数。
