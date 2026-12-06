# bcn-migrate

Upgrade a legacy BCN installation. Stop the old node, then run:

```sh
bcn-migrate --home /path/to/home
```

Without `--home`, the command uses `$BCN_HOME` or `~`, and migrates node data in `<home>/.bcn` (for example, `BCN_HOME=E:\` uses `E:\.bcn`).

It upgrades `config.toml` and the existing SQLite database while preserving your
data. The database is renamed to `node.sqlite3`, including when you previously
used a custom filename.

After migration, install the plugins you need and start the node.
