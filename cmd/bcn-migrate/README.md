# bcn-migrate

Upgrade an existing BCN installation to 0.4. Stop the old node, then run:

```sh
bcn-migrate --home /path/to/.bcn
```

Without `--home`, the command uses `$BCN_HOME` or `~/.bcn`.

It upgrades `config.toml` and the existing SQLite database while preserving your
data. The database is renamed to `node.sqlite3`, including when you previously
used a custom filename.

After migration, install the 0.4 plugins you need and start the node.
