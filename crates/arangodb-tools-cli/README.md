# arangodb-tools-cli (`arangox`)

The `arangox` command-line tool for ArangoDB bulk data workflows, part of the
[arangodb-data-tools-rs](https://github.com/arango-solutions-org/arangodb-data-tools-rs)
toolkit.

A single binary with `import`, `export`, `dump`, `restore`, `rdf`, and `graph`
subcommands. It reads and writes local files or object storage (S3-compatible,
Google Cloud Storage, and Azure), supports gzip/zstd compression, and prints
machine-readable results and progress with `--output-format json`.

## Install

Not on crates.io yet, so install it from the repository:

```bash
cargo install --locked --git https://github.com/arango-solutions-org/arangodb-data-tools-rs \
  --tag v0.1.5 arangodb-tools-cli
```

## Usage

```bash
# Import JSONL into a collection
arangox import --database mydb --collection people --input people.jsonl --create-collection

# Dump and restore a database
arangox dump    --database mydb --output s3://backups/mydb
arangox restore --database mydb-copy --input s3://backups/mydb --create-database
```

Common connection flags (`--endpoint`, `--database`, `--username`,
`--password-env`, `--jwt-secret-file`, `--auth-token-env`, `--tls-ca`,
`--insecure`) are shared by all subcommands. See the
[CLI reference](https://github.com/arango-solutions-org/arangodb-data-tools-rs/blob/main/docs/cli-reference.md)
for every option.

## License

MIT
