# arangodb-data-tools-rs

`arangox` is a single command-line tool that moves data in and out of
[ArangoDB](https://arangodb.com): **import**, **export**, **dump**, **restore**,
**RDF loading** and **named graphs**. It reads and writes local files, S3,
Google Cloud Storage and Azure directly, and it stops with an error when data
would be lost. It is written in Rust, and the same code is available as
libraries.

> **Status: alpha.** The latest release is `v0.1.5`. The command line is stable
> within `0.1.x`: flags are not renamed, removed or given a new meaning, so
> scripts you generate keep working. The library APIs will still change.
> Check [Known limitations](#known-limitations) before relying on it for backups.

**Contents:** [Why](#why-use-it) ·
[Install](#install) ·
[Quickstart](#quickstart) ·
[Load CSV tables as a graph](#load-csv-tables-as-a-graph) ·
[Import](#import) ·
[Export](#export) ·
[Dump and restore](#dump-and-restore) ·
[RDF](#rdf) ·
[Object storage](#object-storage) ·
[Scripts and other languages](#scripts-and-other-languages) ·
[Known limitations](#known-limitations) ·
[Documentation](#documentation)

## Why use it

ArangoDB's own client tools are mature and cover more cases, clusters included.
Use `arangox` when one of these matters to you:

| | `arangoimport` | `arangox import` |
| --- | --- | --- |
| The server rejects a document | Reported as a warning; exits 0 | Exits 1 with the count |
| An empty field in a column typed as a number | Can drop the row, and still exits 0 | Stores `null` and keeps the row |
| `00789` in a CSV | Stored as `789` | Stays `"00789"` |
| NULL and empty string in a text column | Cannot be told apart | `--null-value` keeps them apart |
| A row with an empty foreign key | Rejected with a warning | Skipped and counted |
| An interrupted import | Start again | `--checkpoint` continues it, even from a pipe |

It also:

- **streams to and from object storage**, so a backup to `s3://` needs no local
  disk space;
- **works as one binary**, with no ArangoDB client package to install, not even
  to create a named graph;
- **slows down when the server is under pressure**, and speeds up again after;
- **is easy to drive from a program**, with JSON results and progress events.

The `arangoimport` behavior above was measured against ArangoDB 3.12; the
[CLI reference](docs/cli-reference.md) has the details.

## Install

`arangox` is not on crates.io yet, so install it from the repository. You need a
stable [Rust toolchain](https://rustup.rs).

```bash
cargo install --locked --git https://github.com/arango-solutions-org/arangodb-data-tools-rs \
  --tag v0.1.5 arangodb-tools-cli

arangox --version
```

> **Upgrade from 0.1.3 or earlier.** In those releases, `import --overwrite`
> kept only the last batch of a large import and reported success. If you used
> it, compare the collection's document count with the source. See the
> [changelog](CHANGELOG.md).

## Quickstart

```bash
# The password is read from an environment variable, never from the command line
export ARANGO_PASSWORD='...'

# Import a file into an existing database, creating the collection
arangox import \
  --endpoint http://localhost:8529 --database mydb \
  --username root --password-env ARANGO_PASSWORD \
  --collection people --input people.jsonl --create-collection

# Back up the database, then restore it under a new name
arangox dump --database mydb --output ./dump-mydb \
  --username root --password-env ARANGO_PASSWORD
arangox restore --database mydb-copy --input ./dump-mydb --create-database \
  --username root --password-env ARANGO_PASSWORD
```

`--endpoint` defaults to `http://localhost:8529` and `--database` to `_system`.
You can also log in with a JWT; see
[Authentication](docs/authentication.md). The examples below leave out the
connection options.

## Load CSV tables as a graph

Suppose you exported two related tables, writing NULL as `__NULL__`:

```text
customers.csv                    orders.csv
customer_id,name,zip             order_id,customer_id,total
1001,Ada,00789                   1,1001,25.50
1002,true,10115                  2,1002,99
1003,,__NULL__                   3,__NULL__,12
```

Load each table as documents, load the foreign key as edges, and declare the graph:

```bash
# 1. Each table becomes a collection, and its primary key becomes _key
arangox import --collection customers --input customers.csv --create-collection \
  --translate customer_id=_key \
  --datatype name=string --datatype zip=string --null-value __NULL__

arangox import --collection orders --input orders.csv --create-collection \
  --translate order_id=_key --null-value __NULL__

# 2. The foreign key becomes edges: orders -> customers
arangox import --collection placed_by --input orders.csv --create-collection --edge \
  --translate order_id=_from --from-collection-prefix orders \
  --translate customer_id=_to --to-collection-prefix customers \
  --remove-attribute total --null-value __NULL__

# 3. A named graph over them
arangox graph create --name shop --edge-definition 'placed_by:orders->customers'
```

The zip code keeps its zeros, the name `true` stays text, and customer 1003 has
an empty name and a null zip. Order 3 has no customer, so it gets no edge, and
the import says so:

```text
imported 2 document(s) into 'placed_by' in 1 batch(es) over 0.00s (2702 docs/s)
  created=2 errors=0 updated=0 ignored=0 empty=0 bytes_sent=54
  skipped 1 row(s) with an empty _from/_to (no edge); expected for an optional foreign key, check the source if the key is required
```

To have PostgreSQL write NULL that way, use
`COPY … TO STDOUT WITH (FORMAT csv, HEADER, NULL '__NULL__')`. Pick a text that
never occurs in your data.

> **Foreign keys with several columns:** build them with `--merge-attributes`
> only if none of the columns can be NULL. A NULL part adds nothing to the
> merged value, so the row gets an edge to a document that doesn't exist
> instead of being skipped.

## Import

CSV, TSV, JSON and JSONL, plain or compressed with gzip or zstd. The format comes
from the file extension, or from `--format`. The input can be a file, `-` for
stdin, or an object-storage URI.

```bash
# Continue an interrupted import: run the same command again
arangox import --collection users --input s3://data/users.jsonl.gz \
  --checkpoint users.checkpoint.json

# Replace what is in the collection
arangox import --collection users --input users.jsonl --overwrite

# Update documents that already exist, matched by _key
arangox import --collection users --input users.jsonl --on-duplicate update

# A semicolon-separated file with two lines above its header, every value kept as text
arangox import --collection parts --input parts.csv \
  --separator ';' --skip-lines 2 --convert false
```

`--overwrite` empties the collection just before the first batch, so a failure
after that point leaves it partly loaded. The
[CLI reference](docs/cli-reference.md) covers this, the other CSV options, and
exactly how values are converted.

## Export

A collection or an AQL query, to JSONL (the default), JSON or CSV:

```bash
arangox export --collection users --output users.jsonl

# CSV needs --format csv and the list of fields
arangox export --query 'FOR u IN users FILTER u.active RETURN u' \
  --output active.csv --format csv --fields _key,name,email

# Split a large export into parts, each a valid file, plus a manifest
arangox export --collection events --output s3://exports/events.jsonl \
  --split-bytes 134217728
```

## Dump and restore

A dump holds collections, indexes, documents and search views, and is a
consistent snapshot of each database. Its manifest lists every file with its size
and checksum, and is written last, so an incomplete dump can be recognized.

```bash
arangox dump --database mydb --output s3://backups/mydb --compression zstd
arangox restore --database mydb-copy --input s3://backups/mydb --create-database

# Only some collections, chosen by regular expression
arangox dump --database mydb --output ./dump-mydb \
  --include-collections '^app_' --exclude-collections '_tmp$'

# Every database you can access
arangox dump --all-databases --output ./dump-all
arangox restore --input ./dump-all

# Continue an interrupted restore: run the same command again
arangox restore --input ./dump-mydb --checkpoint ./restore.progress.json
```

An interrupted dump starts again from the beginning. The
[dump format](docs/dump-format.md) page describes the files and what is
guaranteed while the database is being written to.

## RDF

Load N-Triples, N-Quads or Turtle as a graph. Loading the same file twice does
not create duplicates.

```bash
arangox rdf import --input graph.ttl \
  --vertex-collection rdf_nodes --edge-collection rdf_links
```

By default each resource becomes a vertex, each statement between two resources
becomes an edge, and **literal values are left out**. Use
`--literal-policy vertex-property` to store them on the vertex, or
`--graph-model rpt` to keep every statement as it is. See the
[RDF model](docs/rdf-model.md) for both graph models, named graphs, blank nodes
and what isn't supported.

## Object storage

Anywhere a command takes an input, output, dump folder or checkpoint, you can
give a path or one of these:

| URI | Storage |
| --- | --- |
| `s3://` | AWS S3, MinIO and other S3-compatible storage |
| `seaweed+s3://` | SeaweedFS, through its S3 gateway |
| `gs://` | Google Cloud Storage |
| `az://` | Azure Blob Storage |

Credentials come from each provider's usual environment variables, such as
`AWS_ACCESS_KEY_ID`. See [Storage backends](docs/backends.md) for setup.

## Scripts and other languages

Every command exits non-zero on failure. With `--output-format json` it prints
one JSON result on stdout, and progress events and errors as JSON on stderr:

```bash
arangox --output-format json import --collection users --input users.jsonl
```

The [CLI reference](docs/cli-reference.md#machine-readable-output) shows the
output. There are also early [Python bindings](bindings/python) that run the
import, export, dump and restore code in-process.

To use the Rust libraries, depend on the repository:

```toml
[dependencies]
arangodb-import = { git = "https://github.com/arango-solutions-org/arangodb-data-tools-rs", tag = "v0.1.5" }
```

| Crate | What it does |
| --- | --- |
| [`arangodb-import`](crates/arangodb-import) | Import of CSV, TSV, JSON and JSONL |
| [`arangodb-export`](crates/arangodb-export) | Export of collections and queries |
| [`arangodb-dump`](crates/arangodb-dump), [`arangodb-restore`](crates/arangodb-restore) | Dump and restore |
| [`arangodb-rdf`](crates/arangodb-rdf) | RDF import |
| [`arangodb-storage`](crates/arangodb-storage) | Local files, S3, Google Cloud Storage and Azure |
| [`arangodb-client`](crates/arangodb-client) | ArangoDB HTTP client |
| [`arangodb-tools-core`](crates/arangodb-tools-core) | Shared types: configuration, errors, retry, manifest |
| [`arangodb-tools-cli`](crates/arangodb-tools-cli) | The `arangox` command |

## Known limitations

`arangox` targets ArangoDB 3.12.

**Backups**

- **Custom analyzers are not dumped.** A view that uses one restores without an
  error, but querying it fails with `Unable to look up analyzer '<name>'`. Create
  the analyzers on the target before you restore. Views that use only built-in
  analyzers are not affected.
- **Dumps are not compatible with `arangodump` and `arangorestore`**, in either
  direction. Treat them as separate backup systems.
- **Clusters cannot be dumped.** `arangox dump` checks the server's role and
  refuses, because it could not guarantee a complete dump. Use `arangodump`.
- **Encrypted and VelocyPack dumps are not supported.** They are refused when the
  manifest declares them, but ArangoDB's own `ENCRYPTION` marker file is not
  read yet.
- **Restore order is partial.** Documents are restored before edges, but
  collections linked by `distributeShardsLike`, and system collections, are not
  put in any special order.
- **Restore reads each file of a dump into memory**, so its memory use grows
  with the largest one.

**Everything else**

- **RDF imports hold every distinct vertex in memory** until the end.
- **Progress is shown only with `--output-format json`.** In text mode you see
  the summary at the end.
- **The library APIs will change before 1.0.** Only the client has a builder
  today.

The [scorecard](docs/scorecard.md) tracks these and the smaller gaps against the
product requirements.

## Documentation

| | |
| --- | --- |
| [CLI reference](docs/cli-reference.md) | Every command and option, and how CSV values are converted |
| [Authentication](docs/authentication.md) | Passwords, JWTs, and what to check after a 401 |
| [Storage backends](docs/backends.md) | Setup for each provider, and troubleshooting |
| [Resuming](docs/resume.md) | How checkpoints work |
| [Dump format](docs/dump-format.md) | The files in a dump, and its consistency |
| [RDF model](docs/rdf-model.md) | How RDF becomes a graph |
| [Benchmarks](docs/benchmarks.md) | How to measure import speed, with one early result |
| [Changelog](CHANGELOG.md) | What changed in each release |
| [Requirements](RUST_ARANGODB_TOOLS_PRD.md) and [engineering plan](docs/IMPLEMENTATION_PLAN.md) | For contributors |

## Contributing

Issues and pull requests are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) for
the checks to run and the contributor agreement to sign first.

This is a clean-room project: it reproduces the behavior of ArangoDB's client
tools from public documentation and observation, and contains none of their code.

## License

[MIT](LICENSE)
