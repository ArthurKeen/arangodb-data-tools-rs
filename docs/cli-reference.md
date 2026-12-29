# CLI reference (`arangox`)

`arangox` is the command-line front end over the library crates. It has six
subcommands: [`import`](#arangox-import), [`export`](#arangox-export),
[`dump`](#arangox-dump), [`restore`](#arangox-restore),
[`rdf`](#arangox-rdf-import) and [`graph`](#graph--named-graphs).

```text
arangox [--output-format text|json] <command> [options]
```

- `--output-format text` (default): human-readable summaries on stdout.
- `--output-format json`: a machine-readable result object on stdout and
  newline-delimited progress events on stderr. See
  [Machine-readable output](#machine-readable-output).

Storage locations (`--input`, `--output`, `--checkpoint`) accept a local path,
`file://`, `s3://`, `seaweed+s3://`, `gs://`, or `az://`. Storage credentials
come from the environment, never the command line; see
[`docs/backends.md`](backends.md). For checkpoints, see
[`docs/resume.md`](resume.md).

## `graph` — named graphs

A bulk load usually ends by declaring a named graph over the collections it
just populated. Without this the last step needs `arangosh`, which means
installing the ArangoDB client package for one API call.

```bash
arangox graph create --name demo \
  --edge-definition 'orders_to_customers:orders->customers' \
  --edge-definition 'orders_to_customers_referrer:orders->customers'

arangox graph drop --name demo          # collections are kept
arangox graph drop --name demo --drop-collections
```

| Option | Form | Notes |
| --- | --- | --- |
| `--edge-definition` | `EDGE:FROM[,FROM...]->TO[,TO...]` | Repeatable. Mirrors `graph._relation(edge, from, to)`. |
| `--orphan-collection` | `COLLECTION` | Repeatable. A vertex collection in no edge definition. |
| `--overwrite` | — | Replace an existing graph; its collections and documents are untouched. |

Collections named in a definition are **created if missing**, so a graph can
be declared before its data is loaded. Creating a graph that already exists is
refused rather than silently replaced — pass `--overwrite` to replace it, which
drops only the definition. `graph drop` is idempotent: dropping a graph that is
not there succeeds, so a teardown step can run unconditionally.

## CSV/TSV dialect

This section and the next describe options of [`arangox import`](#arangox-import).

A delimited file in the wild is often not comma-separated with a header on the
first line. These options match `arangoimport`'s, verified by loading the same
fixtures through both tools and comparing what landed.

| Option | Default | Effect |
| --- | --- | --- |
| `--convert BOOL` | `true` | Detect `null`/`true`/`false`/numbers. `false` keeps every field as text. |
| `--null-value TEXT` | — | Store a field equal to TEXT as null, in every column (see below). Not an `arangoimport` option. |
| `--separator CHAR` | `,` csv, tab tsv | Field separator. Takes `\t`, `\n`, `\r`, `\\`, `\0`. |
| `--quote CHAR` | `"` | Quote character. |
| `--backslash-escape` | off | Escape quotes with `\` rather than `""`. |
| `--skip-lines N` | `0` | Discard N lines; the header is what follows. |
| `--headers-file FILE` | — | Header comes from this file; the data file has none. |
| `--ignore-missing` | off | Load a row whose field count differs from the header's. |

### Why `--convert false` matters

Type detection is **per value, not per column**. One column can therefore hold
a string in one row and a number in the next:

```
phone
0123456789   -> "0123456789"  (string: leading zero)
5551234      -> 5551234       (number)
555-1234     -> "555-1234"    (string)
```

That silently breaks an exact-match join or a blocking key on an identifier,
because `5551234` does not equal `"5551234"`. `--convert false` loads the whole
file as text, which is what you want whenever identifiers must compare exactly.
`--datatype` is more specific and still overrides it per column, so one numeric
column can be typed while the rest stay text.

### Telling NULL from an empty string: `--null-value`

A nullable text column has no exact setting without a marker. Detection turns
the text `true` into a boolean, and `--datatype COLUMN=string` turns a NULL into
`""`. If the file marks its NULLs, say how:

```bash
psql -c "COPY people TO STDOUT WITH (FORMAT csv, HEADER, NULL '__NULL__')" > people.csv
arangox import --collection people --input people.csv --create-collection \
  --translate id=_key --datatype zip=string --null-value __NULL__
```

| Field | `--datatype zip=string` alone | with `--null-value __NULL__` |
| --- | --- | --- |
| `00789` | `"00789"` | `"00789"` |
| `true` | `"true"` | `"true"` |
| *(empty)* | `""` | `""` |
| `__NULL__` | `"__NULL__"` | `null` |

- **It applies to every column**, whatever `--datatype` or `--convert` say. Only
  the marker is affected; every other field, an empty one included, loads as it
  would without the option.
- **The whole field must match exactly.** Case and spaces count.
- **Choose text that never occurs as data.** Quotes are removed before the
  comparison, so `"\N"` and `\N` are the same. PostgreSQL's CSV format quotes a
  real value that equals the marker to keep it apart; here it would be stored as
  null.
- **Quote the marker for the shell.** `--null-value '\N'` works, but an unquoted
  `\N` arrives as `N` and would turn every real `N` into null.
- **An edge row whose `_from` or `_to` is the marker is skipped** and counted in
  `skipped_no_edge`, as an empty endpoint is. A `_key` that is the marker is
  rejected by the server, as an empty one is.
- **In a `--merge-attributes` template** the marker contributes nothing, as an
  empty field does.
- **With `--backslash-escape`**, an unquoted `\N` matches, which is how MySQL
  writes NULL. A quoted `"\N"` has already been unescaped to `N` and does not.
- **An empty marker (`--null-value ''`)** makes every empty field null, even in a
  string column. A quoted `""` becomes null too.
- **A marker that starts with `-`** needs the `=` form: `--null-value=-999`.

### Large whole numbers keep every digit

Detection converts a whole number only when the conversion is exact. The
verified ranges, measured against ArangoDB 3.12:

| Written in the CSV | Stored as | Why |
| --- | --- | --- |
| up to `9223372036854775807` | number (`i64`) | exact |
| up to `18446744073709551615` | number (`u64`) | exact — `u64::MAX` round-trips through the server |
| anything longer | **string, as written** | no exact form exists; a float would drop digits |
| below `-9223372036854775808` | **string, as written** | too small for `i64`, not a `u64` |
| `1.5`, `1e30` | number (float) | written as a float, so converted as one |

The ranges are stated here rather than in the requirement because they depend
on what the server stores exactly, not on what Rust offers. Measured before the fix:
`10000000000000000001` was stored as `10000000000000000000`, and a 30-digit
value as `1.2345678901234568e+29` — no error, no warning, and the count and
exit code both looked clean. Use `--datatype COLUMN=string` or `--convert false` if
you want such a column as text regardless of its width.

`--datatype COLUMN=number` follows the same rule rather than overriding it: it
converts the `i64` and `u64` bands exactly, and **refuses** a whole number past
`u64::MAX` instead of rounding it, naming `--datatype COLUMN=string` in the
error. Pinning a column's type is what you do to avoid surprises, so it is the
last place a silent rounding belongs. A value written as a float still converts
as one.

### Ragged rows are an error

A row whose field count differs from the header's is refused, which matches
`arangoimport`. Previously such a row loaded silently: a short row produced a
document with attributes missing, and a long row discarded the surplus, neither
visible in a count or an exit code. `--ignore-missing` restores the permissive
behaviour where a source genuinely has optional trailing columns.

### Errors name the line to look at

A parse error reports the physical line of the offending row, so a failure part
way through a large file points at somewhere you can open:

```
error: parse error at line 40317: row has 3 field(s) but the header declares 4;
pass --ignore-missing to load it anyway (surplus fields are dropped and absent
ones omitted)
```

The number counts lines in the file as your editor does, not rows processed:
lines discarded by `--skip-lines` are included, a header supplied by
`--headers-file` is not (it is not in the file), and a quoted field containing
newlines advances the count by every line it spans.

**One exception.** Blank lines are not counted. The CSV parser discards them
without reporting that it did, so after a blank line the reported number is low
by the number of blanks above it: with three blank lines earlier in the file,
look three lines further down. JSONL is not affected; its blank lines are
counted.

Errors about input that has no lines to point at name the position another way
— `edge document 12 is missing '_from'`, `invalid JSON array element 7: …` — since
an edge document or an element of a single-line JSON array has no line of its
own.

### Blank lines are skipped

A line with nothing on it is ignored rather than loaded as a row, as Python's
`csv.DictReader` does. Extra newlines at the end of a file are therefore
harmless rather than phantom rows.

The consequence worth knowing: in a single-column file there is no way to tell
a row holding an empty value from a separator line, so write an explicit empty
string to load one.

| Written in the CSV | Loaded as |
|---|---|
| an empty line | nothing — the line is skipped |
| `""` | a row whose value is `null` |
| a line holding only a space | a row whose value is `" "` |

In a multi-column file a blank line is skipped too, rather than being refused
as a ragged row — it carries no fields to be short of.

## CSV/TSV column reshaping

A CSV dump rarely has the shape the target graph needs. These four options
reshape columns during the load and are named to match `arangoimport`, so a
generated script can use either tool. They apply to CSV/TSV only; JSON and
JSONL documents already carry their own names and types.

| Option | Form | Effect |
| --- | --- | --- |
| `--datatype` | `COLUMN=string\|number\|boolean` | Force a column's type instead of detecting it |
| `--translate` | `SOURCE=TARGET` | Rename a column |
| `--merge-attributes` | `TARGET=[a]_[b]` | Build an attribute from others; brackets are column refs, the rest is literal |
| `--remove-attribute` | `COLUMN` | Drop a column |

All four are repeatable. Order of operations, matching `arangoimport`: detect
types, then merge, then rename, then remove. Merging before renaming is what
lets a template reference a column that is also being renamed.

An empty or null column adds nothing to a merged value. So do not build `_from`
or `_to` from several columns if one of them can be empty: `[a]_[b]` then gives
an ID such as `parents/x_`, and the row gets an edge to a document that does not
exist. A single empty column is [skipped instead](#edge-rows-with-no-link).

```bash
# A PG dump whose primary key must become _key, dropping a payload column
arangox import --collection people --input people.csv --create-collection \
  --translate 'person_id=_key' --datatype 'person_id=string' \
  --remove-attribute internal_notes

# A composite key from two columns
arangox import --collection orders --input orders.csv --create-collection \
  --merge-attributes '_key=[order_id]_[line_no]'

# An edge file projected out of a wide table
arangox import --collection knows --input rel.csv --create-collection --edge \
  --translate 'src=_from' --translate 'dst=_to' \
  --from-collection-prefix people --to-collection-prefix people \
  --remove-attribute payload
```

### Reserved attributes are always strings

`_key`, `_from`, `_to` and `_id` are never type-detected: they take their
column's raw text. ArangoDB rejects a numeric `_key` outright ("illegal
document key", error 1221), and an edge needs `collection/key` strings, so a
CSV with numeric identifiers would otherwise be unloadable. No `--datatype` is
needed for these.

### An empty field becomes null, not an absent attribute

Given an empty CSV field, this tool stores `"note": null`; `arangoimport`
omits the attribute entirely. Most AQL comparisons cannot tell the two apart
(`d.note == null` is true either way), but `HAS(d, "note")` and
`ATTRIBUTES(d)` can, so a query written against one tool's output may behave
differently against the other's.

Storing null is the deliberate choice: the column exists in the source and the
row has no value for it, which is what null means. It also matches what the
streaming and JSONL paths produce, so one dataset does not change shape
depending on which route loaded it.

### Edge rows with no link

A relational export writes an empty field for an optional foreign key that has
no value. Such a row carries no edge, so it is **skipped** rather than treated
as malformed — failing would make an ordinary nullable foreign key unloadable,
costing the whole edge collection for one missing link.

Skips are counted and reported, in the text summary and as `skipped_no_edge`
in `--output-format json`. The count is normal for an optional key and worth
investigating for a required one; `arangoimport` performs the same skip but
reports it only as a warning.

A **missing** `_from`/`_to` attribute is still a hard error. That is a mapping
mistake rather than per-row data — it would affect every row — so it fails
immediately instead of silently skipping the entire file. A non-empty but
malformed endpoint (a bare key with no prefix configured) also still fails.

### Zero-padded values: a deliberate difference, and a bug avoided

`arangoimport` coerces a numeric-looking column to a number, which **drops
leading zeros**: `00789` is stored as `789`. This tool keeps `00789` as a
string, because silently renumbering a ZIP code or a zero-padded part number is
data loss. Where byte-for-byte parity matters, `--datatype COLUMN=string` makes
the two agree.

### A value a column's declared type cannot hold

`arangoimport` builds its request body by substituting the raw CSV token. When
the token is not a legal JSON value for the type you asked for, the body is
malformed, it fails to parse its own payload, and it **discards that row** —
then **exits 0**, so a generated script running under `set -euo pipefail`
continues and reports success with a row missing.

The most reachable case is an empty field in a column typed as a number:

```
WARNING at position 3: invalid JSON type (expecting object, probably parse error),
offending context: ["2",]
created: 2          <- three rows were read
```

A zero-padded value does the same (`["1003",00042,...]` — `00042` is not a
legal JSON number). Both verified against ArangoDB 3.12.4.

This tool keeps the row in both cases: an empty field becomes `null`, and
`00042` parses to `42`. A **non-empty** value that cannot be converted — say
`abc` in a column typed `number` — is an error naming the column, the value and
the flag that asked for the type.

Note the asymmetry: an empty field is converted to `null` rather than reported,
including in a column the source schema declares NOT NULL. That is deliberate —
an empty CSV field genuinely means "no value", and `null` is the faithful
representation — but it does mean a required column arriving empty is recorded
rather than flagged. Use `--datatype COLUMN=string` if you would rather keep
the empty string.

## Connection options (all subcommands)

Give one credential source: a username and password, the server's JWT secret, or
a token you already hold. Two at once is an error that names both. See
[`docs/authentication.md`](authentication.md) for when to use each.

| Flag | Default | Description |
| --- | --- | --- |
| `--endpoint` | `http://localhost:8529` | ArangoDB endpoint URL. |
| `--database` | `_system` | Target database. |
| `--username` | — | User to log in as. |
| `--password-env VAR` | — | Env var holding the password. |
| `--auth MODE` | `basic` | With a username and password: `basic` sends them with each request; `jwt` logs in once and uses the token, renewing it before it expires. |
| `--jwt-secret-file FILE` | — | File holding the server's JWT secret (`--server.jwt-secret-keyfile`). `arangox` makes its own **superuser** token from it. |
| `--jwt-secret-env VAR` | — | The same secret, from an env var. |
| `--auth-token-env VAR` | — | Env var holding a JWT/bearer token. It cannot be renewed, so a long operation fails when it expires. |
| `--tls-ca FILE` | — | Custom CA bundle (PEM). |
| `--insecure` | off | Disable TLS verification (dev only). |
| `--request-timeout-secs` | `120` | Per-request timeout. |
| `--max-retries` | `5` | Max attempts (incl. the first) per retryable request. |
| `--max-retry-delay-secs` | `30` | Cap on any single backoff interval. |

## `arangox import`

Bulk-import CSV, TSV, JSON, or JSONL into a collection.

| Flag | Default | Description |
| --- | --- | --- |
| `--collection` | required | Target collection. |
| `--input` | required | File path, `-` (stdin), or a storage URI. |
| `--format FORMAT` | inferred | `csv`/`tsv`/`json`/`jsonl`; required for stdin. |
| `--compression` | `auto` | `auto`/`none`/`gzip`/`zstd` (auto detects from extension). |
| `--create-collection` | off | Create the collection if missing. |
| `--edge` | off | Treat as an edge collection. |
| `--on-duplicate` | `error` | `error`/`update`/`replace`/`ignore`. |
| `--overwrite` | off | Empty the collection once, before the first batch (see below). |
| `--from-collection-prefix` / `--to-collection-prefix` | — | Prefix for unqualified `_from`/`_to` (edges). |
| `--batch-size-bytes` / `--max-docs` | tuned | Batch limits. |
| `--threads` | auto | Concurrent sender workers. |
| `--max-in-flight-bytes` | tuned | Global cap on buffered bytes in flight. |
| `--no-adaptive` | off | Disable the rate-limit-aware concurrency governor. |
| `--checkpoint URI` | — | Enable resumable import (see [resume.md](resume.md)). |

### What `--overwrite` does, and when

The collection is emptied once, just before the first batch is sent. Its indexes
and properties are kept.

- **It is not atomic.** If the import fails after that point, the old documents
  are gone and the collection holds only what was loaded so far.
- **Nothing is deleted if no batch is ever ready to send.** Empty input, or
  input with an error in its first batch, leaves the collection as it was.
- **Resuming does not empty it again.** With `--checkpoint`, a re-run that finds
  committed batches keeps them and continues. To start over, delete the
  checkpoint first.

## `arangox export`

Export a collection or an AQL query to JSONL, JSON, or CSV.

| Flag | Default | Description |
| --- | --- | --- |
| `--collection` | — | Collection to export (exclusive with `--query`). |
| `--query` | — | AQL query to export (exclusive with `--collection`). |
| `--bind-vars JSON` | — | Bind variables for `--query`. |
| `--output` | required | File path, `file://`, or a storage URI. |
| `--format` | `jsonl` | `jsonl`/`json`/`csv`. Not inferred from the file name, so writing CSV needs `--format csv`. |
| `--fields a,b,c` | — | Projected fields (required for CSV). |
| `--compression` | `auto` | `auto`/`none`/`gzip`/`zstd`. |
| `--batch-size` | `10000` | Cursor batch size. |
| `--split-bytes BYTES` | — | Split into standalone parts + a manifest. |

## `arangox dump`

Dump a database (or all databases) to a directory or object-store prefix.

| Flag | Default | Description |
| --- | --- | --- |
| `--output` | required | Dump root: directory, `file://`, or a storage URI. |
| `--compression` | `none` | Data-artifact compression. |
| `--include-system` | off | Include system collections. |
| `--all-databases` | off | Dump every accessible database under `databases/{name}/`. |
| `--include-collections REGEX` | — | Only matching collections. |
| `--exclude-collections REGEX` | — | Skip matching collections (after include). |
| `--batch-ttl-secs` | `600` | Replication-snapshot keep-alive interval. |

## `arangox restore`

Restore a database from a dump.

| Flag | Default | Description |
| --- | --- | --- |
| `--input` | required | Dump root: directory, `file://`, or a storage URI. |
| `--create-database` | off | Create the target DB first (single-DB dumps). |
| `--overwrite` | off | Replace existing collections. |
| `--checkpoint URI` | — | Enable resumable restore (see [resume.md](resume.md)). |

## `arangox rdf import`

Bulk-import RDF (N-Triples/N-Quads/Turtle) into a property graph. See
[`docs/rdf-model.md`](rdf-model.md) for the data model.

| Flag | Default | Description |
| --- | --- | --- |
| `--input` | required | File path, `-` (stdin), or a storage URI. |
| `--format FORMAT` | inferred | `ntriples`/`nt`, `nquads`/`nq`, `turtle`/`ttl`. |
| `--graph-model` | `pgt` | `pgt` (property graph) or `rpt` (topology-preserving). |
| `--vertex-collection` | required | Vertex collection (PGT) / base name (RPT). |
| `--edge-collection` | required | Edge collection for predicate statements. |
| `--literal-policy` | `no-literals` | `no-literals`/`vertex-property`/`materialize` (PGT only). |
| `--named-graph` | `ignore` | `ignore`/`property`/`collection` (N-Quads routing). |
| `--blank-node-scope SCOPE` | input path | Provenance scope for blank-node keys (empty = legacy). |
| `--compression` | `auto` | `auto`/`none`/`gzip`/`zstd`. |
| `--batch-size-bytes` / `--max-docs` / `--threads` / `--max-in-flight-bytes` | tuned | Batching/concurrency, as for `import`. |

## Machine-readable output

With the global `--output-format json` option, for programs that run `arangox`:

- **stdout** holds one JSON object, the result.
- **stderr** holds one JSON object per line: progress events, then an error
  object if the command fails.

```bash
arangox --output-format json import --collection users --input users.jsonl
```

stdout:

```json
{"batches":10,"bytes_sent":123456,"collection":"users","created":1000,"docs_per_sec":813.0,"documents_sent":1000,"elapsed_secs":1.23,"empty":0,"errors":0,"ignored":0,"operation":"import","skipped_no_edge":0,"status":"ok","updated":0}
```

stderr:

```json
{"event":"started","operation":"import"}
{"event":"progress","bytes_read":0,"bytes_written":65536,"documents":600,"batches":6,"server_errors":0,"retries":0,"elapsed_secs":1.0}
{"event":"finished","bytes_read":0,"bytes_written":123456,"documents":1000,"batches":10,"server_errors":0,"retries":0,"elapsed_secs":1.23}
```

`import` and single-file `export` report progress about once a second. `dump`,
`restore` and split `export` report after each collection or part. `graph`
prints only its result.

If the server rejects documents, `import` still prints its result, with
`"status":"completed_with_errors"` and the number in `errors`, and exits 1.

## Exit status

`0` on success. On failure, including when the server rejects any document of an
import, the process exits non-zero and prints `error: <msg>` (text mode) or
`{"status":"error","message":"<msg>"}` (JSON mode) on stderr.
