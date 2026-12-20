# Changelog

This project follows [Semantic Versioning](https://semver.org/). While the
major version is `0`, the **CLI flag surface** additionally carries the
compatibility promise described in the README: within a `0.x` series no flag is
renamed or removed and no flag changes meaning, so generated scripts keep
working across patch upgrades. Library APIs carry no such promise before `1.0`.

## v0.1.2 — 2026-12-19

### Fixed

- A whole number too large for a 64-bit integer silently lost digits. CSV type
  detection tried `i64` and then fell back to `f64`, so `10000000000000000001`
  was stored as `10000000000000000000` and a 30-digit value became
  `1.2345678901234568e+29`. Detection now also tries `u64`, which ArangoDB
  stores exactly, and keeps the text as written for a whole number beyond that
  — converting it could only lose digits. A value written with a decimal point
  or an exponent still converts, since a float is what the caller asked for.

  Found through r2g, which hit the same defect from the other side.

- The same digit loss survived on the explicit path: `--datatype COLUMN=number`
  still converted through `f64`, so a pinned column turned `18446744073709551615`
  into `1.8446744073709552e+19`. It now applies the same exactness rule, and
  refuses a whole number past `u64::MAX` — naming `--datatype COLUMN=string` in
  the error — rather than rounding it silently. Pinning a type is what a careful
  user does to avoid surprises, which made this the worse of the two paths to
  leave broken.

### Changed

- A whole number larger than `18446744073709551615` now arrives as a **string**
  where it previously arrived as a number. The old number was wrong — digits
  had already been dropped to fit a float — so nothing that was correct before
  becomes incorrect now, but a consumer doing arithmetic on such a column will
  see a string and should either widen its handling or pin the column with
  `--datatype COLUMN=string`. Values up to that bound are unaffected except
  that those above `9223372036854775807` are now exact rather than rounded.
  The CLI flag surface is unchanged, so generated scripts keep working.
- `--datatype COLUMN=number` now **fails the row** for a whole number past
  `u64::MAX` where it previously produced a rounded float. This turns a silent
  corruption into a loud, actionable error, but it is a new failure for any
  input that was quietly being mangled before — check such columns before
  upgrading if you pin them to `number`.

## v0.1.1 — 2026-12-13

### Added

- CSV/TSV dialect options matching `arangoimport`: `--convert`, `--separator`,
  `--quote`, `--backslash-escape`, `--skip-lines`, `--headers-file` and
  `--ignore-missing`. Without these, a file that is not comma-separated with a
  header on the first line could not be loaded at all. Parity confirmed by
  differential test: the same fixture through both tools, comparing the stored
  documents.
- `--convert false` loads every column as text. Type detection runs per value,
  so one column could otherwise hold `"0123456789"` in one row and the number
  `5551234` in the next — which silently breaks an exact-match join or blocking
  key on an identifier. `--datatype` is more specific and still wins per column.

### Fixed

- `import` reported `retries: 0` on every run. The retry counters were made
  real for `dump`, `restore` and `export` but `import` was missed — the command
  most likely to hit a retry. Verified through a proxy injecting three 503s.
- `Cargo.lock` pinned `pin-project-lite` 0.2.17, which is yanked.

### Changed

- **A ragged CSV/TSV row is now an error.** A row whose field count differs
  from the header's previously loaded silently: a short row produced a document
  with attributes missing, a long row discarded the surplus, and neither
  appeared in the count or the exit code. Three such rows reported "imported 3
  documents", `errors=0`, exit 0. `--ignore-missing` restores the permissive
  behaviour for a source with genuinely optional trailing columns.

  This is a default change within `0.1.x`, which the compatibility promise
  allows only where the current default is a defect. Silently storing a
  document that does not match its source is such a defect.

### Testing

- Content-fidelity suites for import, export and dump/restore. The live tests
  previously asserted that data *arrived* — counts, summary numbers, key sets —
  and never that it arrived *correct*; a defect loading the right number of
  documents with wrong values would have passed all of them. They now read
  documents back and compare values and JSON types against the source.

### Documentation

- The PRD now describes the CSV dialect and reshaping rules, named graphs, the
  edge-endpoint skip, the differential-test requirement, and the CLI
  compatibility policy — all behaviour that had shipped without being specified.

## v0.1.0 — 2026-10-19

First tagged release. Alpha: the CLI is usable and its flags are stable within
`0.1.x`; library APIs will still change.

### Added

- `import` — streaming bulk load of CSV, TSV, JSON and JSONL from a file,
  stdin, or object storage, with bounded memory, adaptive concurrency under
  server pushback, and resume from deterministic batch checkpoints that work on
  non-seekable sources such as a pipe.
- CSV/TSV column reshaping during the load: `--datatype`, `--translate`,
  `--merge-attributes`, `--remove-attribute`, named to match `arangoimport` so
  a generated script runs against either tool.
- `export` — collection or AQL output to JSONL, JSON or CSV, with compression
  and size-bounded splitting.
- `dump` / `restore` — manifest-driven, resumable, with search views and a
  conditional destination claim that prevents two dumps interleaving.
- `rdf` — N-Triples, N-Quads and Turtle into a property graph (PGT and RPT).
- `graph create` / `graph drop` — named graphs over existing collections, so a
  load no longer needs `arangosh` for its final step.
- Authentication: basic, user JWT via `/_open/auth`, and superuser JWT minted
  from the server's JWT secret, each refreshed before expiry.
- Storage backends: local filesystem, S3-compatible, GCS and Azure.

### Known limitations

See the README. The notable ones: custom analyzers are not dumped; there is no
interoperability with `arangodump`/`arangorestore` in either direction; dump is
single-server and refuses a cluster by name rather than guessing.

### Deliberate differences from `arangoimport`

- A zero-padded value such as `00789` is kept as text rather than coerced to
  `789`.
- An empty field becomes `null` rather than an absent attribute.
- A row whose edge endpoint is empty is skipped and **counted**, where
  `arangoimport` reports it only as a capped warning.
- A value that cannot be converted to a requested type is an error naming the
  column and the flag, never a discarded row.
