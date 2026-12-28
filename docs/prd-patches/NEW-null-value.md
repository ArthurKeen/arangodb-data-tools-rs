# PRD patch — ACCEPTED — new requirement: a NULL marker for delimited input

**delta_type:** new-requirement
**review_state:** ACCEPTED — applied 2026-12-28
**created:** 2026-12-27
**relates to:** §8.2 (delimited input), §13.2 (import CLI)
**source:** issue #3 on ArthurKeen/arangodb-data-tools-rs

## Observed

§8.2 covers type detection, per-column types and empty fields, but nothing lets
a file say which of its fields are NULL. A nullable text column therefore could
not be loaded exactly: detection retypes text such as `true`, forcing the column
to a string turns NULL into `""`, and a `\N` written by the source is stored as
two characters.

`--null-value TEXT` was implemented before the PRD was changed, so that the
wording below describes measured behavior:

- `crates/arangodb-import/src/reader/dialect.rs` — `DelimitedOptions::null_value`
- `crates/arangodb-import/src/reader/delimited.rs` — the check, made before typing
- `crates/arangodb-tools-cli/src/commands/import.rs` — the CLI option

## Patch as applied

Add to §8.2, after the requirement on explicit per-column type overrides:

> - Support a caller-supplied NULL marker for delimited input. A field exactly
>   equal to the marker is stored as `null` in every column, ahead of type
>   detection, any per-column type override and the raw-text rule for reserved
>   attributes. Every other field, an empty one included, keeps its normal
>   handling. Without a marker a nullable text column has no exact setting:
>   detection retypes text that looks like a boolean, and forcing the column to
>   a string turns NULL into an empty string. An edge endpoint equal to the
>   marker is a row with no edge, skipped and counted as an empty endpoint is.
>   Where the parser cannot report whether a field was quoted, the marker is
>   compared after unquoting, and the documentation must say that the marker may
>   not occur as real data.

In §13.2, change the sentence that introduces the CSV/TSV options to:

> CSV/TSV-only options, named after `arangoimport`'s except `--null-value`, which
> has no equivalent there. Dialect:

and add this line to the dialect block, after `--convert true|false`:

> `--null-value TEXT`

## Justification

This is a capability the PRD did not anticipate. It is the same class of defect
§8.2 already rules out elsewhere: a value silently stored as something other than
what the source held.

Matching after unquoting is a real limit, not a preference. PostgreSQL's CSV
format quotes a value that happens to equal the marker, and this tool cannot see
those quotes. Choosing a marker that is absent from the data avoids it, and that
was checked with a PostgreSQL 16 export: with `NULL '__NULL__'`, NULLs, empty
strings and the literal text `\N` all loaded exactly.
