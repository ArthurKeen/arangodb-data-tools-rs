# Project Scorecard — arangodb-data-tools-rs

_Figures updated: 2026-12-31, for release `v0.1.6`. The grades and the reasoning behind them
were last reviewed on 2026-10-06 (uncalled-capability sweep: destination guard, real retry counters,
error-context rendering, and a correction to the redaction finding. Earlier on 2026-10-05: JWT authentication implemented, and a
parse-time crash found in `dump`/`export` and fixed — see Authentication and the defect-shape
section)._

_Method: full requirement audit of `RUST_ARANGODB_TOOLS_PRD.md`
(every classification carrying a `file:line` citation checked mechanically against the source),
kept current as gaps are closed or requirements added: 130 requirements at the audit, 134 now.
Plus a live `cargo test --workspace` / `cargo clippy -- -D warnings` run on `v0.1.6`._

## Overall: **A− / the core is solid and honestly scoped; the gaps are in breadth, not in foundations**

Four data pipelines — import, export, dump, restore — plus an RDF loader and a five-scheme
storage abstraction are built, tested, and documented. The engineering discipline is real:
**375 tests pass, zero fail, clippy is clean under `-D warnings`**, and CI runs against a live
ArangoDB 3.12 service with a weekly cross-backend matrix.

The project is in alpha, with six tagged releases. What keeps it from going further is coverage
breadth. Its first four releases did have a serious defect: `import --overwrite` kept only the
last batch of a large import and reported success. That was fixed in `v0.1.4`. The silent data-loss
gap that dominated the August audit — search views parsed out of the inventory and then
dropped — is closed: views now dump and restore, in the two passes the server's own ordering
rules require, verified by a round-trip that queries the restored view rather than merely
checking it exists. What remains in that area is narrower and documented: custom analyzers are
not captured, so a view that uses one restores without error and then fails at query time.

| Dimension | Grade | One-line |
|---|---|---|
| PRD requirement coverage | B+ | 98 of 134 implemented; 20 partial, 15 missing, 1 explicitly out of scope |
| Core pipeline correctness | A− | Bounded backpressure, deterministic batch-index resume, manifest-last writes; dump refuses clusters by role |
| Backup completeness | B+ | Collections, indexes, data and search views all round-trip. Custom analyzers are not dumped, so a view using one restores without error but cannot be queried |
| Interoperability | D | Neither direction of `arangodump`/`arangorestore` compatibility exists; honestly disclosed, but a headline PRD goal |
| Engineering quality | A | 375 tests green, clippy clean at `-D warnings`, live-server CI. Content-fidelity tests compare restored, exported and imported documents against the source field by field and type by type, not merely by count |
| Observability | A− | Structured JSON results and NDJSON progress on the five data subcommands; retry and server-error counters are now real, and a non-ArangoDB error body (a proxy's HTML page) is surfaced instead of discarded |
| Security posture | A | Secrets never on argv or in process listings, TLS verified by default, `Secret` blocks `Debug`/`Display`, four explicit auth modes with conflicts refused, and AQL queries and bind variables redacted from `Debug` with a test that fails if the impl is replaced by a derive |
| Library ergonomics | C+ | Crates are clean and documented, but the typed builders the PRD names as an alpha criterion are not built |
| Documentation honesty | A | Every known limit is written down; no capability is claimed that the audit could not evidence |

## Requirement coverage

Measured against the 134 requirements extracted from PRD §8–§17, §21, and the §18 milestones.

| Status | Count | Meaning |
|---|---:|---|
| Implemented | 98 | Evidenced by a verified `file:line` citation |
| Partial | 20 | Capability present but incomplete against the requirement as written |
| Missing | 15 | No implementation |
| Out of scope | 1 | Explicitly excluded |

All 35 open gaps are tracked as individual alerts rather than aggregated into a backlog
number, so each one carries its own evidence and failure description.

## What is built

**Import.** Streaming CSV/TSV/JSON/JSONL with bounded batching, an adaptive sender pool that
halves concurrency under `429`/`503` or slow round trips and recovers as pressure eases, and
resume from deterministic batch-index checkpoints that works for any source — including
non-seekable stdin, which the original requirement had excluded. CSV columns can be typed,
renamed, merged and dropped during the load, and `--null-value` keeps NULL apart from an empty
string.

**Export.** AQL-cursor-driven export to JSONL/JSON/CSV with optional compression and
size-bounded splitting, where each part is a standalone valid document in its format.

**Dump and restore.** A replication-batch snapshot taken before the inventory read, so a dump
is point-in-time consistent per collection and mutually consistent across collections within
one database. The manifest is written last and is the canonical source of truth — restore
never guesses a filename. Restore is resumable and refuses a checkpoint belonging to a
different dump by manifest fingerprint.

**Safety rails that fail loudly.** Dump probes the server's deployment role and refuses a
cluster coordinator, DB-Server, or agent, naming the role. Restore refuses dumps
whose manifest declares encryption or VelocyPack. An inconclusive role probe warns and proceeds rather than blocking
single-server users over a diagnostic call.

**Authentication.** Four credential modes with exactly one selectable at a time: basic, user
JWT via `POST /_open/auth`, superuser JWT minted locally from the server's JWT secret (the
equivalent of `--server.jwt-secret-keyfile`), and a caller-supplied token. The two JWT modes
track token expiry and refresh before it lapses — ArangoDB issues one-hour tokens, shorter than
many dumps — and retry once on a 401 before failing with a message naming the mode and what to
check. Conflicting credential flags are refused by name rather than silently resolved. The exact
claim requirements are documented in `docs/authentication.md`, verified against 3.12.4.

**Storage.** One `ObjectStore` abstraction behind five schemes — local filesystem, S3-compatible
(including SeaweedFS), GCS, and Azure — with credentials resolved from each backend's standard
environment variables and never from the command line.

**RDF.** N-Triples, N-Quads, and Turtle bulk-loaded into a property graph under two models
(PGT and RPT), with deterministic hashed keys so re-importing is idempotent.

## What is not built

Ranked by consequence rather than by effort.

1. **Custom analyzers are not dumped.** Views round-trip, but an analyzer a view references
   does not. The view restores without error — ArangoDB accepts the definitions embedded in
   its links — and then fails at query time with `Unable to look up analyzer`. This is now the
   narrowest remaining correctness gap in backup completeness.
2. **No `arangodump`/`arangorestore` interoperability.** Reading official dumps, producing the
   conventional on-disk layout, writing `dump.json`-style metadata, and both compatibility
   test directions are all absent. The PRD scopes this as best-effort, and the README says
   plainly that it does not work — but it is a stated goal with nothing behind it.
3. **No typed library builders.** Import, export, dump, and restore are functions over option
   structs, several carrying `#[allow(clippy::too_many_arguments)]`. The PRD names typed
   builders as a first-alpha acceptance criterion, and the API sketch in §14 does not compile
   against the real crates.
4. **The `ENCRYPTION` marker file is never read.** An encrypted dump is caught only when its
   manifest declares encryption, which an official ArangoDB dump directory does not have.
5. **Restore ordering is incomplete.** `distributeShardsLike` prototypes, `_analyzers` first,
   and `_users` last are all unimplemented. Restoring `_users` mid-run can invalidate the
   credentials the restore is running under.
6. **Resumable dump does not exist.** Import and restore both resume; dump restarts from zero.
   The PRD asks for symmetry here and calls it a first-class capability.

## A recurring defect shape

The audit found the same failure six times, and it is worth naming because it is the pattern
most likely to recur: **a capability is modeled and unit-tested at the type layer, then never
called from any production path.**

`put_if_absent` was implemented on both storage backends and tested, while manifests and
checkpoints were written with unconditional puts — so two concurrent dumps to one prefix
overwrote each other silently. **Now closed**: a dump claims its destination with a
conditional create before writing anything. `Inventory.views` and `ArtifactKind::View` are the view gap
above, since closed. Of the three unused `ErrorContext` builders, `server_response` is **now used** — and the
context is rendered at all, which it previously was not, so setting it had been invisible.
`object_path` and `byte_range` remain unused: storage failures surface as `Error::Io`, which
has no context slot, and giving it one is a larger change than this sweep. The shared redaction helper was never called — but this one was **overstated in the original
audit, and the correction matters more than the finding**. `CursorRequest` already had a
manual `Debug` impl that redacts both the query and the bind variables; the protection was
real, it simply used a local `"<redacted>"` literal instead of the shared constant. The audit
recorded it as "the requirement holds by accident rather than by enforcement", which was
wrong. It is now one constant with a test that fails if someone swaps the impl for a derive. `ProgressCounters` had no
increment path for `server_errors` and never called `add_retries`, so both fields were hard
`0` in every progress event emitted. **Now closed**, for `import` last, in `v0.1.1`.

A seventh instance surfaced later the same day, and it is the most serious of the set because
it was not a silent gap but an outright crash. The global `--output text|json` flag was declared
`global = true` while `dump` and `export` each declared their own `--output` destination path.
Clap resolves arguments by an id derived from the field name, so both resolved to `output` with
different types and **every `arangox dump` and `arangox export` invocation panicked at parse
time** — including the quickstart in the project's own README. It survived because the single
CLI test exercised `import`, which has no `--output`. The global flag is now `--output-format`,
and `tests/cli_contract.rs` pins the distinction.

Every one of these passes its tests. Tests prove the unit works; they do not prove anything
calls it — and in the CLI case, nothing called the broken path at all. The cheap detection
method is to grep for public items with no non-test callers; it located roughly six gaps faster
than reading feature code did. The CLI crash needed a different instrument: actually running
each documented invocation once.

## Verification

Everything in this document was checked rather than recalled:

```
cargo test --workspace      375 passed, 0 failed, 1 ignored
cargo clippy --workspace --all-targets -- -D warnings    clean
cargo fmt --all --check     clean
```

Scale: 9 crates, ~17,400 lines of Rust under `src/`, 19 integration test files. Seven releases,
`v0.1.0` to `v0.1.6`; the last is the first on crates.io.

Throughput, from `docs/benchmarks.md`: ~270,000 docs/s for `arangox import` against ~382,000
docs/s for `arangoimport` on a 200k-document JSONL fixture — but the two ran in different
environments (`arangox` on the host through a forwarded port and paying process startup;
`arangoimport` in-container), which favors `arangoimport`. The tool's internal timer reported
~457,000 docs/s for the same import. The honest reading is that it is in the same class and
clears the PRD's 50% floor; a clean head-to-head needs both tools co-located and has not been
run.

## What would move the grade

- Dumping and restoring custom analyzers would close the last correctness gap in backup
  completeness, and is the single highest-value change available.
- Either direction of `arangodump` interoperability, with the compatibility fixtures the PRD
  asks for, would move interoperability off D.
- Typed builders would clear the remaining §21 alpha criterion and make library ergonomics a B+.
- Resumable dump would match what import and restore already do.
