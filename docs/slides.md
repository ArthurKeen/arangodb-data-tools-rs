# arangodb-data-tools-rs — Slide Source

Source of truth for [`deck.html`](deck.html). One `##` heading per slide.

---

## arangodb-data-tools-rs

**Bulk data for ArangoDB — streaming, resumable, object-store native**

Import · Export · Dump · Restore · RDF · Named graphs

Alpha · v0.1.5 · 2026-12-29

---

## The problem

ArangoDB's official client tools are capable, but they assume:

- **Local filesystem output.** No path to S3, GCS, or Azure without staging.
- **Blocking I/O.** Memory grows with input; no explicit backpressure.
- **Limited resumability.** A failed 10-hour import starts over.
- **Thin observability.** Hard to drive from another program.

A backup that cannot stream to object storage is a backup with a staging problem.

---

## What we built

Nine Rust crates. One CLI: `arangox`.

| | |
|---|---|
| **import** | CSV/TSV/JSON/JSONL, bounded batching, adaptive concurrency |
| **export** | AQL cursors → JSONL/JSON/CSV, compression, size-split |
| **dump** | Replication-snapshot, manifest-driven, single-server |
| **restore** | Manifest-driven, resumable, fingerprint-bound |
| **rdf** | N-Triples/N-Quads/Turtle → property graph |
| **graph** | Create or drop a named graph, without `arangosh` |

Five storage schemes behind one abstraction: local, S3, SeaweedFS, GCS, Azure.

---

## Design bet 1 — the manifest is canonical

Every dump and split export writes a manifest enumerating each artifact with its
format, compression, byte size, and checksum.

It is written **last**.

- Restore never guesses a filename.
- A truncated transfer is *detectably* incomplete, not quietly partial.
- The format carries an explicit version from day one.

---

## Design bet 2 — resume that works on streams

Import checkpoints **deterministic batch indices**, not byte offsets.

Identical input + identical batching config → identical batch sequence.
So a restart re-derives the same batches and skips committed ones.

- Works for **non-seekable** sources — stdin, pipes, streams.
- A contiguous high-water mark means concurrent out-of-order sends can never
  advance the checkpoint past an unacknowledged batch.
- Restore resumes the same way, and refuses a checkpoint from a different dump
  by manifest fingerprint.

The spec asked for byte offsets on seekable sources only. The implementation is
strictly more general — so we patched the spec.

---

## Design bet 3 — fail loudly, never misbehave quietly

`arangox dump` probes the server's deployment role **before** writing anything.

Coordinator, DB-Server, or agent → refuse, naming the role.

> Cluster-aware dump is post-MVP. The single-server path cannot guarantee
> completeness across shards — so it does not run and pretend.

An import with any rejected document exits 1; `arangoimport` exits 0.

Restore refuses dumps whose manifest declares encryption or VelocyPack. An *inconclusive* probe warns and
proceeds, rather than blocking single-server users over a diagnostic call.

---

## Where it stands

**373 tests pass · 0 fail · clippy clean at `-D warnings`**

CI against a live ArangoDB 3.12, weekly cross-backend matrix.
~17,400 lines of Rust across 9 crates. Six releases tagged, latest `v0.1.5`.

Audited against its own PRD, requirement by requirement:

| Implemented | Partial | Missing |
|---:|---:|---:|
| **98** | **20** | **15** |

of 134 requirements, one of them out of scope. Every open gap tracked individually.

---

## What the audit found (October 2026)

The same defect, six times:

> A capability is implemented and unit-tested at the type layer —
> then **never called** from any production path.

- `put_if_absent` — tested, uncalled → concurrent dumps silently overwrote *(now fixed)*
- View definitions — parsed, modeled, never written *(now fixed)*
- Three error-context builders — uncalled *(one now used)*
- The redaction helper — uncalled, though its job was done elsewhere *(now shared)*
- Two progress counters — always reported `0` *(now fixed)*

Every one passes its tests. **A unit test proves the unit works. It proves nothing
about whether anything calls it.**

---

## The honest limitations

Ranked by consequence, not effort:

1. **Custom analyzers are not dumped.** A view using one restores *without error*,
   then fails at query time. The narrowest remaining correctness gap.
2. **No `arangodump`/`arangorestore` interop**, either direction.
3. **No typed library builders** — a stated alpha criterion.
4. **Dump is single-server only** — and refuses clusters rather than guessing.

"Alpha" is not a disclosure. A tracking ID and a named failure mode is.

---

## What's next

| Priority | Work |
|---|---|
| **P0** | Custom analyzers; recognize encrypted `arangodump` directories |
| **P1** | Typed library builders; `arangodump` interop (read direction first) |
| **P2** | Resumable dump; parallel dump protocol; text-mode progress |

Also waiting: the crates.io release.

---

## Links

**Repository**
github.com/arango-solutions-org/arangodb-data-tools-rs

**Graded audit** — `docs/scorecard.md`
**Status and sequencing** — `PROJECT_STATUS_SUMMARY.md`
**Requirements** — `RUST_ARANGODB_TOOLS_PRD.md`
