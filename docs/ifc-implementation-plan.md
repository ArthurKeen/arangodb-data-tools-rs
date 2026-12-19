# IFC import — implementation plan

**Status:** proposed. One command, `arangox ifc import`, in this MIT repository. The reader is ours. `ifc-step` and the rest of the OpenBIM.rs stack are not dependencies. The PRD text is [`docs/prd-patches/NEW-ifc-import.md`](prd-patches/NEW-ifc-import.md) and is not applied. The decision record is [`docs/sessions/IFC.md`](sessions/IFC.md).

This plan is the schedule, the implementation, and the tests for that patch. Effort is one engineer. Days are working days after the previous phase's exit, not a calendar commitment.

## What the investigation changed

The session note is right about where the load belongs, and wrong about two mechanisms. The plan follows the measurements.

**Parser.** `ifc-step` 0.6.5 (crates.io, 2026-11-09, repository `openbimrs/ifc`) reads a `.ifc` file into an `ifc_model::Model`. A strict read validates every record, then decodes an entity on first access. The model keeps the source, or a memory map from a path read. There is no API that yields instances and drops the file. Geometry is not a side channel: `IfcCartesianPoint` and the other representation items are records in the same file. The crate does not tessellate them.

**License and toolchain.** `ifc-step` 0.6.5, `openbim-step` 0.11.4, and `ifc-model` 0.4.8 are each `AGPL-3.0-or-later OR LicenseRef-Commercial`. This repository is MIT. A second program was considered and rejected: two artifacts, a private interchange format, and a failure split across a pipe. The crate reads the physical file itself. Nothing in the workspace depends on those three crates, and the workspace `rust-version` stays 1.74.

**Reader.** A STEP physical file is a header plus records of the form `#id=TYPE(arguments);`. `GlobalId` is the first argument of `IfcRoot` because the published schema says so. The reader understands that syntax and a fixed table of attribute positions for the entity types the projection uses, for IFC2x3, IFC4, and IFC4X3. A type the table does not name is counted and dropped. That table is not an EXPRESS compiler. A commercial grant for `ifc-step` remains a later option if a file we must load uses syntax or a type the table cannot represent. It is not the plan.

**Import flags.** `import_documents` appends `overwrite=true` whenever `ImportOptions.overwrite` is set (`crates/arangodb-client/src/client.rs`). RDF never sets it, and uses `OnDuplicate::Ignore` (`crates/arangodb-rdf/src/lib.rs`, `import_into_stream`). Ignore will not refresh a `Name` that changed. IFC uses `OnDuplicate::Replace` and leaves `overwrite` false.

**Memory.** RDF keeps every vertex in a `DocStore` and streams edges through a bounded channel. It does not refuse a model that does not fit. IFC must not copy that map. Retaining the STEP source is the parser's design. Retaining a second JSON copy of every element is the failure mode to avoid.

**Seam to copy.** `arangodb-rdf` depends on `arangodb-import` and `arangodb-client`, and the CLI is a thin adapter (`crates/arangodb-tools-cli/src/commands/rdf.rs`). Named graphs already exist (`commands/graph.rs`). IFC adds a sibling crate. It does not add an `ImportFormat` variant (`crates/arangodb-import/src/format.rs` is JSON, JSONL, CSV, TSV only). It does not change R2G.

## Schedule

### Phase 0 — Read spike (2–3 days)

A throwaway reader, not a workspace crate yet. It scans one record at a time from a hand-written IFC4 file and, if one is available, a real customer file.

- Record `FILE_SCHEMA`, entity count, and how many records are representation items.
- Confirm the attribute positions for `GlobalId`, the containment and aggregation roles, and a property set, against the published schema for that file's IFC version.
- Confirm whether `IfcProperty` has a `GlobalId` in that schema. The property document key uses it when present, and a hash of element id + set name + property name when it does not.
- List any record syntax the throwaway reader refuses. That list is the Phase 2 work, not a reason to take `ifc-step`.
- Do not load ArangoDB in this phase.

**Exit.** A short note beside this plan: the schema string, the entity types the table must name, and the syntax the reader refused. No dependency on OpenBIM.rs.

### Phase 1 — Spec (no code)

Accept or edit [`docs/prd-patches/NEW-ifc-import.md`](prd-patches/NEW-ifc-import.md). The patch is applied to `RUST_ARANGODB_TOOLS_PRD.md` only by that review. Implementation starts after the spec is on the default branch, so a feature branch does not move the shared drift baseline.

**Exit.** The PRD contains §8.8 and Milestone 8. This plan's phase list matches that text.

### Phase 2 — Projection, no server (4–5 days)

New workspace member `crates/arangodb-ifc`, depending on `arangodb-tools-core`, `arangodb-client`, `arangodb-import`, and `serde_json`. No OpenBIM.rs crate.

Modules:

- `step.rs` — a physical-file reader that yields one record at a time: entity id, type name, arguments. Strings, enums, lists, and references. A record it cannot represent is an error that includes the entity id.
- `schema.rs` — read `FILE_SCHEMA`. Accept IFC2x3, IFC4, and IFC4X3. The error names the schema. The attribute-position table is keyed by schema version and entity type.
- `project.rs` — projection from that record stream to three streams of JSON documents: elements, relationships, properties. No HTTP. A representation record increments `geometry_skipped` and is dropped. A type the table does not name increments the inventory and is dropped.
- `inventory.rs` — the counts the projection reports.

Projection rules, matching the patch:

- **Element.** An `IfcObject`, `IfcTypeObject`, or `IfcContext`. `_key` is `GlobalId`. Attributes: `ifc_class`, `name`, `description`, and `tag` when the entity has them. Nothing else is copied onto the element.
- **Relationship.** An `IfcRelationship`. For each related object that is itself an element, one edge. `_key` is `{rel GlobalId}:{related GlobalId}`. `_from` is `{element collection}/{relating GlobalId}`. `_to` is `{element collection}/{related GlobalId}`. Attributes: `rel_class`, `relating_role`, `related_role`. One direction. No inverse edge.
- **Property.** A property reached from an element through `IfcRelDefinesByProperties`. Attributes: `element_key`, `pset_name`, `name`, `value`. `_key` is the property `GlobalId` when the schema gives it one, otherwise the hex of those three fields. The property is not an attribute of the element.
- **Skipped.** Representation items and placements (`IfcCartesianPoint`, `IfcLocalPlacement`, `IfcShapeRepresentation`, and the other `IfcRepresentationItem` subtypes the walk can name). Counted as `geometry_skipped`. Not documents.
- **Unexpanded.** A relationship end that is not an element. Counted as `unexpanded_endpoints`. Not an edge.

The reader drops a representation record when it sees the type name. It does not build a value for that record's arguments beyond what the count requires.

**Exit.** `cargo test -p arangodb-ifc` passes on the synthetic fixture in the testing section. No `ARANGO_ENDPOINT`.

### Phase 3 — Bulk load (3 days)

`import_ifc` in the crate:

1. Create the element collection as a document collection and the relationship collection as an edge collection if they are missing. Use the client path that sets the collection kind. A wrong kind is a bug the live test catches.
2. Create the property collection as a document collection.
3. Send each stream through `arangodb_import::run_import` with `OnDuplicate::Replace` and `overwrite: false`. Batch size and worker count are the same `BatchConfig` and `ConcurrencyConfig` RDF takes.
4. Return a summary: documents created and updated per collection, plus the inventory.

Do not accumulate the JSON documents. A batch is built, sent, and dropped. The reader holds one record at a time, plus the element keys it needs to resolve a relationship that points at an entity it has already passed. If the spike shows relationships before their targets, buffer element keys only, not geometry.

A document that was in the collection and is absent from this file stays. The summary does not claim the collection now equals the file.

**Exit.** The live tests in the testing section pass with `ARANGO_ENDPOINT` set.

### Phase 4 — CLI, inventory, named graph (2 days)

`crates/arangodb-tools-cli/src/commands/ifc.rs`, wired from `main.rs` the way `rdf` is. Flags:

```text
arangox ifc import
  --input <path | - | file:// | s3://>
  --element-collection ifc_elements
  --relationship-collection ifc_relationships
  --property-collection ifc_properties
  --graph <name>          optional
  --batch-size-bytes
  --max-docs
  --workers
```

Connection flags come from `ConnectionArgs`. There is no document `--overwrite`. Compression follows the RDF command for `.ifc.gz` if the storage helper already decompresses before the parser sees bytes. If it does not, Phase 4 reads uncompressed `.ifc` only and says so in the CLI help. Do not add a second decompressor.

`--graph` calls the existing graph create after the load succeeds: one edge definition, relationship collection from the element collection to itself. Failure to create the graph fails the command after the documents are already loaded, and the error says the data is loaded and the graph is not. It does not delete the documents.

Stdout inventory is the summary struct as JSON on the same output path the other commands use for machine-readable results.

**Exit.** A CLI test, in the style of `crates/arangodb-tools-cli/tests/cli_contract.rs`, rejects an unknown schema without a server when the library can do that from the header alone, and the help text lists the three collection flags and does not list a document `--overwrite`.

### Not scheduled

These stay out until something named in the patch's open questions asks for them.

- One document per STEP instance and one edge per reference.
- A conceptual model per IFC schema version, and the standard-versus-custom split that model would make possible.
- Deleting documents the new file dropped.
- An attributes-on-the-element mode.
- CIS/2, STEP AP242, a geometry kernel.
- Any change under `r2g`.

## Testing

Ground truth is the fixture, not a labeled customer model. The real file is the Phase 0 spike. CI does not need it, and does not need someone to mark piece marks.

### Synthetic fixture

Checked in as `crates/arangodb-ifc/tests/fixtures/min.ifc`. A valid IFC4 STEP file small enough to read in a unit test, containing at least:

| Entity | Role in the assertions |
|---|---|
| `IfcProject` | One element. `ifc_class` is `IfcProject`. |
| `IfcBuildingStorey` | One element. |
| `IfcBeam` | One element. `Name` and `Tag` land on `name` and `tag`. |
| `IfcRelContainedInSpatialStructure` | One edge. `_from` is the storey, `_to` is the beam, `rel_class` is that class. |
| `IfcRelAggregates` over the same pair, if the schema allows a second relationship, or a second pair | A second edge. The two `_key`s differ. |
| `IfcPropertySet` + `IfcPropertySingleValue` + `IfcRelDefinesByProperties` | One property document. The beam document has no attribute named by the property. |
| `IfcCartesianPoint` | Zero element documents. `geometry_skipped` is at least 1. |
| A relationship end that is not an element | `unexpanded_endpoints` is at least 1. Zero edges for that end. |

A second file, `not-ifc.ifc`, has `FILE_SCHEMA(('SOME_OTHER_SCHEMA'))` and a legal header. The projection returns the schema error and empty streams.

A third file is `min.ifc` with the beam's `Name` changed and the same `GlobalId`.

### Unit tests (Phase 2)

- The table above, field by field, including `_from` / `_to` prefixes.
- Two relationships between one pair produce two edges. The keys contain the relationship `GlobalId`.
- Property name is absent from the beam object.
- Schema error names `SOME_OTHER_SCHEMA`.
- Re-projecting the edited file yields the same beam `_key` and the new `name`.

### Mutation tests (Phase 2)

These exist so a projection that looks right on the happy fixture can still be shown to fail. Each one is a `#[cfg(test)]` hook or a test-only wrong builder, asserted to disagree with the fixture:

- Edge key built from the two element ids only. The two-relationship fixture collapses to one edge. The real builder must not.
- `geometry_skipped` forced to 0. The point fixture must not pass.
- `unexpanded_endpoints` forced to 0 while the bad end is present. The real builder must not.

### Live tests (Phase 3)

Gated like `crates/arangodb-rdf/tests/integration.rs`: return immediately when `ARANGO_ENDPOINT` is unset.

- Load `min.ifc`. Read the documents back with the client. Compare values and JSON types, not only counts.
- The relationship collection's kind is edge. The element and property collections are documents.
- Load the edited file. The beam count stays the same. The stored `name` is the new one. `created`/`updated` in the summary distinguish the two.
- Delete nothing: remove the beam from a copy of the fixture, reload, and assert the old beam document is still there. This pins the parked limit so a later "make the collection match the file" change cannot land silently.
- Confirm the request log or the options struct used by the sender has `overwrite == false` and `on_duplicate == replace`. A test that only checks the final count passes under `ignore` when the second file is identical, so the edited-name assertion is the one that matters.

### CLI tests (Phase 4)

- `--help` contains the three collection flags and the optional `--graph`.
- `--help` does not offer a document overwrite flag.
- The bad schema file exits nonzero, and stderr contains the schema name. This can run without ArangoDB because the header check happens before the client is used. Structure `import_ifc` so the schema check is reachable without a live server.

## Risks

| Risk | What will show it | Response |
|---|---|---|
| A customer file uses STEP syntax the reader refuses | Phase 0, the refused-record list | Extend `step.rs` for that syntax. Do not add `ifc-step`. |
| A required entity type has no row in the attribute table | The inventory count of unnamed types on the customer file | Add the row from the published schema for that IFC version. |
| `GlobalId` contains a character ArangoDB rejects in `_key` | Live test, first load | The IFC alphabet is the compressed GUID (`0-9`, `A-Z`, `a-z`, `_`, `$`). `$` is legal in a document key. If a file uses a different encoding, fail that entity with its id in the error rather than sanitizing silently. |
| A relationship has several relating objects, or the attribute positions differ by subtype | Phase 2, first real relationship class beyond containment | One edge per (relating, related) pair. Role names come from the table. Add a fixture per subtype as it appears. Do not special-case only containment and drop the others without an `unexpanded` count. |
| `overwrite` gets copied from the document importer out of habit | The live options assertion | Review the sender construction against `import_into_stream` and change `Ignore` to `Replace` on purpose. |
| Issue [arangodb-data-tools-rs#1](https://github.com/arango-solutions-org/arangodb-data-tools-rs/issues/1) is fixed by truncating once | IFC still must not set the flag | Replace-by-key is the update semantics. Truncate would wipe a collection another model shares. |

## Order of work

Phase 0, then the spec on the default branch, then Phases 2–4 on one branch. Phase 2 merges without the CLI if Phase 3 slips. The CLI does not merge before the live test, because a command that reports success on the wrong collection kind is the failure the live test is there to catch.
