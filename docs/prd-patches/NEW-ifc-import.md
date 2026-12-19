# PRD patch — PROPOSED — IFC bulk import

**delta_type:** new-requirement
**review_state:** proposed
**created:** 2026-12-16
**branch:** main
**commit:** f6ba28d
**relates to:** §2, §3, §4, §5, §7.8–§7.9, §8.2.1, §8.6 (sibling, not a change to RDF), §13, §16, §18, §19, §20
**full plan:** [`docs/ifc-implementation-plan.md`](../ifc-implementation-plan.md)
**decision record:** [`docs/sessions/IFC.md`](../sessions/IFC.md)

Do not apply this patch until it is reviewed. The crate does not depend on `ifc-step`. That stack is AGPL-or-commercial, and a second program was rejected.

## Observed

Nothing in the PRD describes Industry Foundation Classes. §8.2.1 already says a format that needs modeling choices is a sibling of `arangodb-rdf`, not another `ImportFormat`. RDF occupies that seam (`crates/arangodb-rdf`, `arangox rdf import`). A customer needs IFC models loaded as a graph. The decision record says the load belongs in this repository.

Measured while writing this patch, and not in the decision record:

- `ifc-step` 0.6.5 (crates.io, 2026-11-09) parses a STEP physical file into an `ifc_model::Model`. A strict read validates every record and decodes an entity on first access. The model keeps the source bytes, or a memory map when read from a path. It does not yield instances and then release the file. Geometry entities are ordinary STEP records in that model. There is no mesh kernel in the crate.
- The crate's license is `AGPL-3.0-or-later OR LicenseRef-Commercial`. This repository is MIT (`LICENSE`). No published `ifc-step` version is MIT.
- `ifc-step` 0.6.5 declares `rust-version` 1.99. This workspace advertises `rust-version` 1.74 (`Cargo.toml`). CI builds with stable (`rust-toolchain.toml`, `.github/workflows/ci.yml`), which is new enough to compile 1.99 code. A workspace build that depends on `ifc-step` still requires a 1.99 compiler.
- `arangox import --overwrite` sends `overwrite=true` on every `/_api/import` batch (`crates/arangodb-client/src/client.rs` `import_documents`). RDF avoids that flag and uses `onDuplicate=ignore` (`crates/arangodb-rdf/src/lib.rs` `import_into_stream`). Ignore does not refresh a document whose attributes changed. IFC needs `onDuplicate=replace` and must not set `overwrite`.
- RDF accumulates every vertex in memory (`DocStore` in `crates/arangodb-rdf/src/lib.rs`) and streams edges. It does not refuse a graph that does not fit. IFC must not copy the vertex map.

## Decision table

| Item | Who needs it | Depends on | Rough cost | Lost if parked | Recommendation |
|---|---|---|---|---|---|
| `ifc-step` and a second program | Anyone who ships `arangox` | OpenBIM.rs is AGPL-or-commercial | — | One command, one binary | **Drop.** The reader lives in this crate. A commercial grant is a later option if a file we must load uses syntax the reader cannot represent. |
| Crate, `arangox ifc import`, default graph | Customer | The read spike | About two weeks after the spike | No IFC load | **Accept** |
| Property documents, not attributes on the element | Queries on exporter-specific sets (Tekla, SDS/2, Revit) | The crate | Included in that two weeks | A document shape that changes with every model | **Accept** as the default |
| Inventory of classes, relationships, property sets, skipped geometry | The same load | The crate | One or two days | Custom sets are invisible | **Accept** |
| Refuse a non-IFC `FILE_SCHEMA`, naming it | The same load | The header | Small | A file bound to the wrong schema | **Accept** |
| `onDuplicate=replace`, never `overwrite` | A second import of the same model | Already measured | Small | Re-import keeps the last batch, or leaves stale attributes | **Accept** |
| Named graph via the existing `graph create` | Traversal after the load | `crates/arangodb-tools-cli/src/commands/graph.rs` | Half a day | The user runs `graph create` by hand | **Accept** |
| Lossless one-document-per-STEP-instance projection | A round trip. No consumer asked | The default graph | About a week | The file cannot be reconstructed | **Park** |
| One conceptual model per IFC schema version | Schema-analyzer consumers. None today | Their bundle shape | A separate project | The inventory still lists what the file contains | **Park** |
| Classifying property sets as standard or custom | The conceptual model | That model | — | Counts and names still print | **Park** with the model |
| Deleting documents the new file no longer contains | Refreshing a model in place | The set of keys seen this run | Several days | A removed beam remains until someone drops the collection | **Park.** The requirement states the limit |
| Geometry kernel, EXPRESS compiler, an IFC analyzer, R2G changes | Nobody in this request | Other codebases | — | — | **Non-goals** |

## Proposed patch

### §1 Overview

After "future RDF bulk-loading workflows", add: "and, as a sibling of that RDF pipeline, bulk loading of Industry Foundation Classes models."

### §2 Goals

Add:

> - Bulk-load an IFC STEP physical file into ArangoDB as a property graph, using a published IFC schema and a separate parser crate, without teaching the document importer to read `.ifc`.

### §3 Non-Goals

Add:

> - Do not compile arbitrary EXPRESS, and do not parse CIS/2 or STEP AP242. A non-IFC `FILE_SCHEMA` is an error.
> - Do not tessellate or otherwise interpret IFC geometry. Geometric instances are counted and omitted from the default graph.
> - Do not add an IFC schema analyzer. Classes and relationship objects are published, and `GlobalId` is the key.
> - Do not teach R2G to read `.ifc`.

### §4 Target Users

Add:

> - Teams loading IFC building and structural models into ArangoDB.

### §5 Key Use Cases

Add §5.6:

> ### 5.6 Bulk Load IFC
>
> A user imports an IFC2x3, IFC4, or IFC4X3 STEP physical file. Elements become documents keyed by `GlobalId`. Each `IfcRel*` relationship becomes one edge per related object. Property sets become documents in their own collection. A file whose schema is not one of the bundled IFC versions is refused, and the error names the schema.

### §7 Crate structure

In the tree, add `arangodb-ifc/` as a sibling of `arangodb-rdf/`, depending on `arangodb-import`. In §7.9, add `ifc` to the `arangox` subcommands.

Add §7.10:

> ### 7.10 `arangodb-ifc`
>
> Responsibilities:
>
> - Read an IFC STEP physical file in this crate. The reader yields one record at a time and interprets attribute positions for the entity types §8.8 names, taken from the published IFC schema. It does not compile arbitrary EXPRESS, and it does not depend on OpenBIM.rs.
> - Refuse a `FILE_SCHEMA` that crate does not bundle, and name the schema in the error.
> - Map `IfcObject`, `IfcTypeObject`, and `IfcContext` instances to vertex documents keyed by `GlobalId`.
> - Map each `IfcRel*` instance to one edge per related object. `_from` is the relating object, `_to` is the related object, and the edge records `rel_class` plus the two role names.
> - Map property sets to documents in a property collection, each pointing at the element `GlobalId`.
> - Skip geometric representation instances, count them, and report the count.
> - Bulk-load through the existing import pipeline with `onDuplicate=replace` and without `overwrite`.
> - Print an inventory of classes, relationship types, and property-set names, with counts.

### §8.2.1

Add a bullet after the Neo4j bullet:

> - **IFC (a mapping pipeline, not a reader).** An IFC file is a population of a published schema. It belongs in `arangodb-ifc` (§7.10, §8.8), on the same seam as RDF and the Neo4j export path. It is not an `ImportFormat`.

### §8.8 IFC Import

Add the section:

> ### 8.8 IFC Import
>
> - Support IFC2x3, IFC4, and IFC4X3 STEP physical files. Any other `FILE_SCHEMA` is an error that names the schema.
> - The default projection is the one to query:
>   - One document collection of elements. The document key is the IFC `GlobalId`. `ifc_class` is an attribute, so a beam and a storey share the collection.
>   - One edge collection. Each `IfcRel*` instance expands to one edge per related object. The edge key is the relationship `GlobalId`, a separator, and the related object's `GlobalId`, so two different relationships between the same pair both survive and a second import replaces the same edge. `_from` is the relating object and `_to` is the related object. The edge stores `rel_class` and the role names. No second edge is written for the inverse.
>   - One property collection. Each property is a document carrying the element `GlobalId`, the property-set name, the property name, and the value. Property names are not attributes of the element.
> - Geometric representation instances are not documents and not edges. The import counts them.
> - An `IfcRel*` endpoint that is not an element is not an edge. The import counts those endpoints. It does not drop them without a count.
> - A second import of the same model replaces documents whose keys are present again. It does not delete a document the new file no longer contains. Replacing the collection's contents means dropping the collections, or a later mode this section does not require.
> - Import uses `onDuplicate=replace` and does not pass `overwrite`. `overwrite` on `/_api/import` truncates the collection, and this client's `overwrite` flag is sent on every batch.
> - The reader holds one record at a time. It must not retain a JSON copy of every document. Documents are sent in batches through the import pipeline.
> - The command prints an inventory: `FILE_SCHEMA`, class counts, relationship-type counts, property-set names with counts, geometry skipped, and relationship endpoints that were not expanded.
> - Optional: create a named graph over the element and relationship collections by calling the existing graph API. Collections are created if missing. An existing graph is refused unless overwrite is requested, matching §8.7.
> - There is no general EXPRESS compiler, no geometry kernel, and no IFC analyzer in this crate.

### §13.7 IFC CLI

Add:

> ### 13.7 IFC CLI
>
> ```text
> arangox ifc import \
>   --endpoint http://localhost:8529 \
>   --database steel \
>   --input model.ifc \
>   --element-collection ifc_elements \
>   --relationship-collection ifc_relationships \
>   --property-collection ifc_properties
> ```
>
> `--graph <name>` creates the named graph after a successful load. The command has no `--overwrite` flag for documents.

### §16.5 IFC Tests

Add:

> ### 16.5 IFC Tests
>
> - A synthetic STEP fixture whose `GlobalId`s, classes, relationships, and property values are known by construction. Assert the documents, the edge direction, and the property rows.
> - A second import of a changed property replaces the document and does not add one.
> - A fixture with two relationship classes between the same pair yields two edges.
> - A `FILE_SCHEMA` outside the bundled set fails and names the schema. No collection is written.
> - A geometric instance produces no document. The inventory count is nonzero.
> - A relationship endpoint that is not an element produces no edge and increments the unexpanded count.
> - Live tests against ArangoDB, gated on `ARANGO_ENDPOINT` as the RDF tests are. The relationship collection is an edge collection. Re-read the stored documents.
> - Mutation checks: a test fails if edge keys ignore `rel_class` lineage (two relationships collapse), if the geometry count can be zero while a point was in the file, or if `overwrite=true` is sent.

### §18 Milestone 8

Add:

> ### Milestone 8: IFC Import
>
> Deliverables:
>
> - `arangodb-ifc` and `arangox ifc import`, implementing §8.8 and §13.7. The dependency tree of the published package contains no AGPL crate.
> - Workspace `rust-version` stays 1.74.
> - Tests from §16.5.
>
> Exit criteria:
>
> - The synthetic fixture round-trips through a live server under the assertions in §16.5.
> - A non-IFC schema is refused before any write.
> - A second import replaces changed documents and does not increase the document count.

### §19 Open Design Questions

Under Resolved, add:

> - IFC parsing: a physical-file reader in this repository, limited to the entity types in §8.8. OpenBIM.rs is not a dependency.

Under Still open, add:

> - Whether a file we must load uses STEP syntax, or an entity type, that the fixed attribute table cannot represent.
> - Whether a later mode should delete documents the new file no longer contains.
> - Whether the lossless per-instance projection, or a conceptual model per IFC schema version, has a consumer.

### §20 Recommended Initial Dependencies

Add:

> - No OpenBIM.rs crate. The IFC reader is part of `arangodb-ifc`.

## Justification

The behavior is not implemented, so this is a new requirement rather than a correction of code that drifted. §8.2.1 already reserves this shape of work for a sibling crate. Writing the crate before the PRD names it would open a drift gap the moment the code exists. OpenBIM.rs stays out of the dependency tree because that stack is AGPL-or-commercial and a second program is not the product.
