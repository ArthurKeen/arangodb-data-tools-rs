# IFC import — session note

**Date:** 2026-12-16
**Status:** decision record. Nothing here is implemented, and this file is not a PRD requirement. Adopting it means a PRD patch for review before a crate is added.

**Revision, 2026-12-16.** The parser is not OpenBIM.rs. `ifc-step`, `openbim-step`, and `ifc-model` are AGPL-or-commercial, and a second program that prints JSONL for `arangox import` was rejected as a messy product. `arangox ifc import` reads the STEP physical file in this crate. It interprets the entity types the projection names, using attribute positions from the published IFC schema. It does not compile arbitrary EXPRESS, and it does not depend on OpenBIM.rs. The paragraphs below that name `ifc-step` are the original decision; this revision supersedes them.

A customer needs Industry Foundation Classes (IFC) models loaded into ArangoDB. The load belongs in this repository, as a sibling of `arangodb-rdf`.

## Why this repository

R2G loads relational tables and directories of CSV. An IFC file is a population of a published schema: products, relationship objects, and property sets. Teaching R2G to read `.ifc` would be a new source type that does not match the connector. Flattening a model to one spreadsheet per class, which is what IfcOpenShell's IfcCSV does, drops the graph.

`arangox import` reads JSONL, JSON, CSV, and TSV into one collection (`crates/arangodb-import/src/format.rs`). IFC needs modeling choices, so it is the case PRD §8.2.1 already describes for Neo4j and that RDF already occupies: a sibling crate that maps to vertices and edges and bulk-loads through the existing import pipeline. The command is `arangox ifc import`, on the pattern of `arangox rdf import`.

## What to build

A crate `arangodb-ifc`.

Parsing comes from OpenBIM.rs `ifc-step` (0.6.5 as of November 2026), which binds STEP physical files using bundled schemas for IFC2x3 through IFC4X3. This repository does not grow a STEP parser. IfcOpenShell has no Rust API, and its geometry kernel is a separate problem. Geometry stays out of the first load.

The default projection, the one worth querying:

- One vertex collection of elements. The document key is the IFC `GlobalId`. `ifc_class` is an attribute, so a beam and a storey share a collection and a reference can point at either.
- One edge collection. Each `IfcRel*` link is expanded to one edge, with `rel_class` on the edge.
- Property sets on the element, or in a small property collection when a set's names differ from model to model. Exporter-specific sets (Tekla, SDS/2, Revit) are the usual case.

A second, lossless projection can exist in the role RDF's RPT model has: one document per STEP instance and one edge per reference. It round-trips the file and is a poor graph to traverse.

Two artifacts sit beside the loader, and neither is a new analyzer:

- One conceptual model per IFC schema version, generated from the bundled EXPRESS schema, in the same bundle shape relational-schema-analyzer and arango-schema-analyzer emit. Classes, standard relationships, and standard property sets are fixed for that version.
- A per-file inventory printed by the import: classes, relationship types, and property sets actually present, with counts. The standard part matches the version model. The inventory is how custom property sets become visible.

A file whose `FILE_SCHEMA` is not one of those bundled IFC versions is refused, and the message names the schema.

## What this leaves alone

**No general EXPRESS compiler.** A STEP record is a type name and a positional argument list. `GlobalId` is not written in the file; it is argument 0 because the IFC schema says `IfcRoot` puts it there. Naming those arguments for an arbitrary schema means compiling EXPRESS. `ruststep` is still experimental, and OpenBIM.rs already splits the work: `openbim-step` reads the physical file, `ifc-step` binds the IFC schemas. Structural steel also travels as CIS/2, and CAD geometry as STEP AP242. Each of those is a new projection later, using the same reader seam. Neither is a reason to compile arbitrary EXPRESS here.

**No ifc-analyzer.** Relational-schema-analyzer exists because a customer's keys and foreign keys are often undeclared. Arango-schema-analyzer exists because an Arango database does not store its conceptual model. IFC's classes and relationship objects are published, and `GlobalId` is the key. RDF import has no rdf-analyzer for the same reason. Arango-schema-analyzer run after the load describes the collections that were written. On a single elements collection it has to be told that `ifc_class` is the type field. Left to itself it has shattered one collection into hundreds of classes by picking a high-cardinality attribute, and its snapshot drops per-pair edge counts.

**No R2G work.** R2G already calls arangox as a CSV loader. Business names on top of custom properties (piece mark, heat, sequence) are a reviewed glossary after an inventory shows which properties a model uses.

## Constraints already measured

`GlobalId` is the document key so a second import of the same model updates the same documents. A STEP entity id is local to one file and changes when the file is rewritten.

arangox 0.1.1 sends `overwrite=true` on every `/_api/import` batch, so `--overwrite` keeps only the last batch of a large collection while reporting success ([arango-solutions-org/arangodb-data-tools-rs#1](https://github.com/arango-solutions-org/arangodb-data-tools-rs/issues/1)). IFC import uses duplicate replace on the `GlobalId` keys and does not pass `--overwrite`.

The import streams. A steel model's STEP file is large, and the RDF importer already refuses to hold a whole graph in memory.

## Open before implementation

- Confirm `ifc-step` can yield instances without retaining geometry, on a real customer file.
- Decide from that file whether property sets are attributes on the element or rows in a property collection.
- Write the PRD patch for the crate, the command, the two projections, and the refusal of a non-IFC `FILE_SCHEMA`.
