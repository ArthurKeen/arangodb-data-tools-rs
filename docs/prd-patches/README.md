# PRD patches raised outside the shared-memory system

PRD patches normally live in the shared-memory `prd_patches` collection. These
files exist because the memory MCP server was unreachable when they were
raised, and a proposal that only exists in a session transcript is a proposal
that gets lost.

Every file here is now also in `prd_patches`, so this directory is a readable
mirror rather than the only record.

| File | Requirement | Type | State |
|---|---|---|---|
| [REQ-110-output-format.md](REQ-110-output-format.md) | REQ-110 / §13.1 | wrong-signature | **accepted**, applied 2026-10-05 (`643d6b8`) |
| [NEW-jwt-authentication.md](NEW-jwt-authentication.md) | new (§8.1, §13.1, §16.2) | new-requirement | **accepted**, applied 2026-10-05 (`8614b12`) |
| [NEW-ifc-import.md](NEW-ifc-import.md) | new (§8.8, Milestone 8) | new-requirement | **proposed** 2026-12-16 — not applied, awaiting review |
| [NEW-null-value.md](NEW-null-value.md) | new (§8.2, §13.2) | new-requirement | **accepted**, applied 2026-12-28 |

[sync-2026-10-05.md](sync-2026-10-05.md) records the deferred audit that
accompanied the first two. It is closed: all three of its actions are done,
though two of them only on 2026-12-18, and its closing note explains why they
were missed for ten weeks.

## If you add a file here

Mirror it into `prd_patches` in the same session, or the file becomes the only
record and nothing will surface it again — the drift gate counts queued edits,
not work described in a document. The two patches above sat here alone for ten
weeks precisely that way, and were found only because someone opened the
directory.
