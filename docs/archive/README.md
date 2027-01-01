# Archived engineering research

This directory preserves engineering research, implementation plans, card ledgers and
architecture proposals that predate the foundation-first blueprint in
[`docs/engineering/`](../engineering/README.md).

They are kept for historical evidence and traceability only. Their conclusions are not
authoritative and have been independently revalidated (or explicitly marked as
unrevalidated) in the new blueprint. Do not follow their recommendations without checking
the current [ADR register](../engineering/TECHNOLOGY_DECISIONS.md).

| Directory | Original location | What it contains |
| --- | --- | --- |
| [`engineering-research/plans/`](engineering-research/plans/) | `docs/plans/` | Feature implementation plans (2026-12-28 → 2026-12-30), capacity notes, marketplace and channel-integration plans |
| [`engineering-research/audit/`](engineering-research/audit/) | `docs/audit/` | Runtime/data-flow reviews, product architecture reviews, segment/signal/marketplace research, UI implementation notes |
| [`engineering-research/specs/`](engineering-research/specs/) | `docs/specs/` (except the DDL) | Original API, schema notes, security, test strategy and framework migration specs |
| [`engineering-research/cards/`](engineering-research/cards/) | `docs/cards/` | Per-feature implementation cards (CARD-001…016) |

## Status of `docs/specs/02-database-schema.sql`

LEG-004: this file was removed from the active docs tree; the single baseline
migration `crates/migrators/migrations/0001_initial_schema.sql` is the sole
schema authority and no production code/tests embed the old DDL file.

At research time (HEAD `4606307`) `crates/migrators/src/lib.rs` and
`crates/storage/src/channels_tests.rs` compiled the file in with `include_str!`, so moving
it during a research-only goal would have required a production code change. Task `MIG-002`
has since removed that compile-time coupling: the runtime schema is the ordered immutable
SQL chain under `crates/migrators/migrations/` with a checksummed ledger. The file remains
at its original path only as a **legacy design reference** until `LEG-004`; it is not
embedded, copied into the image, or used by runtime or readiness.

## Preservation

All files were tracked in Git at the time of archiving (working tree clean, branch
`desxz/melusine`, HEAD `4606307`), so Git history is a second recovery path in addition to
this directory.
