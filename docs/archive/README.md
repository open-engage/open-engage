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

## Why `docs/specs/02-database-schema.sql` is still in place

`crates/migrators/src/lib.rs` embeds the file at compile time with
`include_str!("../../../docs/specs/02-database-schema.sql")`, and
`crates/storage/src/channels_tests.rs` includes it as well. Moving it during a
research-only goal would have required a production code change. It therefore remains at
its original path as an implementation artifact, treated as **legacy schema input**, not
as architecture documentation. Removing that compile-time coupling is task `MIG-002` in
[`implementation/TASK_GRAPH.yaml`](../engineering/implementation/TASK_GRAPH.yaml).

## Preservation

All files were tracked in Git at the time of archiving (working tree clean, branch
`desxz/melusine`, HEAD `4606307`), so Git history is a second recovery path in addition to
this directory.
