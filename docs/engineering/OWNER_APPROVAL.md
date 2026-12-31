# Project owner approval record

- **Date:** 2026-12-31
- **Mode:** explicit project-owner decisions recorded interactively during GOAL 02
- **Approver:** Project owner

## Architecture approval

The project owner explicitly approved the blueprint in `docs/engineering/` as written as
the GOAL 02 implementation contract:

- `ARCHITECTURE.md` and the 23 ADRs (`ADR-001`…`ADR-023`);
- the 21 subsystem specifications under `specifications/`;
- the benchmark, migration, and implementation planning documents.

Experiment-gated defaults (`EXP-001`…`EXP-008`) remain provisional until measured; this
approval does not fabricate experiment outcomes. ADR-023 remains a rejected-alternatives
register entry, and the optional shared multi-tenant design remains unbuilt.

## Blocking owner decisions

| ID | Decision | Owner-approved answer |
| --- | --- | --- |
| OQ-01 | Tenant scope (ADR-019) | **Deployment-scoped default**: one organization per PostgreSQL database/deployment. The optional shared multi-tenant `tenant_id` + RLS design stays documented but unbuilt unless later approved. |
| OQ-02 | Retention defaults | **Accept documented defaults** in `specifications/retention.md` §3: deployment-level defaults, configurable floors/ranges, raw events 30 d (range 7–90), dedupe 24 h, audit/send-ledger legal floors preserved. Entries marked provisional remain operative defaults pending load evidence. |
| OQ-03 | Throughput tiers / durable acknowledgement latency | **Deferred to measurement**: no fixed numeric service-level guarantee is approved yet. `BASE-001`/`PERF-001` must record measured envelopes and hardware; capacity targets remain provisional until then. |
| OQ-09 | Dedupe window | **Accept 24-hour default** as the documented idempotency boundary; configurable within the documented 1 h–168 h range subject to retention floor rules. |
| OQ-11 | PostgreSQL durability settings | **Accept `synchronous_commit=on` default**; no relaxed durability mode is approved by default. Any opt-in relaxed mode requires a separate owner decision and explicit operator contract. |

## Scope of this approval

- Activates GOAL 02 implementation against the approved blueprint.
- Does **not** authorise destruction of valuable data, production infrastructure changes,
  or relaxed durability; those still require explicit authorization.
- Routine reversible implementation details remain delegated to the implementation
  organisation, subject to architecture change control and acceptance gates.

## Unresolved items

OQ-04…OQ-08 remain experiment-gated; OQ-10, OQ-12…OQ-20 remain open or explicitly
deferred and are tracked in [`OPEN_QUESTIONS.md`](OPEN_QUESTIONS.md). None of them is
waived.
