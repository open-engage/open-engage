> **Historical validation note:** Commands and results in this record describe earlier work. Integration, database, contract, fault-injection, benchmark, and load harnesses/artifacts are no longer maintained. These notes are not current-tree verification or active requirements; follow the root `AGENTS.md` for current validation. Performance and recovery objectives remain unverified without current deployment-specific evidence.

# ADR-019: Tenant model — deployment-scoped default with optional shared multi-tenant design

- **Decision ID / Title:** ADR-019 — Default deployment-scoped tenancy (one organization per database); optional shared multi-tenant mode with `tenant_id` + RLS designed but not required
- **Status:** Owner-approved 2026-12-31 (deployment-scoped default; shared mode optional/unbuilt)
- **Date:** 2026-12-31
- **Deciders:** Architecture research organization; project owner decision recorded 2026-12-31
- **Register entry:** [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md)

## Context

The schema is deployment-scoped for one organization: there is no `tenant_id`, `workspace_id` or `organization_id` column anywhere, and the domain crate comments that scopes are single-tenant [V: `CURRENT_STATE.md` §4; `crates/domain/src/lib.rs:14`; `TECHNICAL_DEBT.md` TD-05]. Isolation today is one database per deployment/customer. The product already has roles, permissions, API keys, invitations, audit and usage counters within that organization [V: `CURRENT_STATE.md` §4; `PRODUCT_CAPABILITIES.md` F12–F13].

The target architecture declares the deployment/database as the default tenant boundary, with an optional shared multi-tenant mode designed for hosted/sharded deployments [V: `ARCHITECTURE.md` §2]. Whether Open-Engage must support many organizations per database is unresolved and blocking: **OQ-01** is a blocking owner decision before schema/domain work in M01 [V: `OPEN_QUESTIONS.md` OQ-01; `RISK_REGISTER.md` R-13]. A late decision would touch every table, repository, background task, cache, quota, erasure path and shard router.

## Problem

Should the target treat the deployment/database as the tenant boundary (one organization per DB), or support shared multi-tenant databases with many organizations, and what design/migration path keeps either choice safe without imposing unnecessary complexity on the default install?

## Requirements / constraints

- **Default deployment-scoped tenancy:** one organization per database/deployment, verified as the current product shape; preserves simplicity, isolation, backup/restore and default install.
- **Optional shared multi-tenant mode designed:** `tenant_id` on every domain row, tenant-scoped keys/indexes/unique constraints, row-level security (RLS) or equivalent mandatory predicate plus application guards, per-tenant quotas/fairness, tenant-aware migration/backup/erasure.
- **Owner approval required:** product scope decision (OQ-01); no option is marked owner-approved in this research goal.
- **Affects sharding/hosted mode:** virtual shards/tenant routing and hosted SaaS economics depend on tenancy (ADR-015).
- **Tenant isolation invariant:** every query, background task, export and cache is scoped to exactly one tenant; cross-tenant reads/writes are impossible even with crafted IDs (INV-I2).
- **PostgreSQL-only, vanilla preferred:** RLS is core PostgreSQL; no extension required. Default mode should not pay shared-mode overhead unnecessarily.
- **Migration path:** existing deployment maps to its default organization/tenant; no data loss or dashboard change; shared mode, if chosen, is additive/migratable.
- **Do not assume:** shared mode is not silently implemented in default migrations; deployment-scoped mode is not assumed permanently if owner chooses hosted SaaS.

## Alternatives

1. **Deployment-scoped only (one org per DB) as permanent product boundary.** Simplest, strongest isolation (separate DB, backups, keys, connections), no tenant column/RLS overhead; hosted economics require one database per customer, and shared mode would require a later cross-cutting migration.
2. **Deployment-scoped default + optional shared multi-tenant mode designed (selected recommendation, pending owner approval).** Keep current one-org-per-DB deployments first-class and simple; specify `tenant_id` + RLS design so hosted/shared mode can be enabled later without re-architecting every repository; pay shared-mode complexity only where enabled.
3. **Shared multi-tenant mandatory from day one (tenant_id + RLS everywhere).** Efficient dense hosting and single control plane, but adds tenant predicates/RLS/index changes to every table/query/task, changes backup/restore/erasure semantics and imposes overhead/complexity on small single-org installs.
4. **Database-per-tenant always, including hosted.** Same as deployment-scoped but offered as hosting model; strong isolation, simple routing via connection string, but high operational/template-migration cost and poor density for many small tenants. Can remain a hosting option under option 1/2, not a separate schema design.
5. **Schema-per-tenant (`search_path`).** Logical separation in one database, but DDL/migration/search_path/connection-pool/RLS complexity grows with tenant count and cross-tenant operations remain easy to misconfigure; not preferred for hosted density.
6. **Application-only tenant filtering without RLS.** Easy to implement but one missing predicate leaks data; fails defense-in-depth for shared mode.

## Research evidence

- PostgreSQL row-level security policies, `ENABLE/FORCE ROW LEVEL SECURITY`, `current_setting`-based policy context and bypass roles: https://www.postgresql.org/docs/18/ddl-rowsecurity.html and https://www.postgresql.org/docs/18/sql-createpolicy.html.
- PostgreSQL roles/privileges and security definer considerations: https://www.postgresql.org/docs/18/user-manage.html, https://www.postgresql.org/docs/18/sql-createfunction.html.
- Multi-tenant isolation patterns (database/schema/shared-table RLS) summarized in `docs/engineering/research/distributed-systems.md`, `docs/engineering/research/postgresql-internals.md`, `docs/engineering/specifications/security-model.md`, `specifications/distributed-execution.md`.
- Repository evidence: `CURRENT_STATE.md` §4; `crates/domain/src/lib.rs`; `TECHNICAL_DEBT.md` TD-05; `OPEN_QUESTIONS.md` OQ-01; `RISK_REGISTER.md` R-13; `SYSTEM_INVARIANTS.md` INV-I2.

## Experimental evidence

None executed in this research goal. RLS predicate overhead, connection-pool tenant-context reset behavior and hosted density have not been benchmarked; if shared mode is approved, benchmarks/tests must measure query plans/latency and prove isolation across pooled connections. No overhead or scale figures are claimed.

## Selected approach (owner-approved 2026-12-31)

**Default to deployment-scoped tenancy, and keep a fully specified optional shared multi-tenant mode available.**

**Owner decision (2026-12-31):** the project owner approved the deployment-scoped
single-organization default. The optional shared multi-tenant mode remains a design
reference and is not built unless separately approved. See
[`OWNER_APPROVAL.md`](../OWNER_APPROVAL.md).

- **Default deployment-scoped mode:** one organization per PostgreSQL database/deployment. The deployment/database is the tenant boundary; existing schema without `tenant_id` remains valid and needs no tenant column/RLS overhead. Backups, PITR, encryption keys, quotas, erasure and restore are per deployment. Control-plane metadata may record an organization/tenant ID mapping for routing/catalog purposes. Application boundaries still pass an explicit tenant/deployment context in requests/background tasks for authorization/clarity and future hosting, without changing storage keys.
- **Optional shared multi-tenant mode (designed, not built by default):**
  - Every domain table gains a `tenant_id` (UUID/ULID) owned by the server, included in primary keys/unique constraints and leading/composite indexes where appropriate (possibly with partitioning by tenant/hash for large tables). Control-plane tables are model carefully (user-to-tenant membership, roles/scopes scoped per tenant, API keys scoped to tenant, audit per tenant or global super-admin separation).
  - **Defense in depth:** PostgreSQL RLS policies filter by a transaction-local tenant setting (for example `SET LOCAL app.tenant_id = ...`) established by the request/worker context; runtime DB roles are subject to RLS (`FORCE ROW LEVEL SECURITY` where appropriate), while migrations/administrative jobs use separate least-privilege roles. Application queries also include mandatory tenant predicates and reject missing/mismatched tenant context; tenant context is reset on every pooled connection checkout/return.
  - **Storage keys:** dedupe keys, idempotency keys, projection/block/search manifests and virtual-shard routing are tenant-scoped. Global identifiers remain globally unique, but lookups always include tenant scope.
  - **Lifecycle:** quotas/fairness per tenant (ADR-014), per-tenant retention/erasure policies and export, per-tenant backup/restore or tenant-aware restore tooling (backup granularity is harder in shared mode; document RPO/RTO and restore-one-tenant implications).
  - **Sharding:** tenant is the routing/ownership unit to virtual shards (ADR-015); a tenant's data stays on one owning shard at a time, avoiding cross-shard transactions.
- **Decision gate:** OQ-01 must be answered by the product owner before M01 schema/domain tasks. If deployment-scoped only is chosen, the optional mode remains an unbuilt design reference; if shared/hosted multi-tenancy is required, the tenant_id+RLS expansion is scheduled as a first-class schema design with isolation/performance tests before data migrates. Avoid silently shipping half of shared mode.
- **Migration mapping:** existing installations map to one default organization/tenant in the catalog; in default mode no row rewrite is required. If shared mode is later enabled, an expand/backfill/contract migration adds `tenant_id` with the default org value, backfills, adds constraints/indexes/RLS policies, and switches repositories/context in stages with dual-run/isolation tests (ADR-022).

## Rejected approaches and why

- **Assuming single-tenant forever without designing optional shared mode:** risks late discovery (R-13) invalidating every table/repository; optional design is cheap insurance.
- **Shared multi-tenant mandatory everywhere:** pays tenant-column/RLS complexity, restore/erasure difficulty and noisy-neighbor risk for a product whose current deployment model is one org per DB; not justified until owner chooses hosted density.
- **Application-only tenant filters in shared mode:** one missed predicate leaks data; RLS plus application guards is required.
- **Schema-per-tenant or database-per-tenant for dense hosted mode:** operational/template/migration cost grows poorly with many small tenants; database-per-tenant remains a valid deployment-scoped hosting option, not the shared design.
- **Global tables without tenant scoping:** cross-tenant leakage/query mistakes; all domain rows/queries carry tenant scope in shared mode.

## Correctness implications

Default mode provides strong physical/logical isolation via separate databases and credentials. Shared mode must guarantee INV-I2 with RLS plus mandatory application predicates and tenant-scoped keys; even crafted IDs from another tenant return not-found/denied. Background tasks, caches, exports and derived stores must carry/preserve tenant context. Pooled connections cannot leak tenant settings between requests (explicit `SET LOCAL`/reset and tests). Shared-mode backup/restore and erasure must not affect other tenants; audit evidence remains complete. The owner decision itself prevents building the wrong isolation model silently.

## Performance implications

Default mode has no tenant-column/RLS predicate overhead and isolates per-deployment load physically. Shared mode adds a predicate/index key to queries, RLS policy evaluation, larger shared indexes/tables and potential noisy-neighbor contention; tenant-leading indexes/partitioning and per-tenant fairness mitigate. Shared mode can improve hosting density/operational efficiency; database-per-tenant can be simpler per request but heavier to operate at scale. RLS/query-plan costs must be measured if shared mode is approved; no numbers are assumed.

## Storage implications

Default mode has no tenant column/index overhead; storage/backups/erasure are naturally per deployment. Shared mode adds `tenant_id` to rows/indexes/unique keys, RLS policy metadata, tenant-scoped derived segments/projections and per-tenant retention/erasure bookkeeping. Global/shared tables and indexes may need repartitioning; per-tenant restore requires filtering/copy tooling. Shared mode packs small tenants efficiently but couples storage growth/quotas in one database; per-tenant quotas and lifecycle policies are essential.

## Operational implications

Default mode gives simple per-customer provisioning, upgrade, backup/PITR, encryption/key management and support; hosted operators manage many databases/credentials and template migrations. Shared mode needs tenant provisioning/offboarding, tenant-aware support/access controls, per-tenant quotas/observability, careful least-privilege DB roles (RLS does not apply to table owners/superusers), connection-context discipline, tenant-aware backup/restore/erasure and noisy-neighbor response. The product owner must weigh hosted economics/support model before committing. The architecture as a whole remains awaiting owner approval.

## Migration implications

No production schema changes occur in this research goal. If deployment-scoped is chosen, existing deployments continue unchanged and map to their default organization/tenant in control-plane metadata. If shared mode is chosen (now or later), use expand-contract: add nullable `tenant_id`/membership tables, backfill default tenant for existing rows, add constraints/indexes/RLS, update repositories/tasks to require tenant context, test isolation/performance, dual-run/shadow, then enforce NOT NULL/RLS and switch routing. Existing dashboard/API behavior per organization remains unchanged. Sharding/hosted mode depends on this decision (ADR-015); OQ-01 blocks M01 schema/domain work.

## Risks

- **R-13:** multi-tenant requirement discovered late invalidating deployment-scoped assumption; optional design and explicit owner gate.
- **R-20:** unresolved owner decision blocks milestones; mark blocking questions per task.
- **R-10:** shared-mode expansion migration could diverge/lose isolation; staged expand/contract and tests.
- **R-14:** shared-mode noisy neighbor/resource contention; per-tenant fair scheduling/admission.
- **R-07:** shared/hosted density pushes PostgreSQL limits sooner; sharding path.
- **Security risk:** RLS misconfiguration/owner bypass/pool context leak in shared mode; least-privilege roles, forced RLS, tests.
- **Operational/compliance risk:** tenant-aware restore/erasure and key management in shared mode.

## Reversal strategy

The deployment-scoped default needs no schema change if confirmed, and optional shared-mode design is not active code. If shared mode is built, a deployment can still run with one tenant per database as the common case (same schema/policies, one tenant row) without data migration. If shared-mode rollout fails, stop routing new tenants to shared databases, keep existing tenants isolated via tenant_id/RLS, and support per-tenant export/restore to a dedicated database using standard export/backfill tooling. The decision is owner-reversible before schema investment; after shared-mode schema adoption, reverting to deployment-scoped-only means exporting tenants to dedicated databases (operationally feasible, not a simple flag).

## Remaining uncertainty / open questions

- **OQ-01 (blocking):** is Open-Engage permanently deployment-scoped single-organization, or must shared multi-tenant mode (many organizations per database) be supported? Owner: product owner + architecture.
- Whether hosted/SaaS is a product goal and what density/isolation guarantees are sold.
- RLS/query-plan performance and connection-pool context mechanics if shared mode is chosen.
- Backup/restore granularity, per-tenant erasure/retention and legal obligations in shared mode.
- Tenant identity model (organization/workspace hierarchy, memberships, super-admin/control plane).
- How tenant quotas/fairness and virtual-shard routing interact (ADR-015).

## References

- [ARCHITECTURE.md](../ARCHITECTURE.md) §2, §15, §16
- [SYSTEM_INVARIANTS.md](../SYSTEM_INVARIANTS.md) INV-I2, INV-I3, INV-R2
- [TECHNOLOGY_DECISIONS.md](../TECHNOLOGY_DECISIONS.md) ADR-019
- [RISK_REGISTER.md](../RISK_REGISTER.md) R-07, R-10, R-13, R-14, R-20
- [OPEN_QUESTIONS.md](../OPEN_QUESTIONS.md) OQ-01
- Related ADRs: [ADR-014](ADR-014-resource-management-roles.md), [ADR-015](ADR-015-scaling-virtual-shards.md), [ADR-020](ADR-020-security-model.md), [ADR-022](ADR-022-migration-strategy.md)
- Specifications: `docs/engineering/specifications/security-model.md`, `specifications/distributed-execution.md`, `specifications/customer-identity.md`
- Repository evidence: `crates/domain/src/lib.rs`; `CURRENT_STATE.md` §4; `TECHNICAL_DEBT.md` TD-05
- Archived evidence: `docs/archive/engineering-research/plans/2026-12-30-postgres-capacity.md`
