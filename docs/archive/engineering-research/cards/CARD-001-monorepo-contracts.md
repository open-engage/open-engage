# CARD-001 — Monorepo bootstrap & `crates/contracts` source of truth

## Header

| Field | Value |
|---|---|
| ID | CARD-001 |
| Title | Monorepo bootstrap & `crates/contracts` source of truth |
| Priority | P0 |
| Target packages | `crates/contracts`, `crates/testkit`, `apps/api`, `apps/worker` |
| Depends on | — |
| Status | READY |

## Outcome

One Rust workspace builds one binary `openengage` with subcommands `serve`
(API+worker+scheduler in one process, default), `api`, `worker`, `migrate`.
`crates/contracts` is the single source of truth for wire contracts: OpenAPI 3.1
document, `limits.json`, Rust types for every §0 enum/scope/error code in
`docs/specs/06-test-strategy.md`. Out of scope: any business logic, any tenant
concept, any second binary.

## Contracts

- Workspace crates: `domain, contracts, storage, engine, migrators, connectors,
  testkit`; apps: `api, worker`; dashboard assets embedded by `apps/api` later
  (CARD-011) — CARD-001 only reserves the embed mount path `/console/*`.
- `GET /healthz` → 200 `{"status":"ok"}` no auth. `GET /readyz` → 200
  `{"status":"ready","checks":{"postgres":"ok","migrations":"ok","worker":"ok"}}`;
  any check down → 503 Problem Details `service_unavailable`, one `errors[]`
  entry per failed check (`field:"migrations"` when schema behind).
- `GET /openapi.json`: `openapi:"3.1.0"`, `info.title:"Open-Engage API"`,
  `info.version:"0.1.0"`, `ETag` = SHA-256 of served bytes; paths = 06 §3.1
  (no tenant endpoint — that path returns 404, API-003); `securitySchemes`
  `bearerAuth`+`writeKey`; components ProblemDetails/Profile/Event/Segment/
  JourneyRun/SendLedgerRecord/Template/Destination/Import; every response
  references ProblemDetails. No tenant field in any schema.
- Error type in `crates/contracts`: RFC 9457 fields exactly
  (`type,title,status,detail,instance,code,request_id,errors[]`); `code` enum =
  06 §3.3 catalogue; HTTP mapping owned here, consumed by all cards.
- Scopes enum exactly: `ingest:write, admin, import:manage, privacy:erase, read`
  (06 §3.4). Any other scope string fails compilation/validation.
- `limits.json` in `crates/contracts`, served at `GET /v1/limits` (shape
  API-032): ingest 32768B single / 512000B batch / 2500 events / messageId 100 /
  dedupe 86400s; admin body 1048576B, journey 262144B, static CSV 5242880B;
  page default 50 max 200; retention raw 30d (7–90); webhooks max_attempts 8,
  backoff `[5,30,120,600,3600,21600,86400]`; rule depth 8 / nodes 100; journey
  nodes 50 / edges 100.
- Config: env per 06 §1 (`OPENENGAGE_DATABASE_URL`, `OPENENGAGE_MASTER_KEY`,
  `PII_HASH_KEY`, `OPENENGAGE_KDL_DSN`, `OPENENGAGE_EXPORT_DIR`,
  `OPENENGAGE_HTTP_ADDR=:8080`, tuning vars). Missing/malformed master/hash key
  (not 32-byte unpadded base64url) → exit 2, message names var, never echoes value.
- Structured JSON logs: every line `timestamp(RFC3339 Z),level,event,service`;
  HTTP lines add `request_id,method,path,status,duration_ms`. No tenant field.

## Edge Cases & Failure Modes

- `serve` never auto-migrates (INT-003 owned with CARD-002; stub readyz 503
  `field:migrations` until migrated).
- Unknown route → 404 `not_found` Problem (never HTML); wrong method → 405
  `method_not_allowed` + `Allow`; trailing slash is a different path → 404.
- Unknown query params ignored; unknown admin body fields → 422 (owned by
  later cards, type lives here).
- Test-hook build flag must refuse `OPENENGAGE_TEST_HOOKS=1` in release builds.

## Security & Privacy Controls

- Secrets only from env; config summary/log lines show `set|unset` only.
- Error `detail` never contains PII, secrets, stack traces, or SQL (API-022).
- `crates/testkit` ships only under dev/test; release binary contains no test hooks.

## Mandatory Real Tests

API-001, API-002, API-003, API-005, API-006, API-013, API-014, API-022,
API-024, API-027, API-028, API-030, API-032, API-033, API-034, API-037,
API-039, API-040, API-041, API-042, API-046, INT-114, OPS-005
(all defined in `docs/specs/06-test-strategy.md`; run against real binary +
real `postgres:18` where a DB check is named, never handler-direct).

## Definition of Done (DoD)

- [ ] `cargo build --workspace` (debug+release) green; `openengage --help` lists
      `serve, api, worker, migrate`.
- [ ] API-001/040: served OpenAPI semantically == committed spec; no unresolved `$ref`.
- [ ] INT-114: `/v1/limits` == `crates/contracts/limits.json` exactly.
- [ ] OPS-005 lint grep: zero banned tokens in owned dirs (see 06 §11);
      zero gate-test skips.
- [ ] All Mandatory Real Tests pass in CI `contract`+`unit` jobs, linked.
