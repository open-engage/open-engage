# CARD-011 — Dashboard read-only MVP (embedded assets)

## Header

| Field | Value |
|---|---|
| ID | CARD-011 |
| Title | Dashboard read-only MVP (embedded assets) |
| Priority | P1 |
| Target packages | `apps/dashboard`, `apps/api` |
| Depends on | CARD-003, CARD-005, CARD-006, CARD-007, CARD-010 |
| Status | READY |

## Outcome

Read-only console served from the single binary (embedded static assets at
`/console/*`, no separate frontend service/container): profile/event lookup,
segment list + preview sample/count, journey run viewer, send log, erasure
requests list/status, usage/limits view. Authoring stays API-only (JSON
examples + validate endpoint). Out of scope: segment builder, journey editor,
simulation, analytics dashboards.

## Contracts

- Pages (all GET, session or Bearer `read` — every underlying GET is `read`
  per current 01 §1.3, incl. erasure list): `/console/` home,
  `/console/profiles/{user_id}`, `/console/profiles/{user_id}/events`,
  `/console/segments`, `/console/segments/{segment_id}` (preview sample+count,
  freshness fields `mode,rule_version,evaluated_at,reconciled_at,freshness_slo`),
  `/console/journeys/{journey_id}/runs`, `/console/journey-runs/{run_id}`,
  `/console/messages`, `/console/erasure`, `/console/usage`.
- Dashboard calls only existing read endpoints (06 §3.1): profiles GET/events,
  segments GET/preview/members, journeys runs GET, messages GET, erasure GET,
  limits/usage GET. No dashboard-only API, no write verbs: POST/PUT/PATCH/
  DELETE on `/console/*` → 404/405 (SEC-014).
- Assets embedded in binary (`include_dir`/rust-embed equivalent
  `[UNVERIFIED crate choice — CARD-001 pins]`); `docker compose` stays 2 services.
- Unauthenticated → 401 (or redirect to login `[UNVERIFIED auth UX — pin in CARD-010
  freeze]`); session cookie `HttpOnly; SameSite=Lax` (+`Secure` unless dev mode).

## Edge Cases & Failure Modes

- Unknown profile/segment/run → same 404 codes as API, rendered as not-found page.
- Erased profile → 410 view ("erased") with no PII attempted.
- Long lists paginate via API cursor (`limit/cursor`); no client-side full scans.

## Security & Privacy Controls

- Scope enforced server-side per API call (UI hiding ≠ authorization):
  ingest-only session gets 403 surfaced on every page's data calls.
- No PII in page source beyond what the authorized API response returned;
  `include_pii` never requested by UI.
- CSP/frame headers: pin `Content-Security-Policy` default-deny + `X-Content-Type-Options`
  unless CARD-010 freeze decides otherwise (record decision in PR).

## Mandatory Real Tests

API-021 (ops endpoints the shell links), SEC-014, E2E-001 dashboard steps
(profile lookup, segment preview, run viewer, erasure status during golden path).

## Definition of Done (DoD)

- [ ] All pages above load from embedded assets; compose still exactly 2 services.
- [ ] SEC-014: unauth 401; write verbs 404/405; cookie flags asserted.
- [ ] E2E-001 passes with dashboard inspection steps (no manual SQL).
- [ ] All Mandatory Real Tests pass in CI `e2e`+`security`, linked.
