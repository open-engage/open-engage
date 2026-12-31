# Operator UX, governance & onboarding — research

Scope: first-run activation, permissions, and auditing for the self-hosted console.
Labels: **[Local]** = inspected in this repo · **[Documented]** = vendor's official docs ·
**[Recommendation]** = inference/proposal, not vendor fact. Infrastructure constraint kept throughout:
PostgreSQL is the only store; every proposed state below is derivable from existing tables/props.

## 1. What exists today (local evidence)

| Area | Current behaviour | Evidence |
|---|---|---|
| Bootstrap | No in-app signup. First owner is created out-of-band via CLI, then password sign-in. | `README.md:21` (`app user create --role owner --password-stdin`); `apps/openengage/src/console/mod.rs` `UserCli::Create` |
| Login | Email/password + one MFA field (6-digit = TOTP, longer = recovery code, chosen by length in the client) + WebAuthn security key. | `resources/js/pages/Login.tsx` `submit`, `submitWithSecurityKey` |
| Invite | Owner creates single-use, expiring invitation; accept link + token shown once; accept sets a ≥12-char password; states pending/accepted/revoked/expired. | `resources/js/components/console/team-tab.tsx` (`submitInvite`); `pages/Dashboard/InviteAccept.tsx`; `http/handlers/console_accounts.rs` `create_invitation`, `accept_invitation`, `invitation_preview` |
| Empty instance | Overview shows one sentence ("Ingest an event via the API (see the quickstart fixture)") above a full metrics dashboard of zeros/unavailable. | `pages/Dashboard/Overview.tsx:109-117` (`empty`); `bench/v0.1/README.md`, `bench/v0.1/smoke.sh` (the "fixture" is a DB test harness needing `OPENENGAGE_TEST_DATABASE_URL`, not an operator quickstart) |
| Truthful metrics | Denominator-zero and read-failure are rendered as **Unavailable**, never 0%. | `http/handlers/dashboard/overview.rs` `rate()`; `Overview.tsx` `conversionsZeroDenominator` ("No entered runs (not 0%)") |
| Channel status | Email/SMS/push = "credentials present in env, connectivity not probed"; webhooks = active destinations in DB; in-app always configured. Worker readiness is separate. | `http/handlers/dashboard/governance.rs` `channel_rows`; `http/handlers/dashboard.rs` `nav_json`; `components/console/channels-tab.tsx` |
| Roles/scopes | 5 roles, 5 scopes. Owner/Admin = all scopes; Growth = read+ingest+import+admin; Analyst = read; Member = ingest+read. Owner-only extras beyond scopes: manage team, manage API keys, update limits, verify audit chain. | `crates/domain/src/lib.rs` `Role::scopes`, `Scope::all`; `governance.rs` `build_role_matrix` |
| Role matrix UI | Owner/Admin fixed; Growth/Analyst rows editable by owner with optimistic versioning; Member hidden from primary rows (shown in expanded detail). | `components/console/roles-matrix.tsx`; `resources/js/lib/consoleAdmin.ts` `MATRIX_COLUMNS`, `isEditableRoleRow`; server `update_role_permissions` |
| Role overrides | Effective scopes = role ceiling ∩ stored overrides (`app.role_permissions`) for both sessions and API keys, re-evaluated per request. Author/DLQ/Admin capabilities collapse into the single `admin` scope (removed only if all three are off). | `http/auth.rs` `apply_role_overrides`, `effective_role_scopes`, `effective_key_scopes`; `console_accounts.rs` `require_owner` |
| API keys | Secret shown once, SHA-256 hash at rest, TTL default 90d/max 365d, rotate with grace (default 24h/max 168h) or revoke. Effective scopes shrink if the creator is demoted; disabled creator ⇒ generic 401. | `components/console/api-keys-tab.tsx`; `console_accounts.rs` `create_api_key`; `http/auth.rs` `authenticate_raw` |
| Governance page | `Usage.tsx` tabs (Roles / API Keys / Channels & Limits / Privacy & Audit) with dirty-draft guard, version-conflict handling, and explicit "discard conflicted rows and reload". | `pages/Dashboard/Usage.tsx` `saveAll`, `discardConflictedAndReload` |
| Permission preview | Client-only role preview that can only intersect (reduce) server scopes; stored in sessionStorage; never sent as authority. | `resources/js/lib/session.ts` `ROLE_PREVIEW_OPTIONS`, `applyRolePreview`, `useSession`; `layouts/DashboardLayout.tsx` account menu |
| Audit log | Hash-chained (`prev_hash\|seq\|…\|payload\|ts`, SHA-256, advisory lock, same-tx append in engine paths). Dashboard filter by event/actor/subject/from/to, expand hashes+payload, subject deep-links, cursor paging. Chain verify is Owner-only (UI + `require_owner` API + CLI). | `crates/storage/src/security/audit.rs` `append_audit`, `list_audit`; `crates/engine/src/security/audit.rs` `verify_audit`; `pages/Dashboard/Audit.tsx`; `console_accounts.rs` `verify_audit` |
| Audit read access | Any holder of `read` scope can read the full log incl. payloads — dashboard page gate is `dash_session` (any role or read API key), `/v1/audit-log` requires only `Scope::Read`. | `dashboard.rs` `dash_session`, `gate`; `http/handlers/admin.rs` `list_audit_log` |
| Accessibility baseline | Skip link, focus moves to `#page-heading` on route change, `aria-current`, sr-only action counts, ⌘K palette with focus return, table captions/`scope=col`, `role=alert`/`role=status`, destructive `ConfirmDialog`s. | `layouts/DashboardLayout.tsx`; `lib/navigation.ts` `reduceGoKey`; `components/shared.tsx` |

## 2. Competitor comparison (documented behaviour only)

### First-run activation

- **Customer.io** puts a **Setup List** on the workspace dashboard and names five must-do steps before real use: create account/workspace → set up a message channel → invite a teammate/developer → add a *test person* → send it a message; the guide ends with building a segment-triggered automation to that test person and checking delivery. ([Quick start guide](https://docs.customer.io/get-started/quick-start-guide))
- **Klaviyo** publishes a staged **Get Started checklist** (configure account → brand experience → start messaging) whose milestones are outcome-based ("publish a welcome series", "3+ flows live", "1+ campaign/week") rather than click-based, with per-integration onboarding checklists for download. ([Getting started](https://www.klaviyo.com/customer-resources/getting-started), [ecommerce onboarding checklists](https://help.klaviyo.com/hc/en-us/articles/360047568211))
- **Braze** has no equivalent self-serve wizard in its public docs: "Get started" is conceptual (users/segments, campaigns/Canvases, workspaces, integration), integration is framed as a weeks-long parallel programme, and first value leans on learning paths/partners. ([Get started overview](https://www.braze.com/docs/user_guide/get_started/))

### Permissions

- **Customer.io**: two layers — account role (Account Admin/Member) × per-workspace role (Workspace Admin/Author/Viewer); Account Admins are implicitly Workspace Admin everywhere; only Workspace Admin can import/export, manage integrations/webhooks, or mark attributes sensitive; Authors/Viewers can have sensitive attributes hidden. Custom roles exist on Premium/Enterprise. ([Assign standard roles](https://docs.customer.io/accounts/settings/team/assign-standard-roles))
- **Klaviyo**: 8 static roles (single Owner) with a published full/restricted/no-access matrix per product area, plus custom roles built from permission sets with View/View+export/Edit/Publish levels. Only Owner/Admin can add users. ([Static roles reference](https://help.klaviyo.com/hc/en-us/articles/115005231648), [Custom roles](https://help.klaviyo.com/hc/en-us/articles/40493034144795))
- **Braze**: three scopes — company permissions, per-workspace permissions (bundled into permission sets or roles), and Teams (audience-scoped); granular per-action permissions (e.g. separate View/Edit/Launch/Approve for campaigns vs Canvases, View PII). ([Permissions](https://www.braze.com/docs/user_guide/administer/global/user_management/permissions)) Braze also gates launches behind optional per-section approvals (Messages/Delivery/Target/Conversion), where any later save resets approvals to Pending. ([Approvals](https://www.braze.com/docs/user_guide/messaging/governance/approvals/))

### Auditing

- **Customer.io**: separate account-level (sign-ins, permissions, key deletion) and workspace-level logs, Account-Admin only; entries carry actor email + IP, changed-field diffs, CSV export (plan-limited range), and a read-only **audit-log API key** / service-account token for SIEM collection via cursor paging. ([Audit logs](https://docs.customer.io/accounts-and-workspaces/audit-logs))
- **Klaviyo**: Activity log restricted to Owner/Admin/Manager or custom roles with Account-settings/User-management view; shows actor, action, time, and the actor's role *at the time*; filter by user/role/action/timeframe/ID-value; CSV download is **per page**. ([Activity log](https://help.klaviyo.com/hc/en-us/articles/44579125790747))
- **Braze**: Security Event Report (CSV, most recent 10,000 events) covering invitations, removals, logins; larger export to cloud storage; plus Elevated Access re-verification before sensitive actions like viewing API keys or exporting segments. ([Security settings](https://www.braze.com/docs/user_guide/administer/global/admin_settings/security_settings))

## 3. Gaps vs. that baseline

1. **No first-run path.** No setup list, no test-person flow, no copyable first-event snippet; the empty state points at a test harness fixture an operator cannot use. **[Local]** (`Overview.tsx:109-117`, `bench/v0.1/README.md`)
2. **Milestone truth is scattered.** Worker-ready, credentials-present, key-created, first-event, and chain-verified exist as separate signals on separate pages; nothing joins them into "are we live yet, and what is next". **[Local]** (`nav_json`, `usage_value`, `overview_counts`)
3. **Audit read is wider than audit verify.** Verify = Owner-only, but read (incl. payloads) = any `read` principal. Competitors all restrict audit-log access to admin-tier roles. **[Local]** (`admin.rs` `list_audit_log`, `dashboard.rs` `gate`) vs. [Customer.io](https://docs.customer.io/accounts-and-workspaces/audit-logs), [Klaviyo](https://help.klaviyo.com/hc/en-us/articles/44579125790747)
4. **No actor IP, no diff, no export.** `NewAudit` has no IP field; payloads store post-change state only, so "what changed" is not reconstructible; Audit page has no CSV/API export (the `/v1/audit-log` read API exists but is undocumented in the UI). **[Local]** (`crates/storage/src/security/audit.rs` `NewAudit`; `Audit.tsx`)
5. **Invalid audit dates silently ignored in the dashboard.** `parse_ts` uses `.ok()` ⇒ `None`, so a malformed `from`/`to` shows unfiltered results with no error; the `/v1` handler returns 422 for the same input. **[Local]** (`governance.rs` `audit_index` vs. `admin.rs` `list_audit_log`)
6. **"Non-PII payloads" claim is not fully true.** The Audit page copy promises contractually non-PII payloads, but `invitation.created` stores the invitee email in the payload. **[Local]** (`Audit.tsx:84`; `console_accounts.rs` `create_invitation` → `audit(...)`). Identity-provider audit payloads were checked and contain only id/name/issuer/client_id/status — no secret. **[Local]** (`crates/storage/src/workflows.rs` `upsert_identity_provider`)
7. **Inconsistent audit durability.** Engine account/key mutations audit same-transaction (`record_audit_conn`); console-account handlers audit fire-and-forget (`let _ = record_audit(...)`), so a failed audit write is invisible. **[Local]** (`console_accounts.rs` `audit()` helper; `crates/engine/src/accounts.rs`)
8. **Cryptic filter labels.** Audit filters are labelled with raw parameter names (`event_type`, `from`, `to` with "RFC 3339" placeholder). **[Local]** (`Audit.tsx:127-161`)

## 4. Recommended workflow: a truthful setup checklist on Overview

**[Recommendation]** Replace the empty-state sentence with a server-derived checklist card at the top of Overview (`pages/Dashboard/Overview.tsx`, props from `http/handlers/dashboard/overview.rs` `overview`). No new tables, no localStorage truth: recompute from PostgreSQL on every load. Each step has exactly three states — **Done** (evidence + timestamp + link), **Next/Blocked** (one primary action, or the named blocker), **Unavailable** (read failed; never rendered as done or 0 — same rule as `rate()`).

| # | Milestone (truth source) | Done when | Blocked copy if not |
|---|---|---|---|
| 1 | Worker running | readiness snapshot status ready (`ops::readiness`, already in `nav_json`) | "Worker not ready — check `/readyz`; channels cannot send yet." |
| 2 | Operator signed in + MFA | ≥1 active user beyond bootstrap with TOTP/WebAuthn (`usage_index` team `mfa.method != Pending`) | Link to Governance → Team → "Your MFA" (`team-tab.tsx`) |
| 3 | Ingest key issued | ≥1 active key with `ingest:write` (`list_api_keys` in `usage_index`) | Owner-only action; show copyable snippet with `<paste-your-key>` placeholder (never the real secret — it is shown once in `api-keys-tab.tsx`) |
| 4 | First event accepted | `events_total > 0` (`usage_value`) | Snippet target: `POST /v1/track` via web JS SDK or curl |
| 5 | First profile visible | `profiles_total > 0` | Link to `/profiles` |
| 6 | First audience | ≥1 segment with member count > 0 (`overview_counts` + segment counts) | Link to `/segments/new` (existing quick action) |
| 7 | First message delivered | ≥1 send with `delivered_at` (`ledger_json` statuses) — **not** mere credential presence | Name the missing env channel from `channel_rows`; state credentials are env-owned and need an app restart |
| 8 | Audit chain verified | Owner runs verify; result shown with checked-count and time. Verification itself is **not** persisted today, so step 8 stays "Next" until run this session — do not fake persistence | Owner-only (`verify_audit`); others see "Ask an owner to verify" |

Role behaviour (derived from existing `usePermissions` in `lib/session.ts`):

- **Owner**: all steps actionable.
- **Admin/Growth**: steps 1,4,5,6,7 actionable (data steps); steps 2–3,8 shown read-only with the reason ("Owner only") and who can act — visible text, not a `title` tooltip.
- **Analyst/Member**: checklist visible as progress only; no enabled CTAs. Member (ingest+read) may complete step 4 outside the UI.
- **API-key session** (`dash_session` fallback, no `user_id`): show data milestones only; never team/key/audit steps.
- Permission **preview** must not change milestone truth (it only intersects client scopes); label the card accordingly when preview is active (`session.preview_label`).

Dismissal: hide the card only when all applicable steps are Done; until then it always renders (an operator who dismisses mid-setup loses the thread — competitors keep the list until complete: [Customer.io Setup List](https://docs.customer.io/get-started/quick-start-guide)).

## 5. Permissions & audit changes (minimal, in priority order)

1. **[Recommendation] Restrict audit read to Owner/Admin** (dashboard `/audit` gate + `/v1/audit-log`). Keep chain-verify Owner-only. If a read-only SIEM-style key is wanted later, add an explicit audit-read scope rather than overloading `read` (Customer.io's audit-only key is the documented analogue: [Audit logs](https://docs.customer.io/accounts-and-workspaces/audit-logs)). Requires a handler change in `admin.rs` `list_audit_log` and `governance.rs` `audit_index`; update `Audit.test` expectations in `tests/dashboard_reads.rs`.
2. **[Recommendation] Make dashboard date filters fail loudly.** Return the same 422 the `/v1` handler returns for malformed `from`/`to` instead of silently ignoring (`governance.rs` `audit_index` `parse_ts`).
3. **[Recommendation] Add filtered CSV export on Audit page**, served by a new owner/admin-gated handler streaming `list_audit` results (PostgreSQL only), with the row cap and truncation stated in the UI when hit — avoid Klaviyo's per-page-export trap and Braze's silent 10k cap by printing "showing/exporting N of M" ([Klaviyo](https://help.klaviyo.com/hc/en-us/articles/44579125790747), [Braze](https://www.braze.com/docs/user_guide/administer/global/admin_settings/security_settings)). Record the export itself as an audit event.
4. **[Recommendation] Record actor IP** in the audit payload JSON (no schema change; `http/auth.rs` already computes `client_ip`). Note the privacy trade-off in one line of UI copy. Defer before/after diffs until payloads store a `changed` summary for governance mutations (role/limit/channel updates already audit the updated row — extend that pattern).
5. **[Recommendation] Remove email from `invitation.created` payload** (store a hash or nothing) to make the "non-PII payloads" promise true, or reword the Audit page copy. Also make console-account audit writes same-transaction like the engine paths, or surface failures instead of `let _ =`.
6. **Defer** Braze-style per-section approvals and workspace-scoped permission sets: single-org self-hosting makes them poor value now; a launch-review summary (audience count, channel status, caps — all already computed) is the cheaper truthful checkpoint. **[Recommendation]**

Keep as-is: five roles/scopes, creator-ceiling key semantics, shown-once secrets, versioned role overrides, hash-chained log. These are already at competitor level for a single-tenant product; the gaps are visibility and first-run guidance, not the model.

## 6. Accessibility requirements for the new surface

- Checklist as `<section aria-labelledby>` with an `<ol>`; each step's state conveyed by icon **and** text ("Done: first event accepted, 3 min ago" / "Next:" / "Blocked:") — never colour-only (extends the `StaticCapabilityCell` sr-only pattern in `roles-matrix.tsx`).
- Exactly one step marked as current (`aria-current="step"`); progress announced as text ("2 of 8 complete"), not only a bar.
- Disabled CTAs: visible reason text adjacent to the control. Fix the existing counter-example while there — Overview's disabled "New Journey" span carries its reason only in `title` (`Overview.tsx:94-104`).
- Filters: human labels ("Event type", "From (date/time)") with native date/time inputs serialised to the existing RFC 3339 params; keep `FilterPanel`/`label htmlFor` wiring.
- Login MFA: two labelled fields (authenticator code / recovery code) instead of the length heuristic, keeping `role=alert` errors (`Login.tsx`).
- Preserve existing wins: skip link, heading focus on navigation, focus-returning dialogs/⌘K (`DashboardLayout.tsx`, `reduceGoKey` ignoring editable targets/overlays).

## 7. Test cases

| ID | Scenario | Expected | Where |
|---|---|---|---|
| EXP-01 | Fresh DB, owner first sign-in | Steps 1–8 rendered; step 2 = Next; steps 3/8 admin-gated copy visible; no step marked Done on zero counters | new handler test beside `tests/dashboard_parity.rs`; render test for checklist states |
| EXP-02 | Worker not ready, events seeded directly in SQL | Step 1 Blocked with `/readyz` copy; step 7 still Next (credentials ≠ delivery) | `overview` props unit test |
| EXP-03 | Channel env vars set, no sends | Header pill may say "configured"; step 7 must remain Next | `channel_rows`/`nav_json` parity test |
| EXP-04 | Analyst session | Checklist read-only; key/MFA/verify steps show "Owner only" text; no enabled CTA to Governance mutations | `tests/dashboard_reads.rs` role cases |
| EXP-05 | Role preview = analyst (owner session) | Milestone truth unchanged; preview label shown; audit actor still the real user | `lib/session` unit tests (`resources/js/lib/session.test` — add) |
| EXP-06 | `GET /audit?from=garbage` | 422-style error surfaced in UI, not unfiltered list | `governance.rs` `audit_index` test |
| EXP-07 | Read-scope API key calls `/v1/audit-log` | 403 after change #1; owner/admin session still 200; pagination unchanged | `tests/dashboard_reads.rs` / admin handler test |
| EXP-08 | CSV export with >cap rows | File contains cap rows; UI states truncation; export writes an audit event | handler test + `verify_audit` still passes (`crates/engine/src/security/tests.rs`) |
| EXP-09 | Tamper one audit payload row in PG | Verify reports first invalid seq/entry (existing behaviour preserved) | existing `security/tests.rs` verify tests |
| EXP-10 | Keyboard-only pass: skip link → checklist → ⌘K → Esc | Focus lands on `#page-heading` per route; palette returns focus to trigger; step state readable via sr-only text | manual + `lib/navigation.test.ts` patterns |

## 8. Caveats

- Vendor claims are from public docs fetched 2026-12-29; plans/features (e.g. Customer.io custom roles, Braze approvals) may be tier-gated — links above are the evidence, not a capability promise at every tier.
- No live instance was run for this research; all **[Local]** claims are from static inspection of the cited files/symbols. Milestone step 8 cannot be truthfully persisted without storing a verification event — flagged rather than designed around.
- Competitor workspaces/teams (multi-brand tenancy) were deliberately not recommended for adoption: Open-Engage is single-org (`crates/domain/src/lib.rs` `Role` doc), and adding tenancy would break the PostgreSQL-only simplicity constraint.
