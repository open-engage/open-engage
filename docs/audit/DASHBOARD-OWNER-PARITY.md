# Dashboard Owner Parity — CLI vs Console

Date: 2026-12-28

## Objective

The owner CLI must not be the only way to operate the product. Everything an
operator needs for day-to-day owner work — team accounts, roles, API keys and
audit integrity — is now available in the dashboard, with the CLI kept for
bootstrap and break-glass recovery.

## Capability matrix

| Capability | CLI | Dashboard (before) | Dashboard (now) |
|---|---|---|---|
| List API keys | `openengage api-key list` | Read-only table in Governance | Read-only for non-owners, full lifecycle for owners |
| Create API key | `api-key create --name --scopes --expires-in --user` | Missing | **New API key** dialog: name, key owner (creator), scope checkboxes capped by owner role ceiling, expiry days (default from env), secret shown once |
| Rotate API key | `api-key rotate --api-key-id --grace` | Missing | **Rotate** dialog: grace hours (default/max from policy), new secret shown once, old-key grace expiry shown |
| Revoke API key | `api-key revoke --api-key-id` | Missing | **Revoke** confirm dialog; immediate 401 for the key |
| Expired key status | Not shown | Shown as `active` | `effective_status = expired` when past `expires_at` |
| List team members | — | Read-only table | Read-only for non-owners, full lifecycle for owners |
| Create user | `user create --email --role --display-name --password-stdin` | Missing | **New member** dialog: email, display name, role, password + confirm, generate/copy/show-password helper |
| Change role | `user set-role --user-id --role` | Missing | **Change role** dialog, last-owner guard surfaced |
| Disable user | `user disable --user-id` | Missing | **Disable** confirm dialog, last-owner guard surfaced, self-disable warning |
| Enable user | Missing in CLI | Missing | **Enable** action + audit `user.enabled` (product completion) |
| Audit verification | `audit verify` | Missing | **Verify chain** on Audit page, owner-only, structured `ok/checked/first_invalid` result |

Product workflows previously added to the dashboard (segments builder, journey
canvas, imports wizard/dry-run diff, delivery logs/DLQ replay, privacy erasure
and purge, destinations/templates) stay in the dashboard; the owner-only
account surfaces above close the remaining parity gap.

## Deliberately not in the browser

Framework/infrastructure commands (`migrate`, `db:seed`, `key:generate`,
`queue:*`, `cache:*`, `route:list`, `schedule:*`, `workflow:*`,
`auth:prune-tokens`, `openengage serve`) remain host/CLI operations. They are
deployment or recovery actions, not product-owner flows; exposing them to a
browser session would add operational risk without a product UX. The CLI
stays documented as the break-glass path.

## Security model

- Console account endpoints live under `/console/*` (ungrouped, outside `/v1`
  and outside the canonical API-key surface). API keys cannot call them.
- Every mutation requires:
  - a valid, active console session (`oe_session`),
  - role `owner` re-read from `app.roles` on the request,
  - matching `X-CSRF-Token` (or `_csrf`) against the signed session payload.
- Non-owners (admin/member) receive `403 forbidden`; unauthenticated requests
  receive `401 unauthorized`; CSRF mismatch `403 forbidden`.
- Last-owner protection (`409 last_owner`) applies to demotion and disable.
- API-key secrets are returned once in the mutation response; only the SHA-256
  hash and 12-char prefix are stored. Secrets never enter audit payloads.
- New user passwords are validated (min 12 chars), hashed with Argon2id, never
  returned in API responses, and never logged.
- UI mutations are audit-attributed to the signed-in operator
  (`actor_type=user`, `actor_id=user:<uuid>`), including API-key lifecycle and
  user enable/disable/role changes.
- API-key creation honours the creator role ceiling; the UI disables scopes
  outside the selected owner's ceiling as a convenience and the server enforces
  it independently.

## Endpoints added

| Method | Path | Purpose |
|---|---|---|
| POST | `/console/api-keys` | Create key (name, scopes, expires_in_days, creator_user_id) |
| POST | `/console/api-keys/{id}/rotate` | Rotate with grace_hours |
| POST | `/console/api-keys/{id}/revoke` | Revoke immediately |
| POST | `/console/users` | Create user (email, display_name, role, password) |
| POST | `/console/users/{id}/role` | Change role |
| POST | `/console/users/{id}/disable` | Disable user |
| POST | `/console/users/{id}/enable` | Re-enable user |
| POST | `/console/audit/verify` | Verify audit hash chain |

All endpoints return RFC 9457 Problem Details on errors and JSON on success.

## Verification

- `cargo test -p open-engage-engine accounts::tests` (fresh DB): user lifecycle,
  last-owner guard, API-key lifecycle, console actor audit attribution, enable.
- `cargo test -p openengage console_accounts`: request parsing/validation
  (scopes, expiry bounds, grace bounds, password length, role allow-list,
  unknown-field rejection).
- `npm run test:unit`: `consoleAdmin` role-ceiling/password helpers plus
  existing suite.
- End-to-end HTTP checks against a running server: owner 201/200 paths, admin
  and member 403, missing CSRF 403, no-auth 401, API-key bearer cannot manage
  accounts, scope ceiling 422, expiry/grace/field validation 422, key create →
  authenticate → rotate → both keys valid during grace → revoke → 401, user
  create → duplicate 409 → login → role change → disable blocks login → enable
  restores login, audit verify structured response, audit actor attribution,
  no raw key in audit log.
- Browser checks: create/rotate/revoke API key modals and one-time secret
  dialog; new member with generated password, change role, disable/enable;
  audit verify result; non-owner read-only state.

Note: the existing development database has a pre-existing audit-chain
`hash_mismatch` at sequence 37 (before this change); the verification endpoint
correctly reports it as `ok:false` with `first_invalid`. Fresh test databases
verify `ok:true`.

## Remaining known gaps

- No self-service password change or password reset (not in CLI either).
- No user delete (CLI has disable only).
- No SSO/OIDC/SCIM or email-based invitations (out of scope for v0.1); the
  owner shares the initial password through a secure channel.
- API-key names cannot be edited after creation (matches CLI).
