# Trusted backend consent by external user ID (A03, first server bridge)

Server privacy operations go through the **customer's trusted backend**, never
through a client SDK. Client applications hold only a public write (ingest)
key; they must not hold admin credentials and must not call admin endpoints
directly. When a client-side SDK cannot sync consent to the server itself, it
reports that explicitly as `requires_backend` — local consent state and server
consent sync are distinct, and neither silently substitutes for the other.

## Route

```
POST /v1/profiles/by-external-id/{external_user_id}/consents
```

This is a separate, explicit route from the existing internal endpoint
`POST /v1/profiles/{user_id}/consents`, which is unchanged: it still takes the
internal `usr_…` profile ID, still requires the `admin` scope, and is still the
endpoint the console and internal tooling use. The two routes share the same
request-body validation and the same consent service (audit entry and segment
re-evaluation included), so a consent recorded through either route is visible
through `GET /v1/profiles/{user_id}/consents` and enforced by the same delivery
policy checks.

### Authentication

- Requires an API key with the **`admin` scope**, sent server-to-server as
  `Authorization: Bearer …`. Console sessions with an admin-capable role work
  through the existing session auth, as on the internal endpoint.
- A client write key is rejected: `X-Write-Key` is accepted only on ingest
  endpoints (401 here), and a Bearer write key authenticates but lacks the
  `admin` scope (403 `insufficient_scope`). Read keys likewise get 403, and a
  missing key gets 401. Failed-auth requests write nothing.
- The bridge does not accept a user-supplied internal profile ID, and it never
  interprets the external ID as one: passing a `usr_…` value looks up an
  `external_id` identifier with that literal value and normally returns 404.

### Request

Path parameter `external_user_id` is the customer backend's own user ID for
the person (the value previously sent as `userId` on identify/track). It is
normalized with the same rules as identity resolution (trimmed, blocked
placeholder values rejected, 1–255 characters) and must fit a single URL path
segment; percent-encode special characters.

JSON body, identical to the internal endpoint:

| Field | Required | Notes |
|---|---|---|
| `channel` | yes | `email`, `sms`, `webhook`, `push`, or `in_app` |
| `purpose` | yes | lowercase snake_case, ≤ 100 chars (e.g. `marketing`) |
| `status` | yes | `granted`, `denied`, or `revoked` |
| `source` | no | `api` (default), `import`, `webhook`, or `system` |
| `occurred_at` | no | RFC 3339; defaults to now; far-future timestamps reject (422) |
| `evidence` | no | arbitrary JSON object stored with the consent row |

### Response

`201 Created` with the stored consent row. `user_id` is the resolved canonical
(internal) profile ID; `external_user_id` echoes the normalized external ID:

```json
{
  "consent_id": "…",
  "user_id": "usr_…",
  "external_user_id": "customer-42",
  "channel": "email",
  "purpose": "marketing",
  "status": "revoked",
  "source": "api",
  "occurred_at": "2026-12-30T11:00:00Z",
  "recorded_at": "2026-12-30T11:00:01Z"
}
```

Errors are Problem Details, same codes as the internal endpoint unless noted:

| Status | Code | Meaning |
|---|---|---|
| 401 | `missing_credentials` / `invalid_api_key` | no usable server credential |
| 403 | `insufficient_scope` | authenticated, but the key lacks `admin` (includes write/read keys) |
| 404 | `profile_not_found` | no active, non-expired profile owns this external ID |
| 409 | `identity_ambiguous` | merge chain cycles, is broken, or cannot be revalidated to one active profile |
| 410 | `user_erased` | the owning/canonical profile has been erased |
| 422 | `invalid_payload` / `identifier_blocked` | malformed body or blocked external ID |

## Resolution and fail-closed behavior

Resolution and consent recording happen atomically in one PostgreSQL
transaction:

1. The external ID is prepared with the existing identity keys and looked up
   as an `external_id` identifier. A missing or expired identifier fails closed
   with 404 and writes nothing.
2. The transaction takes the shared privacy advisory lock first (the same gate
   merge, unmerge, and erasure take exclusively), then locks the profiles on
   the current `merged_into` chain in deterministic `user_id` order
   (`FOR UPDATE ORDER BY user_id`), respecting the existing lock order.
3. After any lock wait, the identifier owner and the whole chain are
   revalidated against a fresh read; chain traversal is bounded (100 hops) and
   a chain that moved outside the locked set is retried from a new snapshot a
   bounded number of times before failing closed. Merged (non-canonical) owners
   resolve to their current canonical target. The canonical profile must
   exist and be `active`: missing/expired identifier → 404; erased profile
   anywhere on the chain → 410; a cyclic, broken, or still-unlocked chain →
   409. A raced merge resolves consent onto the current canonical profile; a
   raced erase fails closed. In every failure case nothing is written.
4. In the same transaction and through the same shared consent helper as the
   internal endpoint, the bridge inserts the consent row under the canonical
   profile, marks that profile dirty for segment re-evaluation, and writes the
   `consent.recorded` audit entry (actor = calling API key). There is no
   window where consent is recorded on a stale owner without its audit/dirty
   work or vice versa.

The bridge **never creates a profile**. If the person is unknown to
Open-Engage, the backend should first identify them through the normal ingest
flow (which creates/resolves the profile), then record consent. Resolution is
read-only: it does not attach identifiers, merge profiles, or touch attributes.

## Session-derived example

The backend derives the external user ID from its own authenticated session —
never from a client-supplied `user_id` parameter — and calls Open-Engage
server-to-server with its secret admin-scoped key:

```ts
// Customer backend, after its own session auth identifies the user.
async function revokeMarketingConsent(sessionUserId: string) {
  const res = await fetch(
    `${OPENENGAGE_URL}/v1/profiles/by-external-id/${encodeURIComponent(sessionUserId)}/consents`,
    {
      method: "POST",
      headers: {
        "Authorization": `Bearer ${OPENENGAGE_BACKEND_KEY}`, // server secret, admin scope
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        channel: "email",
        purpose: "marketing",
        status: "revoked",
        occurred_at: new Date().toISOString(),
      }),
    },
  );
  if (res.status === 404) {
    // Person not known to Open-Engage yet: identify via ingest first,
    // then retry. Do not fall back to any client-supplied internal ID.
  }
  // …
}
```

## Revocation and idempotence

- Recording the same revocation twice succeeds both times (201); the effective
  state is unchanged. Consent rows are an append-only history; the latest row
  per `(channel, purpose)` by `occurred_at` wins, exactly as on the internal
  endpoint. Send a fresh, monotonic `occurred_at` for each change — an older
  grant replayed after a newer revocation does not override it, because
  ordering is by `occurred_at`, but a grant stamped later than the revocation
  would win, so stamp changes at the time they actually happen (backend clock).
- For transport-level safe retries, send an `Idempotency-Key` header: like the
  other admin writes, an identical replay returns the stored response instead
  of recording a second row.

## Least-privilege limitations (current scope system)

- There is no consent-only scope today. The bridge requires the existing
  `admin` scope, which also authorizes the other admin endpoints. Mitigate by
  issuing a **dedicated API key for the backend integration** (scopes:
  `admin` only), created by an owner/admin, stored only in the backend's
  secret manager, never shipped to clients, and rotated/revoked independently
  of ingest keys. Restrict egress so only the backend can reach Open-Engage
  with it where your deployment allows.
- The key is still single-organization: any holder can record consent for any
  external user ID it names. The security boundary is therefore "whoever holds
  the backend key is trusted to name users" — protect it accordingly, and log
  calls backend-side using your own session audit.
- This route records consent only. Suppression, erasure, profile reads, and
  merges stay on their existing admin endpoints with the internal ID; the
  backend learns the internal ID from identify responses or profile reads
  performed with its server key.

## Future work: user-bound `/me` operations

Deliberately not in this slice: short-lived, user-bound session tokens minted
by the trusted backend, scoped to one application and one user, authorizing
that user's own consent/device/inbox operations directly from their device
without exposing an admin key or letting the client choose an arbitrary
`user_id`. Token expiry, re-verification after merges/erasure, and per-capability
scopes (consent vs. devices vs. inbox reads) belong to that design. Until it
ships, clients use local consent state and report server sync as
`requires_backend`; the customer backend performs the sync via this route.
