# Provider capability matrix (INT-004 / OQ-15)

Last reviewed: 2027-01-01. Sources are primary provider API documentation;
entries with no primary guarantee are recorded as **Unknown** and fail closed
to manual review (`RetryDecision::ManualReview`). This matrix drives
`open_engage_engine::integration::provider_capabilities` / `decide_retry`.

| Provider key | Idempotency keys | Remote deletion | Receipts | Callback verification | Notes |
| --- | --- | --- | --- | --- | --- |
| `ses` | Unsupported (SendEmail has no idempotency key) | Unsupported | AcceptedOnly | SignatureVerified (SNS) | Delivery/open events arrive via SNS. |
| `twilio` | Unsupported (Messages API has no idempotency key) | Unsupported | AcceptedAndProcessed | SignatureVerified (`X-Twilio-Signature`) | Status callbacks give queued/sent/delivered/failed. |
| `fcm` / `apns` | Unknown | Unknown | Unknown | None | Push token delivery has no documented idempotency guarantee. |
| `webhook` | Unsupported | Unknown | AcceptedOnly | SignatureVerified (HMAC) | Receiver-side dedupe is not guaranteed. |
| `meta`, `google_ads`, `tiktok`, `google_analytics`, `hubspot`, `mailchimp`, `slack` | Unknown | Unknown | Unknown | None | Audience/event sync semantics vary per API; no verified idempotency/deletion proof recorded. |
| any other key | Unknown | Unknown | Unknown | Unknown | Default fail-closed row. |

## Enforcement

- Ambiguous/unknown outcomes are **never** auto-retried unless the provider is
  declared `Supported` **and** the adapter+DB capability proof verifies
  idempotency; otherwise `ManualReview`.
- `RetryableFailure` retries only when the provider has no side effect
  (Unsupported idempotency means the request failed before acceptance) or
  verified idempotency exists; `Unknown` capability routes to manual review.
- Deletion/erasure actions report unknown remote guarantees honestly.
- Pure unit tests in `crates/engine/src/integration.rs` (`capability_tests`)
  cover the decision table and timeout classification; production ledger code uses
  the same conservative proof check (`provider_proves_idempotency`).
- No exactly-once delivery claim is made.
