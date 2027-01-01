-- INT-001: unified side-effect ledger (ADR-013).
-- Additive only: legacy delivery.send_ledger / send_attempts /
-- operator_dispositions remain authoritative until INT-002/INT-003 cutover.

CREATE SCHEMA IF NOT EXISTS integration;

CREATE TABLE IF NOT EXISTS integration.side_effects (
    side_effect_id  uuid PRIMARY KEY DEFAULT uuidv7(),
    kind            text NOT NULL CHECK (kind IN
                      ('channel_send','outbound_webhook','connector_operation',
                       'remote_erasure','journey_step')),
    provider_key    text NOT NULL CHECK (char_length(btrim(provider_key)) BETWEEN 1 AND 100),
    connection_id   uuid,
    channel         text CHECK (channel IS NULL OR channel IN
                      ('email','sms','push','in_app','webhook','connector')),
    subject_ref     text,
    dedupe_key      text NOT NULL CHECK (char_length(btrim(dedupe_key)) BETWEEN 1 AND 255),
    idempotency_key text NOT NULL UNIQUE
                      CHECK (char_length(idempotency_key) BETWEEN 1 AND 255),
    payload_ref     jsonb NOT NULL DEFAULT '{}'::jsonb
                      CHECK (jsonb_typeof(payload_ref) = 'object'
                             AND octet_length(payload_ref::text) <= 65536),
    payload_sha256  bytea NOT NULL CHECK (octet_length(payload_sha256) = 32),
    status          text NOT NULL DEFAULT 'pending' CHECK (status IN
                      ('pending','claimed','in_flight','accepted','processed',
                       'failed','unknown','needs_review','resolved','cancelled')),
    due_at          timestamptz NOT NULL DEFAULT now(),
    attempts        integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts    integer NOT NULL DEFAULT 8 CHECK (max_attempts BETWEEN 1 AND 50),
    lease_id        uuid,
    lease_until     timestamptz,
    fencing_token   bigint NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
    replay_of       uuid REFERENCES integration.side_effects(side_effect_id) ON DELETE NO ACTION,
    last_error      text CHECK (last_error IS NULL OR octet_length(last_error) <= 2048),
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    UNIQUE (kind, dedupe_key),
    CHECK (attempts <= max_attempts),
    CHECK ((status IN ('claimed', 'in_flight')) =
           (lease_id IS NOT NULL AND lease_until IS NOT NULL))
);

CREATE INDEX IF NOT EXISTS side_effects_due_idx
    ON integration.side_effects (due_at, side_effect_id)
    WHERE status IN ('pending', 'failed');
CREATE INDEX IF NOT EXISTS side_effects_lease_idx
    ON integration.side_effects (lease_until)
    WHERE status IN ('claimed', 'in_flight');
CREATE INDEX IF NOT EXISTS side_effects_subject_idx
    ON integration.side_effects (subject_ref)
    WHERE subject_ref IS NOT NULL;
CREATE INDEX IF NOT EXISTS side_effects_replay_idx
    ON integration.side_effects (replay_of)
    WHERE replay_of IS NOT NULL;

CREATE TABLE IF NOT EXISTS integration.attempts (
    attempt_id          uuid PRIMARY KEY DEFAULT uuidv7(),
    side_effect_id      uuid NOT NULL REFERENCES integration.side_effects(side_effect_id) ON DELETE CASCADE,
    attempt_no          integer NOT NULL CHECK (attempt_no >= 1),
    outcome             text NOT NULL DEFAULT 'dispatching' CHECK (outcome IN
                          ('dispatching','accepted','processed','failed_retryable',
                           'failed_permanent','ambiguous','suppressed')),
    started_at          timestamptz NOT NULL DEFAULT now(),
    finished_at         timestamptz,
    lease_id            uuid,
    fencing_token       bigint NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
    request_fingerprint bytea NOT NULL CHECK (octet_length(request_fingerprint) = 32),
    http_status         integer,
    provider_ref        text,
    error_code          text,
    retryable           boolean,
    response_excerpt    text CHECK (response_excerpt IS NULL OR octet_length(response_excerpt) <= 2048),
    UNIQUE (side_effect_id, attempt_no)
);

CREATE INDEX IF NOT EXISTS attempts_side_effect_idx
    ON integration.attempts (side_effect_id);

CREATE TABLE IF NOT EXISTS integration.receipts (
    receipt_id          uuid PRIMARY KEY DEFAULT uuidv7(),
    side_effect_id      uuid REFERENCES integration.side_effects(side_effect_id) ON DELETE SET NULL,
    attempt_id          uuid REFERENCES integration.attempts(attempt_id) ON DELETE SET NULL,
    provider_key        text NOT NULL CHECK (char_length(btrim(provider_key)) BETWEEN 1 AND 100),
    provider_receipt_id text,
    status              text NOT NULL CHECK (status IN
                          ('accepted','processed','delivered','bounced','clicked',
                           'opened','failed','unsubscribed','unknown')),
    verified            boolean NOT NULL DEFAULT false,
    occurred_at         timestamptz NOT NULL,
    payload             jsonb NOT NULL DEFAULT '{}'::jsonb
                          CHECK (jsonb_typeof(payload) = 'object'
                                 AND octet_length(payload::text) <= 32768),
    received_at         timestamptz NOT NULL DEFAULT now(),
    UNIQUE (provider_key, provider_receipt_id)
);

CREATE INDEX IF NOT EXISTS receipts_side_effect_idx
    ON integration.receipts (side_effect_id)
    WHERE side_effect_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS integration.dispositions (
    side_effect_id        uuid PRIMARY KEY REFERENCES integration.side_effects(side_effect_id) ON DELETE CASCADE,
    disposition           text NOT NULL CHECK (disposition IN
                            ('accept_risk','resend_new_intent','discard','mark_delivered')),
    reason                text NOT NULL CHECK (char_length(btrim(reason)) BETWEEN 1 AND 500),
    actor                 text NOT NULL CHECK (char_length(btrim(actor)) BETWEEN 1 AND 255),
    original_status       text NOT NULL CHECK (original_status IN
                            ('unknown','needs_review','failed')),
    new_status            text NOT NULL CHECK (new_status IN
                            ('resolved','cancelled','processed')),
    scope                 text NOT NULL DEFAULT 'intent' CHECK (scope IN ('intent', 'batch')),
    batch_ref             text CHECK (batch_ref IS NULL OR char_length(btrim(batch_ref)) BETWEEN 1 AND 255),
    replay_side_effect_id uuid REFERENCES integration.side_effects(side_effect_id) ON DELETE NO ACTION,
    audit_seq             bigint NOT NULL REFERENCES app.audit_log(seq) ON DELETE NO ACTION,
    created_at            timestamptz NOT NULL DEFAULT now(),
    CHECK (scope <> 'batch' OR batch_ref IS NOT NULL),
    CHECK (disposition <> 'resend_new_intent' OR replay_side_effect_id IS NOT NULL)
);

CREATE TABLE IF NOT EXISTS integration.capabilities (
    provider_key            text PRIMARY KEY CHECK (char_length(btrim(provider_key)) BETWEEN 1 AND 100),
    idempotent_send         text NOT NULL DEFAULT 'unknown'
                              CHECK (idempotent_send IN
                                ('verified','supported_unverified','unsupported','unknown')),
    supports_delete         text NOT NULL DEFAULT 'unknown'
                              CHECK (supports_delete IN
                                ('adapter_op','verified','unsupported','unknown')),
    receipt_status_verified boolean NOT NULL DEFAULT false,
    reconcile_query         text NOT NULL DEFAULT 'unknown'
                              CHECK (reconcile_query IN
                                ('supported_unverified','unsupported','unknown')),
    deletion_reported_basis text NOT NULL DEFAULT 'unknown'
                              CHECK (deletion_reported_basis IN
                                ('provider_ack','adapter_only','unknown')),
    verified_at             timestamptz,
    notes                   text,
    updated_at              timestamptz NOT NULL DEFAULT now()
);

COMMENT ON TABLE integration.side_effects IS
  'INT-001 unified side-effect intents; legacy delivery ledger remains authoritative until INT-002/003.';
COMMENT ON TABLE integration.attempts IS
  'INT-001 pre-write dispatch attempts closed under fenced lease commits; open in-flight attempts recover as ambiguous.';
COMMENT ON TABLE integration.receipts IS
  'INT-001 provider receipts/callbacks; duplicate (provider_key, provider_receipt_id) is idempotent, only verified callbacks advance state.';
COMMENT ON TABLE integration.dispositions IS
  'INT-001 operator dispositions; one per side effect, audited in app.audit_log in the same transaction.';
COMMENT ON TABLE integration.capabilities IS
  'INT-001 provider capability evidence table; unverified providers default to unknown (OQ-15).';
