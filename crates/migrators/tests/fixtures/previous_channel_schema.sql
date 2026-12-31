-- Minimal pre-channel-integrations schema fixture covering every table
-- altered by CHANNEL_INTEGRATIONS_UPGRADE, seeded with legacy rows.
CREATE SCHEMA IF NOT EXISTS identity;
CREATE SCHEMA IF NOT EXISTS events;
CREATE SCHEMA IF NOT EXISTS delivery;

CREATE TABLE identity.profiles (
    user_id text PRIMARY KEY
);

CREATE TABLE identity.devices (
    device_id uuid PRIMARY KEY DEFAULT uuidv7(),
    user_id text NOT NULL,
    channel text NOT NULL DEFAULT 'push',
    token_hash bytea NOT NULL,
    token_prefix text NOT NULL,
    platform text NOT NULL DEFAULT 'unknown',
    provider text CONSTRAINT devices_provider_check
        CHECK (provider IS NULL OR provider IN ('apns','fcm','web_push')),
    locale text,
    status text NOT NULL DEFAULT 'active',
    last_seen_at timestamptz NOT NULL DEFAULT now(),
    created_at timestamptz NOT NULL DEFAULT now(),
    invalidated_at timestamptz,
    invalidation_reason text,
    token_ciphertext bytea,
    token_nonce bytea,
    UNIQUE (user_id, token_hash)
);

CREATE TABLE delivery.jobs (
    job_id uuid PRIMARY KEY DEFAULT uuidv7(),
    kind text NOT NULL CONSTRAINT delivery_jobs_kind_check
        CHECK (kind IN ('delivery.send','delivery.webhook','journey.advance',
                        'segment.reconcile','segment.snapshot','partition.maintenance',
                        'retention.purge','erasure.step','export.csv','import.batch',
                        'maintenance.cleanup','connector.deliver')),
    status text NOT NULL DEFAULT 'pending',
    payload jsonb NOT NULL DEFAULT '{}'::jsonb,
    dedupe_key text,
    attempt integer NOT NULL DEFAULT 0,
    max_attempts integer NOT NULL DEFAULT 5,
    due_at timestamptz NOT NULL DEFAULT now(),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE delivery.send_ledger (
    message_id text PRIMARY KEY,
    user_id text NOT NULL,
    channel text NOT NULL CONSTRAINT send_ledger_channel_check
        CHECK (channel IN ('email','sms','push','in_app')),
    origin text NOT NULL DEFAULT 'journey',
    idempotency_key text NOT NULL UNIQUE,
    journey_id uuid,
    run_id uuid,
    node_id text,
    journey_version integer,
    template_id uuid,
    recipient_hash bytea,
    provider text NOT NULL CONSTRAINT send_ledger_provider_check
        CHECK (provider IN ('ses','twilio','apns','fcm','in_app')),
    provider_message_id text,
    status text NOT NULL DEFAULT 'queued',
    status_reason text,
    attempts integer NOT NULL DEFAULT 0,
    scheduled_at timestamptz,
    lease_id uuid,
    lease_until timestamptz,
    sent_at timestamptz,
    accepted_at timestamptz,
    delivered_at timestamptz,
    opened_at timestamptz,
    clicked_at timestamptz,
    bounced_at timestamptz,
    failed_at timestamptz,
    suppressed_at timestamptz,
    reconciled_at timestamptz,
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE delivery.templates (
    template_id uuid PRIMARY KEY DEFAULT uuidv7(),
    name text NOT NULL,
    channel text NOT NULL CONSTRAINT templates_channel_check
        CHECK (channel IN ('email','sms','push','in_app')),
    version integer NOT NULL DEFAULT 1,
    status text NOT NULL DEFAULT 'active',
    subject text,
    body text NOT NULL,
    from_email text,
    from_name text,
    reply_to text,
    created_by text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (name, version)
);

CREATE TABLE delivery.provider_events (
    provider text NOT NULL CONSTRAINT provider_events_provider_check
        CHECK (provider IN ('ses','twilio')),
    provider_event_id text NOT NULL,
    event_type text NOT NULL,
    message_id text,
    provider_message_id text,
    recipient_hash bytea,
    occurred_at timestamptz,
    received_at timestamptz NOT NULL DEFAULT now(),
    payload jsonb NOT NULL DEFAULT '{}'::jsonb,
    payload_sha256 bytea,
    status text NOT NULL DEFAULT 'pending',
    processed_at timestamptz,
    error text,
    PRIMARY KEY (provider, provider_event_id)
);

CREATE TABLE delivery.provider_responses (
    response_id uuid PRIMARY KEY DEFAULT uuidv7(),
    source text NOT NULL CONSTRAINT provider_responses_source_check
        CHECK (source IN ('webhook','send')),
    record_id text NOT NULL,
    status_code integer,
    response_headers jsonb NOT NULL DEFAULT '{}'::jsonb,
    response_body text,
    truncated boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE delivery.suppressions (
    channel text NOT NULL CONSTRAINT suppressions_channel_check
        CHECK (channel IN ('email','sms','push')),
    recipient_hash bytea NOT NULL,
    reason text NOT NULL CONSTRAINT suppressions_reason_check
        CHECK (reason IN ('bounce','complaint','unsubscribe','manual','erasure',
                          'twilio_opt_out','invalid')),
    source text NOT NULL DEFAULT 'provider',
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz,
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (channel, recipient_hash)
);

INSERT INTO delivery.send_ledger
    (message_id, user_id, channel, origin, idempotency_key, provider, metadata)
VALUES
    (repeat('1', 64), 'legacy-user', 'email', 'api', 'legacy-idem-1', 'ses', '{"legacy":true}');

INSERT INTO delivery.templates (name, channel, body)
VALUES ('legacy-template', 'email', 'hello');

INSERT INTO delivery.provider_events
    (provider, provider_event_id, event_type, payload)
VALUES ('ses', 'legacy-event-1', 'delivered', '{"legacy":true}');

INSERT INTO delivery.provider_responses (source, record_id, status_code, response_body, truncated)
VALUES ('webhook', 'legacy-record-1', 200, 'ok', false);

INSERT INTO delivery.suppressions (channel, recipient_hash, reason)
VALUES
    ('sms', decode(repeat('aa', 32), 'hex'), 'twilio_opt_out'),
    ('email', decode(repeat('bb', 32), 'hex'), 'bounce');

INSERT INTO identity.devices (user_id, token_hash, token_prefix, platform, provider)
VALUES ('legacy-user', decode(repeat('cc', 32), 'hex'), 'tok', 'ios', 'fcm');

INSERT INTO delivery.jobs (kind, payload)
VALUES ('delivery.send', '{"message_id":"legacy"}');

INSERT INTO identity.profiles (user_id)
VALUES ('legacy-user');
