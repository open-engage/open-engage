
ALTER TABLE app.roles DROP CONSTRAINT IF EXISTS roles_role_check;
ALTER TABLE app.roles ADD CONSTRAINT roles_role_check CHECK (role IN ('owner','admin','growth','analyst','member'));

ALTER TABLE identity.consents DROP CONSTRAINT IF EXISTS consents_channel_check;
ALTER TABLE identity.consents ADD CONSTRAINT consents_channel_check CHECK (channel IN ('email','sms','webhook','push','in_app'));

ALTER TABLE delivery.suppressions DROP CONSTRAINT IF EXISTS suppressions_channel_check;
ALTER TABLE delivery.suppressions ADD CONSTRAINT suppressions_channel_check CHECK (channel IN ('email','sms','webhook','push','in_app'));

ALTER TABLE delivery.templates ADD COLUMN IF NOT EXISTS locale text NOT NULL DEFAULT 'en';
ALTER TABLE delivery.templates ADD COLUMN IF NOT EXISTS translations jsonb NOT NULL DEFAULT '{}'::jsonb;

CREATE TABLE IF NOT EXISTS app.role_permissions (
    role text PRIMARY KEY CHECK (role IN ('admin','growth','analyst','member')),
    can_read boolean NOT NULL DEFAULT true,
    can_author boolean NOT NULL DEFAULT false,
    can_import boolean NOT NULL DEFAULT false,
    can_dlq_retry boolean NOT NULL DEFAULT false,
    can_privacy_erase boolean NOT NULL DEFAULT false,
    can_admin boolean NOT NULL DEFAULT false,
    version integer NOT NULL DEFAULT 1 CHECK (version >= 1),
    updated_at timestamptz NOT NULL DEFAULT now(),
    updated_by text
);
INSERT INTO app.role_permissions (role, can_read, can_author, can_import, can_dlq_retry, can_privacy_erase, can_admin) VALUES
  ('admin', true, true, true, true, true, true),
  ('growth', true, true, true, false, false, true),
  ('analyst', true, false, false, false, false, false),
  ('member', true, false, false, false, false, false)
ON CONFLICT (role) DO NOTHING;

CREATE TABLE IF NOT EXISTS app.invitations (
    invitation_id uuid PRIMARY KEY DEFAULT uuidv7(),
    email text NOT NULL CHECK (email = lower(email) AND char_length(email) BETWEEN 3 AND 320),
    display_name text,
    role text NOT NULL CHECK (role IN ('owner','admin','growth','analyst','member')),
    token_hash text NOT NULL UNIQUE CHECK (token_hash ~ '^[0-9a-f]{64}$'),
    invited_by uuid REFERENCES app.users(user_id) ON DELETE SET NULL,
    expires_at timestamptz NOT NULL,
    accepted_at timestamptz,
    revoked_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS invitations_email_idx ON app.invitations (email, created_at DESC);
CREATE INDEX IF NOT EXISTS invitations_pending_idx ON app.invitations (expires_at) WHERE accepted_at IS NULL AND revoked_at IS NULL;

CREATE TABLE IF NOT EXISTS app.identity_providers (
    provider_id uuid PRIMARY KEY DEFAULT uuidv7(),
    provider_type text NOT NULL DEFAULT 'oidc' CHECK (provider_type IN ('oidc')),
    name text NOT NULL,
    issuer text NOT NULL,
    client_id text NOT NULL,
    client_secret_ciphertext bytea,
    client_secret_nonce bytea,
    scopes text[] NOT NULL DEFAULT ARRAY['openid','email','profile']::text[],
    role_mapping jsonb NOT NULL DEFAULT '{}'::jsonb,
    status text NOT NULL DEFAULT 'disabled' CHECK (status IN ('enabled','disabled')),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS app.user_mfa (
    user_id uuid PRIMARY KEY REFERENCES app.users(user_id) ON DELETE CASCADE,
    totp_secret text,
    totp_enabled boolean NOT NULL DEFAULT false,
    recovery_codes_hashed text[] NOT NULL DEFAULT '{}'::text[],
    webauthn_credentials jsonb NOT NULL DEFAULT '[]'::jsonb,
    enrolled_at timestamptz,
    last_verified_at timestamptz,
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS identity.devices (
    device_id uuid PRIMARY KEY DEFAULT uuidv7(),
    user_id text NOT NULL REFERENCES identity.profiles(user_id) ON DELETE CASCADE,
    channel text NOT NULL DEFAULT 'push' CHECK (channel IN ('push','sms','email','in_app')),
    token_hash bytea NOT NULL CHECK (octet_length(token_hash) = 32),
    token_prefix text NOT NULL,
    platform text NOT NULL DEFAULT 'unknown' CHECK (platform IN ('ios','android','web','unknown')),
    provider text CHECK (provider IS NULL OR provider IN ('apns','fcm','web_push')),
    locale text,
    status text NOT NULL DEFAULT 'active' CHECK (status IN ('active','invalidated')),
    last_seen_at timestamptz NOT NULL DEFAULT now(),
    created_at timestamptz NOT NULL DEFAULT now(),
    invalidated_at timestamptz,
    invalidation_reason text,
    UNIQUE (user_id, token_hash)
);
ALTER TABLE identity.devices ADD COLUMN IF NOT EXISTS token_ciphertext bytea;
ALTER TABLE identity.devices ADD COLUMN IF NOT EXISTS token_nonce bytea;
CREATE INDEX IF NOT EXISTS devices_user_idx ON identity.devices (user_id, status);

ALTER TABLE delivery.send_ledger DROP CONSTRAINT IF EXISTS send_ledger_channel_check;
ALTER TABLE delivery.send_ledger ADD CONSTRAINT send_ledger_channel_check CHECK (channel IN ('email','sms','push','in_app'));
ALTER TABLE delivery.send_ledger DROP CONSTRAINT IF EXISTS send_ledger_provider_check;
ALTER TABLE delivery.send_ledger ADD CONSTRAINT send_ledger_provider_check CHECK (provider IN ('ses','twilio','apns','fcm','in_app'));

ALTER TABLE delivery.templates DROP CONSTRAINT IF EXISTS templates_channel_check;
ALTER TABLE delivery.templates ADD CONSTRAINT templates_channel_check CHECK (channel IN ('email','sms','push','in_app'));
ALTER TABLE delivery.templates ADD COLUMN IF NOT EXISTS locale text NOT NULL DEFAULT 'en';
ALTER TABLE delivery.templates ADD COLUMN IF NOT EXISTS fallback_locale text NOT NULL DEFAULT 'en';
ALTER TABLE delivery.templates ADD COLUMN IF NOT EXISTS translations jsonb NOT NULL DEFAULT '{}'::jsonb;

CREATE TABLE IF NOT EXISTS delivery.in_app_messages (
    message_id text PRIMARY KEY,
    user_id text NOT NULL,
    template_id uuid REFERENCES delivery.templates(template_id) ON DELETE SET NULL,
    journey_id uuid,
    run_id uuid,
    title text NOT NULL,
    body text,
    payload jsonb NOT NULL DEFAULT '{}'::jsonb,
    locale text NOT NULL DEFAULT 'en',
    status text NOT NULL DEFAULT 'delivered' CHECK (status IN ('delivered','read','dismissed')),
    delivered_at timestamptz NOT NULL DEFAULT now(),
    read_at timestamptz,
    expires_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS in_app_messages_user_idx ON delivery.in_app_messages (user_id, status, delivered_at DESC);

CREATE TABLE IF NOT EXISTS delivery.channel_limits (
    channel text PRIMARY KEY CHECK (channel IN ('email','sms','push','in_app','webhook')),
    rate_per_second integer NOT NULL DEFAULT 50 CHECK (rate_per_second BETWEEN 1 AND 100000),
    concurrency integer NOT NULL DEFAULT 10 CHECK (concurrency BETWEEN 1 AND 1000),
    version integer NOT NULL DEFAULT 1 CHECK (version >= 1),
    updated_at timestamptz NOT NULL DEFAULT now(),
    updated_by text
);
INSERT INTO delivery.channel_limits (channel, rate_per_second, concurrency) VALUES
  ('email', 250, 50), ('sms', 100, 25), ('push', 500, 100), ('in_app', 1000, 200), ('webhook', 60, 5)
ON CONFLICT (channel) DO NOTHING;

CREATE TABLE IF NOT EXISTS analytics.engagement_events (
    event_id uuid PRIMARY KEY DEFAULT uuidv7(),
    event_type text NOT NULL CHECK (event_type IN ('delivered','opened','clicked','tapped','converted')),
    message_id text,
    user_id text NOT NULL,
    channel text NOT NULL,
    occurred_at timestamptz NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    dedupe_key text NOT NULL UNIQUE,
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    expires_at timestamptz
);
CREATE INDEX IF NOT EXISTS engagement_events_user_idx ON analytics.engagement_events (user_id, occurred_at DESC);
CREATE INDEX IF NOT EXISTS engagement_events_type_idx ON analytics.engagement_events (event_type, occurred_at DESC);
CREATE INDEX IF NOT EXISTS engagement_events_message_idx ON analytics.engagement_events (message_id) WHERE message_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS delivery.provider_responses (
    response_id uuid PRIMARY KEY DEFAULT uuidv7(),
    source text NOT NULL CHECK (source IN ('webhook','send')),
    record_id text NOT NULL,
    status_code integer,
    response_headers jsonb NOT NULL DEFAULT '{}'::jsonb,
    response_body text,
    truncated boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS provider_responses_record_idx ON delivery.provider_responses (source, record_id, created_at DESC);

CREATE TABLE IF NOT EXISTS journeys.journey_entry_limits (
    journey_id uuid NOT NULL,
    user_id text NOT NULL,
    window_kind text NOT NULL CHECK (window_kind IN ('24h','7d')),
    window_start timestamptz NOT NULL,
    entry_count integer NOT NULL DEFAULT 0 CHECK (entry_count >= 0),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (journey_id, user_id, window_kind, window_start)
);
