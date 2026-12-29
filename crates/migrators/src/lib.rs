//! Schema migrations. The authoritative DDL is
//! `docs/specs/02-database-schema.sql` (embedded at compile time).
//! `up` is transactional under an advisory lock and idempotent via a
//! schema-existence check (the DDL file itself has no IF-NOT-EXISTS guards).

use sqlx::PgPool;

pub const DDL: &str = include_str!("../../../docs/specs/02-database-schema.sql");

pub const SWEEP_CURSOR_UPGRADE: &str = "CREATE TABLE IF NOT EXISTS segments.sweep_cursor (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    after_user_id text REFERENCES identity.profiles(user_id) ON DELETE SET NULL
)";

pub const WAITING_SWEEP_CURSOR_UPGRADE: &str =
    "CREATE TABLE IF NOT EXISTS journeys.waiting_sweep_cursor (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    after_run_id uuid
)";

pub const SCHEDULED_FANOUT_UPGRADE: &str = "
CREATE TABLE IF NOT EXISTS journeys.schedule_fanout_progress (
    signal_id  uuid        PRIMARY KEY REFERENCES journeys.journey_signals(signal_id) ON DELETE CASCADE,
    total      integer     NOT NULL DEFAULT 0 CHECK (total >= 0),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS journeys.schedule_fanout_members (
    signal_id  uuid        NOT NULL REFERENCES journeys.journey_signals(signal_id) ON DELETE CASCADE,
    ordinal    bigint      NOT NULL CHECK (ordinal >= 1),
    user_id    text        NOT NULL CHECK (char_length(user_id) BETWEEN 1 AND 128 AND user_id !~ '\\s'),
    processed  boolean     NOT NULL DEFAULT false,
    run_id     uuid,
    PRIMARY KEY (signal_id, ordinal),
    UNIQUE (signal_id, user_id)
);
CREATE INDEX IF NOT EXISTS schedule_fanout_members_pending_idx
    ON journeys.schedule_fanout_members (signal_id, ordinal)
    WHERE processed = false";

/// Audience lifecycle: membership provenance/status, immutable snapshot
/// provenance that survives source deletion, monotonic user input epochs and
/// canonical identity correction for static memberships.
pub const AUDIENCE_LIFECYCLE_UPGRADE: &str = "
ALTER TABLE segments.segment_defs
  ADD COLUMN IF NOT EXISTS membership_origin text NOT NULL DEFAULT 'dynamic',
  ADD COLUMN IF NOT EXISTS membership_status text NOT NULL DEFAULT 'ready',
  ADD COLUMN IF NOT EXISTS captured_at timestamptz,
  ADD COLUMN IF NOT EXISTS capture_error text;
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='segments.segment_defs'::regclass
      AND conname='segment_defs_membership_origin_check') THEN
    ALTER TABLE segments.segment_defs ADD CONSTRAINT segment_defs_membership_origin_check
      CHECK (membership_origin IN ('dynamic','list','snapshot'));
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='segments.segment_defs'::regclass
      AND conname='segment_defs_membership_status_check') THEN
    ALTER TABLE segments.segment_defs ADD CONSTRAINT segment_defs_membership_status_check
      CHECK (membership_status IN ('pending','ready','failed'));
  END IF;
END $$;
ALTER TABLE segments.segment_snapshots
  ADD COLUMN IF NOT EXISTS capture_kind text NOT NULL DEFAULT 'membership',
  ADD COLUMN IF NOT EXISTS source_rule jsonb;
ALTER TABLE segments.segment_snapshots ALTER COLUMN segment_id DROP NOT NULL;
ALTER TABLE segments.segment_snapshots DROP CONSTRAINT IF EXISTS segment_snapshots_segment_id_fkey;
ALTER TABLE segments.segment_snapshots DROP CONSTRAINT IF EXISTS segment_snapshots_target_segment_id_fkey;
ALTER TABLE segments.segment_snapshots ADD CONSTRAINT segment_snapshots_target_segment_id_fkey
  FOREIGN KEY (target_segment_id) REFERENCES segments.segment_defs(segment_id) ON DELETE CASCADE;
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='segments.segment_snapshots'::regclass
      AND conname='segment_snapshots_capture_kind_check') THEN
    ALTER TABLE segments.segment_snapshots ADD CONSTRAINT segment_snapshots_capture_kind_check
      CHECK (capture_kind IN ('membership','rule'));
  END IF;
END $$;
CREATE INDEX IF NOT EXISTS segment_snapshots_target_idx
  ON segments.segment_snapshots (target_segment_id, started_at DESC);
CREATE TABLE IF NOT EXISTS segments.segment_user_epochs (
  user_key bytea PRIMARY KEY,
  generation bigint NOT NULL DEFAULT 0 CHECK (generation >= 0)
);
CREATE TABLE IF NOT EXISTS segments.segment_identity_moves (
  segment_id uuid NOT NULL REFERENCES segments.segment_defs(segment_id) ON DELETE CASCADE,
  original_user_id text NOT NULL,
  canonical_user_id text NOT NULL,
  target_preexisting boolean NOT NULL DEFAULT false,
  membership_rule_version integer NOT NULL DEFAULT 1,
  membership_source text NOT NULL DEFAULT 'snapshot',
  matched_at timestamptz NOT NULL DEFAULT now(),
  evaluated_at timestamptz NOT NULL DEFAULT now(),
  moved_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (segment_id, original_user_id, canonical_user_id)
);
UPDATE segments.segment_defs d
SET membership_origin = 'snapshot',
    membership_status = 'ready',
    captured_at = COALESCE(d.captured_at, s.completed_at, s.started_at)
FROM (
  SELECT DISTINCT ON (target_segment_id)
         target_segment_id, completed_at, started_at
  FROM segments.segment_snapshots
  WHERE status = 'completed' AND capture_kind = 'membership'
  ORDER BY target_segment_id, COALESCE(completed_at, started_at) DESC, snapshot_id DESC
) s
WHERE d.segment_id = s.target_segment_id AND d.kind = 'static'
  AND d.membership_origin = 'dynamic';
-- Legacy snapshot targets whose source was deleted under the old cascade
-- lost their segment_snapshots row but retain source='snapshot' member rows.
-- Mark them frozen without inventing unknown capture time/source metadata.
UPDATE segments.segment_defs d
SET membership_origin = 'snapshot',
    membership_status = 'ready'
WHERE d.kind = 'static' AND d.membership_origin IN ('dynamic', 'list')
  AND EXISTS (
    SELECT 1 FROM segments.segment_membership m
    WHERE m.segment_id = d.segment_id AND m.source = 'snapshot'
  );
UPDATE segments.segment_defs
SET membership_origin = 'list'
WHERE kind = 'static' AND membership_origin = 'dynamic';
UPDATE segments.segment_defs d
SET membership_status = CASE
  WHEN d.reconciled_at IS NOT NULL OR EXISTS (
    SELECT 1 FROM segments.segment_runs r
    WHERE r.segment_id = d.segment_id AND r.run_type = 'reconcile'
      AND r.status = 'completed' AND r.rule_version = d.rule_version
  ) THEN 'ready'
  ELSE 'pending'
END
WHERE d.kind = 'dynamic' AND d.membership_status <> 'failed'
  AND NOT EXISTS (
    SELECT 1 FROM delivery.jobs j
    WHERE j.kind = 'segment.reconcile'
      AND j.payload->>'segment_id' = d.segment_id::text
      AND (j.payload->>'rule_version')::int = d.rule_version
      AND j.status IN ('pending','processing','failed','dead')
  );
CREATE OR REPLACE FUNCTION segments.sync_static_identity_move() RETURNS trigger AS $$
DECLARE
    moved RECORD;
    prev_target text;
    remaining integer;
BEGIN
    IF NEW.status = 'merged' AND NEW.merged_into IS NOT NULL AND OLD.status <> 'merged' THEN
        FOR moved IN
            SELECT m.segment_id, m.rule_version, m.source, m.matched_at, m.evaluated_at,
                   EXISTS (SELECT 1 FROM segments.segment_membership t
                           WHERE t.segment_id = m.segment_id
                             AND t.user_id = NEW.merged_into) AS target_preexisting
            FROM segments.segment_membership m
            JOIN segments.segment_defs d ON d.segment_id = m.segment_id
            WHERE m.user_id = OLD.user_id AND d.kind = 'static' AND d.status = 'active'
        LOOP
            INSERT INTO segments.segment_identity_moves
                (segment_id, original_user_id, canonical_user_id, target_preexisting,
                 membership_rule_version, membership_source, matched_at, evaluated_at)
            VALUES (moved.segment_id, OLD.user_id, NEW.merged_into, moved.target_preexisting,
                    moved.rule_version, moved.source, moved.matched_at, moved.evaluated_at)
            ON CONFLICT (segment_id, original_user_id, canonical_user_id) DO UPDATE
              SET target_preexisting = segments.segment_identity_moves.target_preexisting
                                       OR EXCLUDED.target_preexisting,
                  membership_rule_version = EXCLUDED.membership_rule_version,
                  membership_source = EXCLUDED.membership_source,
                  matched_at = EXCLUDED.matched_at,
                  evaluated_at = EXCLUDED.evaluated_at,
                  moved_at = clock_timestamp();
            INSERT INTO segments.segment_membership
                (segment_id, user_id, rule_version, source, matched_at, evaluated_at)
            VALUES (moved.segment_id, NEW.merged_into, moved.rule_version, moved.source,
                    moved.matched_at, moved.evaluated_at)
            ON CONFLICT (segment_id, user_id) DO NOTHING;
            DELETE FROM segments.segment_membership
            WHERE segment_id = moved.segment_id AND user_id = OLD.user_id;
            UPDATE segments.segment_defs d
            SET member_count = (SELECT count(*) FROM segments.segment_membership m
                                WHERE m.segment_id = d.segment_id),
                updated_at = clock_timestamp()
            WHERE d.segment_id = moved.segment_id;
        END LOOP;
        RETURN NEW;
    END IF;
    IF NEW.status = 'active' AND OLD.status = 'merged' THEN
        prev_target := OLD.merged_into;
        FOR moved IN
            SELECT * FROM segments.segment_identity_moves
            WHERE original_user_id = OLD.user_id
              AND canonical_user_id = prev_target
        LOOP
            SELECT count(*) INTO remaining
            FROM segments.segment_identity_moves im
            WHERE im.segment_id = moved.segment_id
              AND im.canonical_user_id = moved.canonical_user_id
              AND NOT (im.original_user_id = moved.original_user_id
                       AND im.canonical_user_id = moved.canonical_user_id);
            IF NOT moved.target_preexisting AND remaining = 0 THEN
                DELETE FROM segments.segment_membership
                WHERE segment_id = moved.segment_id AND user_id = moved.canonical_user_id;
            END IF;
            INSERT INTO segments.segment_membership
                (segment_id, user_id, rule_version, source, matched_at, evaluated_at)
            VALUES (moved.segment_id, moved.original_user_id, moved.membership_rule_version,
                    moved.membership_source, moved.matched_at, moved.evaluated_at)
            ON CONFLICT (segment_id, user_id) DO NOTHING;
            DELETE FROM segments.segment_identity_moves
            WHERE segment_id = moved.segment_id
              AND original_user_id = moved.original_user_id
              AND canonical_user_id = moved.canonical_user_id;
            UPDATE segments.segment_defs d
            SET member_count = (SELECT count(*) FROM segments.segment_membership m
                                WHERE m.segment_id = d.segment_id),
                updated_at = clock_timestamp()
            WHERE d.segment_id = moved.segment_id;
        END LOOP;
        RETURN NEW;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
DROP TRIGGER IF EXISTS profiles_sync_static_identity_move ON identity.profiles;
CREATE TRIGGER profiles_sync_static_identity_move
    AFTER UPDATE OF status, merged_into ON identity.profiles
    FOR EACH ROW
    WHEN (OLD.status IS DISTINCT FROM NEW.status OR OLD.merged_into IS DISTINCT FROM NEW.merged_into)
    EXECUTE FUNCTION segments.sync_static_identity_move();
CREATE OR REPLACE FUNCTION segments.segment_effective_status(p_segment_id uuid)
RETURNS text AS $$
DECLARE
    v_kind text;
    v_version integer;
    v_origin text;
    v_status text;
    v_reconciled timestamptz;
    v_live boolean;
    v_success timestamptz;
    v_failure timestamptz;
    v_dead timestamptz;
BEGIN
    SELECT kind, rule_version, membership_origin, membership_status, reconciled_at
      INTO v_kind, v_version, v_origin, v_status, v_reconciled
      FROM segments.segment_defs
     WHERE segment_id = p_segment_id AND status <> 'deleted';
    IF NOT FOUND THEN
        RETURN 'failed';
    END IF;
    IF v_kind = 'dynamic' THEN
        SELECT EXISTS (
            SELECT 1 FROM delivery.jobs
            WHERE kind='segment.reconcile'
              AND payload->>'segment_id' = p_segment_id::text
              AND COALESCE((payload->>'rule_version')::int, v_version) = v_version
              AND status IN ('pending','processing','failed')
        ) INTO v_live;
        IF v_live THEN
            RETURN 'pending';
        END IF;
        SELECT max(COALESCE(completed_at, started_at))
          INTO v_success
          FROM segments.segment_runs
         WHERE segment_id = p_segment_id AND run_type='reconcile'
           AND rule_version = v_version AND status='completed';
        IF v_reconciled IS NOT NULL THEN
            v_success := GREATEST(v_success, v_reconciled);
        END IF;
        SELECT max(COALESCE(completed_at, started_at))
          INTO v_failure
          FROM segments.segment_runs
         WHERE segment_id = p_segment_id AND run_type='reconcile'
           AND rule_version = v_version AND status='failed';
        SELECT max(COALESCE(dead_lettered_at, updated_at, created_at))
          INTO v_dead
          FROM delivery.jobs
         WHERE kind='segment.reconcile'
           AND payload->>'segment_id' = p_segment_id::text
           AND COALESCE((payload->>'rule_version')::int, v_version) = v_version
           AND status='dead';
        v_failure := GREATEST(v_failure, v_dead);
        IF v_failure IS NOT NULL AND (v_success IS NULL OR v_failure > v_success) THEN
            RETURN 'failed';
        END IF;
        IF v_success IS NOT NULL THEN
            RETURN 'ready';
        END IF;
        IF v_status = 'failed' THEN
            RETURN 'failed';
        END IF;
        RETURN 'pending';
    END IF;
    SELECT EXISTS (
        SELECT 1 FROM delivery.jobs
        WHERE kind='segment.snapshot'
          AND payload->>'segment_id' = p_segment_id::text
          AND status IN ('pending','processing','failed')
    ) INTO v_live;
    IF v_live THEN
        RETURN 'pending';
    END IF;
    IF v_status = 'ready' THEN
        RETURN 'ready';
    END IF;
    IF v_status = 'failed' OR EXISTS (
        SELECT 1 FROM delivery.jobs
        WHERE kind='segment.snapshot'
          AND payload->>'segment_id' = p_segment_id::text
          AND status='dead'
    ) THEN
        RETURN 'failed';
    END IF;
    RETURN 'pending';
END;
$$ LANGUAGE plpgsql STABLE;
";

/// Upgrade the original nine-event check without changing the subscription
/// catalogue. Explicit journey nodes target a single destination.
pub const JOURNEY_WEBHOOK_UPGRADE: &str = "
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_constraint
      WHERE conrelid='delivery.outbound_webhook_events'::regclass
        AND conname='outbound_webhook_events_event_type_check'
        AND position('journey.webhook' in pg_get_constraintdef(oid))=0) THEN
    ALTER TABLE delivery.outbound_webhook_events
      DROP CONSTRAINT outbound_webhook_events_event_type_check,
      ADD CONSTRAINT outbound_webhook_events_event_type_check CHECK (event_type IN (
        'journey.entered','journey.completed','journey.exited','journey.webhook',
        'message.sent','message.delivered','message.bounced','message.failed',
        'segment.membership.changed','profile.deleted'));
  END IF;
END $$";

/// Dashboard parity additions: profile tags, versioned mutable limits and
/// durable operator dispositions for discarded delivery records.
pub const DASHBOARD_PARITY_UPGRADE: &str = "
ALTER TABLE identity.profiles
  ADD COLUMN IF NOT EXISTS tags text[] NOT NULL DEFAULT '{}'::text[];
DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid='identity.profiles'::regclass AND conname='profiles_tags_limit'
  ) THEN
    ALTER TABLE identity.profiles ADD CONSTRAINT profiles_tags_limit
      CHECK (cardinality(tags) <= 50 AND array_position(tags, NULL) IS NULL);
  END IF;
END $$;
ALTER TABLE app.limits
  ADD COLUMN IF NOT EXISTS version integer NOT NULL DEFAULT 1 CHECK (version >= 1);
CREATE TABLE IF NOT EXISTS delivery.operator_dispositions (
    source text NOT NULL CHECK (source IN ('webhook','send')),
    record_id text NOT NULL CHECK (char_length(record_id) BETWEEN 1 AND 128),
    reason text NOT NULL CHECK (char_length(btrim(reason)) BETWEEN 1 AND 500),
    actor text NOT NULL,
    original_status text NOT NULL CHECK (char_length(original_status) BETWEEN 1 AND 64),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source, record_id)
)";

/// Stitch workflow completion: governance/identity (X1), channel delivery (X2),
/// measurement and journey policy (X3), operational data (X4).
pub const STITCH_WORKFLOWS_UPGRADE: &str = "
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
";

pub const CONNECTOR_MARKETPLACE_UPGRADE: &str = "
CREATE TABLE IF NOT EXISTS delivery.connector_connections (
    connection_id uuid PRIMARY KEY DEFAULT uuidv7(),
    provider text NOT NULL CHECK (provider IN ('meta','google_ads','google_analytics','tiktok','hubspot','mailchimp','slack')),
    name text NOT NULL CHECK (char_length(name) BETWEEN 1 AND 200),
    status text NOT NULL DEFAULT 'connected' CHECK (status IN ('connected','needs_attention','paused','disconnected')),
    auth_type text NOT NULL DEFAULT 'token' CHECK (auth_type IN ('oauth','token','api_key','basic')),
    credentials_ciphertext bytea NOT NULL,
    credentials_nonce bytea NOT NULL CHECK (octet_length(credentials_nonce) = 12),
    secret_version integer NOT NULL DEFAULT 1 CHECK (secret_version >= 1),
    public_config jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(public_config) = 'object'),
    last_tested_at timestamptz,
    last_test_status text CHECK (last_test_status IS NULL OR last_test_status IN ('passed','failed')),
    last_test_error text,
    last_test_latency_ms integer,
    health_detail text NOT NULL DEFAULT '',
    created_by text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS connector_connections_provider_status_idx ON delivery.connector_connections (provider, status);
CREATE TABLE IF NOT EXISTS delivery.connector_flows (
    flow_id uuid PRIMARY KEY DEFAULT uuidv7(),
    connection_id uuid NOT NULL REFERENCES delivery.connector_connections (connection_id) ON DELETE CASCADE,
    name text NOT NULL CHECK (char_length(name) BETWEEN 1 AND 200),
    kind text NOT NULL CHECK (kind IN ('audience_sync','event_forward','record_sync','notification')),
    status text NOT NULL DEFAULT 'paused' CHECK (status IN ('active','paused','error')),
    segment_id uuid REFERENCES segments.segment_defs (segment_id) ON DELETE CASCADE,
    target jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(target) = 'object'),
    tested_config_sha256 text,
    last_run_at timestamptz,
    last_error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS connector_flows_connection_status_idx ON delivery.connector_flows (connection_id, status);
CREATE INDEX IF NOT EXISTS connector_flows_segment_idx ON delivery.connector_flows (segment_id) WHERE segment_id IS NOT NULL;
CREATE TABLE IF NOT EXISTS delivery.connector_deliveries (
    delivery_id uuid PRIMARY KEY DEFAULT uuidv7(),
    flow_id uuid NOT NULL REFERENCES delivery.connector_flows (flow_id) ON DELETE CASCADE,
    kind text NOT NULL CHECK (kind IN ('audience_batch','audience_snapshot','event','record','notification','journey_step')),
    op text NOT NULL CHECK (op IN ('add','remove','replace','upsert','send')),
    subject_id text,
    dedupe_key text NOT NULL CHECK (char_length(dedupe_key) BETWEEN 1 AND 255),
    payload jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(payload) = 'object'),
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','processing','delivered','partial','failed','dead','cancelled')),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts integer NOT NULL DEFAULT 6 CHECK (max_attempts BETWEEN 1 AND 50),
    due_at timestamptz NOT NULL DEFAULT now(),
    lease_id uuid,
    lease_until timestamptz,
    last_status_code integer,
    last_error text,
    provider_ref text,
    item_count integer NOT NULL DEFAULT 0 CHECK (item_count >= 0),
    success_count integer NOT NULL DEFAULT 0 CHECK (success_count >= 0),
    failed_count integer NOT NULL DEFAULT 0 CHECK (failed_count >= 0),
    failure_summary jsonb NOT NULL DEFAULT '[]'::jsonb CHECK (jsonb_typeof(failure_summary) = 'array'),
    request_preview jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(request_preview) = 'object'),
    response_preview jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(response_preview) = 'object'),
    replay_of uuid,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    delivered_at timestamptz,
    UNIQUE (flow_id, dedupe_key)
);
CREATE INDEX IF NOT EXISTS connector_deliveries_created_idx ON delivery.connector_deliveries (created_at DESC, delivery_id DESC);
CREATE INDEX IF NOT EXISTS connector_deliveries_flow_created_idx ON delivery.connector_deliveries (flow_id, created_at DESC, delivery_id DESC);
CREATE INDEX IF NOT EXISTS connector_deliveries_status_due_idx ON delivery.connector_deliveries (status, due_at);
DO $$
DECLARE cname text;
BEGIN
  SELECT conname INTO cname FROM pg_constraint
   WHERE conrelid = 'delivery.jobs'::regclass AND contype = 'c'
     AND pg_get_constraintdef(oid) LIKE '%delivery.webhook%'
     AND position('connector.deliver' in pg_get_constraintdef(oid)) = 0
   LIMIT 1;
  IF cname IS NOT NULL THEN
    EXECUTE format('ALTER TABLE delivery.jobs DROP CONSTRAINT %I', cname);
    ALTER TABLE delivery.jobs ADD CONSTRAINT delivery_jobs_kind_check CHECK (kind IN ('delivery.send','delivery.webhook','journey.advance','segment.reconcile','segment.snapshot','partition.maintenance','retention.purge','erasure.step','export.csv','import.batch','maintenance.cleanup','connector.deliver'));
  END IF;
END $$;
";

/// Connector activation reliability: last successful delivery metadata and
/// indexed snapshot parent linkage for child outcome aggregation.
pub const CONNECTOR_ACTIVATION_UPGRADE: &str = "
ALTER TABLE delivery.connector_flows
  ADD COLUMN IF NOT EXISTS last_success_at timestamptz,
  ADD COLUMN IF NOT EXISTS last_success_status text;
CREATE INDEX IF NOT EXISTS connector_deliveries_snapshot_parent_idx
  ON delivery.connector_deliveries (flow_id, (payload->>'snapshot_parent'))
  WHERE payload ? 'snapshot_parent';
CREATE INDEX IF NOT EXISTS connector_jobs_delivery_idx
  ON delivery.jobs ((payload->>'delivery_id')) WHERE kind='connector.deliver';
";

/// Current governance role permissions: preserve the single Edit capability
/// for untouched legacy Growth seed rows. Existing owner-set overrides on
/// Admin, Member, Growth and Analyst are intentionally retained. Idempotent;
/// runs on fresh installs and on upgrades whose earlier Laravel migrations
/// are already recorded.
pub const GOVERNANCE_ROLES_UPGRADE: &str = "
UPDATE app.role_permissions
SET can_admin = true, can_author = true, version = version + 1,
    updated_at = clock_timestamp(), updated_by = 'migration:governance_roles'
WHERE role = 'growth' AND version = 1 AND can_admin = false AND can_author = true
  AND can_read = true AND can_import = true AND can_dlq_retry = false
  AND can_privacy_erase = false;
";

#[derive(Debug, thiserror::Error)]
pub enum MigrateError {
    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),
    #[error("storage: {0}")]
    Storage(#[from] open_engage_storage::StorageError),
}

pub type Result<T> = std::result::Result<T, MigrateError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpOutcome {
    Applied,
    AlreadyApplied,
}

pub async fn up(pool: &PgPool) -> Result<UpOutcome> {
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('openengage:migrate', 0))")
        .execute(&mut *tx)
        .await?;
    // Re-check under the lock (a concurrent migrator may have just applied).
    let exists: (bool,) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM information_schema.tables \
         WHERE table_schema = 'app' AND table_name = 'api_keys')",
    )
    .fetch_one(&mut *tx)
    .await?;
    if exists.0 {
        sqlx::query(JOURNEY_WEBHOOK_UPGRADE)
            .execute(&mut *tx)
            .await?;
        sqlx::query(SWEEP_CURSOR_UPGRADE).execute(&mut *tx).await?;
        sqlx::query(WAITING_SWEEP_CURSOR_UPGRADE)
            .execute(&mut *tx)
            .await?;
        sqlx::raw_sql(SCHEDULED_FANOUT_UPGRADE)
            .execute(&mut *tx)
            .await?;
        sqlx::raw_sql(DASHBOARD_PARITY_UPGRADE)
            .execute(&mut *tx)
            .await?;
        sqlx::raw_sql(STITCH_WORKFLOWS_UPGRADE)
            .execute(&mut *tx)
            .await?;
        sqlx::raw_sql(CONNECTOR_MARKETPLACE_UPGRADE)
            .execute(&mut *tx)
            .await?;
        sqlx::raw_sql(AUDIENCE_LIFECYCLE_UPGRADE)
            .execute(&mut *tx)
            .await?;
        sqlx::raw_sql(CONNECTOR_ACTIVATION_UPGRADE)
            .execute(&mut *tx)
            .await?;
        sqlx::raw_sql(GOVERNANCE_ROLES_UPGRADE)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        return Ok(UpOutcome::AlreadyApplied);
    }
    sqlx::raw_sql(DDL).execute(&mut *tx).await?;
    // Fresh installs need the same dashboard-parity and Stitch-workflow schema
    // as upgraded databases; every upgrade statement is idempotent.
    sqlx::raw_sql(DASHBOARD_PARITY_UPGRADE)
        .execute(&mut *tx)
        .await?;
    sqlx::raw_sql(STITCH_WORKFLOWS_UPGRADE)
        .execute(&mut *tx)
        .await?;
    sqlx::raw_sql(CONNECTOR_MARKETPLACE_UPGRADE)
        .execute(&mut *tx)
        .await?;
    sqlx::raw_sql(AUDIENCE_LIFECYCLE_UPGRADE)
        .execute(&mut *tx)
        .await?;
    sqlx::raw_sql(CONNECTOR_ACTIVATION_UPGRADE)
        .execute(&mut *tx)
        .await?;
    sqlx::raw_sql(GOVERNANCE_ROLES_UPGRADE)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(UpOutcome::Applied)
}

pub async fn down(pool: &PgPool) -> Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('openengage:migrate', 0))")
        .execute(&mut *tx)
        .await?;
    for schema in [
        "app",
        "identity",
        "events",
        "segments",
        "journeys",
        "delivery",
        "analytics",
    ] {
        sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}

pub async fn status(pool: &PgPool) -> Result<bool> {
    open_engage_storage::schema_ready(pool)
        .await
        .map_err(MigrateError::Storage)
}
