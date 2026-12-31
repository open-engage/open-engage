
CREATE TABLE IF NOT EXISTS delivery.channel_connections (
    connection_id uuid PRIMARY KEY DEFAULT uuidv7(),
    channel text NOT NULL CHECK (channel IN ('email','sms','push','in_app','webhook')),
    provider_key text NOT NULL CHECK (provider_key ~ '^[a-z][a-z0-9_]{1,63}$'),
    name text NOT NULL CHECK (char_length(name) BETWEEN 1 AND 200),
    status text NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending','connected','needs_attention','disabled')),
    credential_source text NOT NULL DEFAULT 'database'
        CHECK (credential_source IN ('database','environment')),
    auth_type text NOT NULL DEFAULT 'api_key'
        CHECK (auth_type IN ('oauth','api_key','token','basic','service_account','none')),
    credentials_ciphertext bytea,
    credentials_nonce bytea CHECK (credentials_nonce IS NULL OR octet_length(credentials_nonce) = 12),
    secret_version integer NOT NULL DEFAULT 1 CHECK (secret_version >= 1),
    public_config jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(public_config) = 'object'),
    oauth_expires_at timestamptz,
    oauth_scopes text[],
    last_tested_at timestamptz,
    last_test_status text CHECK (last_test_status IS NULL OR last_test_status IN ('passed','failed','skipped')),
    last_test_error text,
    last_test_latency_ms integer,
    health_status text NOT NULL DEFAULT 'unknown'
        CHECK (health_status IN ('unknown','healthy','degraded','unhealthy')),
    health_detail text NOT NULL DEFAULT '',
    last_healthy_at timestamptz,
    last_failure_at timestamptz,
    created_by text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (connection_id, channel),
    CHECK (
        (credential_source = 'database'
            AND credentials_ciphertext IS NOT NULL AND credentials_nonce IS NOT NULL)
        OR
        (credential_source = 'environment'
            AND credentials_ciphertext IS NULL AND credentials_nonce IS NULL)
    )
);
CREATE UNIQUE INDEX IF NOT EXISTS channel_connections_env_uidx
    ON delivery.channel_connections (channel, provider_key)
    WHERE credential_source = 'environment';
CREATE INDEX IF NOT EXISTS channel_connections_channel_status_idx
    ON delivery.channel_connections (channel, status);

CREATE TABLE IF NOT EXISTS delivery.channel_routes (
    channel text NOT NULL CHECK (channel IN ('email','sms','push','in_app','webhook')),
    connection_id uuid NOT NULL,
    priority integer NOT NULL DEFAULT 100 CHECK (priority >= 0),
    is_default boolean NOT NULL DEFAULT false,
    enabled boolean NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (channel, connection_id),
    FOREIGN KEY (connection_id, channel)
        REFERENCES delivery.channel_connections (connection_id, channel) ON DELETE CASCADE
);
CREATE UNIQUE INDEX IF NOT EXISTS channel_routes_default_uidx
    ON delivery.channel_routes (channel) WHERE is_default AND enabled;

CREATE TABLE IF NOT EXISTS delivery.custom_providers (
    provider_key text PRIMARY KEY CHECK (provider_key ~ '^custom_[a-z0-9_]{2,48}$'),
    channel text NOT NULL CHECK (channel IN ('email','sms','push','webhook')),
    name text NOT NULL CHECK (char_length(name) BETWEEN 1 AND 120),
    description text,
    accent text,
    initials text CHECK (initials IS NULL OR char_length(initials) <= 4),
    auth_type text NOT NULL CHECK (auth_type IN ('none','bearer','basic','hmac')),
    config_schema jsonb NOT NULL DEFAULT '[]'::jsonb CHECK (jsonb_typeof(config_schema) = 'array'),
    request_template jsonb NOT NULL CHECK (jsonb_typeof(request_template) = 'object'),
    response_mapping jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(response_mapping) = 'object'),
    callback_enabled boolean NOT NULL DEFAULT false,
    capabilities jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(capabilities) = 'object'),
    status text NOT NULL DEFAULT 'active' CHECK (status IN ('active','disabled')),
    created_by text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS delivery.send_attempts (
    attempt_id uuid PRIMARY KEY DEFAULT uuidv7(),
    message_id text NOT NULL REFERENCES delivery.send_ledger (message_id) ON DELETE CASCADE,
    attempt_no integer NOT NULL CHECK (attempt_no >= 1),
    connection_id uuid REFERENCES delivery.channel_connections (connection_id) ON DELETE SET NULL,
    provider_key text NOT NULL,
    device_id uuid,
    status text NOT NULL DEFAULT 'started'
        CHECK (status IN ('started','accepted','failed','ambiguous')),
    provider_message_id text,
    error_code text,
    retryable boolean,
    created_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    UNIQUE (message_id, attempt_no)
);
CREATE INDEX IF NOT EXISTS send_attempts_connection_idx
    ON delivery.send_attempts (connection_id)
    WHERE connection_id IS NOT NULL;

-- delivery.send_ledger: drop provider CHECK, add connection/fallback columns.
ALTER TABLE delivery.send_ledger
  ADD COLUMN IF NOT EXISTS connection_id uuid,
  ADD COLUMN IF NOT EXISTS allow_fallback boolean NOT NULL DEFAULT true;
ALTER TABLE delivery.send_ledger DROP CONSTRAINT IF EXISTS send_ledger_provider_check;
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_constraint
      WHERE conrelid='delivery.send_ledger'::regclass
        AND conname='send_ledger_connection_id_fkey') THEN
    ALTER TABLE delivery.send_ledger ADD CONSTRAINT send_ledger_connection_id_fkey
      FOREIGN KEY (connection_id) REFERENCES delivery.channel_connections (connection_id) ON DELETE SET NULL;
  END IF;
END $$;
CREATE INDEX IF NOT EXISTS send_ledger_connection_idx
    ON delivery.send_ledger (connection_id) WHERE connection_id IS NOT NULL;
ALTER TABLE delivery.send_ledger DROP CONSTRAINT IF EXISTS send_ledger_channel_check;
ALTER TABLE delivery.send_ledger ADD CONSTRAINT send_ledger_channel_check
  CHECK (channel IN ('email','sms','push','in_app'));

-- delivery.templates: direct-send channels + optional default connection.
ALTER TABLE delivery.templates ADD COLUMN IF NOT EXISTS connection_id uuid;
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_constraint
      WHERE conrelid='delivery.templates'::regclass
        AND conname='templates_connection_id_fkey') THEN
    ALTER TABLE delivery.templates ADD CONSTRAINT templates_connection_id_fkey
      FOREIGN KEY (connection_id) REFERENCES delivery.channel_connections (connection_id) ON DELETE SET NULL;
  END IF;
END $$;
ALTER TABLE delivery.templates DROP CONSTRAINT IF EXISTS templates_channel_check;
ALTER TABLE delivery.templates ADD CONSTRAINT templates_channel_check
  CHECK (channel IN ('email','sms','push','in_app'));

-- delivery.provider_events: surrogate PK, connection scope, legacy null scope.
ALTER TABLE delivery.provider_events
  ADD COLUMN IF NOT EXISTS connection_id uuid,
  ADD COLUMN IF NOT EXISTS event_id uuid;
UPDATE delivery.provider_events SET event_id = uuidv7() WHERE event_id IS NULL;
ALTER TABLE delivery.provider_events ALTER COLUMN event_id SET DEFAULT uuidv7();
ALTER TABLE delivery.provider_events ALTER COLUMN event_id SET NOT NULL;
DO $$
DECLARE pk record;
BEGIN
  FOR pk IN
    SELECT conname, pg_get_constraintdef(oid) AS def
    FROM pg_constraint
    WHERE conrelid='delivery.provider_events'::regclass AND contype='p'
  LOOP
    IF position('(event_id)' in pk.def) = 0 THEN
      EXECUTE format('ALTER TABLE delivery.provider_events DROP CONSTRAINT %I', pk.conname);
    END IF;
  END LOOP;
  IF NOT EXISTS (SELECT 1 FROM pg_constraint
      WHERE conrelid='delivery.provider_events'::regclass AND contype='p') THEN
    ALTER TABLE delivery.provider_events ADD CONSTRAINT provider_events_pkey PRIMARY KEY (event_id);
  END IF;
END $$;
ALTER TABLE delivery.provider_events DROP CONSTRAINT IF EXISTS provider_events_provider_check;
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_constraint
      WHERE conrelid='delivery.provider_events'::regclass
        AND conname='provider_events_connection_id_fkey') THEN
    ALTER TABLE delivery.provider_events ADD CONSTRAINT provider_events_connection_id_fkey
      FOREIGN KEY (connection_id) REFERENCES delivery.channel_connections (connection_id) ON DELETE SET NULL;
  END IF;
END $$;
CREATE UNIQUE INDEX IF NOT EXISTS provider_events_connection_event_uidx
    ON delivery.provider_events (connection_id, provider_event_id)
    WHERE connection_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS provider_events_legacy_provider_event_uidx
    ON delivery.provider_events (provider, provider_event_id)
    WHERE connection_id IS NULL;
CREATE INDEX IF NOT EXISTS provider_events_connection_idx
    ON delivery.provider_events (connection_id)
    WHERE connection_id IS NOT NULL;

-- delivery.provider_responses: connection/provider scope + test source.
ALTER TABLE delivery.provider_responses
  ADD COLUMN IF NOT EXISTS connection_id uuid,
  ADD COLUMN IF NOT EXISTS provider_key text;
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_constraint
      WHERE conrelid='delivery.provider_responses'::regclass
        AND conname='provider_responses_connection_id_fkey') THEN
    ALTER TABLE delivery.provider_responses ADD CONSTRAINT provider_responses_connection_id_fkey
      FOREIGN KEY (connection_id) REFERENCES delivery.channel_connections (connection_id) ON DELETE SET NULL;
  END IF;
END $$;
ALTER TABLE delivery.provider_responses DROP CONSTRAINT IF EXISTS provider_responses_source_check;
ALTER TABLE delivery.provider_responses ADD CONSTRAINT provider_responses_source_check
  CHECK (source IN ('webhook','send','test'));
CREATE INDEX IF NOT EXISTS provider_responses_connection_idx
    ON delivery.provider_responses (connection_id)
    WHERE connection_id IS NOT NULL;

-- delivery.suppressions: all channels; provider_opt_out + legacy twilio_opt_out.
ALTER TABLE delivery.suppressions DROP CONSTRAINT IF EXISTS suppressions_channel_check;
ALTER TABLE delivery.suppressions ADD CONSTRAINT suppressions_channel_check
  CHECK (channel IN ('email','sms','webhook','push','in_app'));
ALTER TABLE delivery.suppressions DROP CONSTRAINT IF EXISTS suppressions_reason_check;
ALTER TABLE delivery.suppressions ADD CONSTRAINT suppressions_reason_check
  CHECK (reason IN ('bounce','complaint','unsubscribe','manual','erasure',
                    'provider_opt_out','twilio_opt_out','invalid'));

-- identity.devices: optional push connection preference + wider push providers.
ALTER TABLE identity.devices ADD COLUMN IF NOT EXISTS connection_id uuid;
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_constraint
      WHERE conrelid='identity.devices'::regclass
        AND conname='devices_connection_id_fkey') THEN
    ALTER TABLE identity.devices ADD CONSTRAINT devices_connection_id_fkey
      FOREIGN KEY (connection_id) REFERENCES delivery.channel_connections (connection_id) ON DELETE SET NULL;
  END IF;
END $$;
CREATE INDEX IF NOT EXISTS devices_connection_idx
    ON identity.devices (connection_id) WHERE connection_id IS NOT NULL;
ALTER TABLE identity.devices DROP CONSTRAINT IF EXISTS devices_provider_check;
ALTER TABLE identity.devices ADD CONSTRAINT devices_provider_check
  CHECK (provider IS NULL OR provider IN ('apns','fcm','web_push','expo','onesignal')
         OR provider ~ '^custom_[a-z0-9_]{2,48}$');

-- delivery.jobs: refresh-token worker kind.
DO $$
DECLARE cname text;
BEGIN
  FOR cname IN
    SELECT conname FROM pg_constraint
    WHERE conrelid='delivery.jobs'::regclass AND contype='c'
      AND pg_get_constraintdef(oid) LIKE '%delivery.send%'
  LOOP
    EXECUTE format('ALTER TABLE delivery.jobs DROP CONSTRAINT %I', cname);
  END LOOP;
  ALTER TABLE delivery.jobs ADD CONSTRAINT delivery_jobs_kind_check
    CHECK (kind IN ('delivery.send','delivery.webhook','journey.advance','segment.reconcile',
                    'segment.snapshot','partition.maintenance','retention.purge','erasure.step',
                    'export.csv','import.batch','maintenance.cleanup','connector.deliver',
                    'channel.refresh_token'));
END $$;
