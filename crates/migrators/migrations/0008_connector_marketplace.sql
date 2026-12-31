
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
