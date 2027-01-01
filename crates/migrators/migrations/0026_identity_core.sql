-- ID-001: stable internal customer IDs, merge-group resolution, and
-- rebuildable customer projections. Additive only: legacy identity tables and
-- wire `user_id` text values are preserved.

-- Parse `usr_<32 hex>` legacy profile ids into their carried-forward UUID.
-- Other legacy ids resolve to a generated UUIDv7 in the alias table.
CREATE OR REPLACE FUNCTION identity.legacy_customer_uuid(uid text)
RETURNS uuid
LANGUAGE plpgsql IMMUTABLE STRICT AS $$
BEGIN
    IF uid ~* '^usr_[0-9a-f]{32}$' THEN
        RETURN substr(uid, 5)::uuid;
    END IF;
    RETURN NULL;
EXCEPTION WHEN others THEN
    RETURN NULL;
END;
$$;

-- Alias table mapping legacy text profile ids to stable UUID customer ids.
CREATE TABLE IF NOT EXISTS identity.customer_ids (
    user_id     text PRIMARY KEY REFERENCES identity.profiles (user_id) ON DELETE CASCADE,
    customer_id uuid NOT NULL UNIQUE,
    source      text NOT NULL DEFAULT 'legacy',
    created_at  timestamptz NOT NULL DEFAULT now()
);

INSERT INTO identity.customer_ids (user_id, customer_id, source)
SELECT user_id,
       COALESCE(identity.legacy_customer_uuid(user_id), uuidv7()),
       'legacy'
FROM identity.profiles
ON CONFLICT (user_id) DO NOTHING;

CREATE OR REPLACE FUNCTION identity.assign_customer_id()
RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO identity.customer_ids (user_id, customer_id, source)
    VALUES (
        NEW.user_id,
        COALESCE(identity.legacy_customer_uuid(NEW.user_id), uuidv7()),
        'profile'
    )
    ON CONFLICT (user_id) DO NOTHING;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS identity_profiles_customer_id ON identity.profiles;
CREATE TRIGGER identity_profiles_customer_id
AFTER INSERT ON identity.profiles
FOR EACH ROW EXECUTE FUNCTION identity.assign_customer_id();

-- Canonical merge group: follow merged_into upstream (bounded) to the
-- canonical root, then expand every merged descendant.
CREATE OR REPLACE FUNCTION identity.resolve_merge_group(start_user_id text)
RETURNS TABLE(user_id text)
LANGUAGE sql STABLE AS $$
WITH RECURSIVE up AS (
    SELECT start_user_id::text AS uid, 0 AS depth
    UNION ALL
    SELECT p.merged_into, up.depth + 1
    FROM up
    JOIN identity.profiles p ON p.user_id = up.uid
    WHERE p.status = 'merged'
      AND p.merged_into IS NOT NULL
      AND p.merged_into <> up.uid
      AND up.depth < 100
),
root AS (
    SELECT uid FROM up ORDER BY depth DESC LIMIT 1
),
grp AS (
    SELECT root.uid FROM root
    UNION
    SELECT p.user_id
    FROM identity.profiles p
    JOIN grp ON p.merged_into = grp.uid
    WHERE p.status = 'merged'
)
SELECT uid FROM grp;
$$;

-- Rebuildable derived customer features. Never consulted for consent,
-- suppression, or billing eligibility.
CREATE TABLE IF NOT EXISTS identity.customer_features (
    customer_id   text NOT NULL,
    feature_key   text NOT NULL CHECK (char_length(feature_key) BETWEEN 1 AND 128),
    value         jsonb NOT NULL,
    computed_at   timestamptz NOT NULL DEFAULT now(),
    source_watermark timestamptz,
    PRIMARY KEY (customer_id, feature_key)
);
CREATE INDEX IF NOT EXISTS customer_features_updated_idx
    ON identity.customer_features (computed_at);

-- Backfill projections from existing event rows; idempotent and additive.
INSERT INTO identity.customer_features (customer_id, feature_key, value, source_watermark)
SELECT user_id, 'event_count', to_jsonb(count(*)), max(occurred_at)
FROM events.events
GROUP BY user_id
ON CONFLICT (customer_id, feature_key) DO NOTHING;

INSERT INTO identity.customer_features (customer_id, feature_key, value, source_watermark)
SELECT user_id, 'first_seen_at',
       to_jsonb(to_char(min(occurred_at) AT TIME ZONE 'UTC',
                        'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')),
       max(occurred_at)
FROM events.events
GROUP BY user_id
ON CONFLICT (customer_id, feature_key) DO NOTHING;

INSERT INTO identity.customer_features (customer_id, feature_key, value, source_watermark)
SELECT user_id, 'last_seen_at',
       to_jsonb(to_char(max(occurred_at) AT TIME ZONE 'UTC',
                        'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')),
       max(occurred_at)
FROM events.events
GROUP BY user_id
ON CONFLICT (customer_id, feature_key) DO NOTHING;

INSERT INTO identity.customer_features (customer_id, feature_key, value, source_watermark)
SELECT et.user_id, 'event_types', et.counts, m.watermark
FROM (
    SELECT user_id, jsonb_object_agg(type, cnt) AS counts
    FROM (
        SELECT user_id, type, count(*) AS cnt
        FROM events.events
        GROUP BY user_id, type
    ) per_type
    GROUP BY user_id
) et
JOIN (
    SELECT user_id, max(occurred_at) AS watermark
    FROM events.events
    GROUP BY user_id
) m USING (user_id)
ON CONFLICT (customer_id, feature_key) DO NOTHING;

COMMENT ON TABLE identity.customer_ids IS
  'ID-001 legacy text user_id -> stable UUIDv7 customer_id mapping (deployment-scoped).';
COMMENT ON TABLE identity.customer_features IS
  'ID-001 rebuildable derived customer projections; never used for eligibility.';
COMMENT ON FUNCTION identity.resolve_merge_group(text) IS
  'Canonical root + all merged descendants for merge-group aware reads.';
