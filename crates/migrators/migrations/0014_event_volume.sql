
-- The optional legacy oe_scale capture schema is no longer used, but never
-- drop it destructively: if it still contains objects, fail loudly so an
-- operator can inspect/drop them explicitly. Missing/empty schema is a no-op.
DO $$
BEGIN
  IF EXISTS (
    SELECT 1
      FROM pg_class c
      JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE n.nspname = 'oe_scale'
    UNION ALL
    SELECT 1
      FROM pg_proc p
      JOIN pg_namespace n ON n.oid = p.pronamespace
     WHERE n.nspname = 'oe_scale'
    UNION ALL
    SELECT 1
      FROM pg_type t
      JOIN pg_namespace n ON n.oid = t.typnamespace
     WHERE n.nspname = 'oe_scale'
    UNION ALL
    SELECT 1
      FROM pg_operator o
      JOIN pg_namespace n ON n.oid = o.oprnamespace
     WHERE n.nspname = 'oe_scale'
    UNION ALL
    SELECT 1
      FROM pg_collation co
      JOIN pg_namespace n ON n.oid = co.collnamespace
     WHERE n.nspname = 'oe_scale'
  ) THEN
    RAISE EXCEPTION 'schema oe_scale still contains objects; inspect and drop them manually before applying 0014_event_volume'
      USING ERRCODE = 'object_not_in_prerequisite_state';
  END IF;
END $$;
DROP SCHEMA IF EXISTS oe_scale;

CREATE TABLE IF NOT EXISTS analytics.event_volume_hourly (
    bucket   bigint  PRIMARY KEY CHECK (bucket % 3600 = 0),
    http     bigint  NOT NULL DEFAULT 0 CHECK (http >= 0),
    batch    bigint  NOT NULL DEFAULT 0 CHECK (batch >= 0),
    sdk      bigint  NOT NULL DEFAULT 0 CHECK (sdk >= 0),
    imported bigint  NOT NULL DEFAULT 0 CHECK (imported >= 0)
);

CREATE OR REPLACE FUNCTION analytics.apply_event_volume_delta(
    p_bucket bigint,
    p_http bigint,
    p_batch bigint,
    p_sdk bigint,
    p_imported bigint
) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    UPDATE analytics.event_volume_hourly
       SET http = http + p_http,
           batch = batch + p_batch,
           sdk = sdk + p_sdk,
           imported = imported + p_imported
     WHERE bucket = p_bucket;
    IF NOT FOUND THEN
        INSERT INTO analytics.event_volume_hourly (bucket, http, batch, sdk, imported)
        VALUES (p_bucket, p_http, p_batch, p_sdk, p_imported)
        ON CONFLICT (bucket) DO UPDATE
           SET http = analytics.event_volume_hourly.http + EXCLUDED.http,
               batch = analytics.event_volume_hourly.batch + EXCLUDED.batch,
               sdk = analytics.event_volume_hourly.sdk + EXCLUDED.sdk,
               imported = analytics.event_volume_hourly.imported + EXCLUDED.imported;
    END IF;
END;
$$;

CREATE OR REPLACE FUNCTION analytics.event_volume_insert()
RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    r record;
BEGIN
    FOR r IN
        SELECT (floor(extract(epoch FROM occurred_at) / 3600)::bigint * 3600) AS bucket,
               count(*) FILTER (WHERE source = 'http')::bigint AS http,
               count(*) FILTER (WHERE source = 'batch')::bigint AS batch,
               count(*) FILTER (WHERE source = 'sdk')::bigint AS sdk,
               count(*) FILTER (WHERE source = 'import')::bigint AS imported
          FROM new_rows
         GROUP BY 1
         ORDER BY 1
    LOOP
        PERFORM analytics.apply_event_volume_delta(
            r.bucket, r.http, r.batch, r.sdk, r.imported
        );
    END LOOP;
    RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION analytics.event_volume_delete()
RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    r record;
BEGIN
    FOR r IN
        SELECT (floor(extract(epoch FROM occurred_at) / 3600)::bigint * 3600) AS bucket,
               (-count(*) FILTER (WHERE source = 'http'))::bigint AS http,
               (-count(*) FILTER (WHERE source = 'batch'))::bigint AS batch,
               (-count(*) FILTER (WHERE source = 'sdk'))::bigint AS sdk,
               (-count(*) FILTER (WHERE source = 'import'))::bigint AS imported
          FROM old_rows
         GROUP BY 1
         ORDER BY 1
    LOOP
        PERFORM analytics.apply_event_volume_delta(
            r.bucket, r.http, r.batch, r.sdk, r.imported
        );
    END LOOP;
    RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION analytics.event_volume_update()
RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    r record;
BEGIN
    FOR r IN
        SELECT bucket,
               SUM(http)::bigint AS http,
               SUM(batch)::bigint AS batch,
               SUM(sdk)::bigint AS sdk,
               SUM(imported)::bigint AS imported
          FROM (
              SELECT (floor(extract(epoch FROM occurred_at) / 3600)::bigint * 3600) AS bucket,
                     count(*) FILTER (WHERE source = 'http')::bigint AS http,
                     count(*) FILTER (WHERE source = 'batch')::bigint AS batch,
                     count(*) FILTER (WHERE source = 'sdk')::bigint AS sdk,
                     count(*) FILTER (WHERE source = 'import')::bigint AS imported
                FROM new_rows
               GROUP BY 1
              UNION ALL
              SELECT (floor(extract(epoch FROM occurred_at) / 3600)::bigint * 3600),
                     (-count(*) FILTER (WHERE source = 'http'))::bigint,
                     (-count(*) FILTER (WHERE source = 'batch'))::bigint,
                     (-count(*) FILTER (WHERE source = 'sdk'))::bigint,
                     (-count(*) FILTER (WHERE source = 'import'))::bigint
                FROM old_rows
               GROUP BY 1
          ) AS deltas
         GROUP BY bucket
        HAVING SUM(http) <> 0
            OR SUM(batch) <> 0
            OR SUM(sdk) <> 0
            OR SUM(imported) <> 0
         ORDER BY bucket
    LOOP
        PERFORM analytics.apply_event_volume_delta(
            r.bucket, r.http, r.batch, r.sdk, r.imported
        );
    END LOOP;
    RETURN NULL;
END;
$$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
          FROM pg_trigger t
          JOIN pg_class c ON c.oid = t.tgrelid
          JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = 'events'
           AND c.relname = 'events'
           AND t.tgname = 'events_event_volume_insert'
           AND NOT t.tgisinternal
    ) THEN
        LOCK TABLE events.events IN SHARE ROW EXCLUSIVE MODE;
        DELETE FROM analytics.event_volume_hourly;
        INSERT INTO analytics.event_volume_hourly (bucket, http, batch, sdk, imported)
        SELECT (floor(extract(epoch FROM occurred_at) / 3600)::bigint * 3600) AS bucket,
               count(*) FILTER (WHERE source = 'http')::bigint,
               count(*) FILTER (WHERE source = 'batch')::bigint,
               count(*) FILTER (WHERE source = 'sdk')::bigint,
               count(*) FILTER (WHERE source = 'import')::bigint
          FROM events.events
         GROUP BY 1;
    END IF;
END $$;

DROP TRIGGER IF EXISTS events_event_volume_insert ON events.events;
CREATE TRIGGER events_event_volume_insert
    AFTER INSERT ON events.events
    REFERENCING NEW TABLE AS new_rows
    FOR EACH STATEMENT
    EXECUTE FUNCTION analytics.event_volume_insert();

DROP TRIGGER IF EXISTS events_event_volume_delete ON events.events;
CREATE TRIGGER events_event_volume_delete
    AFTER DELETE ON events.events
    REFERENCING OLD TABLE AS old_rows
    FOR EACH STATEMENT
    EXECUTE FUNCTION analytics.event_volume_delete();

DROP TRIGGER IF EXISTS events_event_volume_update ON events.events;
CREATE TRIGGER events_event_volume_update
    AFTER UPDATE ON events.events
    REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
    FOR EACH STATEMENT
    EXECUTE FUNCTION analytics.event_volume_update();
