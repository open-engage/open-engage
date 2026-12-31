-- FMT-004: promoted property registry for seal-time extraction and reader schema evolution.
-- Additive and idempotent: existing event rows and schema registrations are unchanged.

CREATE OR REPLACE FUNCTION events.promoted_property_path_valid(path text[])
RETURNS boolean
LANGUAGE sql
IMMUTABLE
PARALLEL SAFE
AS $$
    SELECT path IS NOT NULL
       AND cardinality(path) BETWEEN 1 AND 8
       AND array_position(path, NULL) IS NULL
       AND NOT ('' = ANY (path))
       AND NOT EXISTS (
           SELECT 1
           FROM unnest(path) AS segment
           WHERE char_length(segment) > 128
       )
       AND (SELECT coalesce(sum(char_length(segment)), 0) FROM unnest(path) AS segment)
           BETWEEN 1 AND 512;
$$;

CREATE TABLE IF NOT EXISTS events.promoted_properties (
    column_name   text PRIMARY KEY
                  CHECK (char_length(column_name) BETWEEN 10 AND 100
                         AND column_name ~ '^promoted_[a-z0-9_]+$'),
    event_type    text NOT NULL
                  CHECK (event_type = '*'
                         OR (char_length(event_type) BETWEEN 1 AND 100
                             AND event_type ~ '^[a-z][a-z0-9_]*$')),
    property_path text[] NOT NULL
                  CHECK (events.promoted_property_path_valid(property_path)),
    data_type     text NOT NULL
                  CHECK (data_type IN ('utf8', 'int64', 'float64', 'bool', 'timestamp_micros_utc')),
    version       integer NOT NULL DEFAULT 1 CHECK (version BETWEEN 1 AND 1000000),
    position      integer NOT NULL DEFAULT 0 CHECK (position BETWEEN 0 AND 1023),
    active        boolean NOT NULL DEFAULT true,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    UNIQUE (event_type, property_path)
);

CREATE INDEX IF NOT EXISTS promoted_properties_resolve_idx
    ON events.promoted_properties (event_type, active, version, position, column_name);

COMMENT ON TABLE events.promoted_properties IS
  'FMT-004 promoted property registry: event-scoped extraction paths, typed columns, versions, ordering, and activation.';
