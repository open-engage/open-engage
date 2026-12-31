-- FMT-003: immutable block metadata and crash-safe manifest visibility.
-- Additive and idempotent: existing event/checkpoint rows are untouched.
-- Blocks move building -> ready -> retiring -> deleted; readers only see
-- blocks referenced by the latest committed manifest epoch and in ready state.

CREATE SCHEMA IF NOT EXISTS events;

CREATE TABLE IF NOT EXISTS events.event_blocks (
    block_id            uuid PRIMARY KEY DEFAULT uuidv7(),
    format_version      smallint NOT NULL DEFAULT 1 CHECK (format_version >= 1),
    writer_version      text NOT NULL CHECK (length(writer_version) BETWEEN 1 AND 128),
    schema_fingerprint  bytea NOT NULL CHECK (octet_length(schema_fingerprint) = 32),
    promoted_version    integer NOT NULL DEFAULT 0 CHECK (promoted_version >= 0),
    level               smallint NOT NULL DEFAULT 0 CHECK (level >= 0),
    window_start        timestamptz NOT NULL,
    window_end          timestamptz NOT NULL CHECK (window_end > window_start),
    row_count           bigint NOT NULL CHECK (row_count > 0),
    uncompressed_bytes  bigint NOT NULL CHECK (uncompressed_bytes >= 0),
    compressed_bytes    bigint NOT NULL
                          CHECK (compressed_bytes BETWEEN 0 AND 268435456),
    codec               text NOT NULL CHECK (length(codec) BETWEEN 1 AND 128),
    checksum_sha256     bytea NOT NULL CHECK (octet_length(checksum_sha256) = 32),
    stats               jsonb NOT NULL DEFAULT '{}'::jsonb
                          CHECK (
                              jsonb_typeof(stats) = 'object'
                              AND octet_length(stats::text) <= 1048576
                          ),
    generation          integer NOT NULL DEFAULT 1 CHECK (generation >= 1),
    state               text NOT NULL DEFAULT 'building'
                          CHECK (state IN ('building','ready','retiring','deleted')),
    superseded_by       uuid REFERENCES events.event_blocks(block_id),
    data                bytea NOT NULL CHECK (octet_length(data) <= 268435456),
    created_at          timestamptz NOT NULL DEFAULT now(),
    ready_at            timestamptz,
    CHECK (superseded_by IS NULL OR superseded_by <> block_id),
    CHECK (state = 'building' OR ready_at IS NOT NULL),
    CHECK (compressed_bytes = octet_length(data))
);

CREATE INDEX IF NOT EXISTS events_event_blocks_ready_window
    ON events.event_blocks (window_start, window_end)
    WHERE state = 'ready';
CREATE INDEX IF NOT EXISTS events_event_blocks_state_created
    ON events.event_blocks (state, created_at);
CREATE INDEX IF NOT EXISTS events_event_blocks_superseded_by
    ON events.event_blocks (superseded_by)
    WHERE superseded_by IS NOT NULL;

CREATE TABLE IF NOT EXISTS events.block_manifest (
    manifest_id    bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    scope          text NOT NULL CHECK (length(scope) BETWEEN 1 AND 255),
    epoch          bigint NOT NULL CHECK (epoch >= 1),
    window_start   timestamptz NOT NULL,
    window_end     timestamptz NOT NULL CHECK (window_end > window_start),
    visible_blocks uuid[] NOT NULL CHECK (cardinality(visible_blocks) <= 4096),
    cutoff         timestamptz NOT NULL
                     CHECK (cutoff BETWEEN window_start AND window_end),
    notes          jsonb NOT NULL DEFAULT '{}'::jsonb
                     CHECK (
                         jsonb_typeof(notes) = 'object'
                         AND octet_length(notes::text) <= 65536
                     ),
    created_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (scope, epoch)
);

CREATE INDEX IF NOT EXISTS events_block_manifest_window
    ON events.block_manifest (window_start, window_end);
CREATE INDEX IF NOT EXISTS events_block_manifest_visible_blocks
    ON events.block_manifest USING GIN (visible_blocks);

COMMENT ON TABLE events.event_blocks IS
  'FMT-003 immutable blocks: building -> ready -> retiring -> deleted, checksum/size guarded.';
COMMENT ON TABLE events.block_manifest IS
  'FMT-003 manifest epochs: visible block set and cutoff resolved atomically per snapshot.';
