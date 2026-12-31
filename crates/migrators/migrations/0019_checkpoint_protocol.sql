-- DUR-002: commit-order-safe checkpoint protocol (Protocol B).
-- Additive and idempotent: ops.outbox and ops.tasks (DUR-001) are unchanged.
-- Checkpoints persist a snapshot-horizon watermark (pg_snapshot_xmin) plus a
-- CAS generation, never a bare sequence cursor. ops.stream_events carries a
-- producer transaction id (txid_current()) so commit-order gaps are visible.

CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS ops.checkpoints (
    stream         text PRIMARY KEY CHECK (length(stream) BETWEEN 1 AND 255),
    horizon_xmin   bigint NOT NULL DEFAULT 0 CHECK (horizon_xmin >= 0),
    generation     bigint NOT NULL DEFAULT 0 CHECK (generation >= 0),
    metadata       jsonb NOT NULL DEFAULT '{}'::jsonb
                     CHECK (
                         jsonb_typeof(metadata) = 'object'
                         AND octet_length(metadata::text) <= 65536
                     ),
    updated_at     timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ops_checkpoints_updated ON ops.checkpoints (updated_at);

CREATE TABLE IF NOT EXISTS ops.stream_events (
    seq             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    stream          text NOT NULL CHECK (length(stream) BETWEEN 1 AND 255),
    event_key       text NOT NULL CHECK (length(event_key) BETWEEN 1 AND 255),
    payload         jsonb NOT NULL DEFAULT '{}'::jsonb
                      CHECK (octet_length(payload::text) <= 65536),
    producer_xid    bigint NOT NULL DEFAULT txid_current() CHECK (producer_xid > 0),
    created_at      timestamptz NOT NULL DEFAULT now(),
    UNIQUE (stream, event_key)
);

CREATE INDEX IF NOT EXISTS ops_stream_events_watermark
    ON ops.stream_events (stream, producer_xid, seq);
CREATE INDEX IF NOT EXISTS ops_stream_events_stream_seq
    ON ops.stream_events (stream, seq);

COMMENT ON TABLE ops.checkpoints IS
  'DUR-002 Protocol B checkpoint: snapshot-horizon watermark + CAS generation; never a bare sequence cursor.';
COMMENT ON TABLE ops.stream_events IS
  'DUR-002 Protocol B stream events: producer_xid (txid_current) orders commit visibility by snapshot horizon.';
