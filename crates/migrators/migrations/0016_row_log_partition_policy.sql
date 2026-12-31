-- FMT-005: hardened row-log partition policy metadata and maintenance audit.
-- Additive only: events.events columns, PK (occurred_at, event_id), existing
-- daily partitions and events_default are untouched. Runtime cutover remains
-- off until events.partition_policy.cutover_enabled is flipped (or the task
-- flag is set), so the legacy 3-day maintenance path stays the default.

CREATE TABLE IF NOT EXISTS events.partition_policy (
    table_name          text PRIMARY KEY CHECK (table_name = 'events.events'),
    horizon_days        integer NOT NULL DEFAULT 7
                          CHECK (horizon_days BETWEEN 1 AND 90),
    max_default_moves   integer NOT NULL DEFAULT 7
                          CHECK (max_default_moves BETWEEN 0 AND 30),
    max_drops           integer NOT NULL DEFAULT 7
                          CHECK (max_drops BETWEEN 1 AND 90),
    cutover_enabled     boolean NOT NULL DEFAULT false,
    updated_at          timestamptz NOT NULL DEFAULT now()
);

INSERT INTO events.partition_policy (table_name)
VALUES ('events.events')
ON CONFLICT (table_name) DO NOTHING;

COMMENT ON TABLE events.partition_policy IS
  'FMT-005 row-log partition policy; cutover_enabled=false preserves the legacy 3-day maintenance tick.';
COMMENT ON COLUMN events.partition_policy.horizon_days IS
  'Days ahead of today (UTC), inclusive, to pre-create; default 7, bounds 1..90.';
COMMENT ON COLUMN events.partition_policy.max_default_moves IS
  'Maximum stray DEFAULT-partition days moved into daily partitions per maintenance run; bounds 0..30.';
COMMENT ON COLUMN events.partition_policy.max_drops IS
  'Maximum expired daily partitions dropped per maintenance run; bounds 1..90.';
COMMENT ON COLUMN events.partition_policy.cutover_enabled IS
  'When true, the partition maintenance tick uses PartitionMaintenance::ensure_horizon/drop_expired.';

CREATE TABLE IF NOT EXISTS events.partition_maintenance_log (
    log_id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    recorded_at     timestamptz NOT NULL DEFAULT now(),
    action          text NOT NULL
                      CHECK (action IN ('created', 'moved_default', 'dropped', 'default_alert')),
    partition_name  text,
    rows_affected   bigint NOT NULL DEFAULT 0 CHECK (rows_affected >= 0),
    detail          jsonb NOT NULL DEFAULT '{}'::jsonb
                      CHECK (jsonb_typeof(detail) = 'object'),
    CHECK (action = 'default_alert' OR partition_name IS NOT NULL)
);

COMMENT ON TABLE events.partition_maintenance_log IS
  'Append-only FMT-005 partition create/move/drop/default-alert audit (partition names and counts only, no PII).';
