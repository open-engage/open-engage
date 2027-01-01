-- STO-003: time-window seal compaction state, job queue and log retirement markers.
-- Additive and idempotent: existing events/checkpoint rows are untouched.

ALTER TABLE events.events
    ADD COLUMN IF NOT EXISTS ingest_seq    bigint,
    ADD COLUMN IF NOT EXISTS compacted_seq bigint,
    ADD COLUMN IF NOT EXISTS compacted_at  timestamptz;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
          FROM pg_constraint
         WHERE conrelid = 'events.events'::regclass
           AND conname = 'events_compaction_marker_check'
    ) THEN
        ALTER TABLE events.events
            ADD CONSTRAINT events_compaction_marker_check
            CHECK (
                (compacted_seq IS NULL) = (compacted_at IS NULL)
                AND (compacted_seq IS NULL OR compacted_seq >= 1)
            );
    END IF;
END $$;

-- Bounded lookup of the earliest unretired row for window stepping.
CREATE INDEX IF NOT EXISTS events_uncompacted_window_idx
    ON events.events (occurred_at, event_id)
    WHERE compacted_seq IS NULL;

CREATE TABLE IF NOT EXISTS events.compaction_windows (
    window_start         timestamptz NOT NULL,
    window_end           timestamptz NOT NULL CHECK (window_end > window_start),
    tenant_id            uuid,
    generation           integer NOT NULL DEFAULT 0 CHECK (generation >= 0),
    state                text NOT NULL DEFAULT 'open'
                           CHECK (state IN ('open','sealable','sealing','sealed','resealing','blocked_erasure')),
    visible_manifest_rev bigint NOT NULL DEFAULT 0 CHECK (visible_manifest_rev >= 0),
    last_sealed_at       timestamptz,
    last_reseal_at       timestamptz,
    reseal_count_window  integer NOT NULL DEFAULT 0 CHECK (reseal_count_window >= 0),
    reseal_count_since   timestamptz,
    sealed_rows          bigint NOT NULL DEFAULT 0 CHECK (sealed_rows >= 0),
    sealed_bytes         bigint NOT NULL DEFAULT 0 CHECK (sealed_bytes >= 0),
    fencing_token        bigint NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
    updated_at           timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT compaction_windows_window_tenant_key
        UNIQUE NULLS NOT DISTINCT (window_start, window_end, tenant_id)
);

CREATE INDEX IF NOT EXISTS compaction_windows_state_due_idx
    ON events.compaction_windows (state, window_end);

CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS ops.compaction_jobs (
    job_id           uuid PRIMARY KEY DEFAULT uuidv7(),
    kind             text NOT NULL CHECK (kind IN ('seal','merge','level','reseal')),
    tenant_id        uuid,
    window_start     timestamptz NOT NULL,
    window_end       timestamptz NOT NULL CHECK (window_end > window_start),
    level            smallint NOT NULL DEFAULT 0 CHECK (level >= 0),
    source_block_ids uuid[] NOT NULL DEFAULT '{}',
    status           text NOT NULL DEFAULT 'pending'
                       CHECK (status IN ('pending','claimed','building','verified','manifest_committed',
                                         'cleanup_pending','completed','failed','dead','cancelled')),
    priority         smallint NOT NULL DEFAULT 0,
    attempt          integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    max_attempts     integer NOT NULL DEFAULT 5 CHECK (max_attempts >= 1),
    lease_id         uuid,
    lease_until      timestamptz,
    fencing_token    bigint NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
    due_at           timestamptz NOT NULL DEFAULT now(),
    output_block_id  uuid,
    bytes_read       bigint NOT NULL DEFAULT 0 CHECK (bytes_read >= 0),
    bytes_written    bigint NOT NULL DEFAULT 0 CHECK (bytes_written >= 0),
    rows_in          bigint NOT NULL DEFAULT 0 CHECK (rows_in >= 0),
    rows_out         bigint NOT NULL DEFAULT 0 CHECK (rows_out >= 0),
    wal_bytes        bigint NOT NULL DEFAULT 0 CHECK (wal_bytes >= 0),
    temp_bytes_peak  bigint NOT NULL DEFAULT 0 CHECK (temp_bytes_peak >= 0),
    result           jsonb NOT NULL DEFAULT '{}'::jsonb
                       CHECK (
                           jsonb_typeof(result) = 'object'
                           AND octet_length(result::text) <= 65536
                       ),
    last_error       text CHECK (last_error IS NULL OR length(last_error) <= 128),
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT compaction_jobs_active_lease_check
        CHECK ((status IN ('claimed','building','verified','manifest_committed','cleanup_pending'))
               = (lease_id IS NOT NULL AND lease_until IS NOT NULL)
               AND (lease_id IS NOT NULL) = (lease_until IS NOT NULL))
);

CREATE UNIQUE INDEX IF NOT EXISTS compaction_jobs_active_uidx
    ON ops.compaction_jobs (window_start, window_end,
                            COALESCE(tenant_id, '00000000-0000-0000-0000-000000000000'::uuid),
                            level)
    WHERE status IN ('claimed','building','verified','manifest_committed','cleanup_pending');

CREATE INDEX IF NOT EXISTS compaction_jobs_claim_idx
    ON ops.compaction_jobs (due_at, job_id)
    WHERE status IN ('pending','failed');

COMMENT ON TABLE events.compaction_windows IS
  'STO-003 per-window seal state: open -> sealable -> sealing -> sealed, fenced generation/visibility revision.';
COMMENT ON TABLE ops.compaction_jobs IS
  'STO-003 durable compaction job queue: leases, fencing tokens, amplification counters and crash-resumable phase state.';
COMMENT ON COLUMN events.events.compacted_seq IS
  'STO-003 manifest epoch at which this log row was retired into visible blocks (NULL = still in log).';
COMMENT ON COLUMN events.events.compacted_at IS
  'STO-003 time this log row was marked retired after manifest visibility commit.';

-- Conservative manifest cutoffs may lag a window start when older rows or late
-- rows in sealed windows remain unretired; only the upper bound is required.
DO $$
DECLARE
    cutoff_constraint record;
BEGIN
    FOR cutoff_constraint IN
        SELECT conname
          FROM pg_constraint
         WHERE conrelid = 'events.block_manifest'::regclass
           AND contype = 'c'
           AND pg_get_constraintdef(oid) ILIKE '%cutoff%'
    LOOP
        EXECUTE format(
            'ALTER TABLE events.block_manifest DROP CONSTRAINT %I',
            cutoff_constraint.conname
        );
    END LOOP;
    ALTER TABLE events.block_manifest
        ADD CONSTRAINT block_manifest_cutoff_end_check
        CHECK (cutoff <= window_end);
END $$;
