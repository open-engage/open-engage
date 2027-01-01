-- STO-005: resumable backfill ledger and partition retention holds.
-- Additive and idempotent: source rows and partitions are never modified here.
-- Deployment-scoped schema per ADR-019: no tenant_id on new tables.

CREATE TABLE IF NOT EXISTS events.partition_holds (
    partition_name text PRIMARY KEY,
    window_start   timestamptz NOT NULL,
    window_end     timestamptz NOT NULL CHECK (window_end > window_start),
    owner          text NOT NULL CHECK (char_length(owner) BETWEEN 1 AND 128),
    reason         text NOT NULL CHECK (char_length(reason) BETWEEN 1 AND 255),
    review_at      timestamptz NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT partition_holds_name_check
        CHECK (partition_name ~ '^events_p[0-9]{8}$')
);

CREATE INDEX IF NOT EXISTS partition_holds_window_idx
    ON events.partition_holds (window_start, window_end);

CREATE TABLE IF NOT EXISTS ops.backfill_windows (
    window_start        timestamptz NOT NULL,
    window_end          timestamptz NOT NULL CHECK (window_end > window_start),
    mode                text NOT NULL CHECK (mode IN ('blocks','expiry_only')),
    status              text NOT NULL DEFAULT 'planned'
                          CHECK (status IN ('planned','sealing','verifying','verified',
                                            'expiry_only','failed','aborted')),
    source_partitions   text[] NOT NULL DEFAULT '{}',
    generation          integer NOT NULL DEFAULT 0 CHECK (generation >= 0),
    manifest_epoch      bigint,
    job_id              uuid,
    attempt             integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    max_attempts        integer NOT NULL DEFAULT 5 CHECK (max_attempts >= 1),
    lease_id            uuid,
    lease_until         timestamptz,
    fencing_token       bigint NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
    next_attempt_at     timestamptz NOT NULL DEFAULT now(),
    row_count           bigint CHECK (row_count IS NULL OR row_count >= 0),
    source_row_count    bigint CHECK (source_row_count IS NULL OR source_row_count >= 0),
    block_row_count     bigint CHECK (block_row_count IS NULL OR block_row_count >= 0),
    logical_checksum    text,
    multiset_checksum   text,
    query_parity_digest text,
    output_block_ids    uuid[] NOT NULL DEFAULT '{}',
    last_error          text CHECK (last_error IS NULL OR char_length(last_error) <= 128),
    verified_at         timestamptz,
    hold_until          timestamptz,
    hold_released_at    timestamptz,
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, window_end),
    CONSTRAINT backfill_windows_lease_check
        CHECK (
            (status IN ('sealing','verifying'))
                = (lease_id IS NOT NULL AND lease_until IS NOT NULL)
            AND (lease_id IS NOT NULL) = (lease_until IS NOT NULL)
        )
);

CREATE INDEX IF NOT EXISTS backfill_windows_claim_idx
    ON ops.backfill_windows (next_attempt_at, window_start, window_end)
    WHERE status IN ('planned','sealing','verifying','failed');

CREATE INDEX IF NOT EXISTS backfill_windows_hold_release_idx
    ON ops.backfill_windows (hold_until)
    WHERE status = 'verified' AND hold_released_at IS NULL;

COMMENT ON TABLE events.partition_holds IS
  'STO-005 retention hold: partition maintenance must not drop a held source partition; owner/reason/review_at are mandatory.';
COMMENT ON TABLE ops.backfill_windows IS
  'STO-005 resumable backfill ledger: planned window, lease/fencing, verification artifacts and rollback hold state.';
COMMENT ON COLUMN ops.backfill_windows.output_block_ids IS
  'STO-005 verified block ids produced by the window seal.';
COMMENT ON COLUMN ops.backfill_windows.query_parity_digest IS
  'STO-005 digest of the window query-parity result (no PII).';
