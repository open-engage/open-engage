-- INT-001 review fixes for the unified side-effect ledger.
-- Additive and rerunnable: provider-attempt budget separated from claim
-- attempts, persisted attempt idempotency/correlation ids, accepted/processed
-- timestamps, bounded replay depth, deterministic receipt dedupe identity,
-- disposition eligibility constraints, and a SQL transition guard matching
-- the centralized Rust transition matrix.

ALTER TABLE integration.side_effects
    ADD COLUMN IF NOT EXISTS replay_depth integer NOT NULL DEFAULT 0;
ALTER TABLE integration.side_effects
    ADD COLUMN IF NOT EXISTS correlation_id text;
ALTER TABLE integration.side_effects
    ADD COLUMN IF NOT EXISTS accepted_at timestamptz;
ALTER TABLE integration.side_effects
    ADD COLUMN IF NOT EXISTS processed_at timestamptz;

-- Existing rows predate the split; approximate dispatched attempts by total
-- attempts (0022 already bounded attempts <= max_attempts). Only backfill when
-- the column is first introduced: rows created after 0023 legitimately have
-- dispatch_attempts = 0 with nonzero pre-dispatch claim attempts.
DO $$
DECLARE had_dispatch_column boolean;
BEGIN
    SELECT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'integration'
          AND table_name = 'side_effects'
          AND column_name = 'dispatch_attempts'
    ) INTO had_dispatch_column;
    ALTER TABLE integration.side_effects
        ADD COLUMN IF NOT EXISTS dispatch_attempts integer NOT NULL DEFAULT 0;
    IF NOT had_dispatch_column THEN
        UPDATE integration.side_effects
        SET dispatch_attempts = attempts
        WHERE dispatch_attempts = 0 AND attempts > 0;
    END IF;
END $$;

DO $$
DECLARE constraint_row record;
BEGIN
    FOR constraint_row IN
        SELECT conname FROM pg_constraint
        WHERE conrelid = 'integration.side_effects'::regclass
          AND contype = 'c'
          AND conname <> 'side_effects_dispatch_attempts_bound'
          AND pg_get_constraintdef(oid) LIKE '%attempts <= max_attempts%'
    LOOP
        EXECUTE format(
            'ALTER TABLE integration.side_effects DROP CONSTRAINT %I',
            constraint_row.conname
        );
    END LOOP;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'integration.side_effects'::regclass
          AND conname = 'side_effects_dispatch_attempts_bound'
    ) THEN
        ALTER TABLE integration.side_effects
            ADD CONSTRAINT side_effects_dispatch_attempts_bound
            CHECK (dispatch_attempts >= 0 AND dispatch_attempts <= max_attempts);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'integration.side_effects'::regclass
          AND conname = 'side_effects_replay_depth_bound'
    ) THEN
        ALTER TABLE integration.side_effects
            ADD CONSTRAINT side_effects_replay_depth_bound
            CHECK (replay_depth >= 0 AND replay_depth <= 32);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'integration.side_effects'::regclass
          AND conname = 'side_effects_correlation_id_len'
    ) THEN
        ALTER TABLE integration.side_effects
            ADD CONSTRAINT side_effects_correlation_id_len
            CHECK (correlation_id IS NULL
                   OR char_length(btrim(correlation_id)) BETWEEN 1 AND 255);
    END IF;
END $$;

ALTER TABLE integration.attempts
    ADD COLUMN IF NOT EXISTS idempotency_key text;
ALTER TABLE integration.attempts
    ADD COLUMN IF NOT EXISTS correlation_id text;

UPDATE integration.attempts a
SET idempotency_key = s.idempotency_key
FROM integration.side_effects s
WHERE a.side_effect_id = s.side_effect_id
  AND a.idempotency_key IS NULL;

ALTER TABLE integration.attempts
    ALTER COLUMN idempotency_key SET NOT NULL;

DO $$
DECLARE constraint_row record;
BEGIN
    FOR constraint_row IN
        SELECT conname FROM pg_constraint
        WHERE conrelid = 'integration.attempts'::regclass
          AND contype = 'c'
          AND (
              conname <> 'attempts_outcome_check'
              OR pg_get_constraintdef(oid) NOT LIKE '%expired_before_dispatch%'
          )
          AND pg_get_constraintdef(oid) LIKE '%outcome%'
    LOOP
        EXECUTE format(
            'ALTER TABLE integration.attempts DROP CONSTRAINT %I',
            constraint_row.conname
        );
    END LOOP;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'integration.attempts'::regclass
          AND conname = 'attempts_outcome_check'
    ) THEN
        ALTER TABLE integration.attempts
            ADD CONSTRAINT attempts_outcome_check
            CHECK (outcome IN
                ('dispatching','accepted','processed','failed_retryable',
                 'failed_permanent','ambiguous','suppressed',
                 'expired_before_dispatch'));
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'integration.attempts'::regclass
          AND conname = 'attempts_idempotency_key_len'
    ) THEN
        ALTER TABLE integration.attempts
            ADD CONSTRAINT attempts_idempotency_key_len
            CHECK (char_length(btrim(idempotency_key)) BETWEEN 1 AND 255);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'integration.attempts'::regclass
          AND conname = 'attempts_correlation_id_len'
    ) THEN
        ALTER TABLE integration.attempts
            ADD CONSTRAINT attempts_correlation_id_len
            CHECK (correlation_id IS NULL
                   OR char_length(btrim(correlation_id)) BETWEEN 1 AND 255);
    END IF;
END $$;

ALTER TABLE integration.receipts
    ADD COLUMN IF NOT EXISTS receipt_dedupe_key text;

-- Deterministic identity for new rows matches the runtime SQL expression:
-- SHA-256 over provider key plus either provider receipt id or the full
-- NULL-id fingerprint. Legacy rows without a provider id that share an
-- identical fingerprint (the old unique constraint treated NULLs as distinct)
-- keep a deterministic legacy suffix so the NOT NULL/unique index can build.
WITH computed AS (
    SELECT receipt_id, provider_key,
        CASE
            WHEN provider_receipt_id IS NOT NULL THEN
                'id:' || encode(sha256(convert_to(
                    provider_key || '|' || provider_receipt_id, 'UTF8')), 'hex')
            ELSE
                'null:' || encode(sha256(convert_to(
                    provider_key || '|' || status || '|' ||
                    to_char(occurred_at AT TIME ZONE 'UTC',
                            'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') || '|' ||
                    payload::text, 'UTF8')), 'hex')
        END AS base_key
    FROM integration.receipts
    WHERE receipt_dedupe_key IS NULL
),
numbered AS (
    SELECT receipt_id, base_key,
        row_number() OVER (PARTITION BY provider_key, base_key ORDER BY receipt_id) AS rn
    FROM computed
)
UPDATE integration.receipts r
SET receipt_dedupe_key = CASE
        WHEN n.rn = 1 THEN n.base_key
        ELSE n.base_key || ':legacy:' || n.receipt_id::text
    END
FROM numbered n
WHERE r.receipt_id = n.receipt_id;

ALTER TABLE integration.receipts
    ALTER COLUMN receipt_dedupe_key SET NOT NULL;

-- The deterministic dedupe key replaces the old provider id unique identity
-- (which could not dedupe NULL provider ids).
DO $$
DECLARE constraint_row record;
BEGIN
    FOR constraint_row IN
        SELECT conname FROM pg_constraint
        WHERE conrelid = 'integration.receipts'::regclass
          AND contype = 'u'
          AND pg_get_constraintdef(oid) LIKE '%(provider_key, provider_receipt_id)%'
    LOOP
        EXECUTE format(
            'ALTER TABLE integration.receipts DROP CONSTRAINT %I',
            constraint_row.conname
        );
    END LOOP;
END $$;

DO $$
DECLARE index_row record;
BEGIN
    FOR index_row IN
        SELECT c.relname AS index_name
        FROM pg_index i
        JOIN pg_class c ON c.oid = i.indexrelid
        WHERE i.indrelid = 'integration.receipts'::regclass
          AND i.indisunique
          AND pg_get_indexdef(i.indexrelid) LIKE '%(provider_key, provider_receipt_id)%'
    LOOP
        EXECUTE format(
            'DROP INDEX IF EXISTS integration.%I',
            index_row.index_name
        );
    END LOOP;
END $$;

CREATE UNIQUE INDEX IF NOT EXISTS receipts_provider_dedupe_idx
    ON integration.receipts (provider_key, receipt_dedupe_key);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'integration.receipts'::regclass
          AND conname = 'receipts_dedupe_key_len'
    ) THEN
        ALTER TABLE integration.receipts
            ADD CONSTRAINT receipts_dedupe_key_len
            CHECK (char_length(btrim(receipt_dedupe_key)) BETWEEN 1 AND 255);
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'integration.dispositions'::regclass
          AND conname = 'dispositions_action_target_status'
    ) THEN
        ALTER TABLE integration.dispositions
            ADD CONSTRAINT dispositions_action_target_status
            CHECK (new_status = CASE disposition
                WHEN 'accept_risk' THEN 'resolved'
                WHEN 'resend_new_intent' THEN 'resolved'
                WHEN 'discard' THEN 'cancelled'
                WHEN 'mark_delivered' THEN 'processed'
            END) NOT VALID;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'integration.dispositions'::regclass
          AND conname = 'dispositions_action_original_status'
    ) THEN
        ALTER TABLE integration.dispositions
            ADD CONSTRAINT dispositions_action_original_status
            CHECK (
                (disposition IN ('accept_risk', 'mark_delivered')
                 AND original_status IN ('unknown', 'needs_review'))
                OR
                (disposition IN ('resend_new_intent', 'discard')
                 AND original_status IN ('unknown', 'needs_review', 'failed'))
            ) NOT VALID;
    END IF;
END $$;

-- Validate the disposition constraints (including constraints added NOT VALID
-- by an earlier rerun) so the catalog reports convalidated = true. Validation
-- is idempotent and fails loudly if legacy rows violate the matrix.
ALTER TABLE integration.dispositions
    VALIDATE CONSTRAINT dispositions_action_target_status;
ALTER TABLE integration.dispositions
    VALIDATE CONSTRAINT dispositions_action_original_status;

CREATE OR REPLACE FUNCTION integration.enforce_side_effect_transition()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.status <> 'pending' THEN
            RAISE EXCEPTION 'new side effect must start pending, got %', NEW.status
                USING ERRCODE = '23514';
        END IF;
        RETURN NEW;
    END IF;

    IF NEW.status IS DISTINCT FROM OLD.status THEN
        IF NOT (
            (OLD.status = 'pending' AND NEW.status IN ('claimed', 'cancelled'))
            OR (OLD.status = 'claimed' AND NEW.status IN ('in_flight', 'pending', 'failed'))
            OR (OLD.status = 'in_flight' AND NEW.status IN
                ('accepted', 'processed', 'pending', 'failed', 'unknown', 'needs_review'))
            OR (OLD.status = 'accepted' AND NEW.status = 'processed')
            OR (OLD.status = 'unknown' AND NEW.status IN
                ('needs_review', 'pending', 'resolved', 'cancelled', 'processed'))
            OR (OLD.status = 'needs_review' AND NEW.status IN
                ('resolved', 'cancelled', 'processed'))
            OR (OLD.status = 'failed' AND NEW.status IN ('resolved', 'cancelled'))
        ) THEN
            RAISE EXCEPTION 'invalid side-effect transition % -> %', OLD.status, NEW.status
                USING ERRCODE = '23514';
        END IF;
    END IF;

    IF NEW.status = 'accepted' AND NEW.accepted_at IS NULL THEN
        NEW.accepted_at := now();
    END IF;
    IF NEW.status = 'processed' THEN
        IF NEW.accepted_at IS NULL THEN
            NEW.accepted_at := now();
        END IF;
        IF NEW.processed_at IS NULL THEN
            NEW.processed_at := now();
        END IF;
    END IF;
    RETURN NEW;
END $$;

DROP TRIGGER IF EXISTS side_effects_transition_guard ON integration.side_effects;
CREATE TRIGGER side_effects_transition_guard
    BEFORE INSERT OR UPDATE ON integration.side_effects
    FOR EACH ROW
    EXECUTE FUNCTION integration.enforce_side_effect_transition();

COMMENT ON FUNCTION integration.enforce_side_effect_transition() IS
  'INT-001 SQL guard mirroring ALLOWED_TRANSITIONS in crates/storage/src/integration.rs; direct SQL cannot bypass the centralized matrix.';
COMMENT ON COLUMN integration.attempts.idempotency_key IS
  'Provider-scoped idempotency key persisted on each attempt for replay/audit evidence.';
COMMENT ON COLUMN integration.side_effects.dispatch_attempts IS
  'Provider dispatch budget consumed only when an attempt transitions claimed -> in_flight; pre-dispatch lease expiry does not consume it.';
COMMENT ON COLUMN integration.receipts.receipt_dedupe_key IS
  'Deterministic receipt identity; non-null provider_receipt_id hashes provider key + id, NULL-id receipts hash full evidence.';
