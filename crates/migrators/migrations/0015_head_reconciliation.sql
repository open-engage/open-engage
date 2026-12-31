-- Reconcile legacy upgrade paths with the target head schema produced by the
-- fresh chain. All statements are idempotent so this migration is safe on
-- databases adopted at any earlier prefix.

ALTER TABLE segments.segment_snapshots
  ALTER COLUMN rule_version SET DEFAULT 1;

-- Canonical profile tags check is the explicit profiles_tags_limit constraint
-- added by 0006; old embedded DDL/upgrade paths also auto-named a duplicate
-- profiles_tags_check. Add/validate the limit using the online-safe NOT VALID
-- pattern; VALIDATE scans identity.profiles and fails loudly on invalid legacy
-- tags (bounded by the migration lock_timeout/statement_timeout). Then drop the
-- duplicate old name so every path converges to one constraint.
DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = 'identity.profiles'::regclass
      AND conname = 'profiles_tags_limit'
  ) THEN
    ALTER TABLE identity.profiles
      ADD CONSTRAINT profiles_tags_limit
      CHECK (cardinality(tags) <= 50 AND array_position(tags, NULL) IS NULL)
      NOT VALID;
  END IF;
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = 'identity.profiles'::regclass
      AND conname = 'profiles_tags_limit'
      AND convalidated
  ) THEN
    ALTER TABLE identity.profiles VALIDATE CONSTRAINT profiles_tags_limit;
  END IF;
END $$;
ALTER TABLE identity.profiles DROP CONSTRAINT IF EXISTS profiles_tags_check;

-- 0009 added segment_snapshots.source_rule without a constraint, while the old
-- embedded DDL had an inline validated check. Add it NOT VALID when missing,
-- then validate. Validation scans segments.segment_snapshots and can fail on
-- non-object legacy source_rule values; that loud failure is preferable to
-- silently shipping a schema that accepts invalid snapshots.
DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = 'segments.segment_snapshots'::regclass
      AND conname = 'segment_snapshots_source_rule_check'
  ) THEN
    ALTER TABLE segments.segment_snapshots
      ADD CONSTRAINT segment_snapshots_source_rule_check
      CHECK (source_rule IS NULL OR jsonb_typeof(source_rule) = 'object')
      NOT VALID;
  END IF;
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = 'segments.segment_snapshots'::regclass
      AND conname = 'segment_snapshots_source_rule_check'
      AND convalidated
  ) THEN
    ALTER TABLE segments.segment_snapshots
      VALIDATE CONSTRAINT segment_snapshots_source_rule_check;
  END IF;
END $$;

-- Keep the documented non-blocking upgrade semantics for the fingerprint
-- constraint on the single target schema. 0012 adds it NOT VALID so legacy
-- ingest_dedupe rows are never scanned; the stale old head DDL had a validated
-- copy. Drop/re-add NOT VALID to converge without scanning (or rejecting
-- legacy NULL/invalid rows); new and updated rows are still enforced.
ALTER TABLE events.ingest_dedupe
  DROP CONSTRAINT IF EXISTS ingest_dedupe_content_fingerprint_check;
ALTER TABLE events.ingest_dedupe
  ADD CONSTRAINT ingest_dedupe_content_fingerprint_check
  CHECK ((content_version IS NULL AND content_hash IS NULL)
    OR (content_version IS NOT NULL AND content_version >= 1
        AND content_hash IS NOT NULL
        AND octet_length(content_hash) = 32))
  NOT VALID;

-- Deferred from adoption: framework history stays visible until this head
-- reconciliation commits, so a failed pending migration never destroys it.
DROP TABLE IF EXISTS public.migrations;
