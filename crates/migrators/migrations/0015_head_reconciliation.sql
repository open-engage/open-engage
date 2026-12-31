-- Reconcile legacy upgrade paths with the target head schema that the old
-- embedded workflow produced. All statements are idempotent so this migration
-- is safe on databases adopted at any earlier prefix.

ALTER TABLE segments.segment_snapshots
  ALTER COLUMN rule_version SET DEFAULT 1;

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = 'identity.profiles'::regclass
      AND conname = 'profiles_tags_check'
  ) THEN
    ALTER TABLE identity.profiles
      ADD CONSTRAINT profiles_tags_check
      CHECK (cardinality(tags) <= 50 AND array_position(tags, NULL) IS NULL);
  END IF;
END $$;

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = 'segments.segment_snapshots'::regclass
      AND conname = 'segment_snapshots_source_rule_check'
  ) THEN
    ALTER TABLE segments.segment_snapshots
      ADD CONSTRAINT segment_snapshots_source_rule_check
      CHECK (source_rule IS NULL OR jsonb_typeof(source_rule) = 'object');
  END IF;
END $$;

-- Keep the documented non-blocking upgrade semantics for the fingerprint
-- constraint on the single target schema.
ALTER TABLE events.ingest_dedupe
  DROP CONSTRAINT IF EXISTS ingest_dedupe_content_fingerprint_check;
ALTER TABLE events.ingest_dedupe
  ADD CONSTRAINT ingest_dedupe_content_fingerprint_check
  CHECK ((content_version IS NULL AND content_hash IS NULL)
    OR (content_version IS NOT NULL AND content_version >= 1
        AND content_hash IS NOT NULL
        AND octet_length(content_hash) = 32))
  NOT VALID;
