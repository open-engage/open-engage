
ALTER TABLE events.ingest_dedupe
  ADD COLUMN IF NOT EXISTS content_version smallint,
  ADD COLUMN IF NOT EXISTS content_hash bytea;
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_constraint
      WHERE conrelid='events.ingest_dedupe'::regclass
        AND conname='ingest_dedupe_content_fingerprint_check') THEN
    ALTER TABLE events.ingest_dedupe
      ADD CONSTRAINT ingest_dedupe_content_fingerprint_check
      CHECK ((content_version IS NULL AND content_hash IS NULL)
        OR (content_version IS NOT NULL AND content_version >= 1
            AND content_hash IS NOT NULL
            AND octet_length(content_hash) = 32))
      NOT VALID;
  END IF;
END $$;
