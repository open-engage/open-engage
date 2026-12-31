
ALTER TABLE identity.profiles
  ADD COLUMN IF NOT EXISTS tags text[] NOT NULL DEFAULT '{}'::text[];
DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid='identity.profiles'::regclass AND conname='profiles_tags_limit'
  ) THEN
    ALTER TABLE identity.profiles ADD CONSTRAINT profiles_tags_limit
      CHECK (cardinality(tags) <= 50 AND array_position(tags, NULL) IS NULL);
  END IF;
END $$;
ALTER TABLE app.limits
  ADD COLUMN IF NOT EXISTS version integer NOT NULL DEFAULT 1 CHECK (version >= 1);
CREATE TABLE IF NOT EXISTS delivery.operator_dispositions (
    source text NOT NULL CHECK (source IN ('webhook','send')),
    record_id text NOT NULL CHECK (char_length(record_id) BETWEEN 1 AND 128),
    reason text NOT NULL CHECK (char_length(btrim(reason)) BETWEEN 1 AND 500),
    actor text NOT NULL,
    original_status text NOT NULL CHECK (char_length(original_status) BETWEEN 1 AND 64),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source, record_id)
)