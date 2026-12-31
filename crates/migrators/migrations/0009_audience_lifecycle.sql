
ALTER TABLE segments.segment_defs
  ADD COLUMN IF NOT EXISTS membership_origin text NOT NULL DEFAULT 'dynamic',
  ADD COLUMN IF NOT EXISTS membership_status text NOT NULL DEFAULT 'ready',
  ADD COLUMN IF NOT EXISTS captured_at timestamptz,
  ADD COLUMN IF NOT EXISTS capture_error text;
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='segments.segment_defs'::regclass
      AND conname='segment_defs_membership_origin_check') THEN
    ALTER TABLE segments.segment_defs ADD CONSTRAINT segment_defs_membership_origin_check
      CHECK (membership_origin IN ('dynamic','list','snapshot'));
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='segments.segment_defs'::regclass
      AND conname='segment_defs_membership_status_check') THEN
    ALTER TABLE segments.segment_defs ADD CONSTRAINT segment_defs_membership_status_check
      CHECK (membership_status IN ('pending','ready','failed'));
  END IF;
END $$;
ALTER TABLE segments.segment_snapshots
  ADD COLUMN IF NOT EXISTS capture_kind text NOT NULL DEFAULT 'membership',
  ADD COLUMN IF NOT EXISTS source_rule jsonb;
ALTER TABLE segments.segment_snapshots ALTER COLUMN segment_id DROP NOT NULL;
ALTER TABLE segments.segment_snapshots DROP CONSTRAINT IF EXISTS segment_snapshots_segment_id_fkey;
ALTER TABLE segments.segment_snapshots DROP CONSTRAINT IF EXISTS segment_snapshots_target_segment_id_fkey;
ALTER TABLE segments.segment_snapshots ADD CONSTRAINT segment_snapshots_target_segment_id_fkey
  FOREIGN KEY (target_segment_id) REFERENCES segments.segment_defs(segment_id) ON DELETE CASCADE;
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='segments.segment_snapshots'::regclass
      AND conname='segment_snapshots_capture_kind_check') THEN
    ALTER TABLE segments.segment_snapshots ADD CONSTRAINT segment_snapshots_capture_kind_check
      CHECK (capture_kind IN ('membership','rule'));
  END IF;
END $$;
CREATE INDEX IF NOT EXISTS segment_snapshots_target_idx
  ON segments.segment_snapshots (target_segment_id, started_at DESC);
CREATE TABLE IF NOT EXISTS segments.segment_user_epochs (
  user_key bytea PRIMARY KEY,
  generation bigint NOT NULL DEFAULT 0 CHECK (generation >= 0)
);
CREATE TABLE IF NOT EXISTS segments.segment_identity_moves (
  segment_id uuid NOT NULL REFERENCES segments.segment_defs(segment_id) ON DELETE CASCADE,
  original_user_id text NOT NULL,
  canonical_user_id text NOT NULL,
  target_preexisting boolean NOT NULL DEFAULT false,
  membership_rule_version integer NOT NULL DEFAULT 1,
  membership_source text NOT NULL DEFAULT 'snapshot',
  matched_at timestamptz NOT NULL DEFAULT now(),
  evaluated_at timestamptz NOT NULL DEFAULT now(),
  moved_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (segment_id, original_user_id, canonical_user_id)
);
UPDATE segments.segment_defs d
SET membership_origin = 'snapshot',
    membership_status = 'ready',
    captured_at = COALESCE(d.captured_at, s.completed_at, s.started_at)
FROM (
  SELECT DISTINCT ON (target_segment_id)
         target_segment_id, completed_at, started_at
  FROM segments.segment_snapshots
  WHERE status = 'completed' AND capture_kind = 'membership'
  ORDER BY target_segment_id, COALESCE(completed_at, started_at) DESC, snapshot_id DESC
) s
WHERE d.segment_id = s.target_segment_id AND d.kind = 'static'
  AND d.membership_origin = 'dynamic';
-- Legacy snapshot targets whose source was deleted under the old cascade
-- lost their segment_snapshots row but retain source='snapshot' member rows.
-- Mark them frozen without inventing unknown capture time/source metadata.
UPDATE segments.segment_defs d
SET membership_origin = 'snapshot',
    membership_status = 'ready'
WHERE d.kind = 'static' AND d.membership_origin IN ('dynamic', 'list')
  AND EXISTS (
    SELECT 1 FROM segments.segment_membership m
    WHERE m.segment_id = d.segment_id AND m.source = 'snapshot'
  );
UPDATE segments.segment_defs
SET membership_origin = 'list'
WHERE kind = 'static' AND membership_origin = 'dynamic';
UPDATE segments.segment_defs d
SET membership_status = CASE
  WHEN d.reconciled_at IS NOT NULL OR EXISTS (
    SELECT 1 FROM segments.segment_runs r
    WHERE r.segment_id = d.segment_id AND r.run_type = 'reconcile'
      AND r.status = 'completed' AND r.rule_version = d.rule_version
  ) THEN 'ready'
  ELSE 'pending'
END
WHERE d.kind = 'dynamic' AND d.membership_status <> 'failed'
  AND NOT EXISTS (
    SELECT 1 FROM delivery.jobs j
    WHERE j.kind = 'segment.reconcile'
      AND j.payload->>'segment_id' = d.segment_id::text
      AND (j.payload->>'rule_version')::int = d.rule_version
      AND j.status IN ('pending','processing','failed','dead')
  );
CREATE OR REPLACE FUNCTION segments.sync_static_identity_move() RETURNS trigger AS $$
DECLARE
    moved RECORD;
    prev_target text;
    remaining integer;
BEGIN
    IF NEW.status = 'merged' AND NEW.merged_into IS NOT NULL AND OLD.status <> 'merged' THEN
        FOR moved IN
            SELECT m.segment_id, m.rule_version, m.source, m.matched_at, m.evaluated_at,
                   EXISTS (SELECT 1 FROM segments.segment_membership t
                           WHERE t.segment_id = m.segment_id
                             AND t.user_id = NEW.merged_into) AS target_preexisting
            FROM segments.segment_membership m
            JOIN segments.segment_defs d ON d.segment_id = m.segment_id
            WHERE m.user_id = OLD.user_id AND d.kind = 'static' AND d.status = 'active'
        LOOP
            INSERT INTO segments.segment_identity_moves
                (segment_id, original_user_id, canonical_user_id, target_preexisting,
                 membership_rule_version, membership_source, matched_at, evaluated_at)
            VALUES (moved.segment_id, OLD.user_id, NEW.merged_into, moved.target_preexisting,
                    moved.rule_version, moved.source, moved.matched_at, moved.evaluated_at)
            ON CONFLICT (segment_id, original_user_id, canonical_user_id) DO UPDATE
              SET target_preexisting = segments.segment_identity_moves.target_preexisting
                                       OR EXCLUDED.target_preexisting,
                  membership_rule_version = EXCLUDED.membership_rule_version,
                  membership_source = EXCLUDED.membership_source,
                  matched_at = EXCLUDED.matched_at,
                  evaluated_at = EXCLUDED.evaluated_at,
                  moved_at = clock_timestamp();
            INSERT INTO segments.segment_membership
                (segment_id, user_id, rule_version, source, matched_at, evaluated_at)
            VALUES (moved.segment_id, NEW.merged_into, moved.rule_version, moved.source,
                    moved.matched_at, moved.evaluated_at)
            ON CONFLICT (segment_id, user_id) DO NOTHING;
            DELETE FROM segments.segment_membership
            WHERE segment_id = moved.segment_id AND user_id = OLD.user_id;
            UPDATE segments.segment_defs d
            SET member_count = (SELECT count(*) FROM segments.segment_membership m
                                WHERE m.segment_id = d.segment_id),
                updated_at = clock_timestamp()
            WHERE d.segment_id = moved.segment_id;
        END LOOP;
        RETURN NEW;
    END IF;
    IF NEW.status = 'active' AND OLD.status = 'merged' THEN
        prev_target := OLD.merged_into;
        FOR moved IN
            SELECT * FROM segments.segment_identity_moves
            WHERE original_user_id = OLD.user_id
              AND canonical_user_id = prev_target
        LOOP
            SELECT count(*) INTO remaining
            FROM segments.segment_identity_moves im
            WHERE im.segment_id = moved.segment_id
              AND im.canonical_user_id = moved.canonical_user_id
              AND NOT (im.original_user_id = moved.original_user_id
                       AND im.canonical_user_id = moved.canonical_user_id);
            IF NOT moved.target_preexisting AND remaining = 0 THEN
                DELETE FROM segments.segment_membership
                WHERE segment_id = moved.segment_id AND user_id = moved.canonical_user_id;
            END IF;
            INSERT INTO segments.segment_membership
                (segment_id, user_id, rule_version, source, matched_at, evaluated_at)
            VALUES (moved.segment_id, moved.original_user_id, moved.membership_rule_version,
                    moved.membership_source, moved.matched_at, moved.evaluated_at)
            ON CONFLICT (segment_id, user_id) DO NOTHING;
            DELETE FROM segments.segment_identity_moves
            WHERE segment_id = moved.segment_id
              AND original_user_id = moved.original_user_id
              AND canonical_user_id = moved.canonical_user_id;
            UPDATE segments.segment_defs d
            SET member_count = (SELECT count(*) FROM segments.segment_membership m
                                WHERE m.segment_id = d.segment_id),
                updated_at = clock_timestamp()
            WHERE d.segment_id = moved.segment_id;
        END LOOP;
        RETURN NEW;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
DROP TRIGGER IF EXISTS profiles_sync_static_identity_move ON identity.profiles;
CREATE TRIGGER profiles_sync_static_identity_move
    AFTER UPDATE OF status, merged_into ON identity.profiles
    FOR EACH ROW
    WHEN (OLD.status IS DISTINCT FROM NEW.status OR OLD.merged_into IS DISTINCT FROM NEW.merged_into)
    EXECUTE FUNCTION segments.sync_static_identity_move();
CREATE OR REPLACE FUNCTION segments.segment_effective_status(p_segment_id uuid)
RETURNS text AS $$
DECLARE
    v_kind text;
    v_version integer;
    v_origin text;
    v_status text;
    v_reconciled timestamptz;
    v_live boolean;
    v_success timestamptz;
    v_failure timestamptz;
    v_dead timestamptz;
BEGIN
    SELECT kind, rule_version, membership_origin, membership_status, reconciled_at
      INTO v_kind, v_version, v_origin, v_status, v_reconciled
      FROM segments.segment_defs
     WHERE segment_id = p_segment_id AND status <> 'deleted';
    IF NOT FOUND THEN
        RETURN 'failed';
    END IF;
    IF v_kind = 'dynamic' THEN
        SELECT EXISTS (
            SELECT 1 FROM delivery.jobs
            WHERE kind='segment.reconcile'
              AND payload->>'segment_id' = p_segment_id::text
              AND COALESCE((payload->>'rule_version')::int, v_version) = v_version
              AND status IN ('pending','processing','failed')
        ) INTO v_live;
        IF v_live THEN
            RETURN 'pending';
        END IF;
        SELECT max(COALESCE(completed_at, started_at))
          INTO v_success
          FROM segments.segment_runs
         WHERE segment_id = p_segment_id AND run_type='reconcile'
           AND rule_version = v_version AND status='completed';
        IF v_reconciled IS NOT NULL THEN
            v_success := GREATEST(v_success, v_reconciled);
        END IF;
        SELECT max(COALESCE(completed_at, started_at))
          INTO v_failure
          FROM segments.segment_runs
         WHERE segment_id = p_segment_id AND run_type='reconcile'
           AND rule_version = v_version AND status='failed';
        SELECT max(COALESCE(dead_lettered_at, updated_at, created_at))
          INTO v_dead
          FROM delivery.jobs
         WHERE kind='segment.reconcile'
           AND payload->>'segment_id' = p_segment_id::text
           AND COALESCE((payload->>'rule_version')::int, v_version) = v_version
           AND status='dead';
        v_failure := GREATEST(v_failure, v_dead);
        IF v_failure IS NOT NULL AND (v_success IS NULL OR v_failure > v_success) THEN
            RETURN 'failed';
        END IF;
        IF v_success IS NOT NULL THEN
            RETURN 'ready';
        END IF;
        IF v_status = 'failed' THEN
            RETURN 'failed';
        END IF;
        RETURN 'pending';
    END IF;
    SELECT EXISTS (
        SELECT 1 FROM delivery.jobs
        WHERE kind='segment.snapshot'
          AND payload->>'segment_id' = p_segment_id::text
          AND status IN ('pending','processing','failed')
    ) INTO v_live;
    IF v_live THEN
        RETURN 'pending';
    END IF;
    IF v_status = 'ready' THEN
        RETURN 'ready';
    END IF;
    IF v_status = 'failed' OR EXISTS (
        SELECT 1 FROM delivery.jobs
        WHERE kind='segment.snapshot'
          AND payload->>'segment_id' = p_segment_id::text
          AND status='dead'
    ) THEN
        RETURN 'failed';
    END IF;
    RETURN 'pending';
END;
$$ LANGUAGE plpgsql STABLE;
