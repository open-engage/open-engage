-- STO-006: leveled/size-tiered compaction late-event accounting.
-- Additive and idempotent: existing blocks, manifests and log rows are untouched.

CREATE TABLE IF NOT EXISTS events.compaction_late_marks (
    window_start  timestamptz NOT NULL,
    window_end    timestamptz NOT NULL CHECK (window_end > window_start),
    first_late_at timestamptz NOT NULL DEFAULT now(),
    last_late_at  timestamptz NOT NULL DEFAULT now(),
    late_rows     bigint NOT NULL DEFAULT 0 CHECK (late_rows >= 0),
    PRIMARY KEY (window_start, window_end)
);

CREATE INDEX IF NOT EXISTS compaction_windows_sealed_span_idx
    ON events.compaction_windows (window_start, window_end)
    WHERE state IN ('sealed', 'resealing') AND tenant_id IS NULL;

CREATE OR REPLACE FUNCTION events.record_compaction_late_mark()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    matched_start timestamptz;
    matched_end   timestamptz;
BEGIN
    SELECT w.window_start, w.window_end
      INTO matched_start, matched_end
      FROM events.compaction_windows w
     WHERE w.tenant_id IS NULL
       AND w.state IN ('sealed', 'resealing')
       AND NEW.occurred_at >= w.window_start
       AND NEW.occurred_at < w.window_end
     ORDER BY w.window_start DESC
     LIMIT 1;
    IF matched_start IS NOT NULL THEN
        INSERT INTO events.compaction_late_marks
            (window_start, window_end, first_late_at, last_late_at, late_rows)
        VALUES
            (matched_start, matched_end, clock_timestamp(), clock_timestamp(), 1)
        ON CONFLICT (window_start, window_end) DO UPDATE
           SET last_late_at = clock_timestamp(),
               late_rows = events.compaction_late_marks.late_rows + 1;
    END IF;
    RETURN NEW;
END $$;

DROP TRIGGER IF EXISTS events_compaction_late_mark ON events.events;
CREATE TRIGGER events_compaction_late_mark
    AFTER INSERT ON events.events
    FOR EACH ROW EXECUTE FUNCTION events.record_compaction_late_mark();

COMMENT ON TABLE events.compaction_late_marks IS
  'STO-006 per-window late-event arrival marks used for debounced, rate-limited re-seal.';
