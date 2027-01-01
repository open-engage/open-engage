-- SEG-001: per-segment planner rollout switch. Additive and idempotent:
-- existing segments inherit the global OPENENGAGE_SEGMENT_PLANNER default and
-- keep their rule/version/membership state.

ALTER TABLE segments.segment_defs
    ADD COLUMN IF NOT EXISTS planner_mode text NOT NULL DEFAULT 'inherit';

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'segments.segment_defs'::regclass
          AND conname = 'segment_defs_planner_mode_check'
    ) THEN
        ALTER TABLE segments.segment_defs
            ADD CONSTRAINT segment_defs_planner_mode_check
            CHECK (planner_mode IN ('inherit', 'legacy', 'planned'));
    END IF;
END $$;
