CREATE TABLE IF NOT EXISTS journeys.waiting_sweep_cursor (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    after_run_id uuid
)