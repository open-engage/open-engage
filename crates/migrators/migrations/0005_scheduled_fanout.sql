
CREATE TABLE IF NOT EXISTS journeys.schedule_fanout_progress (
    signal_id  uuid        PRIMARY KEY REFERENCES journeys.journey_signals(signal_id) ON DELETE CASCADE,
    total      integer     NOT NULL DEFAULT 0 CHECK (total >= 0),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS journeys.schedule_fanout_members (
    signal_id  uuid        NOT NULL REFERENCES journeys.journey_signals(signal_id) ON DELETE CASCADE,
    ordinal    bigint      NOT NULL CHECK (ordinal >= 1),
    user_id    text        NOT NULL CHECK (char_length(user_id) BETWEEN 1 AND 128 AND user_id !~ '\s'),
    processed  boolean     NOT NULL DEFAULT false,
    run_id     uuid,
    PRIMARY KEY (signal_id, ordinal),
    UNIQUE (signal_id, user_id)
);
CREATE INDEX IF NOT EXISTS schedule_fanout_members_pending_idx
    ON journeys.schedule_fanout_members (signal_id, ordinal)
    WHERE processed = false