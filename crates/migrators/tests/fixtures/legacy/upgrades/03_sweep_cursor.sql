CREATE TABLE IF NOT EXISTS segments.sweep_cursor (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    after_user_id text REFERENCES identity.profiles(user_id) ON DELETE SET NULL
)