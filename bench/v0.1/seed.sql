-- Deterministic smoke fixture for the v0.1 benchmark harness.
-- Safe to run repeatedly: it clears only the two tables it seeds.
TRUNCATE events.events, identity.profiles CASCADE;

INSERT INTO identity.profiles (user_id, attributes, last_seen_at)
SELECT
    'usr_' || lpad(n::text, 8, '0'),
    jsonb_build_object('plan', CASE WHEN n % 2 = 0 THEN 'pro' ELSE 'free' END),
    date_trunc('day', now()) + make_interval(secs => 7200 + n)
FROM generate_series(1, 100) AS n;

INSERT INTO events.events (occurred_at, event_id, user_id, type, properties)
SELECT
    date_trunc('day', now()) + make_interval(secs => 3600 + n),
    ('00000000-0000-0000-0000-' || lpad(n::text, 12, '0'))::uuid,
    'usr_' || lpad(n::text, 8, '0'),
    CASE WHEN n % 4 = 0 THEN 'order_completed' ELSE 'product_viewed' END,
    jsonb_build_object('n', n)
FROM generate_series(1, 200) AS n
WHERE n <= 100 OR n % 2 = 0;
