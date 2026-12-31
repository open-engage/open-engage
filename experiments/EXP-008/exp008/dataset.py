"""Deterministic synthetic dataset SQL for EXP-008.

The migration chain 0001..0017 creates the real repository schema. The ``drill`` schema
tables in this module are SYNTHETIC DRILL TABLES representing planned block/manifest and
consumer state (FMT-003/STO-002 are not implemented yet); they are not production schema.
"""

from __future__ import annotations

DEFAULT_SEED = 20261231
ANCHOR_DATE = "2026-12-01"
ANCHOR_TS = "2026-12-01 00:00:00+00"

EVENTS_BASE = 100_000
USERS = 5_000
SEND_LEDGER = 2_000
AUDIT_BASE = 500
STREAM_EVENTS = 10_000
CONSUMER_BASE = 5_000
CONSUMER_GOOD = 6_000
GOOD_EVENTS_INSERT = 3_000
GOOD_EVENTS_UPDATE = 500
GOOD_EVENTS_DELETE = 200
GOOD_AUDIT_INSERT = 20
WINDOWS = 12


def fixture_manifest(seed: int = DEFAULT_SEED) -> dict:
    return {
        "experiment": "EXP-008",
        "generator": "experiments/EXP-008/exp008/dataset.py",
        "deterministic": True,
        "seed": seed,
        "anchor_date": ANCHOR_DATE,
        "anchor_timestamp": ANCHOR_TS,
        "synthetic_drill_tables": [
            "drill.event_blocks",
            "drill.manifests",
            "drill.manifest_blocks",
            "drill.stream_events",
            "drill.consumer_checkpoints",
            "drill.consumer_applied",
            "drill.drill_markers",
        ],
        "real_migrated_tables_seeded": [
            "events.events",
            "events.ingest_dedupe",
            "identity.profiles",
            "delivery.send_ledger",
            "app.audit_log",
        ],
        "counts": {
            "events_base": EVENTS_BASE + 1,  # includes the canary event
            "users": USERS,
            "dedupe_base": EVENTS_BASE + 1,
            "send_ledger": SEND_LEDGER,
            "audit_base": AUDIT_BASE,
            "stream_events": STREAM_EVENTS,
            "consumer_checkpoint_base": CONSUMER_BASE,
            "consumer_checkpoint_good": CONSUMER_GOOD,
            "events_good_insert": GOOD_EVENTS_INSERT,
            "events_good_update": GOOD_EVENTS_UPDATE,
            "events_good_delete": GOOD_EVENTS_DELETE,
            "audit_good_insert": GOOD_AUDIT_INSERT,
            "windows": WINDOWS,
        },
        "notes": (
            "Synthetic event-like data only; no production data, PII or secrets. "
            "drill.* tables are synthetic drill tables, not production manifest schema."
        ),
    }


def base_setup_sql(seed: int = DEFAULT_SEED) -> str:
    p = f"exp008:{seed}"
    return f"""-- EXP-008 synthetic dataset seed={seed} (deterministic)
-- SYNTHETIC DRILL TABLES: drill.* models planned blocks/manifests/consumer state only.

CREATE TABLE IF NOT EXISTS events.events_p20261201 PARTITION OF events.events
    FOR VALUES FROM ('2026-12-01 00:00:00+00') TO ('2026-12-02 00:00:00+00');

CREATE SCHEMA IF NOT EXISTS drill;

COMMENT ON SCHEMA drill IS
  'EXP-008 SYNTHETIC DRILL TABLES (not production manifest schema; FMT-003/STO-002 pending).';

CREATE TABLE IF NOT EXISTS drill.drill_markers (
    marker      text PRIMARY KEY,
    detail      jsonb NOT NULL DEFAULT '{{}}'::jsonb,
    created_at  timestamptz NOT NULL
);

CREATE TABLE IF NOT EXISTS drill.stream_events (
    seq         bigint PRIMARY KEY,
    event_id    uuid NOT NULL,
    payload     jsonb NOT NULL DEFAULT '{{}}'::jsonb
);

CREATE TABLE IF NOT EXISTS drill.consumer_checkpoints (
    consumer    text PRIMARY KEY,
    last_seq    bigint NOT NULL CHECK (last_seq >= 0),
    updated_at  timestamptz NOT NULL
);

CREATE TABLE IF NOT EXISTS drill.consumer_applied (
    consumer    text NOT NULL,
    seq         bigint NOT NULL CHECK (seq > 0),
    applied_at  timestamptz NOT NULL,
    PRIMARY KEY (consumer, seq)
);

CREATE TABLE IF NOT EXISTS drill.event_blocks (
    block_id        text PRIMARY KEY,
    window_start    date NOT NULL,
    generation      integer NOT NULL CHECK (generation >= 1),
    state           text NOT NULL CHECK (state IN ('building','ready','retiring','superseded','deleted')),
    content_sha256  text NOT NULL CHECK (content_sha256 ~ '^[0-9a-f]{{64}}$'),
    row_count       integer NOT NULL CHECK (row_count >= 0),
    bytes           bigint NOT NULL CHECK (bytes >= 0),
    payload         bytea NOT NULL,
    superseded_by   text,
    updated_at      timestamptz NOT NULL
);

CREATE TABLE IF NOT EXISTS drill.manifests (
    manifest_id      text NOT NULL,
    revision         integer NOT NULL CHECK (revision >= 1),
    window_start     date NOT NULL,
    state            text NOT NULL CHECK (state IN ('open','committed','superseded','retired')),
    manifest_sha256  text NOT NULL DEFAULT '',
    block_count      integer NOT NULL CHECK (block_count >= 0),
    row_count        bigint NOT NULL CHECK (row_count >= 0),
    updated_at       timestamptz NOT NULL,
    PRIMARY KEY (manifest_id, revision)
);

CREATE TABLE IF NOT EXISTS drill.manifest_blocks (
    manifest_id     text NOT NULL,
    revision        integer NOT NULL,
    block_id        text NOT NULL REFERENCES drill.event_blocks (block_id),
    content_sha256  text NOT NULL CHECK (content_sha256 ~ '^[0-9a-f]{{64}}$'),
    PRIMARY KEY (manifest_id, revision, block_id),
    FOREIGN KEY (manifest_id, revision) REFERENCES drill.manifests (manifest_id, revision)
);

CREATE OR REPLACE FUNCTION drill.compute_manifest_sha256(p_manifest_id text, p_revision integer)
RETURNS text LANGUAGE sql STABLE AS $$
    SELECT encode(
        sha256(convert_to(
            COALESCE(string_agg(block_id || ':' || content_sha256, E'\\n' ORDER BY block_id), ''),
            'UTF8'
        )),
        'hex'
    )
    FROM drill.manifest_blocks
    WHERE manifest_id = p_manifest_id AND revision = p_revision
$$;

-- Real migrated tables seeded with deterministic, PII-free synthetic rows.
INSERT INTO events.events
    (occurred_at, event_id, user_id, type, received_at, properties, message_id, anonymous_id, source)
SELECT
    timestamptz '{ANCHOR_TS}' + ((g - 1) * interval '0.5 second'),
    md5('{p}:event:' || g)::uuid,
    'user-' || lpad(((g % {USERS}) + 1)::text, 6, '0'),
    (ARRAY['product_viewed','page_viewed','checkout_started','order_completed','payment_succeeded',
           'identify','session_started','search_performed','cart_updated','order_refunded'])[1 + (g % 10)],
    timestamptz '{ANCHOR_TS}' + ((g - 1) * interval '0.5 second') + interval '1 second',
    jsonb_build_object(
        'seed', {seed}, 'n', g, 'amount_cents', (g * 37) % 100000,
        'plan', (ARRAY['free','pro','team','enterprise'])[1 + (g % 4)],
        'blob', repeat(md5('{p}:payload:' || g), 20)
    ),
    'msg-' || md5('{p}:msg:' || g),
    CASE WHEN g % 3 = 0 THEN 'anon-' || (g % 1000) ELSE NULL END,
    (ARRAY['http','batch','sdk','import'])[1 + (g % 4)]
FROM generate_series(1, {EVENTS_BASE}) AS g;

INSERT INTO events.events
    (occurred_at, event_id, user_id, type, received_at, properties, message_id, anonymous_id, source)
VALUES (
    timestamptz '{ANCHOR_TS}',
    md5('{p}:canary')::uuid,
    'user-000001',
    'canary_event',
    timestamptz '{ANCHOR_TS}' + interval '1 second',
    '{{"canary": true, "seed": {seed}}}'::jsonb,
    'msg-canary-' || '{seed}',
    NULL,
    'http'
);

INSERT INTO identity.profiles
    (user_id, pii_ref, email_hash, phone_hash, attributes, status,
     first_seen_at, last_seen_at, created_at, updated_at)
SELECT
    'user-' || lpad(g::text, 6, '0'),
    NULL,
    decode(md5('{p}:email:' || g) || md5('{p}:phone:' || g), 'hex'),
    NULL,
    jsonb_build_object('seed', {seed}, 'n', g,
        'plan', (ARRAY['free','pro','team','enterprise'])[1 + (g % 4)]),
    'active',
    timestamptz '{ANCHOR_TS}',
    timestamptz '{ANCHOR_TS}',
    timestamptz '{ANCHOR_TS}',
    timestamptz '{ANCHOR_TS}'
FROM generate_series(1, {USERS}) AS g;

INSERT INTO events.ingest_dedupe (event_id, message_id, received_at, expires_at)
SELECT event_id, message_id, received_at, received_at + interval '24 hours'
FROM events.events
WHERE occurred_at >= timestamptz '2026-12-01 00:00:00+00'
  AND occurred_at < timestamptz '2026-12-02 00:00:00+00';

INSERT INTO delivery.send_ledger
    (message_id, user_id, channel, origin, idempotency_key, provider, status,
     attempts, metadata, created_at, updated_at)
SELECT
    encode(sha256(convert_to('{p}:send:' || g, 'UTF8')), 'hex'),
    'user-' || lpad(((g % {USERS}) + 1)::text, 6, '0'),
    CASE WHEN g % 2 = 0 THEN 'email' ELSE 'sms' END,
    'api',
    'exp008-idem-' || g,
    CASE WHEN g % 2 = 0 THEN 'ses' ELSE 'twilio' END,
    (ARRAY['accepted','delivered','failed','reconciled','suppressed'])[1 + (g % 5)],
    1,
    jsonb_build_object('seed', {seed}, 'n', g, 'drill', true),
    timestamptz '{ANCHOR_TS}',
    timestamptz '{ANCHOR_TS}'
FROM generate_series(1, {SEND_LEDGER}) AS g;

DO $$
DECLARE
    prev text := repeat('0', 64);
    h text;
    ts timestamptz;
    payload jsonb;
    input text;
BEGIN
    FOR i IN 1..{AUDIT_BASE} LOOP
        ts := timestamptz '{ANCHOR_TS}' + make_interval(secs => i);
        payload := jsonb_build_object('seed', {seed}, 'n', i, 'action', 'drill.audit.seed');
        input := prev || '|' || i::text || '|drill.audit|||' || payload::text
                 || '|' || to_char(ts AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"');
        h := encode(sha256(convert_to(input, 'UTF8')), 'hex');
        INSERT INTO app.audit_log
            (seq, event_type, actor_type, payload, prev_hash, entry_hash, created_at)
        VALUES (i, 'drill.audit', 'system', payload, prev, h, ts);
        prev := h;
    END LOOP;
END $$;

INSERT INTO drill.stream_events (seq, event_id, payload)
SELECT g, md5('{p}:stream:' || g)::uuid,
       jsonb_build_object('seed', {seed}, 'seq', g,
           'kind', (ARRAY['viewport','click','order','refund'])[1 + (g % 4)])
FROM generate_series(1, {STREAM_EVENTS}) AS g;

INSERT INTO drill.consumer_applied (consumer, seq, applied_at)
SELECT 'projection-v1', g, timestamptz '{ANCHOR_TS}' + make_interval(secs => g)
FROM generate_series(1, {CONSUMER_BASE}) AS g;

INSERT INTO drill.consumer_checkpoints (consumer, last_seq, updated_at)
VALUES ('projection-v1', {CONSUMER_BASE}, timestamptz '{ANCHOR_TS}' + make_interval(secs => {CONSUMER_BASE}));

-- Synthetic block rows with real SHA-256 over payload bytes (4096 bytes each).
INSERT INTO drill.event_blocks
    (block_id, window_start, generation, state, content_sha256, row_count, bytes, payload, superseded_by, updated_at)
SELECT
    'blk-w' || lpad(gw.w::text, 2, '0') || '-' || v.suffix,
    date '2026-12-01' + gw.w,
    1,
    'ready',
    encode(sha256(lp.p), 'hex'),
    5000,
    octet_length(lp.p),
    lp.p,
    NULL,
    timestamptz '{ANCHOR_TS}'
FROM generate_series(0, {WINDOWS - 1}) AS gw(w)
CROSS JOIN (VALUES ('a'), ('b')) AS v(suffix)
CROSS JOIN LATERAL (
    SELECT decode(repeat(md5('{p}:block:' || gw.w || ':' || v.suffix), 256), 'hex') AS p
) AS lp;

INSERT INTO drill.manifests
    (manifest_id, revision, window_start, state, manifest_sha256, block_count, row_count, updated_at)
SELECT
    'w' || lpad(gw.w::text, 2, '0'), 1, date '2026-12-01' + gw.w, 'committed', '', 2, 10000,
    timestamptz '{ANCHOR_TS}'
FROM generate_series(0, {WINDOWS - 1}) AS gw(w);

INSERT INTO drill.manifest_blocks (manifest_id, revision, block_id, content_sha256)
SELECT 'w' || lpad(gw.w::text, 2, '0'), 1, b.block_id, b.content_sha256
FROM drill.event_blocks b
JOIN generate_series(0, {WINDOWS - 1}) AS gw(w)
  ON b.block_id IN ('blk-w' || lpad(gw.w::text, 2, '0') || '-a',
                    'blk-w' || lpad(gw.w::text, 2, '0') || '-b');

UPDATE drill.manifests m
SET manifest_sha256 = drill.compute_manifest_sha256(m.manifest_id, m.revision);

-- Late re-seal example for w00: generation 2 blocks supersede generation 1.
INSERT INTO drill.event_blocks
    (block_id, window_start, generation, state, content_sha256, row_count, bytes, payload, superseded_by, updated_at)
SELECT
    'blk-w00-g2-' || v.suffix,
    date '2026-12-01',
    2,
    'ready',
    encode(sha256(lp.p), 'hex'),
    5200,
    octet_length(lp.p),
    lp.p,
    NULL,
    timestamptz '{ANCHOR_TS}' + interval '10 seconds'
FROM (VALUES ('a'), ('b')) AS v(suffix)
CROSS JOIN LATERAL (
    SELECT decode(repeat(md5('{p}:block:g2:' || v.suffix), 256), 'hex') AS p
) AS lp;

UPDATE drill.event_blocks
SET state = 'superseded', superseded_by = 'blk-w00-g2-' || right(block_id, 1),
    updated_at = timestamptz '{ANCHOR_TS}' + interval '10 seconds'
WHERE block_id IN ('blk-w00-a', 'blk-w00-b');

UPDATE drill.manifests
SET state = 'superseded', updated_at = timestamptz '{ANCHOR_TS}' + interval '10 seconds'
WHERE manifest_id = 'w00' AND revision = 1;

INSERT INTO drill.manifests
    (manifest_id, revision, window_start, state, manifest_sha256, block_count, row_count, updated_at)
VALUES ('w00', 2, date '2026-12-01', 'committed', '', 2, 10400,
        timestamptz '{ANCHOR_TS}' + interval '10 seconds');

INSERT INTO drill.manifest_blocks (manifest_id, revision, block_id, content_sha256)
SELECT 'w00', 2, block_id, content_sha256
FROM drill.event_blocks
WHERE block_id IN ('blk-w00-g2-a', 'blk-w00-g2-b');

UPDATE drill.manifests
SET manifest_sha256 = drill.compute_manifest_sha256(manifest_id, revision)
WHERE manifest_id = 'w00' AND revision = 2;

-- A next-window pair left in building state (not visible through any manifest yet).
INSERT INTO drill.event_blocks
    (block_id, window_start, generation, state, content_sha256, row_count, bytes, payload, superseded_by, updated_at)
SELECT
    'blk-w12-g1-' || v.suffix,
    date '2026-12-13',
    1,
    'building',
    encode(sha256(lp.p), 'hex'),
    4000,
    octet_length(lp.p),
    lp.p,
    NULL,
    timestamptz '{ANCHOR_TS}' + interval '20 seconds'
FROM (VALUES ('a'), ('b')) AS v(suffix)
CROSS JOIN LATERAL (
    SELECT decode(repeat(md5('{p}:block:w12:' || v.suffix), 256), 'hex') AS p
) AS lp;
"""


def good_increment_sql(seed: int = DEFAULT_SEED) -> str:
    p = f"exp008:{seed}"
    return f"""-- EXP-008 post-backup WAL increments (inserts/updates/deletes, manifests, consumer, audit)

BEGIN;
INSERT INTO events.events
    (occurred_at, event_id, user_id, type, received_at, properties, message_id, anonymous_id, source)
SELECT
    timestamptz '{ANCHOR_TS}' + ((g - 1) * interval '0.5 second') + interval '10 seconds',
    md5('{p}:event:' || g)::uuid,
    'user-' || lpad(((g % {USERS}) + 1)::text, 6, '0'),
    (ARRAY['product_viewed','page_viewed','checkout_started','order_completed','payment_succeeded',
           'identify','session_started','search_performed','cart_updated','order_refunded'])[1 + (g % 10)],
    timestamptz '{ANCHOR_TS}' + ((g - 1) * interval '0.5 second') + interval '12 seconds',
    jsonb_build_object(
        'seed', {seed}, 'n', g, 'amount_cents', (g * 41) % 100000,
        'plan', (ARRAY['free','pro','team','enterprise'])[1 + (g % 4)],
        'blob', repeat(md5('{p}:payload-gap:' || g), 20)
    ),
    'msg-' || md5('{p}:msg:' || g),
    CASE WHEN g % 3 = 0 THEN 'anon-' || (g % 1000) ELSE NULL END,
    (ARRAY['http','batch','sdk','import'])[1 + (g % 4)]
FROM generate_series({EVENTS_BASE + 1}, {EVENTS_BASE + GOOD_EVENTS_INSERT}) AS g;

UPDATE events.events e
SET properties = e.properties || '{{"updated_by":"exp008_good"}}'::jsonb,
    received_at = e.received_at + interval '1 second'
FROM generate_series(1, {GOOD_EVENTS_UPDATE}) AS g
WHERE e.event_id = md5('{p}:event:' || g)::uuid
  AND e.occurred_at >= timestamptz '2026-12-01 00:00:00+00'
  AND e.occurred_at < timestamptz '2026-12-02 00:00:00+00';

DELETE FROM events.events e
USING generate_series(1000, {1000 + GOOD_EVENTS_DELETE - 1}) AS g
WHERE e.event_id = md5('{p}:event:' || g)::uuid
  AND e.occurred_at >= timestamptz '2026-12-01 00:00:00+00'
  AND e.occurred_at < timestamptz '2026-12-02 00:00:00+00';

INSERT INTO events.ingest_dedupe (event_id, message_id, received_at, expires_at)
SELECT
    md5('{p}:event:' || g)::uuid,
    'msg-' || md5('{p}:msg:' || g),
    timestamptz '{ANCHOR_TS}' + ((g - 1) * interval '0.5 second') + interval '12 seconds',
    timestamptz '{ANCHOR_TS}' + ((g - 1) * interval '0.5 second') + interval '36 hours'
FROM generate_series({EVENTS_BASE + 1}, {EVENTS_BASE + GOOD_EVENTS_INSERT}) AS g;

DELETE FROM events.ingest_dedupe
WHERE event_id IN (
    SELECT md5('{p}:event:' || g)::uuid
    FROM generate_series(1000, {1000 + GOOD_EVENTS_DELETE - 1}) AS g
);
COMMIT;

-- Consumer progress + acknowledged marker committed atomically.
BEGIN;
INSERT INTO drill.consumer_applied (consumer, seq, applied_at)
SELECT 'projection-v1', g, timestamptz '{ANCHOR_TS}' + make_interval(secs => g)
FROM generate_series({CONSUMER_BASE + 1}, {CONSUMER_GOOD}) AS g;

UPDATE drill.consumer_checkpoints
SET last_seq = {CONSUMER_GOOD},
    updated_at = timestamptz '{ANCHOR_TS}' + make_interval(secs => {CONSUMER_GOOD})
WHERE consumer = 'projection-v1';

INSERT INTO drill.drill_markers (marker, detail, created_at)
VALUES ('good_ack_commit',
        jsonb_build_object('seed', {seed}, 'phase', 'good', 'consumer_checkpoint', {CONSUMER_GOOD}),
        timestamptz '{ANCHOR_TS}' + make_interval(secs => {CONSUMER_GOOD}));
COMMIT;

-- Synthetic block/manifest state transitions and new window manifest.
BEGIN;
INSERT INTO drill.event_blocks
    (block_id, window_start, generation, state, content_sha256, row_count, bytes, payload, superseded_by, updated_at)
SELECT
    'blk-w00-g3-' || v.suffix,
    date '2026-12-01',
    3,
    'building',
    encode(sha256(lp.p), 'hex'),
    5300,
    octet_length(lp.p),
    lp.p,
    NULL,
    timestamptz '{ANCHOR_TS}' + interval '9000 seconds'
FROM (VALUES ('a'), ('b')) AS v(suffix)
CROSS JOIN LATERAL (
    SELECT decode(repeat(md5('{p}:block:g3:' || v.suffix), 256), 'hex') AS p
) AS lp;

UPDATE drill.event_blocks
SET state = 'ready', updated_at = timestamptz '{ANCHOR_TS}' + interval '9000 seconds'
WHERE block_id IN ('blk-w00-g3-a', 'blk-w00-g3-b');

INSERT INTO drill.manifests
    (manifest_id, revision, window_start, state, manifest_sha256, block_count, row_count, updated_at)
VALUES ('w00', 3, date '2026-12-01', 'open', '', 2, 10600,
        timestamptz '{ANCHOR_TS}' + interval '9000 seconds');

INSERT INTO drill.manifest_blocks (manifest_id, revision, block_id, content_sha256)
SELECT 'w00', 3, block_id, content_sha256
FROM drill.event_blocks
WHERE block_id IN ('blk-w00-g3-a', 'blk-w00-g3-b');

UPDATE drill.manifests
SET manifest_sha256 = drill.compute_manifest_sha256('w00', 3),
    state = 'committed',
    updated_at = timestamptz '{ANCHOR_TS}' + interval '9001 seconds'
WHERE manifest_id = 'w00' AND revision = 3;

UPDATE drill.manifests
SET state = 'superseded', updated_at = timestamptz '{ANCHOR_TS}' + interval '9001 seconds'
WHERE manifest_id = 'w00' AND revision = 2;

UPDATE drill.event_blocks
SET state = 'superseded',
    superseded_by = 'blk-w00-g3-' || right(block_id, 1),
    updated_at = timestamptz '{ANCHOR_TS}' + interval '9001 seconds'
WHERE block_id IN ('blk-w00-g2-a', 'blk-w00-g2-b');

UPDATE drill.event_blocks
SET state = 'retiring', updated_at = timestamptz '{ANCHOR_TS}' + interval '9002 seconds'
WHERE block_id IN ('blk-w00-a', 'blk-w00-b');

UPDATE drill.event_blocks
SET state = 'deleted', updated_at = timestamptz '{ANCHOR_TS}' + interval '9003 seconds'
WHERE block_id IN ('blk-w00-a', 'blk-w00-b');

UPDATE drill.event_blocks
SET state = 'ready', updated_at = timestamptz '{ANCHOR_TS}' + interval '9004 seconds'
WHERE block_id IN ('blk-w12-g1-a', 'blk-w12-g1-b');

INSERT INTO drill.manifests
    (manifest_id, revision, window_start, state, manifest_sha256, block_count, row_count, updated_at)
VALUES ('w12', 1, date '2026-12-13', 'open', '', 2, 8000,
        timestamptz '{ANCHOR_TS}' + interval '9005 seconds');

INSERT INTO drill.manifest_blocks (manifest_id, revision, block_id, content_sha256)
SELECT 'w12', 1, block_id, content_sha256
FROM drill.event_blocks
WHERE block_id IN ('blk-w12-g1-a', 'blk-w12-g1-b');

UPDATE drill.manifests
SET manifest_sha256 = drill.compute_manifest_sha256('w12', 1),
    state = 'committed',
    updated_at = timestamptz '{ANCHOR_TS}' + interval '9006 seconds'
WHERE manifest_id = 'w12' AND revision = 1;
COMMIT;

-- Append audit hash-chain entries continuing from the base chain.
DO $$
DECLARE
    last_seq bigint;
    prev text;
    seq_val bigint;
    h text;
    ts timestamptz;
    payload jsonb;
    input text;
BEGIN
    SELECT a.seq, a.entry_hash INTO last_seq, prev
    FROM app.audit_log a ORDER BY a.seq DESC LIMIT 1;
    FOR j IN 1..{GOOD_AUDIT_INSERT} LOOP
        seq_val := last_seq + j;
        ts := timestamptz '{ANCHOR_TS}' + make_interval(secs => seq_val);
        payload := jsonb_build_object('seed', {seed}, 'n', seq_val, 'action', 'drill.audit.wal');
        input := prev || '|' || seq_val::text || '|drill.audit|||' || payload::text
                 || '|' || to_char(ts AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"');
        h := encode(sha256(convert_to(input, 'UTF8')), 'hex');
        INSERT INTO app.audit_log
            (seq, event_type, actor_type, payload, prev_hash, entry_hash, created_at)
        VALUES (seq_val, 'drill.audit', 'system', payload, prev, h, ts);
        prev := h;
    END LOOP;
END $$;
"""


def bad_transaction_sql(seed: int = DEFAULT_SEED) -> str:
    p = f"exp008:{seed}"
    return f"""-- Deliberate bad transaction executed AFTER the PITR recovery target.
BEGIN;
INSERT INTO drill.drill_markers (marker, detail, created_at)
VALUES ('bad_post_target',
        jsonb_build_object('seed', {seed}, 'reason', 'deliberate post-target transaction'),
        timestamptz '{ANCHOR_TS}' + interval '10000 seconds');

DELETE FROM events.events
WHERE event_id = md5('{p}:canary')::uuid
  AND occurred_at >= timestamptz '2026-12-01 00:00:00+00'
  AND occurred_at < timestamptz '2026-12-02 00:00:00+00';

DELETE FROM events.ingest_dedupe
WHERE event_id = md5('{p}:canary')::uuid;
COMMIT;
"""


def canary_event_id(seed: int = DEFAULT_SEED) -> str:
    # PostgreSQL md5()::uuid formatting is not needed in Python; SQL matches on md5.
    return f"md5('exp008:{seed}:canary')::uuid"


def verification_sql(seed: int = DEFAULT_SEED) -> str:
    p = f"exp008:{seed}"
    tables = [
        ("events", "events.events", "occurred_at, event_id"),
        ("profiles", "identity.profiles", "user_id"),
        ("ingest_dedupe", "events.ingest_dedupe", "event_id"),
        ("send_ledger", "delivery.send_ledger", "message_id"),
        ("audit_log", "app.audit_log", "seq"),
        ("stream_events", "drill.stream_events", "seq"),
        ("consumer_applied", "drill.consumer_applied", "consumer, seq"),
        ("consumer_checkpoints", "drill.consumer_checkpoints", "consumer"),
        ("event_blocks", "drill.event_blocks", "block_id"),
        ("manifests", "drill.manifests", "manifest_id, revision"),
        ("manifest_blocks", "drill.manifest_blocks", "manifest_id, revision, block_id"),
        ("drill_markers", "drill.drill_markers", "marker"),
    ]
    lines = []
    for name, table, order in tables:
        lines.append(
            "SELECT 'digest', '{name}', count(*), "
            "COALESCE(encode(sha256(convert_to(string_agg(md5(t::text), '' ORDER BY {order}), 'UTF8')), 'hex'), '') "
            "FROM {table} t;".format(name=name, order=order, table=table)
        )
    lines.append(
        """WITH checked AS (
    SELECT seq, prev_hash, entry_hash,
           lag(entry_hash) OVER (ORDER BY seq) AS expected_prev,
           encode(sha256(convert_to(
               prev_hash || '|' || seq::text || '|' || event_type || '|' ||
               COALESCE(subject_type, '') || '|' || COALESCE(subject_id, '') || '|' ||
               payload::text || '|' ||
               to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
               'UTF8')), 'hex') AS expected_hash
    FROM app.audit_log
)
SELECT 'audit',
       count(*),
       count(*) FILTER (WHERE expected_hash <> entry_hash),
       count(*) FILTER (WHERE seq > 1 AND prev_hash <> expected_prev),
       count(*) FILTER (WHERE seq = 1 AND prev_hash <> repeat('0', 64)),
       COALESCE((SELECT entry_hash FROM app.audit_log ORDER BY seq DESC LIMIT 1), ''),
       COALESCE(max(seq), 0)
FROM checked;"""
    )
    lines.append(
        """SELECT 'blocks',
       count(*),
       count(*) FILTER (WHERE encode(sha256(payload), 'hex') <> content_sha256),
       count(*) FILTER (WHERE state NOT IN ('building','ready','retiring','superseded','deleted')),
       count(*) FILTER (WHERE superseded_by IS NOT NULL AND state NOT IN ('superseded','deleted')),
       count(*) FILTER (WHERE bytes <> octet_length(payload))
FROM drill.event_blocks;"""
    )
    lines.append(
        """WITH m AS (
    SELECT m.*, drill.compute_manifest_sha256(m.manifest_id, m.revision) AS expected_hash,
           (SELECT count(*) FROM drill.manifest_blocks mb
             WHERE mb.manifest_id = m.manifest_id AND mb.revision = m.revision) AS actual_blocks
    FROM drill.manifests m
)
SELECT 'manifests',
       count(*),
       count(*) FILTER (WHERE manifest_sha256 <> expected_hash OR manifest_sha256 !~ '^[0-9a-f]{64}$'),
       count(*) FILTER (WHERE block_count <> actual_blocks),
       (SELECT count(*) FROM (
            SELECT manifest_id FROM drill.manifests WHERE state = 'committed'
            GROUP BY manifest_id HAVING count(*) <> 1) x),
       (SELECT count(*) FROM drill.manifest_blocks mb
          LEFT JOIN drill.event_blocks b ON b.block_id = mb.block_id
          WHERE b.block_id IS NULL),
       (SELECT count(*) FROM drill.manifests m
          JOIN drill.manifest_blocks mb USING (manifest_id, revision)
          JOIN drill.event_blocks b ON b.block_id = mb.block_id
          WHERE m.state = 'committed' AND b.state <> 'ready'),
       (SELECT count(*) FROM drill.manifest_blocks mb
          JOIN drill.event_blocks b ON b.block_id = mb.block_id
          WHERE mb.content_sha256 <> b.content_sha256),
       (SELECT count(*) FROM drill.event_blocks b
          WHERE b.state = 'building'
            AND EXISTS (SELECT 1 FROM drill.manifest_blocks mb WHERE mb.block_id = b.block_id)),
       count(*) FILTER (WHERE state = 'committed'),
       count(*) FILTER (WHERE state = 'superseded')
FROM m;"""
    )
    lines.append(
        """SELECT 'consumer',
       c.consumer,
       c.last_seq,
       (SELECT count(*) FROM drill.consumer_applied a WHERE a.consumer = c.consumer),
       (SELECT COALESCE(max(seq), 0) FROM drill.consumer_applied a WHERE a.consumer = c.consumer),
       (SELECT count(DISTINCT seq) FROM drill.consumer_applied a WHERE a.consumer = c.consumer),
       (SELECT count(*) FROM drill.consumer_applied a WHERE a.consumer = c.consumer AND a.seq > c.last_seq),
       (SELECT count(*) FROM drill.stream_events se
          WHERE se.seq <= c.last_seq
            AND NOT EXISTS (SELECT 1 FROM drill.consumer_applied a
                             WHERE a.consumer = c.consumer AND a.seq = se.seq))
FROM drill.consumer_checkpoints c;"""
    )
    lines.append(
        """SELECT 'markers',
       COALESCE(string_agg(marker, ',' ORDER BY marker), '')
FROM drill.drill_markers;"""
    )
    lines.append(
        f"""SELECT 'canary',
       count(*)
FROM events.events
WHERE event_id = md5('{p}:canary')::uuid
  AND occurred_at >= timestamptz '2026-12-01 00:00:00+00'
  AND occurred_at < timestamptz '2026-12-02 00:00:00+00';"""
    )
    return "\n".join(lines) + "\n"
