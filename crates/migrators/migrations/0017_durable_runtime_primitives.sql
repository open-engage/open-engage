-- DUR-001: durable runtime primitives (ops.outbox, ops.tasks).
-- Additive only: legacy queues (delivery.*, journeys.*, segments.*,
-- identity.*, app.import_jobs) and app.idempotency_keys remain unchanged
-- until consumer adapters (DUR-003..DUR-005) cut over behind flags.

CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS ops.outbox (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic          text NOT NULL CHECK (length(topic) BETWEEN 1 AND 255),
    payload        jsonb NOT NULL
                     CHECK (octet_length(payload::text) <= 65536),
    dedupe_key     text
                     CHECK (dedupe_key IS NULL OR length(dedupe_key) BETWEEN 1 AND 255),
    created_at     timestamptz NOT NULL DEFAULT now(),
    available_at   timestamptz NOT NULL DEFAULT now(),
    status         text NOT NULL DEFAULT 'pending'
                     CHECK (status IN ('pending','claimed','processed','dead')),
    attempts       integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    lease_id       uuid,
    lease_until    timestamptz,
    fencing_token  bigint NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
    processed_at   timestamptz,
    last_error     text,
    UNIQUE (topic, dedupe_key),
    CHECK (
        (status = 'claimed' AND lease_id IS NOT NULL AND lease_until IS NOT NULL)
        OR (status <> 'claimed' AND lease_id IS NULL AND lease_until IS NULL)
    )
);

CREATE INDEX IF NOT EXISTS ops_outbox_claim ON ops.outbox (status, available_at)
    WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS ops_outbox_topic_status ON ops.outbox (topic, status);
CREATE INDEX IF NOT EXISTS ops_outbox_lease_expiry ON ops.outbox (lease_until)
    WHERE status = 'claimed';
CREATE INDEX IF NOT EXISTS ops_outbox_cleanup ON ops.outbox (status, created_at)
    WHERE status IN ('processed', 'dead');

CREATE TABLE IF NOT EXISTS ops.tasks (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind           text NOT NULL CHECK (length(kind) BETWEEN 1 AND 255),
    payload        jsonb NOT NULL DEFAULT '{}'::jsonb
                     CHECK (octet_length(payload::text) <= 65536),
    dedupe_key     text
                     CHECK (dedupe_key IS NULL OR length(dedupe_key) BETWEEN 1 AND 255),
    due_at         timestamptz NOT NULL DEFAULT now(),
    status         text NOT NULL DEFAULT 'pending'
                     CHECK (status IN ('pending','claimed','done','cancelled','dead')),
    attempts       integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts   integer NOT NULL DEFAULT 8 CHECK (max_attempts BETWEEN 1 AND 100),
    lease_id       uuid,
    lease_until    timestamptz,
    fencing_token  bigint NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
    priority       smallint NOT NULL DEFAULT 0,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    last_error     text,
    UNIQUE (kind, dedupe_key),
    CHECK (attempts <= max_attempts),
    CHECK (
        (status = 'claimed' AND lease_id IS NOT NULL AND lease_until IS NOT NULL)
        OR (status <> 'claimed' AND lease_id IS NULL AND lease_until IS NULL)
    )
);

CREATE INDEX IF NOT EXISTS ops_tasks_claim ON ops.tasks (kind, priority DESC, due_at)
    WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS ops_tasks_due ON ops.tasks (due_at)
    WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS ops_tasks_lease_expiry ON ops.tasks (lease_until)
    WHERE status = 'claimed';

COMMENT ON TABLE ops.outbox IS
  'DUR-001 transactional outbox; produced in the domain transaction, at-least-once consumed with leases/fencing.';
COMMENT ON TABLE ops.tasks IS
  'DUR-001 durable task/timer queue; timers are tasks with due_at, no separate scheduler.';
