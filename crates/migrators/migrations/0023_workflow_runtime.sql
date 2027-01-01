-- WF-001: durable workflow runtime state (definitions, immutable revisions,
-- runs, append-only history, deduped signals). Durable dispatch leases,
-- timers and retry/backoff reuse DUR-001 ops.tasks; no duplicate task table.
-- Additive only: existing journeys.* tables and rows are untouched.

CREATE SCHEMA IF NOT EXISTS workflow;

CREATE TABLE IF NOT EXISTS workflow.definitions (
    definition_id    uuid PRIMARY KEY,
    kind             text NOT NULL
                       CHECK (char_length(kind) BETWEEN 1 AND 64
                              AND kind ~ '^[a-z][a-z0-9_]*$'),
    name             text NOT NULL CHECK (char_length(name) BETWEEN 1 AND 200),
    active_revision  integer CHECK (active_revision IS NULL OR active_revision >= 1),
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    UNIQUE (definition_id, kind)
);

CREATE TABLE IF NOT EXISTS workflow.definition_revisions (
    definition_id    uuid NOT NULL
                       REFERENCES workflow.definitions (definition_id) ON DELETE RESTRICT,
    revision         integer NOT NULL CHECK (revision >= 1),
    kind             text NOT NULL,
    spec             jsonb NOT NULL
                       CHECK (jsonb_typeof(spec) = 'object'
                              AND octet_length(spec::text) <= 262144),
    checksum         bytea NOT NULL CHECK (octet_length(checksum) = 32),
    created_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (definition_id, revision),
    FOREIGN KEY (definition_id, kind)
        REFERENCES workflow.definitions (definition_id, kind) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS workflow.runs (
    run_id            uuid PRIMARY KEY,
    definition_id     uuid NOT NULL,
    revision          integer NOT NULL CHECK (revision >= 1),
    input             jsonb NOT NULL DEFAULT '{}'::jsonb
                        CHECK (jsonb_typeof(input) = 'object'
                               AND octet_length(input::text) <= 65536),
    correlation_id    text CHECK (correlation_id IS NULL
                                  OR (char_length(correlation_id) BETWEEN 1 AND 128
                                      AND correlation_id ~ '^[A-Za-z0-9._:-]+$')),
    status            text NOT NULL DEFAULT 'running'
                        CHECK (status IN
                            ('running','waiting','completed','exited','cancelled','failed')),
    current_node_id   text CHECK (current_node_id IS NULL
                                  OR char_length(current_node_id) BETWEEN 1 AND 128),
    state             jsonb NOT NULL DEFAULT '{}'::jsonb
                        CHECK (jsonb_typeof(state) = 'object'
                               AND octet_length(state::text) <= 65536),
    fencing_token     bigint NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
    lease_id          uuid,
    lease_until       timestamptz,
    started_at        timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now(),
    ended_at          timestamptz,
    end_reason        text CHECK (end_reason IS NULL
                                  OR char_length(end_reason) BETWEEN 1 AND 256),
    FOREIGN KEY (definition_id, revision)
        REFERENCES workflow.definition_revisions (definition_id, revision)
        ON DELETE RESTRICT,
    CHECK ((lease_id IS NULL) = (lease_until IS NULL)),
    CHECK ((status IN ('completed','exited','cancelled','failed'))
           = (ended_at IS NOT NULL)),
    CHECK (status NOT IN ('completed','exited','cancelled','failed')
           OR lease_id IS NULL),
    CHECK (ended_at IS NULL OR ended_at >= started_at)
);

CREATE INDEX IF NOT EXISTS workflow_runs_claim_idx
    ON workflow.runs (updated_at, run_id) WHERE status = 'running';
DROP INDEX IF EXISTS workflow_runs_lease_expiry_idx;
CREATE INDEX IF NOT EXISTS workflow_runs_lease_expiry_idx
    ON workflow.runs (lease_until) WHERE status IN ('running','waiting');
CREATE INDEX IF NOT EXISTS workflow_runs_waiting_idx
    ON workflow.runs (updated_at, run_id) WHERE status = 'waiting';

CREATE TABLE IF NOT EXISTS workflow.history_events (
    run_id        uuid NOT NULL REFERENCES workflow.runs (run_id) ON DELETE RESTRICT,
    seq           bigint NOT NULL CHECK (seq >= 1),
    kind          text NOT NULL
                    CHECK (char_length(kind) BETWEEN 1 AND 64
                           AND kind ~ '^[a-z][a-z0-9_]*$'),
    payload       jsonb NOT NULL DEFAULT '{}'::jsonb
                    CHECK (jsonb_typeof(payload) = 'object'
                           AND octet_length(payload::text) <= 65536),
    command_id    uuid,
    recorded_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, seq)
);

CREATE TABLE IF NOT EXISTS workflow.signals (
    signal_id      uuid PRIMARY KEY,
    run_id         uuid NOT NULL REFERENCES workflow.runs (run_id) ON DELETE RESTRICT,
    signal_name    text NOT NULL CHECK (char_length(signal_name) BETWEEN 1 AND 128),
    dedupe_key     text NOT NULL UNIQUE CHECK (char_length(dedupe_key) BETWEEN 1 AND 255),
    correlation_id text CHECK (correlation_id IS NULL
                               OR (char_length(correlation_id) BETWEEN 1 AND 128
                                   AND correlation_id ~ '^[A-Za-z0-9._:-]+$')),
    payload        jsonb NOT NULL DEFAULT '{}'::jsonb
                     CHECK (jsonb_typeof(payload) = 'object'
                            AND octet_length(payload::text) <= 65536),
    status         text NOT NULL DEFAULT 'pending'
                     CHECK (status IN ('pending','processed','ignored','failed')),
    received_at    timestamptz NOT NULL DEFAULT now(),
    processed_at   timestamptz,
    error          text CHECK (error IS NULL OR char_length(error) <= 2048),
    CHECK ((status = 'pending') = (processed_at IS NULL))
);

CREATE INDEX IF NOT EXISTS workflow_signals_pending_idx
    ON workflow.signals (run_id, signal_name, received_at, signal_id)
    WHERE status = 'pending';

-- Dead workflow tasks stay observable in ops.tasks (status = 'dead'); this
-- marker makes the dead-task sweep idempotent without erasing the row.
CREATE TABLE IF NOT EXISTS workflow.dead_task_handling (
    task_id     bigint PRIMARY KEY
                    REFERENCES ops.tasks (id) ON DELETE RESTRICT,
    task_kind   text NOT NULL
                    CHECK (task_kind IN ('workflow.timer','workflow.activity')),
    reason      text NOT NULL CHECK (char_length(reason) BETWEEN 1 AND 128),
    handled_at  timestamptz NOT NULL DEFAULT now()
);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'workflow.definitions'::regclass
          AND conname = 'workflow_definitions_active_revision_fkey'
    ) THEN
        ALTER TABLE workflow.definitions
            ADD CONSTRAINT workflow_definitions_active_revision_fkey
            FOREIGN KEY (definition_id, active_revision)
            REFERENCES workflow.definition_revisions (definition_id, revision)
            DEFERRABLE INITIALLY DEFERRED;
    END IF;
END $$;

CREATE OR REPLACE FUNCTION workflow.reject_mutation()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'workflow.% is append-only', TG_TABLE_NAME
        USING ERRCODE = 'check_violation';
END;
$$;

CREATE OR REPLACE FUNCTION workflow.guard_definition_update()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'workflow.definitions rows cannot be deleted'
            USING ERRCODE = 'check_violation';
    END IF;
    IF NEW.definition_id <> OLD.definition_id OR NEW.kind <> OLD.kind THEN
        RAISE EXCEPTION 'workflow.definitions identity and kind are immutable'
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION workflow.guard_definition_revision_insert()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    expected integer;
BEGIN
    PERFORM pg_advisory_xact_lock(
        hashtextextended('workflow:revision:' || NEW.definition_id::text, 0));
    SELECT COALESCE(MAX(revision), 0) + 1 INTO expected
    FROM workflow.definition_revisions
    WHERE definition_id = NEW.definition_id;
    IF NEW.revision <> expected THEN
        RAISE EXCEPTION 'workflow revision must be contiguous: expected %, got %',
            expected, NEW.revision
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION workflow.guard_run_update()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'workflow.runs rows cannot be deleted'
            USING ERRCODE = 'check_violation';
    END IF;
    IF OLD.status IN ('completed','exited','cancelled','failed') THEN
        RAISE EXCEPTION 'terminal workflow runs are immutable'
            USING ERRCODE = 'check_violation';
    END IF;
    IF NEW.definition_id <> OLD.definition_id
       OR NEW.revision <> OLD.revision
       OR NEW.input <> OLD.input
       OR NEW.started_at <> OLD.started_at THEN
        RAISE EXCEPTION 'workflow run definition pin and input are immutable'
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION workflow.guard_history_insert()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    expected bigint;
BEGIN
    PERFORM pg_advisory_xact_lock(
        hashtextextended('workflow:history:' || NEW.run_id::text, 0));
    SELECT COALESCE(MAX(seq), 0) + 1 INTO expected
    FROM workflow.history_events
    WHERE run_id = NEW.run_id;
    IF NEW.seq <> expected THEN
        RAISE EXCEPTION 'workflow history must be contiguous: expected %, got %',
            expected, NEW.seq
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS workflow_definitions_guard ON workflow.definitions;
CREATE TRIGGER workflow_definitions_guard
    BEFORE UPDATE OR DELETE ON workflow.definitions
    FOR EACH ROW EXECUTE FUNCTION workflow.guard_definition_update();

DROP TRIGGER IF EXISTS workflow_definition_revisions_insert ON workflow.definition_revisions;
CREATE TRIGGER workflow_definition_revisions_insert
    BEFORE INSERT ON workflow.definition_revisions
    FOR EACH ROW EXECUTE FUNCTION workflow.guard_definition_revision_insert();

DROP TRIGGER IF EXISTS workflow_definition_revisions_immutable ON workflow.definition_revisions;
CREATE TRIGGER workflow_definition_revisions_immutable
    BEFORE UPDATE OR DELETE ON workflow.definition_revisions
    FOR EACH ROW EXECUTE FUNCTION workflow.reject_mutation();

DROP TRIGGER IF EXISTS workflow_runs_guard ON workflow.runs;
CREATE TRIGGER workflow_runs_guard
    BEFORE UPDATE OR DELETE ON workflow.runs
    FOR EACH ROW EXECUTE FUNCTION workflow.guard_run_update();

DROP TRIGGER IF EXISTS workflow_history_events_insert ON workflow.history_events;
CREATE TRIGGER workflow_history_events_insert
    BEFORE INSERT ON workflow.history_events
    FOR EACH ROW EXECUTE FUNCTION workflow.guard_history_insert();

DROP TRIGGER IF EXISTS workflow_history_events_immutable ON workflow.history_events;
CREATE TRIGGER workflow_history_events_immutable
    BEFORE UPDATE OR DELETE ON workflow.history_events
    FOR EACH ROW EXECUTE FUNCTION workflow.reject_mutation();

COMMENT ON TABLE workflow.definitions IS
  'WF-001 workflow definitions with active revision pointer; follow-up revisions are immutable.';
COMMENT ON TABLE workflow.definition_revisions IS
  'WF-001 immutable versioned workflow definition revisions (append-only, content checksum, 256 KiB cap).';
COMMENT ON TABLE workflow.runs IS
  'WF-001 workflow runs pinned to a definition revision with leased/fenced state transitions.';
COMMENT ON TABLE workflow.history_events IS
  'WF-001 append-only, contiguous per-run history; replay source of truth.';
COMMENT ON TABLE workflow.signals IS
  'WF-001 deduped durable signals delivered to waiting runs.';
COMMENT ON TABLE workflow.dead_task_handling IS
  'WF-001 marker for dead workflow tasks already handled by the sweep; ops.tasks rows remain status = dead for observability.';
