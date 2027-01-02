#!/usr/bin/env bash
# Preserve existing development data created from the pre-release baseline v1
# (HEAD e2653a6) while moving to the cleaned baseline v1. The project is
# unreleased, so the migration chain was squashed in place and the migration
# ledger checksum changes; this script applies only the catalog delta and
# updates the recorded checksum without dropping data.
#
# Refuses to run unless the ledger matches the known old baseline checksum.
# Never run this against production; back up first. Use a disposable database
# for rehearsals.
set -euo pipefail

old_checksum="02cac0438e8d093e3fafadc8438034e3e7dc1e786baae81965c70053efd82990"
expected_new_checksum="f334cb6400f2a9c0686880fe0fd2500b245f77c162aba05f77374ad865817dfe"
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
baseline="$root/crates/migrators/migrations/0001_initial_schema.sql"
url="${OPENENGAGE_DATABASE_URL:-${DATABASE_URL:-}}"
psql_bin="${OPENENGAGE_PSQL:-psql}"

if [[ -z "$url" ]]; then
    echo "error: set OPENENGAGE_DATABASE_URL or DATABASE_URL" >&2
    exit 2
fi
if command -v sha256sum >/dev/null 2>&1; then
    new_checksum="$(sha256sum "$baseline" | awk '{print $1}')"
else
    new_checksum="$(shasum -a 256 "$baseline" | awk '{print $1}')"
fi
if [[ ! "$new_checksum" =~ ^[0-9a-f]{64}$ ]]; then
    echo "error: could not hash $baseline" >&2
    exit 2
fi
if [[ "$new_checksum" != "$expected_new_checksum" ]]; then
    echo "error: refusing to modify database: current baseline checksum is '${new_checksum}', expected reviewed target '${expected_new_checksum}'" >&2
    exit 2
fi

recorded="$("$psql_bin" -X -q -At "$url" -c \
    "SELECT checksum FROM app.schema_migrations WHERE version = 1 AND name = 'initial_schema'")"
if [[ "$recorded" != "$old_checksum" ]]; then
    echo "error: refusing to modify database: baseline v1 checksum is '${recorded}', expected old checksum '${old_checksum}'" >&2
    exit 3
fi

"$psql_bin" -X -q -v ON_ERROR_STOP=1 "$url" <<SQL
BEGIN;
-- Preserve existing keys and add a single-successor marker for future rotations.
ALTER TABLE app.api_keys ADD COLUMN IF NOT EXISTS rotated_from uuid;
DO \$\$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'app.api_keys'::regclass
          AND conname = 'api_keys_rotated_from_fkey'
    ) THEN
        ALTER TABLE app.api_keys
            ADD CONSTRAINT api_keys_rotated_from_fkey
            FOREIGN KEY (rotated_from) REFERENCES app.api_keys (api_key_id)
            ON DELETE NO ACTION;
    END IF;
END \$\$;
CREATE UNIQUE INDEX IF NOT EXISTS api_keys_rotated_from_uidx
    ON app.api_keys (rotated_from) WHERE rotated_from IS NOT NULL;

-- Add typed, one-use retention preview consumption without rewriting run data.
ALTER TABLE ops.retention_runs
    ADD COLUMN IF NOT EXISTS preview_consumed_by uuid
        REFERENCES ops.retention_runs (run_id);
COMMENT ON COLUMN ops.retention_runs.preview_consumed_by IS
  'Execution run that atomically consumed this complete dry-run preview; NULL means unused.';
-- Reconcile preview consumption previously stored in summary JSON. Valid run
-- references become typed FKs; malformed or missing references are made
-- ineligible for execution before the old marker is removed.
UPDATE ops.retention_runs preview
   SET preview_consumed_by = execution.run_id
  FROM ops.retention_runs execution
 WHERE preview.summary->>'preview_consumed_by' = execution.run_id::text
   AND preview.preview_consumed_by IS NULL;
UPDATE ops.retention_runs
   SET summary = jsonb_set(summary, '{preview_complete}', 'false'::jsonb, true)
                 - 'preview_consumed_by'
 WHERE summary ? 'preview_consumed_by' AND preview_consumed_by IS NULL;
UPDATE ops.retention_runs
   SET summary = summary - 'preview_consumed_by'
 WHERE summary ? 'preview_consumed_by';
-- The old app can still write these bridge/dirty queues. Hold exclusive locks
-- before checking or copying so no row can arrive between preservation and DROP.
LOCK TABLE integration.delivery_bridge, integration.connector_bridge,
           delivery.custom_providers,
           delivery.provider_responses, delivery.send_ledger,
           delivery.outbound_webhook_events,
           delivery.channel_connections, delivery.channel_routes,
           segments.segment_dirty_users,
           journeys.workflow_definitions, journeys.workflow_runs,
           journeys.workflow_signal_bridge, journeys.workflow_waiter_bridge,
           journeys.workflow_trigger_runs, journeys.schedule_fanout_progress
           IN ACCESS EXCLUSIVE MODE;
DO \$workflow_lock\$
BEGIN
  IF to_regnamespace('workflow') IS NOT NULL THEN
    EXECUTE 'LOCK TABLE workflow.definitions, workflow.definition_revisions, workflow.runs, workflow.history_events, workflow.signals, workflow.dead_task_handling IN ACCESS EXCLUSIVE MODE';
  END IF;
END
\$workflow_lock\$;
-- Bind existing response captures to their owning subjects before adding the
-- cascading FK. Unmatched legacy/test captures are deleted below because they
-- cannot be associated with a subject for future erasure.
ALTER TABLE delivery.provider_responses
    ADD COLUMN IF NOT EXISTS subject_id text;
UPDATE delivery.provider_responses r
   SET subject_id = l.user_id
  FROM delivery.send_ledger l
 WHERE r.source = 'send' AND r.record_id = l.message_id
   AND r.subject_id IS NULL
   AND EXISTS (SELECT 1 FROM identity.profiles p WHERE p.user_id = l.user_id);
UPDATE delivery.provider_responses r
   SET subject_id = e.subject_id
  FROM delivery.outbound_webhook_events e
 WHERE r.source = 'webhook' AND r.record_id = e.webhook_event_id::text
   AND e.subject_id IS NOT NULL AND r.subject_id IS NULL
   AND EXISTS (SELECT 1 FROM identity.profiles p WHERE p.user_id = e.subject_id);
-- Captures without a live owner after both authoritative lookups cannot be
-- erased through a subject request. Remove them as intentional PII cleanup;
-- show the exact deletion count even though psql runs in quiet mode.
WITH removed AS (
    DELETE FROM delivery.provider_responses
    WHERE subject_id IS NULL
    RETURNING response_id
)
SELECT count(*) AS provider_response_orphans_deleted FROM removed;
DO \$provider_response_subject_fk\$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_constraint
      WHERE conrelid = 'delivery.provider_responses'::regclass
        AND conname = 'provider_responses_subject_id_fkey') THEN
    ALTER TABLE delivery.provider_responses
      ADD CONSTRAINT provider_responses_subject_id_fkey
      FOREIGN KEY (subject_id) REFERENCES identity.profiles (user_id) ON DELETE CASCADE;
  END IF;
END
\$provider_response_subject_fk\$;
CREATE INDEX IF NOT EXISTS provider_responses_subject_idx
    ON delivery.provider_responses (subject_id) WHERE subject_id IS NOT NULL;
-- Custom provider responses are no longer persisted or copied into errors.
-- Remove obsolete pointers to provider-controlled error text while preserving
-- the functional message-id/status/retryability mappings.
UPDATE delivery.custom_providers
   SET response_mapping = response_mapping - 'error_code' - 'error_message'
 WHERE response_mapping ? 'error_code' OR response_mapping ? 'error_message';
ALTER TABLE delivery.custom_providers
    DROP CONSTRAINT IF EXISTS custom_providers_response_mapping_check,
    ADD CONSTRAINT custom_providers_response_mapping_keys_check
    CHECK (jsonb_typeof(response_mapping) = 'object'
           AND response_mapping - 'provider_message_id' - 'status' - 'retryable' = '{}'::jsonb);
-- FCM legacy server keys and static APNs bearer credentials no longer have a
-- registered adapter. Preserve their rows and ciphertext for development
-- reference, but remove them from routing and make the required replacement
-- visible through connection health.
WITH removed_push AS (
  UPDATE delivery.channel_connections
     SET status = 'disabled',
         health_status = 'degraded',
         health_detail = 'legacy_push_auth_removed',
         last_test_status = 'failed',
         last_test_error = 'Legacy FCM/APNs authentication was removed; create a current provider connection.',
         last_failure_at = clock_timestamp(),
         updated_at = clock_timestamp()
   WHERE channel = 'push'
     AND (
       provider_key IN ('fcm_legacy', 'apns_legacy')
       OR (provider_key = 'fcm'
           AND (public_config->>'legacy' = 'true'
                OR public_config->>'provider_mode' = 'legacy_server_key'))
       OR (provider_key = 'apns'
           AND (public_config->>'legacy' = 'true'
                OR public_config->>'provider_mode' = 'legacy_bearer'))
     )
   RETURNING connection_id
)
UPDATE delivery.channel_routes
   SET enabled = false, is_default = false
 WHERE connection_id IN (SELECT connection_id FROM removed_push);
DO \$guard\$
DECLARE has_rows boolean;
BEGIN
  IF to_regclass('integration.delivery_bridge') IS NOT NULL THEN
    EXECUTE 'SELECT EXISTS (SELECT 1 FROM integration.delivery_bridge)' INTO has_rows;
    IF has_rows THEN
      RAISE EXCEPTION 'refusing upgrade: integration.delivery_bridge contains rows; export/reconcile them before retrying';
    END IF;
  END IF;
  IF to_regclass('integration.connector_bridge') IS NOT NULL THEN
    EXECUTE 'SELECT EXISTS (SELECT 1 FROM integration.connector_bridge)' INTO has_rows;
    IF has_rows THEN
      RAISE EXCEPTION 'refusing upgrade: integration.connector_bridge contains rows; export/reconcile them before retrying';
    END IF;
  END IF;
END
\$guard\$;
DROP TABLE IF EXISTS integration.delivery_bridge;
DROP TABLE IF EXISTS integration.connector_bridge;
-- Preserve the retired WF-002 bridge records in a read-only archive schema.
-- Their foreign keys are removed after the move so later deletion of active
-- journey rows cannot cascade into the preserved history.
DO \$journey_archive_schema\$
BEGIN
  IF to_regnamespace('journeys_legacy') IS NOT NULL THEN
    RAISE EXCEPTION 'refusing upgrade: journeys_legacy already exists; preserve/resolve the existing archive before retrying';
  END IF;
  EXECUTE 'CREATE SCHEMA journeys_legacy';
  EXECUTE 'COMMENT ON SCHEMA journeys_legacy IS ''Archived pre-release WF-002 journey bridge state; retained for development-data preservation and not read by the first-release app.''';
END
\$journey_archive_schema\$;
CREATE TABLE journeys_legacy.schedule_fanout_progress_v1 (
    signal_id uuid PRIMARY KEY,
    after_ordinal bigint NOT NULL CHECK (after_ordinal >= 0),
    completed boolean NOT NULL
);
INSERT INTO journeys_legacy.schedule_fanout_progress_v1 (signal_id, after_ordinal, completed)
SELECT signal_id, after_ordinal, completed
  FROM journeys.schedule_fanout_progress;
COMMENT ON TABLE journeys_legacy.schedule_fanout_progress_v1 IS
  'Archived values of the removed WF-002 scheduled fanout cursor fields; signal_id is retained as an opaque historical reference.';
ALTER TABLE journeys.workflow_definitions SET SCHEMA journeys_legacy;
ALTER TABLE journeys.workflow_runs SET SCHEMA journeys_legacy;
ALTER TABLE journeys.workflow_signal_bridge SET SCHEMA journeys_legacy;
ALTER TABLE journeys.workflow_waiter_bridge SET SCHEMA journeys_legacy;
ALTER TABLE journeys.workflow_trigger_runs SET SCHEMA journeys_legacy;
DO \$drop_journey_archive_fks\$
DECLARE constraint_row record;
BEGIN
  FOR constraint_row IN
    SELECT conrelid::regclass AS relation, conname
      FROM pg_constraint
     WHERE contype = 'f'
       AND conrelid IN (
         'journeys_legacy.workflow_definitions'::regclass,
         'journeys_legacy.workflow_runs'::regclass,
         'journeys_legacy.workflow_signal_bridge'::regclass,
         'journeys_legacy.workflow_waiter_bridge'::regclass,
         'journeys_legacy.workflow_trigger_runs'::regclass)
  LOOP
    EXECUTE format('ALTER TABLE %s DROP CONSTRAINT %I', constraint_row.relation, constraint_row.conname);
  END LOOP;
END
\$drop_journey_archive_fks\$;
ALTER TABLE journeys.schedule_fanout_progress
    DROP COLUMN after_ordinal,
    DROP COLUMN completed;
ALTER TABLE events.partition_policy
    DROP COLUMN IF EXISTS cutover_enabled,
    DROP COLUMN IF EXISTS max_drops;
-- Preserve pending legacy dirty-user work by materializing durable tasks
-- before dropping the legacy queue table. Empty segment_ids means all dynamic
-- segments (scope "all"); specific ids become one task per segment scope.
INSERT INTO ops.tasks (kind, payload, dedupe_key, due_at)
SELECT 'segment.dirty_user',
       jsonb_build_object(
         'user_id', d.user_id,
         'segment_ids', CASE WHEN scope.segment_id IS NULL THEN '[]'::jsonb
                             ELSE jsonb_build_array(scope.segment_id) END,
         'reason', d.reason),
       'segment.dirty_user:migrated:'
         || COALESCE(scope.segment_id::text, 'all') || ':' || d.user_id,
       d.due_at
  FROM segments.segment_dirty_users d
  LEFT JOIN LATERAL (
        SELECT NULL::uuid AS segment_id
         WHERE cardinality(d.segment_ids) = 0
        UNION ALL
        SELECT unnest(d.segment_ids)
         WHERE cardinality(d.segment_ids) > 0
  ) scope ON true
ON CONFLICT (kind, dedupe_key) DO NOTHING;
-- Due-time expiry now owns all dynamic segments. Reconcile each active
-- definition so existing memberships get evaluated and their qualifying
-- event predicates are materialized into segment_window_due. This is bounded
-- by the existing segment.reconcile worker and durable delivery.jobs queue.
UPDATE segments.segment_defs
   SET membership_status = 'pending', capture_error = NULL,
       updated_at = clock_timestamp()
 WHERE kind = 'dynamic' AND membership_origin = 'dynamic'
   AND status = 'active' AND rule IS NOT NULL;
-- Search segment generation pinning is not implemented yet. Prevent old
-- development databases from scheduling a class that would fail every run or
-- reclaim blocks still visible to readers.
UPDATE ops.retention_policies
   SET mechanism = 'manual', enabled = false,
       updated_by = 'system:migration', updated_at = clock_timestamp()
 WHERE data_class = 'search_segments';
INSERT INTO delivery.jobs (kind, payload, dedupe_key)
SELECT 'segment.reconcile',
       jsonb_build_object('segment_id', segment_id, 'rule_version', rule_version, 'run_id', NULL),
       'segment-reconcile:expiry-cutover:' || segment_id::text || ':' || rule_version::text
  FROM segments.segment_defs
 WHERE kind = 'dynamic' AND membership_origin = 'dynamic'
   AND status = 'active' AND rule IS NOT NULL
ON CONFLICT (kind, dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING;
ALTER TABLE segments.segment_defs
    DROP COLUMN IF EXISTS planner_mode,
    DROP COLUMN IF EXISTS expiry_mode;
DROP TABLE IF EXISTS segments.segment_dirty_users;
DROP TABLE IF EXISTS segments.sweep_cursor;
COMMENT ON TABLE events.partition_policy IS
  'FMT-005 row-log partition policy for horizon pre-creation and DEFAULT-partition drain.';
COMMENT ON TABLE events.partition_maintenance_log IS
  'Append-only FMT-005 partition create/move/default-alert audit (plus historical dropped rows; partition names and counts only, no PII).';
COMMENT ON TABLE integration.side_effects IS
  'INT-001 unified side-effect intents; delivery/connector workers remain on the canonical send_ledger/job paths.';
-- WF-001's generic runtime has no first-release application/API caller. Keep
-- existing development definitions, runs and history readable for reference;
-- fresh installs omit the schema. Stop the old app before this migration.
DO \$workflow_archive\$
BEGIN
  IF to_regnamespace('workflow') IS NOT NULL THEN
    IF to_regnamespace('workflow_legacy') IS NOT NULL THEN
      RAISE EXCEPTION 'refusing upgrade: workflow_legacy already exists; preserve/resolve the existing archive before retrying';
    END IF;
    EXECUTE 'ALTER SCHEMA workflow RENAME TO workflow_legacy';
    EXECUTE \$comment\$COMMENT ON SCHEMA workflow_legacy IS 'Archived pre-release WF-001 generic workflow data; the first-release app does not read this schema.'\$comment\$;
  END IF;
END
\$workflow_archive\$;
UPDATE app.schema_migrations
   SET checksum = '${new_checksum}'
 WHERE version = 1 AND name = 'initial_schema';
COMMIT;
SQL
