# Upgrade / rollback runbook

Symptoms: new release deploy, schema/version mismatch, readiness schema error.
Preconditions: PostgreSQL 18 reachable; backup taken; `OPENENGAGE_TEST_DATABASE_URL`
only for disposable rehearsal. Commands:
`openengage migrate up` (single baseline chain), `openengage migrate status`.
Verification: readiness `/up` 200, `schema_ready`, parity gate guard tests,
dashboard smoke. Rollback: flip `OPENENGAGE_COMPAT_<CAPABILITY>=legacy` (see
`docs/engineering/migration/rollback-strategy.md`); schema is additive/forward
only — do not downgrade migration ledger; restore from backup only on data
corruption (see backup-restore-runbook). Escalate schema abort loudly; never
edit migration checksums. Rehearsal evidence: PROD-003 upgrade procedure
(`docs/operations/upgrade-notes-validation.md`), deferred populated drill.
