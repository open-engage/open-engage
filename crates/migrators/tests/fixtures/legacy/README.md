# Frozen pre-MIG-002 legacy fixtures

These files are immutable snapshots of the schema and upgrade paths that shipped
before the versioned SQL chain. They are test fixtures only; runtime code never
reads them. Do not edit them to make a test pass — a real legacy database still
contains the old bytes.

All files were extracted from commits reachable from the pre-MIG-002 base
`37f5a2a` with `git show <commit>:<path>`.

| File | Source commit/path | Meaning |
| --- | --- | --- |
| `baseline_ddl.sql` | `cd706af:docs/specs/02-database-schema.sql` | Original baseline DDL body (the new `0001_initial_schema.sql` has updated header/footer comments only). |
| `pre_upgrade_ddl.sql` | `79bbaee:docs/specs/02-database-schema.sql` | Historical DDL before the upgrade constants were added; contains the inline `profiles_tags_check` constraint. |
| `head_ddl.sql` | `37f5a2a:docs/specs/02-database-schema.sql` | Embedded DDL at the MIG-002 base (`open_engage_migrators::DDL`). It is stale relative to the migration chain (for example it lacks `app.role_permissions`). |
| `upgrades/*.sql` | `37f5a2a:crates/migrators/src/lib.rs` and `event_volume.rs` | Exact contents of the old `*_UPGRADE` Rust string constants. |
| `framework_history.sql` | `37f5a2a:apps/openengage/database/migrations/*.rs` | The framework `public.migrations` rows produced by the old 12 framework migrations. |

SHA-256 of the archived files:

```
215ba3b205767001ba274dff34a628a94938c7188746e24e0bc9239bf3dcd5d6  baseline_ddl.sql
47bd5e73f8fbc7eb02183fc1ae2f5c414a6259fe8cbde2be4d9d165924ac6b02  pre_upgrade_ddl.sql
564f512c014f09ec87771c9dba132e6d89c9963962331aa2282bc22ac411135f  head_ddl.sql
7ee52080bf1db7d12367bc62ed8897078492b8a3d62e72287831d405f75ff84c  framework_history.sql
```

Old paths reproduced by the runner tests:

1. **Old embedded fresh install**: `head_ddl.sql` plus the subset of
   `upgrades/` that old `up()` applied to fresh installations:
   versions 6–14 (dashboard parity through event volume).
2. **Old embedded upgrade install**: `pre_upgrade_ddl.sql` plus old upgrade
   constants versions 2–14.
3. **Partial legacy prefix**: `pre_upgrade_ddl.sql` plus old upgrade constants
   versions 2–8, then the new chain from version 9.
4. **Old framework install**: `head_ddl.sql` plus old upgrade constants
   versions 2–13 (the 12 framework migrations), with `framework_history.sql`
   recorded in `public.migrations`. Event volume was in `head_ddl.sql`, not a
   framework migration.
5. **DDL-only snapshots**: `baseline_ddl.sql` alone is a real version-1
   baseline; `head_ddl.sql` alone is a stale, non-contiguous legacy schema and
   must be rejected by fail-closed adoption.
