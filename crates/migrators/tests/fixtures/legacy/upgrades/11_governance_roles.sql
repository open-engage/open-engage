
UPDATE app.role_permissions
SET can_admin = true, can_author = true, version = version + 1,
    updated_at = clock_timestamp(), updated_by = 'migration:governance_roles'
WHERE role = 'growth' AND version = 1 AND can_admin = false AND can_author = true
  AND can_read = true AND can_import = true AND can_dlq_retry = false
  AND can_privacy_erase = false;
