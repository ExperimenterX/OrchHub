-- Read-only verification of service isolation. Run as the admin role after bootstrap:
--   psql "$ADMIN_DATABASE_URL" -v ON_ERROR_STOP=1 -f db/verify_isolation.sql
-- Every row of the result must have has_usage = false for foreign schemas and true only for the owner's own schema.
SELECT r.role_name,
       s.schema_name,
       has_schema_privilege(r.role_name, s.schema_name, 'USAGE') AS has_usage,
       has_schema_privilege(r.role_name, s.schema_name, 'CREATE') AS has_create,
       (r.schema_name = s.schema_name) AS is_owner_schema
FROM (VALUES ('svc_gateway','identity'), ('svc_orchestration','orchestration'), ('svc_email','integrations'),
             ('svc_ai','ai'), ('svc_application','applications')) AS r(role_name, schema_name)
CROSS JOIN (VALUES ('identity'), ('orchestration'), ('integrations'), ('ai'), ('applications'), ('public')) AS s(schema_name)
ORDER BY r.role_name, s.schema_name;

-- Data API roles (Supabase) must have no access to service schemas. Expect zero rows.
SELECT r.rolname AS data_api_role, n.nspname AS schema_name, 'schema usage' AS leak
FROM pg_roles r CROSS JOIN pg_namespace n
WHERE r.rolname IN ('anon','authenticated','service_role')
  AND n.nspname IN ('identity','orchestration','integrations','ai','applications')
  AND has_schema_privilege(r.rolname, n.nspname, 'USAGE')
UNION ALL
SELECT r.rolname, n.nspname || '.' || c.relname, 'table privilege'
FROM pg_roles r CROSS JOIN pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE r.rolname IN ('anon','authenticated','service_role')
  AND n.nspname IN ('identity','orchestration','integrations','ai','applications') AND c.relkind IN ('r','p','v')
  AND has_table_privilege(r.rolname, c.oid, 'SELECT,INSERT,UPDATE,DELETE');

-- Tables without row level security (run db/harden.sql). Expect zero rows once the services have migrated.
SELECT n.nspname AS schema_name, c.relname AS table_without_rls
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname IN ('identity','orchestration','integrations','ai','applications') AND c.relkind IN ('r','p') AND NOT c.relrowsecurity;
