-- Defence in depth for hosted Postgres. Run as the admin role AFTER the services have applied their migrations, and again
-- whenever a migration adds tables (idempotent, non-destructive):
--   psql "$ADMIN_DATABASE_URL" -v ON_ERROR_STOP=1 -f db/harden.sql
--
-- Enables row level security (no policies) on every table of the five service schemas. The owning service role is the
-- table owner and therefore unaffected (no FORCE), while any other role that could ever reach a table through a
-- misconfigured grant (e.g. Supabase's anon / authenticated Data API roles) sees nothing.
DO $$
DECLARE t record;
BEGIN
  FOR t IN
    SELECT n.nspname AS s, c.relname AS r
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname IN ('identity','orchestration','integrations','ai','applications')
      AND c.relkind IN ('r','p') AND NOT c.relrowsecurity
  LOOP
    EXECUTE format('ALTER TABLE %I.%I ENABLE ROW LEVEL SECURITY', t.s, t.r);
  END LOOP;
END $$;
