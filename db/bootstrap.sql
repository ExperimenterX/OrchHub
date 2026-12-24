-- OrchHub database bootstrap: one schema + one restricted login role per service.
-- Run ONCE per database as an admin role (local compose: the db-init service; Supabase: the `postgres` role via psql),
-- and again whenever you rotate a password. It is idempotent and NON-DESTRUCTIVE: it never drops or truncates anything.
--
--   psql "$ADMIN_DATABASE_URL" -v ON_ERROR_STOP=1 \
--     -v gateway_pw=... -v orchestration_pw=... -v email_pw=... -v ai_pw=... -v application_pw=... -f db/bootstrap.sql
--
-- Passwords are supplied on the command line / environment, never stored in this file.
--
-- Ownership (service -> role -> schema):
--   API Gateway (identity module)  svc_gateway        identity
--   Orchestration Service          svc_orchestration  orchestration
--   Email Integration Service      svc_email          integrations
--   AI Service                     svc_ai             ai
--   Application Service            svc_application    applications
--
-- Each role owns exactly one schema, has `search_path` set to it, can CONNECT, and has NO privilege on any other schema
-- (including `public`). There are no cross-schema foreign keys and no cross-service table access. Tables are created
-- by each service's own versioned migrations (backend/internal/services/<svc>/migrations/*.sql), run by that service
-- as its own role at startup.
--
-- Supabase: use only the PostgreSQL database. Supabase Auth/Realtime/Storage and the generated REST (PostgREST/GraphQL)
-- API are not used; do NOT add these schemas to "Exposed schemas" in the API settings.
--
-- Legacy schemas from the first local iteration (gateway, email, application) are NOT touched by this script.

\set ON_ERROR_STOP on

CREATE TEMP TABLE svc(role_name text PRIMARY KEY, schema_name text NOT NULL UNIQUE, pw text NOT NULL);
INSERT INTO svc VALUES
  ('svc_gateway',       'identity',      :'gateway_pw'),
  ('svc_orchestration', 'orchestration', :'orchestration_pw'),
  ('svc_email',         'integrations',  :'email_pw'),
  ('svc_ai',            'ai',            :'ai_pw'),
  ('svc_application',   'applications',  :'application_pw');

-- 1. login roles (no superuser, no createdb/createrole, no BYPASSRLS, no replication)
SELECT format('CREATE ROLE %I LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD %L', role_name, pw)
  FROM svc WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = svc.role_name) \gexec
SELECT format('ALTER ROLE %I PASSWORD %L', role_name, pw) FROM svc \gexec

-- Managed Postgres (Supabase) lets `postgres` create objects owned by another role only if it is a member.
SELECT format('GRANT %I TO CURRENT_USER', role_name) FROM svc WHERE current_user <> role_name \gexec

-- 2. service-owned schemas
SELECT format('CREATE SCHEMA IF NOT EXISTS %I AUTHORIZATION %I', schema_name, role_name) FROM svc \gexec
SELECT format('ALTER SCHEMA %I OWNER TO %I', schema_name, role_name) FROM svc \gexec
SELECT format('ALTER ROLE %I SET search_path = %I', role_name, schema_name) FROM svc \gexec

-- 3. nothing is shared: close the public schema and let each role connect, nothing more
REVOKE ALL ON SCHEMA public FROM PUBLIC;
SELECT format('GRANT CONNECT ON DATABASE %I TO %I', current_database(), role_name) FROM svc \gexec
SELECT format('REVOKE ALL ON SCHEMA public FROM %I', role_name) FROM svc \gexec

-- Each schema is owned by its role and has no grants to anyone else (PUBLIC included).
SELECT format('REVOKE ALL ON SCHEMA %I FROM PUBLIC', schema_name) FROM svc \gexec

-- 4. hosted Postgres (Supabase): keep the generated Data API roles (anon, authenticated, service_role) completely away
--    from the service schemas, now and for objects the service roles create later. Skipped on databases without those roles.
DO $$
DECLARE r text; s record;
BEGIN
  FOR s IN SELECT role_name, schema_name FROM svc LOOP
    FOREACH r IN ARRAY ARRAY['anon','authenticated','service_role'] LOOP
      IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r) THEN
        EXECUTE format('REVOKE ALL ON SCHEMA %I FROM %I', s.schema_name, r);
        EXECUTE format('REVOKE ALL ON ALL TABLES IN SCHEMA %I FROM %I', s.schema_name, r);
        EXECUTE format('REVOKE ALL ON ALL SEQUENCES IN SCHEMA %I FROM %I', s.schema_name, r);
        EXECUTE format('REVOKE ALL ON ALL FUNCTIONS IN SCHEMA %I FROM %I', s.schema_name, r);
        EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I REVOKE ALL ON TABLES FROM %I', s.role_name, s.schema_name, r);
        EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I REVOKE ALL ON SEQUENCES FROM %I', s.role_name, s.schema_name, r);
        EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I REVOKE ALL ON FUNCTIONS FROM %I', s.role_name, s.schema_name, r);
      END IF;
    END LOOP;
  END LOOP;
END $$;

-- A service role can never read another service's schema even if it were granted by mistake later: this is explicit and
-- verifiable (db/verify_isolation.sql, backend/internal/architecture). After the services have migrated, also run
-- db/harden.sql (row level security on every service table as defence in depth).
