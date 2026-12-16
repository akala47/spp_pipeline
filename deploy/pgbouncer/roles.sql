-- Roles for the applications that read the database through PgBouncer.
-- Run as the superuser (postgres) in database spp; install.sh does this.
-- Safe to run again. Run it again after a pg_restore.
--
--   spp_read        group: SELECT on all pipeline tables. No login.
--   app_<name>      one login for each application, a member of spp_read
--                   (add-app.sh makes these)
--   pgbouncer_auth  PgBouncer uses it to look up the application passwords

\set ON_ERROR_STOP on
BEGIN;

SELECT 'CREATE ROLE spp_read NOLOGIN'
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'spp_read') \gexec
SELECT 'CREATE ROLE pgbouncer_auth LOGIN NOINHERIT'
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pgbouncer_auth') \gexec

GRANT CONNECT ON DATABASE :"DBNAME" TO spp_read, pgbouncer_auth;
GRANT USAGE ON SCHEMA public TO spp_read;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO spp_read;
-- Tables and monthly partitions that the pipeline makes later:
ALTER DEFAULT PRIVILEGES FOR ROLE spp IN SCHEMA public
    GRANT SELECT ON TABLES TO spp_read;

CREATE SCHEMA IF NOT EXISTS pgbouncer;
ALTER SCHEMA pgbouncer OWNER TO CURRENT_USER;
REVOKE ALL ON SCHEMA pgbouncer FROM PUBLIC;
GRANT USAGE ON SCHEMA pgbouncer TO pgbouncer_auth;

-- The password hash of one application login. Returns no row for the owner
-- role, superusers, expired logins and all roles outside spp_read.
CREATE OR REPLACE FUNCTION pgbouncer.get_auth(p_user text)
RETURNS TABLE (usename text, passwd text)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT a.rolname::text, a.rolpassword
    FROM pg_authid a
    WHERE a.rolname = p_user
      AND a.rolcanlogin
      AND NOT a.rolsuper
      AND (a.rolvaliduntil IS NULL OR a.rolvaliduntil > now())
      AND pg_has_role(a.oid, 'spp_read', 'MEMBER')
$$;
-- A restore as spp makes spp the owner, and the function then cannot read
-- pg_authid. Set the owner each time.
ALTER FUNCTION pgbouncer.get_auth(text) OWNER TO CURRENT_USER;
REVOKE ALL ON FUNCTION pgbouncer.get_auth(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION pgbouncer.get_auth(text) TO pgbouncer_auth;

COMMIT;
