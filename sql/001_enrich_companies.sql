-- 001_enrich_companies.sql
-- Stage 1 (site scrape) results table and the Kestra login role for the leads database.
--
-- NOT YET APPLIED. A reviewer applies it as a superuser/owner role (for example `leads`):
--
--   docker exec -i homelab-leadsdb-postgres-1 \
--     psql -U leads -d leads -v ON_ERROR_STOP=1 -v kestra_pw='<choose a strong password>' \
--     < 001_enrich_companies.sql
--
-- The password is read from the psql variable :'kestra_pw'. It is never stored in this file.
-- Use letters and digits only, to avoid shell quoting problems.
-- Safe to re-run: the table is created only if missing, the role is created only if missing,
-- and the role password is reset to the supplied value on every run.

\set ON_ERROR_STOP on

BEGIN;

-- 1. Results table. One row per (list_id, company_id). (companies.domain is UNIQUE and lowercase,
--    so company_id and domain map 1:1; checked on list 75: 10,859 company ids = 10,859 domains.)
--    Does not touch public.list_companies (per-list verdicts, kept for a later ICP stage). Later stages add their own columns
--    (prefix them by stage, for example `s2_...`).
CREATE TABLE IF NOT EXISTS public.enrich_companies (
    list_id             bigint        NOT NULL,
    company_id          bigint        NOT NULL REFERENCES public.companies (id) ON DELETE CASCADE,
    domain              text          NOT NULL,                 -- copied from companies.domain (already lowercase there)
    company             text,                                   -- copied from companies.name
    scrape_status       text          CHECK (scrape_status IN ('OK', 'STOPPED', 'ERROR')),
    scrape_error        text,
    site_text           text,
    pages               jsonb,
    page_count          integer,
    scrape_cost_usd     numeric(12,6),
    jev_asked           boolean,
    jev_picks           integer,
    site_map_asked      boolean,
    site_map_url_count  integer,
    scrape_batch_id     text,                                   -- execution id of the s1_scrape_companies run that wrote the row (added so the summary can find "this batch")
    scrape_execution_id text,                                   -- execution id of the scrape_site subflow
    scrape_started_at   timestamptz,
    scrape_finished_at  timestamptz,
    scrape_seconds      numeric,
    updated_at          timestamptz   NOT NULL DEFAULT now(),
    CONSTRAINT enrich_companies_pkey PRIMARY KEY (list_id, company_id),
    CONSTRAINT enrich_companies_domain_lower CHECK (domain = lower(domain))
);

CREATE INDEX IF NOT EXISTS enrich_companies_domain_idx
    ON public.enrich_companies (list_id, domain);

CREATE INDEX IF NOT EXISTS enrich_companies_batch_idx
    ON public.enrich_companies (scrape_batch_id);
CREATE INDEX IF NOT EXISTS enrich_companies_status_idx
    ON public.enrich_companies (list_id, scrape_status);

COMMENT ON TABLE public.enrich_companies IS
    'Lead-enrichment results per (list_id, domain). Stage 1 = site scrape, written by Kestra flow forestleads.leadgen.s1_scrape_companies.';

REVOKE ALL ON TABLE public.enrich_companies FROM PUBLIC;

-- 2. Login role for Kestra. Created only if missing; the password is (re)set every run.
SELECT format(
    'CREATE ROLE kestra_enrich LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS CONNECTION LIMIT 20 PASSWORD %L',
    :'kestra_pw')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'kestra_enrich')
\gexec

SELECT format('ALTER ROLE kestra_enrich PASSWORD %L', :'kestra_pw')
\gexec

-- 3. Rights. Nothing beyond what is listed here.
GRANT CONNECT ON DATABASE leads TO kestra_enrich;
GRANT USAGE ON SCHEMA public TO kestra_enrich;

-- Read side. The flow reads the base tables directly (list_people is a view over exactly these).
-- list_people itself is not granted: the flow does not use it.
GRANT SELECT ON public.list_members TO kestra_enrich;
GRANT SELECT ON public.contacts     TO kestra_enrich;
GRANT SELECT ON public.companies    TO kestra_enrich;
GRANT SELECT ON public.lists        TO kestra_enrich;

-- Write side: the results table only. No DELETE, no TRUNCATE.
GRANT SELECT, INSERT, UPDATE ON public.enrich_companies TO kestra_enrich;

COMMIT;

-- Checks to run afterwards (read-only):
--   \du kestra_enrich
--   SELECT table_name, string_agg(privilege_type, ',' ORDER BY privilege_type)
--     FROM information_schema.role_table_grants
--    WHERE grantee = 'kestra_enrich' GROUP BY 1 ORDER BY 1;
--   -- expected: companies SELECT ; contacts SELECT ; enrich_companies INSERT,SELECT,UPDATE ; list_members SELECT ; lists SELECT
--   SET ROLE kestra_enrich; SELECT count(*) FROM public.list_members WHERE list_id = 75; RESET ROLE;

-- ---------------------------------------------------------------------------------------------
-- ROLLBACK (commented out on purpose). Run as the owner role. This DELETES all stage 1 results.
-- ---------------------------------------------------------------------------------------------
-- BEGIN;
-- REVOKE ALL ON public.enrich_companies FROM kestra_enrich;
-- REVOKE ALL ON public.list_members, public.contacts, public.companies, public.lists FROM kestra_enrich;
-- REVOKE USAGE ON SCHEMA public FROM kestra_enrich;
-- REVOKE CONNECT ON DATABASE leads FROM kestra_enrich;
-- DROP TABLE IF EXISTS public.enrich_companies;
-- DROP ROLE IF EXISTS kestra_enrich;
-- COMMIT;
