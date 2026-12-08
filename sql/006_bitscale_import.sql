-- 006: load the Bitscale V4.0 results (rows 1 to 10k) into list_members for list 75. Option B: UPDATE only, no new rows in shared tables.
-- APPLIED 2026-12-07 as role leads (owner). History: run 1 (expected=10000) updated 10000 rows but loaded blank cells as NULL; run 2 (expected=6091) corrected 6091 rows after FORCE_NOT_NULL was added; run 3 (expected=0) proved idempotency. A fresh run on an empty list_members needs expected=10000. Run as:
--   docker cp bitscale_stage_10k.csv homelab-leadsdb-postgres-1:/tmp/bitscale_stage_10k.csv
--   docker exec -i homelab-leadsdb-postgres-1 psql -U leads -d leads -v ON_ERROR_STOP=1 -v expected=10000 < 006_bitscale_import.sql
--   (re-run for the idempotency check with -v expected=0; expect 0 rows updated)
-- The stage CSV (rn, contact_id, first_name, website, primary_service, final_email, apollo_email, status1, personalization,
-- case_study_line, achievement_line, variable_1, icp_fit, icp_gate, icp_reason, icp_conf, apollo_bouncer, grid_matched)
-- was built locally: results CSV row n == import CSV row n (Contact ID), and fit/gate/reason/confidence/Apollo-Bouncer
-- were READ (no run, no credits) from the Bitscale grid 66f7b06a-8a87-44f6-8554-6bb52fb1e9dc, matched by contact_id
-- (the grid's Source column carries contact_id) and checked on first name + website + email per row (10,000 of 10,000 matched, 0 failed).
-- It contains emails: never commit it. Delete it from lip5i /tmp and the container /tmp afterwards.
--
-- ROLLBACK NOTES
--   Undo the data:  UPDATE public.list_members SET bitscale_row=NULL, bitscale_batch=NULL, ... (every bitscale_* column = NULL)
--                   WHERE list_id=75 AND bucket='bitscale-enriched';         -- expect 10000
--   Undo the view:  DROP VIEW IF EXISTS public.v_list75_compare;
--   Undo the DDL:   ALTER TABLE public.list_members DROP COLUMN bitscale_row, DROP COLUMN bitscale_batch, ... (all 24 bitscale_* columns);
--   Original columns never change; prove it against the backup (expect 0):
--     SELECT count(*) FROM public.list_members lm JOIN public.bak_list_members_75_bitscale_20261207 b USING (list_id, contact_id)
--      WHERE (lm.bucket, lm.fit, lm.tier, lm.score, lm.rank, lm.confidence, lm.flags, lm.reason, lm.evidence, lm.added_at)
--            IS DISTINCT FROM (b.bucket, b.fit, b.tier, b.score, b.rank, b.confidence, b.flags, b.reason, b.evidence, b.added_at);
--   Drop the backup only when no longer needed: DROP TABLE public.bak_list_members_75_bitscale_20261207;
--   contacts, companies, contact_emails and every other table are never written by this file.

\set ON_ERROR_STOP on
\if :{?expected}
\else
\set expected 10000
\endif

-- ---------------------------------------------------------------------------------------------
-- 1. DDL (additive, nullable, instant). Own transaction.
-- ---------------------------------------------------------------------------------------------
BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE public.list_members
  ADD COLUMN IF NOT EXISTS bitscale_row                    int,
  ADD COLUMN IF NOT EXISTS bitscale_batch                  text,
  ADD COLUMN IF NOT EXISTS bitscale_loaded_at              timestamptz,
  ADD COLUMN IF NOT EXISTS bitscale_primary_service        text,
  ADD COLUMN IF NOT EXISTS bitscale_icp_fit                boolean,
  ADD COLUMN IF NOT EXISTS bitscale_icp_gate               text,
  ADD COLUMN IF NOT EXISTS bitscale_icp_reason             text,
  ADD COLUMN IF NOT EXISTS bitscale_icp_confidence         numeric(5,4),
  ADD COLUMN IF NOT EXISTS bitscale_apollo_status          text,     -- Bouncer verdict on the Apollo email (grid column Status)
  ADD COLUMN IF NOT EXISTS bitscale_final_email            text,
  ADD COLUMN IF NOT EXISTS bitscale_email_source           text,     -- apollo | trykitt
  ADD COLUMN IF NOT EXISTS bitscale_email_status           text,     -- deliverable when a final email exists
  ADD COLUMN IF NOT EXISTS bitscale_trykitt_status         text,     -- Bouncer verdict on the TryKitt email (grid Status 1)
  ADD COLUMN IF NOT EXISTS bitscale_personalization        text,
  ADD COLUMN IF NOT EXISTS bitscale_personalization_source text,     -- case_study | achievement | generic
  ADD COLUMN IF NOT EXISTS bitscale_case_study_line        text,
  ADD COLUMN IF NOT EXISTS bitscale_achievement_line       text,
  ADD COLUMN IF NOT EXISTS bitscale_variable_1             text,
  ADD COLUMN IF NOT EXISTS bitscale_final_status           text,     -- READY | STOPPED
  ADD COLUMN IF NOT EXISTS bitscale_stop_reason            text,
  ADD COLUMN IF NOT EXISTS bitscale_dup_of_contact         bigint,
  ADD COLUMN IF NOT EXISTS bitscale_email_conflict         boolean,  -- TRUE: final email belongs to another contact, or is not in the DB. Not ready.
  ADD COLUMN IF NOT EXISTS bitscale_email_conflict_type    text,     -- owned_by_other_contact | not_in_db
  ADD COLUMN IF NOT EXISTS bitscale_email_owner_contact    bigint;   -- the contact that owns the email today
COMMIT;

-- ---------------------------------------------------------------------------------------------
-- 2. Backup of the rows about to change. Own transaction. Skipped if it already exists.
-- ---------------------------------------------------------------------------------------------
SELECT to_regclass('public.bak_list_members_75_bitscale_20261207') IS NULL AS need_backup \gset
\if :need_backup
BEGIN;
CREATE TABLE public.bak_list_members_75_bitscale_20261207 AS
  SELECT * FROM public.list_members WHERE list_id = 75 AND bucket = 'bitscale-enriched';
DO $$ BEGIN
  IF (SELECT count(*) FROM public.bak_list_members_75_bitscale_20261207) <> 10000 THEN RAISE EXCEPTION 'backup is not 10000 rows'; END IF;
END $$;
COMMIT;
\endif

-- ---------------------------------------------------------------------------------------------
-- 3. The load. One transaction. Any failed assert raises and rolls everything back.
-- ---------------------------------------------------------------------------------------------
BEGIN;
SET LOCAL lock_timeout = '10s';
SELECT set_config('app.expected', :'expected', true);

DO $$ BEGIN
  IF EXISTS (SELECT 1 FROM public.enrich_conveyor WHERE list_id = 75 AND enabled) THEN
    RAISE EXCEPTION 'conveyor enabled for list 75';
  END IF;
END $$;

CREATE TEMP TABLE cnt_before AS
SELECT 'contacts' t, count(*) n FROM public.contacts
UNION ALL SELECT 'companies', count(*) FROM public.companies
UNION ALL SELECT 'contact_emails', count(*) FROM public.contact_emails
UNION ALL SELECT 'list_members', count(*) FROM public.list_members
UNION ALL SELECT 'list_companies', count(*) FROM public.list_companies
UNION ALL SELECT 'enrich_people', count(*) FROM public.enrich_people
UNION ALL SELECT 'enrich_companies', count(*) FROM public.enrich_companies
UNION ALL SELECT 'personalization', count(*) FROM public.personalization;

CREATE TEMP TABLE stg (
  rn int PRIMARY KEY, contact_id bigint NOT NULL, first_name text, website text, primary_service text,
  final_email text, apollo_email text, status1 text, personalization text, case_study_line text,
  achievement_line text, variable_1 text, icp_fit text, icp_gate text, icp_reason text, icp_conf text,
  apollo_bouncer text, grid_matched text);
-- FORCE_NOT_NULL: blank CSV cells must load as '' (not NULL), the rules below test final_email = ''.
\copy stg FROM '/tmp/bitscale_stage_10k.csv' WITH (FORMAT csv, HEADER true, FORCE_NOT_NULL (first_name, website, primary_service, final_email, apollo_email, status1, personalization, case_study_line, achievement_line, variable_1, icp_fit, icp_gate, icp_reason, icp_conf, apollo_bouncer, grid_matched))

DO $$ BEGIN
  IF (SELECT count(*) FROM stg WHERE final_email IS NULL OR variable_1 IS NULL OR apollo_email IS NULL) > 0 THEN RAISE EXCEPTION 'stage has NULL text cells'; END IF;
  IF (SELECT count(*) FROM stg) <> 10000 THEN RAISE EXCEPTION 'stage is not 10000 rows'; END IF;
  IF (SELECT count(DISTINCT contact_id) FROM stg) <> 10000 THEN RAISE EXCEPTION 'duplicate contact ids in stage'; END IF;
  IF (SELECT count(*) FROM stg WHERE grid_matched <> 't') > 0 THEN RAISE EXCEPTION 'stage rows without a verified grid match'; END IF;
  IF (SELECT count(*) FROM stg s JOIN public.list_members lm
        ON lm.contact_id = s.contact_id AND lm.list_id = 75 AND lm.bucket = 'bitscale-enriched') <> 10000
  THEN RAISE EXCEPTION 'stage does not match 10000 list 75 bitscale-enriched rows'; END IF;
END $$;

-- ownership + duplicate resolution
CREATE TEMP TABLE resolved AS
SELECT s.*,
  row_number() OVER (PARTITION BY NULLIF(s.final_email,'') ORDER BY s.rn) AS email_rank,
  (SELECT ce.contact_id FROM public.contact_emails ce WHERE ce.email = s.final_email AND s.final_email <> '') AS email_owner,
  (SELECT min(s2.contact_id) FROM stg s2 WHERE s2.final_email = s.final_email AND s.final_email <> '' AND s2.rn < s.rn) AS first_dup_contact
FROM stg s;

CREATE TEMP TABLE calc AS
SELECT r.*,
  CASE WHEN r.final_email = '' THEN NULL
       WHEN r.email_owner IS NULL THEN 'not_in_db'
       WHEN r.email_owner <> r.contact_id THEN 'owned_by_other_contact' END AS conflict_type,
  CASE WHEN r.final_email = ''                                                        THEN 'STOPPED'
       WHEN r.icp_fit IS DISTINCT FROM 'true'                                         THEN 'STOPPED'
       WHEN r.variable_1 = '' OR r.personalization = '' OR r.first_name = ''          THEN 'STOPPED'
       WHEN r.email_owner IS NULL OR r.email_owner <> r.contact_id                    THEN 'STOPPED'
       WHEN r.email_rank > 1                                                          THEN 'STOPPED'
       ELSE 'READY' END AS fstatus,
  CASE WHEN r.final_email = ''                                                        THEN 'no sendable email'
       WHEN r.icp_fit IS DISTINCT FROM 'true'                                         THEN 'not icp fit'
       WHEN r.variable_1 = '' OR r.personalization = '' OR r.first_name = ''          THEN 'missing personalization or variable'
       WHEN r.email_owner IS NULL                                                     THEN 'email not in DB'
       WHEN r.email_owner <> r.contact_id                                             THEN 'email belongs to another contact'
       WHEN r.email_rank > 1                                                          THEN 'duplicate email'
       END AS freason
FROM resolved r;

-- the update. UPDATE only, on the existing primary key (list_id, contact_id). Idempotent via IS DISTINCT FROM.
DO $$
DECLARE n bigint; want bigint := current_setting('app.expected')::bigint;
BEGIN
  UPDATE public.list_members lm SET
    bitscale_row = c.rn,
    bitscale_batch = 'apollo-bitscale-v4-20261207-r1-10k',
    bitscale_loaded_at = now(),
    bitscale_primary_service = NULLIF(c.primary_service,''),
    bitscale_icp_fit = NULLIF(c.icp_fit,'')::boolean,
    bitscale_icp_gate = NULLIF(c.icp_gate,''),
    bitscale_icp_reason = NULLIF(c.icp_reason,''),
    bitscale_icp_confidence = NULLIF(c.icp_conf,'')::numeric,
    bitscale_apollo_status = NULLIF(c.apollo_bouncer,''),
    bitscale_final_email = NULLIF(c.final_email,''),
    bitscale_email_source = CASE WHEN c.final_email = '' THEN NULL WHEN c.final_email = c.apollo_email THEN 'apollo' ELSE 'trykitt' END,
    bitscale_email_status = CASE WHEN c.final_email <> '' THEN 'deliverable' END,
    bitscale_trykitt_status = NULLIF(c.status1,''),
    bitscale_personalization = CASE WHEN c.final_email <> '' THEN NULLIF(c.personalization,'') END,
    bitscale_personalization_source = CASE WHEN c.final_email = '' THEN NULL
        WHEN c.case_study_line <> '' THEN 'case_study' WHEN c.achievement_line <> '' THEN 'achievement' ELSE 'generic' END,
    bitscale_case_study_line = NULLIF(c.case_study_line,''),
    bitscale_achievement_line = NULLIF(c.achievement_line,''),
    bitscale_variable_1 = NULLIF(c.variable_1,''),
    bitscale_final_status = c.fstatus,
    bitscale_stop_reason = c.freason,
    bitscale_dup_of_contact = COALESCE(c.first_dup_contact, CASE WHEN c.email_owner <> c.contact_id THEN c.email_owner END),
    bitscale_email_conflict = (c.conflict_type IS NOT NULL),
    bitscale_email_conflict_type = c.conflict_type,
    bitscale_email_owner_contact = c.email_owner
  FROM calc c
  WHERE lm.list_id = 75 AND lm.bucket = 'bitscale-enriched' AND lm.contact_id = c.contact_id
    AND (lm.bitscale_batch IS DISTINCT FROM 'apollo-bitscale-v4-20261207-r1-10k'
      OR lm.bitscale_row IS DISTINCT FROM c.rn
      OR lm.bitscale_final_email IS DISTINCT FROM NULLIF(c.final_email,'')
      OR lm.bitscale_variable_1 IS DISTINCT FROM NULLIF(c.variable_1,'')
      OR lm.bitscale_final_status IS DISTINCT FROM c.fstatus
      OR lm.bitscale_stop_reason IS DISTINCT FROM c.freason
      OR lm.bitscale_icp_fit IS DISTINCT FROM NULLIF(c.icp_fit,'')::boolean
      OR lm.bitscale_icp_gate IS DISTINCT FROM NULLIF(c.icp_gate,'')
      OR lm.bitscale_apollo_status IS DISTINCT FROM NULLIF(c.apollo_bouncer,'')
      OR lm.bitscale_email_conflict_type IS DISTINCT FROM c.conflict_type);
  GET DIAGNOSTICS n = ROW_COUNT;
  RAISE NOTICE 'rows updated: %', n;
  IF n <> want THEN RAISE EXCEPTION 'expected % rows updated, got %', want, n; END IF;
END $$;

-- asserts
DO $$
DECLARE bad int;
BEGIN
  SELECT count(*) INTO bad FROM cnt_before b JOIN (
      SELECT 'contacts' t, count(*) n FROM public.contacts
      UNION ALL SELECT 'companies', count(*) FROM public.companies
      UNION ALL SELECT 'contact_emails', count(*) FROM public.contact_emails
      UNION ALL SELECT 'list_members', count(*) FROM public.list_members
      UNION ALL SELECT 'list_companies', count(*) FROM public.list_companies
      UNION ALL SELECT 'enrich_people', count(*) FROM public.enrich_people
      UNION ALL SELECT 'enrich_companies', count(*) FROM public.enrich_companies
      UNION ALL SELECT 'personalization', count(*) FROM public.personalization) a USING (t)
    WHERE a.n <> b.n;
  IF bad > 0 THEN RAISE EXCEPTION 'row count changed in a shared table'; END IF;

  -- bak_ tables are excluded: the backup is made in an earlier transaction of the same session, and its pending
  -- stats counters still show up here (seen on the first run: false positive).
  IF (SELECT coalesce(sum(n_tup_ins),0) FROM pg_stat_xact_user_tables WHERE schemaname = 'public' AND relname NOT LIKE 'bak\_%') > 0
  THEN RAISE EXCEPTION 'INSERT detected in a public table: %', (SELECT string_agg(relname || '=' || n_tup_ins, ', ') FROM pg_stat_xact_user_tables WHERE schemaname = 'public' AND relname NOT LIKE 'bak\_%' AND n_tup_ins > 0); END IF;

  IF (SELECT coalesce(sum(n_tup_upd + n_tup_del),0) FROM pg_stat_xact_user_tables
       WHERE schemaname = 'public' AND relname <> 'list_members') > 0
  THEN RAISE EXCEPTION 'a table other than list_members was modified'; END IF;

  IF (SELECT count(*) FROM public.list_members WHERE list_id = 75 AND bucket = 'bitscale-enriched'
        AND bitscale_batch = 'apollo-bitscale-v4-20261207-r1-10k') <> 10000
  THEN RAISE EXCEPTION 'expected 10000 rows with the batch id'; END IF;

  IF (SELECT count(*) FROM public.list_members WHERE list_id = 75 AND bucket = 'dify-enriched' AND bitscale_batch IS NOT NULL) > 0
  THEN RAISE EXCEPTION 'dify rows touched'; END IF;
END $$;

SELECT bitscale_final_status, bitscale_stop_reason, count(*) FROM public.list_members
 WHERE list_id = 75 AND bucket = 'bitscale-enriched' GROUP BY 1,2 ORDER BY 3 DESC;
COMMIT;

-- ---------------------------------------------------------------------------------------------
-- 4. Read-only comparison view: kestra (dify) half and bitscale half in one shape.
--    No emails: final_email_present is a boolean.
-- ---------------------------------------------------------------------------------------------
CREATE OR REPLACE VIEW public.v_list75_compare AS
SELECT ep.contact_id,
       'kestra'::text                                         AS half,
       ec.icp_fit                                             AS fit,
       ec.icp_reason                                          AS fit_reason,
       (COALESCE(ep.final_email, '') <> '')                   AS final_email_present,
       ep.email_source                                        AS email_source,
       (ep.final_status = 'READY')                            AS ready,
       ec.personalization                                     AS personalization,
       ec.variable_1                                          AS variable_1
  FROM public.enrich_people ep
  LEFT JOIN public.enrich_companies ec ON ec.list_id = ep.list_id AND ec.company_id = ep.company_id
 WHERE ep.list_id = 75
UNION ALL
SELECT lm.contact_id,
       'bitscale'::text,
       lm.bitscale_icp_fit,
       lm.bitscale_icp_reason,
       (COALESCE(lm.bitscale_final_email, '') <> ''),
       lm.bitscale_email_source,
       (lm.bitscale_final_status = 'READY'),
       lm.bitscale_personalization,
       lm.bitscale_variable_1
  FROM public.list_members lm
 WHERE lm.list_id = 75 AND lm.bucket = 'bitscale-enriched' AND lm.bitscale_batch IS NOT NULL;
COMMENT ON VIEW public.v_list75_compare IS 'List 75: kestra (enrich_people/enrich_companies) vs bitscale (list_members.bitscale_*) in one shape. Read only. No emails.';
