-- 004: conveyor mode (per-list settings table + retry counters). Applied 2026-12-07 as role leads.
-- Additive only. Safe to run twice.
-- Rollback:
--   DROP TABLE public.enrich_conveyor;
--   ALTER TABLE public.enrich_companies DROP COLUMN scrape_retries, DROP COLUMN icp_retries, DROP COLUMN pers_retries;
--   ALTER TABLE public.enrich_people DROP COLUMN email_retries;
SET lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS public.enrich_conveyor (
  list_id              bigint PRIMARY KEY,
  enabled              boolean NOT NULL DEFAULT false,
  bucket               text NOT NULL DEFAULT 'dify-enriched',
  email_cap_usd        numeric(10,4) NOT NULL DEFAULT 0,
  personalize_cap_usd  numeric(10,4) NOT NULL DEFAULT 0,
  s1_batch int NOT NULL DEFAULT 48, s2_batch int NOT NULL DEFAULT 24,
  s3_batch int NOT NULL DEFAULT 24, s4_batch int NOT NULL DEFAULT 18,
  s1_conc  int NOT NULL DEFAULT 16, s2_conc  int NOT NULL DEFAULT 8,
  s3_conc  int NOT NULL DEFAULT 8,  s4_conc  int NOT NULL DEFAULT 6,
  idle_checks int NOT NULL DEFAULT 3,
  idle_s1 int NOT NULL DEFAULT 0, idle_s2 int NOT NULL DEFAULT 0, idle_s3 int NOT NULL DEFAULT 0,
  idle_s4 int NOT NULL DEFAULT 0, idle_s5 int NOT NULL DEFAULT 0,
  started_at  timestamptz,
  stopped_at  timestamptz,
  stop_reason text,
  notes       text,
  updated_at  timestamptz NOT NULL DEFAULT now()
);
COMMENT ON TABLE public.enrich_conveyor IS 'Conveyor mode settings per list. Read every 2 minutes by Kestra flows forestleads.leadgen.conveyor_s1..s5. enabled=true means the list is being processed.';

ALTER TABLE public.enrich_companies
  ADD COLUMN IF NOT EXISTS scrape_retries integer NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS icp_retries    integer NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS pers_retries   integer NOT NULL DEFAULT 0;
ALTER TABLE public.enrich_people
  ADD COLUMN IF NOT EXISTS email_retries  integer NOT NULL DEFAULT 0;

GRANT SELECT, INSERT, UPDATE ON public.enrich_conveyor TO kestra_enrich;

-- s1_scrape_fast test_mode table must have the same columns.
ALTER TABLE public.enrich_scrape_test ADD COLUMN IF NOT EXISTS scrape_retries integer NOT NULL DEFAULT 0;
