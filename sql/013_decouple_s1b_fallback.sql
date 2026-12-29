-- 013: decouple treg_fallback into s1b_treg_fallback ('FALLBACK' scrape_status) and wire s1_scrape_fit + s3_flow_id into enrich_conveyor.
-- Additive and idempotent.
SET lock_timeout = '5s';

ALTER TABLE public.enrich_companies DROP CONSTRAINT IF EXISTS enrich_companies_scrape_status_check;
ALTER TABLE public.enrich_companies ADD CONSTRAINT enrich_companies_scrape_status_check
  CHECK (scrape_status = ANY (ARRAY['OK'::text, 'STOPPED'::text, 'ERROR'::text, 'FALLBACK'::text]));

ALTER TABLE public.enrich_scrape_fit_test DROP CONSTRAINT IF EXISTS enrich_companies_scrape_status_check;
ALTER TABLE public.enrich_scrape_fit_test ADD CONSTRAINT enrich_companies_scrape_status_check
  CHECK (scrape_status = ANY (ARRAY['OK'::text, 'STOPPED'::text, 'ERROR'::text, 'FALLBACK'::text]));

ALTER TABLE public.enrich_scrape_test DROP CONSTRAINT IF EXISTS enrich_companies_scrape_status_check;
ALTER TABLE public.enrich_scrape_test ADD CONSTRAINT enrich_companies_scrape_status_check
  CHECK (scrape_status = ANY (ARRAY['OK'::text, 'STOPPED'::text, 'ERROR'::text, 'FALLBACK'::text]));

ALTER TABLE public.enrich_conveyor
  ADD COLUMN IF NOT EXISTS idle_s1b integer NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS s1b_batch integer NOT NULL DEFAULT 40,
  ADD COLUMN IF NOT EXISTS s1b_conc integer NOT NULL DEFAULT 12,
  ADD COLUMN IF NOT EXISTS s1_flow_id text NOT NULL DEFAULT 's1_scrape_fit',
  ADD COLUMN IF NOT EXISTS icp_tool_flow_id text NOT NULL DEFAULT 'check_icp_fit',
  ADD COLUMN IF NOT EXISTS s3_flow_id text NOT NULL DEFAULT 's3_email_people';
