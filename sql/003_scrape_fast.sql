-- 003: s1_scrape_fast (plain fetch first, treg fallback). Applied 2026-12-07 as role leads.
-- Rollback: DROP TABLE public.enrich_scrape_stage; DROP TABLE public.enrich_scrape_test; ALTER TABLE public.enrich_companies DROP COLUMN scrape_method;
SET lock_timeout = '5s';
ALTER TABLE public.enrich_companies ADD COLUMN IF NOT EXISTS scrape_method text;
COMMENT ON COLUMN public.enrich_companies.scrape_method IS 'How site_text was read: plain (direct HTTP fetch, s1_scrape_fast) or treg (scrape_site subflow). NULL = before this column existed (treg).';
CREATE TABLE IF NOT EXISTS public.enrich_scrape_test
  (LIKE public.enrich_companies INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES);
COMMENT ON TABLE public.enrich_scrape_test IS 'Test target for s1_scrape_fast (test_mode=true). Same columns as enrich_companies. Safe to truncate.';
CREATE TABLE IF NOT EXISTS public.enrich_scrape_stage (
  batch_id text NOT NULL,
  list_id bigint NOT NULL,
  company_id bigint NOT NULL,
  domain text NOT NULL,
  company text,
  outcome text NOT NULL,
  scrape_status text,
  scrape_error text,
  reason text,
  site_text text,
  pages text,
  page_count integer,
  chars integer,
  site_map_asked boolean,
  site_map_url_count integer,
  seconds numeric,
  started_at timestamptz,
  finished_at timestamptz,
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (batch_id, company_id)
);
COMMENT ON TABLE public.enrich_scrape_stage IS 'Per-batch plain-fetch results of s1_scrape_fast, loaded by COPY then merged into the results table. Rows of a batch are deleted after the merge (kept in test mode).';
GRANT SELECT, INSERT, UPDATE ON public.enrich_scrape_test TO kestra_enrich;
GRANT SELECT, INSERT, DELETE ON public.enrich_scrape_stage TO kestra_enrich;
