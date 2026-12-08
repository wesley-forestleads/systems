-- 009: s1_scrape_fit (scrape + ICP fit with homepage-first early stop). Applied 2026-12-07 as role leads.
-- Rollback: DROP TABLE public.enrich_fit_stage; DROP TABLE public.enrich_fit_stage_full; DROP TABLE public.enrich_scrape_fit_test;
--           ALTER TABLE public.enrich_companies DROP COLUMN fit_path, DROP COLUMN icp_home_fit, DROP COLUMN icp_home_confidence, DROP COLUMN icp_home_cost_usd;
SET lock_timeout = '5s';

-- Which path decided the verdict, plus the homepage verdict and its cost.
--   fit_path: free_builder | early_stop | full_read | treg_full | dead | scrape_stopped | scrape_error
--   icp_home_*: result of the homepage-only check_icp_fit call (NULL when no homepage call was made).
--   icp_cost_usd (existing column) = homepage call + full-text call, so cost reports stay right.
ALTER TABLE public.enrich_companies
  ADD COLUMN IF NOT EXISTS fit_path text,
  ADD COLUMN IF NOT EXISTS icp_home_fit boolean,
  ADD COLUMN IF NOT EXISTS icp_home_confidence numeric(5,4),
  ADD COLUMN IF NOT EXISTS icp_home_cost_usd numeric(12,6);
COMMENT ON COLUMN public.enrich_companies.fit_path IS 's1_scrape_fit: which path decided the ICP verdict (free_builder, early_stop, full_read, treg_full) or how the scrape ended (dead, scrape_stopped, scrape_error). NULL = row written by s1_scrape_fast + s2_icp_companies.';
COMMENT ON COLUMN public.enrich_companies.icp_home_cost_usd IS 's1_scrape_fit: cost of the homepage-only fit call. icp_cost_usd already includes it.';

-- Test target for s1_scrape_fit (test_mode=true). Same columns as enrich_companies (incl. the new ones). Safe to truncate.
CREATE TABLE IF NOT EXISTS public.enrich_scrape_fit_test
  (LIKE public.enrich_companies INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES);
COMMENT ON TABLE public.enrich_scrape_fit_test IS 'Test target for s1_scrape_fit (test_mode=true). Safe to truncate.';

-- Per-batch staging: homepage phase (plus the homepage fit verdict).
CREATE TABLE IF NOT EXISTS public.enrich_fit_stage (
  batch_id text NOT NULL,
  list_id bigint NOT NULL,
  company_id bigint NOT NULL,
  domain text NOT NULL,
  company text,
  outcome text NOT NULL,            -- FREE_BUILDER | DEAD | FALLBACK | HOME_OK
  reason text,
  home_text text,                   -- "## <url>\n\n<homepage text>" (what check_icp_fit reads on the homepage)
  home_url text,
  home_chars integer,
  home_seconds numeric,
  started_at timestamptz,
  finished_at timestamptz,
  h_status text,                    -- OK | ERROR | NULL (not checked)
  h_fit boolean,
  h_confidence numeric(5,4),
  h_gate text,
  h_reason text,
  h_service text,
  h_answers jsonb,
  h_cost numeric(12,6),
  h_error text,
  early_stop boolean NOT NULL DEFAULT false,
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (batch_id, company_id)
);
-- Per-batch staging: inner-page phase and treg fallback results.
CREATE TABLE IF NOT EXISTS public.enrich_fit_stage_full (
  batch_id text NOT NULL,
  list_id bigint NOT NULL,
  company_id bigint NOT NULL,
  method text NOT NULL,             -- plain | treg
  outcome text NOT NULL,            -- OK | DEAD | FALLBACK | STOPPED | ERROR
  scrape_status text,
  scrape_error text,
  reason text,
  site_text text,
  pages text,
  page_count integer,
  chars integer,
  site_map_asked boolean,
  site_map_url_count integer,
  scrape_cost_usd numeric(12,6),
  jev_asked boolean,
  jev_picks integer,
  scrape_execution_id text,
  seconds numeric,
  started_at timestamptz,
  finished_at timestamptz,
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (batch_id, company_id, method)
);
COMMENT ON TABLE public.enrich_fit_stage IS 's1_scrape_fit staging (homepage phase + homepage verdict). Rows of a batch are deleted after the merge (kept in test mode).';
COMMENT ON TABLE public.enrich_fit_stage_full IS 's1_scrape_fit staging (inner-page phase + treg fallback). Rows of a batch are deleted after the merge (kept in test mode).';
GRANT SELECT, INSERT, UPDATE ON public.enrich_scrape_fit_test TO kestra_enrich;
GRANT SELECT, INSERT, UPDATE, DELETE ON public.enrich_fit_stage TO kestra_enrich;
GRANT SELECT, INSERT, UPDATE, DELETE ON public.enrich_fit_stage_full TO kestra_enrich;
