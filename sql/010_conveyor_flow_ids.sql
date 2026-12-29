-- 010: codify live schema additions landed 2026-12-28..2026-12-29 (conveyor flow IDs + target_icp).
-- Additive and idempotent.
SET lock_timeout = '5s';

ALTER TABLE public.enrich_conveyor
  ADD COLUMN IF NOT EXISTS s2_flow_id text NOT NULL DEFAULT 's2_icp_companies',
  ADD COLUMN IF NOT EXISTS s4_flow_id text NOT NULL DEFAULT 's4_personalize_companies';

ALTER TABLE public.enrich_companies
  ADD COLUMN IF NOT EXISTS target_icp text;

ALTER TABLE public.enrich_scrape_fit_test
  ADD COLUMN IF NOT EXISTS target_icp text;

ALTER TABLE public.enrich_scrape_test
  ADD COLUMN IF NOT EXISTS target_icp text;
