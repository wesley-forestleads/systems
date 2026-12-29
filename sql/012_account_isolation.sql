-- 012: parameterize per-list exclude_list_id on public.enrich_conveyor (NULL or 0 = disable global list-80 exclusion for client lists).
-- Additive and idempotent.
-- Rollback:
--   ALTER TABLE public.enrich_conveyor DROP COLUMN IF EXISTS exclude_list_id;
SET lock_timeout = '5s';

ALTER TABLE public.enrich_conveyor
  ADD COLUMN IF NOT EXISTS exclude_list_id bigint DEFAULT 80;
