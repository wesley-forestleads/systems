-- 005: push tracking for the Instantly push (flow s6_push_instantly). NOT APPLIED. Draft only.
-- Additive only. Safe to run twice. Run as role leads (owner), then check that role kestra_enrich can UPDATE enrich_people.
-- Rollback:
--   DROP INDEX IF EXISTS public.enrich_people_push_idx;
--   ALTER TABLE public.enrich_people DROP COLUMN push_status, DROP COLUMN pushed_at, DROP COLUMN push_campaign_id,
--     DROP COLUMN instantly_lead_id, DROP COLUMN push_run_id;
SET lock_timeout = '5s';

ALTER TABLE public.enrich_people
  ADD COLUMN IF NOT EXISTS push_status      text,
  ADD COLUMN IF NOT EXISTS pushed_at        timestamptz,
  ADD COLUMN IF NOT EXISTS push_campaign_id text,
  ADD COLUMN IF NOT EXISTS instantly_lead_id text,
  ADD COLUMN IF NOT EXISTS push_run_id      text;

-- PUSHED  = Instantly created the lead (instantly_lead_id is set).
-- SKIPPED = Instantly did not create it (already in workspace/campaign, blocklist, invalid email). Never retried.
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'enrich_people_push_status_check') THEN
    ALTER TABLE public.enrich_people
      ADD CONSTRAINT enrich_people_push_status_check CHECK (push_status IN ('PUSHED', 'SKIPPED'));
  END IF;
END $$;

-- Fast "READY and not pushed yet" lookup.
CREATE INDEX IF NOT EXISTS enrich_people_push_idx
  ON public.enrich_people (list_id, final_status, push_status);

-- The pick query reads public.suppression as kestra_enrich (found on the first dry run, 2026-12-07).
GRANT SELECT ON public.suppression TO kestra_enrich;
