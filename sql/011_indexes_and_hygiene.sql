-- 011: missing enrichment indexes and expression indexes for TryKitt / S6 / conveyor lookups.
-- Safe to run twice. Run via psql stdin (autocommit mode) because CREATE INDEX CONCURRENTLY cannot run inside a transaction block.
-- Rollback:
--   DROP INDEX CONCURRENTLY IF EXISTS public.enrich_people_final_email_lower_idx;
--   DROP INDEX CONCURRENTLY IF EXISTS public.list_members_list_bucket_contact_idx;
--   DROP INDEX CONCURRENTLY IF EXISTS public.suppression_lower_email_idx;
--   DROP INDEX CONCURRENTLY IF EXISTS public.suppression_lower_domain_idx;

CREATE INDEX CONCURRENTLY IF NOT EXISTS enrich_people_final_email_lower_idx
  ON public.enrich_people (lower(btrim(final_email)))
  WHERE final_email IS NOT NULL;

CREATE INDEX CONCURRENTLY IF NOT EXISTS list_members_list_bucket_contact_idx
  ON public.list_members (list_id, bucket, contact_id);

CREATE INDEX CONCURRENTLY IF NOT EXISTS suppression_lower_email_idx
  ON public.suppression (lower(email))
  WHERE email IS NOT NULL;

CREATE INDEX CONCURRENTLY IF NOT EXISTS suppression_lower_domain_idx
  ON public.suppression (lower(domain))
  WHERE domain IS NOT NULL;

CREATE INDEX CONCURRENTLY IF NOT EXISTS contact_emails_domain_lower_idx
  ON public.contact_emails (split_part(lower(btrim(email)), '@', 2))
  WHERE email IS NOT NULL AND btrim(email) <> '';

CREATE INDEX CONCURRENTLY IF NOT EXISTS enrich_people_final_domain_lower_idx
  ON public.enrich_people (split_part(lower(btrim(final_email)), '@', 2))
  WHERE final_email IS NOT NULL AND btrim(final_email) <> '';
