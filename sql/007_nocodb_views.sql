-- 007: read-only views for NocoDB. APPLIED 2026-12-07 as role leads (owner). Safe to run twice (CREATE OR REPLACE).
-- Run: docker exec -i homelab-leadsdb-postgres-1 psql -U leads -d leads -v ON_ERROR_STOP=1 < 007_nocodb_views.sql
--
-- Which role NocoDB uses: the "Leads DB" base, source alias `leads`, uses the NocoDB integration "Leads Postgres (lip5i)",
-- whose stored connection user is `leads` (the owner and a superuser). It can already SELECT every view owned by leads, so no
-- GRANT is needed. (The separate login role `nocodb` is only NocoDB's own metadata login for the nocodb_meta database. It has no
-- rights on the leads tables and is not used by this source.) If the source is ever switched to a limited role, run:
--   GRANT SELECT ON public.v_list75_ready, public.v_list75_compare TO <that role>;
--
-- ROLLBACK:  DROP VIEW IF EXISTS public.v_list75_ready;   (v_list75_compare is dropped by the rollback in 006)

-- One row per READY person on list 75 (kestra half: enrich_people.final_status = 'READY').
-- Same columns as exports/list75_ready.csv, plus:
--   is_duplicate_email  TRUE for the 2nd and later person that has the same email. The first one (lowest contact_id) is kept (FALSE).
--   contact_id          for lookups
-- Ordered so the kept row of each email comes first among its duplicates.
CREATE OR REPLACE VIEW public.v_list75_ready AS
SELECT ep.final_email                                                       AS email,
       c.first_name,
       c.last_name,
       c.title,
       co.name                                                              AS company_name,
       co.domain                                                            AS website,
       c.linkedin_url,
       ec.personalization,
       ec.variable_1,
       ec.personalization_source,
       (row_number() OVER (PARTITION BY lower(ep.final_email) ORDER BY ep.contact_id) > 1) AS is_duplicate_email,
       ep.contact_id
  FROM public.enrich_people ep
  JOIN public.contacts c            ON c.id = ep.contact_id
  LEFT JOIN public.companies co     ON co.id = c.company_id
  LEFT JOIN public.enrich_companies ec ON ec.list_id = ep.list_id AND ec.company_id = ep.company_id
 WHERE ep.list_id = 75
   AND ep.final_status = 'READY'
 ORDER BY lower(ep.final_email), ep.contact_id;
COMMENT ON VIEW public.v_list75_ready IS 'List 75, kestra half, READY people. is_duplicate_email = 2nd+ person with the same email (first kept). Read only. Contains emails.';
