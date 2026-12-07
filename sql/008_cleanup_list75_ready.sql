-- 008_cleanup_list75_ready.sql
-- One-time cleanup of the READY rows of list 75 in public.enrich_people (2026-12-07).
-- Data only, no paid calls. Run as the leads role:
--   psql -U leads -d leads -v ON_ERROR_STOP=1 -f 008_cleanup_list75_ready.sql
-- Basis: dedupe-plan.md (227 READY rows shared an email with another READY row; every extra was a TryKitt find).
--
-- What it does, in one transaction, in this order (a row stopped by an earlier step is not seen by a later one):
-- Order of execution: a, then c, then b (b last so that it only sees the people who are still READY; the same result s5 gives).
--   a. 'email belongs to another person': READY row, email_source = trykitt, and its final_email is already in
--      public.contact_emails under a different contact. (The plan's name-part rule, "local part equals another person's
--      first name at the same company", was measured on the data: it finds 1 row and that row is already caught by a. Not used.)
--   b. 'duplicate email': READY rows that still share one email. Keep one: the contact that owns the email in
--      contact_emails, else the row with email_source apollo, else the lowest contact_id.
--   c. 'duplicate person': READY rows that are the same human, same company:
--        R1 same normalized first + last name (both present): keep apollo source, then has a title, then lowest contact_id.
--        R2 same first name, one record has no last name: stop the blank-last-name record, only when it has no Apollo
--           email (email_source <> apollo), per the plan. If the blank record has an Apollo email it stays (not counted).
-- Only enrich_people is updated (final_status, final_reason, finalized_at, updated_at). No inserts, no deletes.
-- email_status, final_email and every other column stay as they are.
--
-- IMPORTANT: s5_finalize_people (revision after 2026-12-07) keeps these three reasons as they are. An older s5 would put
-- the rows back to READY on its next run, because their email_status is still OK.
--
-- ROLLBACK (restore from the backup table, which holds every list 75 row as it was before this script):
--   BEGIN;
--   UPDATE public.enrich_people ep
--      SET final_status = b.final_status, final_reason = b.final_reason, finalized_at = b.finalized_at, updated_at = now()
--     FROM public.bak_enrich_people_75_cleanup_20261207 b
--    WHERE ep.list_id = b.list_id AND ep.contact_id = b.contact_id
--      AND ep.final_reason IN ('email belongs to another person', 'duplicate email', 'duplicate person');
--   -- check: SELECT count(*) FROM public.enrich_people WHERE list_id = 75 AND final_status = 'READY';  -- 5292
--   COMMIT;
-- (The WHERE on final_reason restores only the rows this script stopped, and leaves later s5 changes to other rows alone.
--  Drop the backup table later with DROP TABLE public.bak_enrich_people_75_cleanup_20261207; when it is no longer needed.)

-- Grant needed by find_verify_email (guard 2026-12-07). Already true on the live DB (checked 2026-12-07); kept here so a fresh DB has it.
GRANT SELECT ON public.contact_emails TO kestra_enrich;

-- 0. Backup of all list 75 rows. Created once (IF NOT EXISTS), outside the transaction.
CREATE TABLE IF NOT EXISTS public.bak_enrich_people_75_cleanup_20261207 AS
  SELECT * FROM public.enrich_people WHERE list_id = 75;

BEGIN;

CREATE TEMP TABLE _before ON COMMIT DROP AS
SELECT count(*) AS rows_total,
       count(*) FILTER (WHERE final_status = 'READY') AS ready,
       count(DISTINCT lower(btrim(final_email))) FILTER (WHERE final_status = 'READY') AS ready_emails
FROM public.enrich_people WHERE list_id = 75;

CREATE TEMP TABLE _stopped (contact_id bigint PRIMARY KEY, reason text NOT NULL) ON COMMIT DROP;

-- a. TryKitt address that already belongs to a different contact.
WITH u AS (
  UPDATE public.enrich_people ep
     SET final_status = 'STOPPED', final_reason = 'email belongs to another person', finalized_at = now(), updated_at = now()
   WHERE ep.list_id = 75 AND ep.final_status = 'READY' AND ep.email_source = 'trykitt'
     AND EXISTS (SELECT 1 FROM public.contact_emails ce
                 WHERE ce.email = lower(btrim(ep.final_email)) AND ce.contact_id <> ep.contact_id)
  RETURNING ep.contact_id
)
INSERT INTO _stopped SELECT contact_id, 'email belongs to another person' FROM u;

-- c. Same human imported twice (R1, then R2 on what is left).
CREATE TEMP TABLE _m ON COMMIT DROP AS
SELECT ep.contact_id, ep.company_id, ep.email_source,
       lower(regexp_replace(btrim(COALESCE(ct.first_name, '')), '[^[:alpha:]]', '', 'g')) AS fn,
       lower(regexp_replace(btrim(COALESCE(ct.last_name,  '')), '[^[:alpha:]]', '', 'g')) AS ln,
       (btrim(COALESCE(ct.title, '')) <> '') AS has_title
FROM public.enrich_people ep JOIN public.contacts ct ON ct.id = ep.contact_id
WHERE ep.list_id = 75 AND ep.final_status = 'READY' AND ep.company_id IS NOT NULL;

WITH r1 AS (
  SELECT contact_id,
         row_number() OVER (PARTITION BY company_id, fn, ln
                            ORDER BY (email_source = 'apollo') DESC, has_title DESC, contact_id) AS rk
  FROM _m WHERE fn <> '' AND ln <> ''
), u AS (
  UPDATE public.enrich_people ep
     SET final_status = 'STOPPED', final_reason = 'duplicate person', finalized_at = now(), updated_at = now()
    FROM r1
   WHERE ep.list_id = 75 AND ep.contact_id = r1.contact_id AND r1.rk > 1 AND ep.final_status = 'READY'
  RETURNING ep.contact_id
)
INSERT INTO _stopped SELECT contact_id, 'duplicate person' FROM u;

WITH r2 AS (
  SELECT a.contact_id
  FROM _m a
  WHERE a.fn <> '' AND a.ln = '' AND a.email_source <> 'apollo'
    AND EXISTS (SELECT 1 FROM public.enrich_people k
                JOIN _m b ON b.contact_id = k.contact_id
                WHERE k.list_id = 75 AND k.final_status = 'READY'
                  AND b.company_id = a.company_id AND b.fn = a.fn AND b.ln <> '' AND b.contact_id <> a.contact_id)
), u AS (
  UPDATE public.enrich_people ep
     SET final_status = 'STOPPED', final_reason = 'duplicate person', finalized_at = now(), updated_at = now()
    FROM r2
   WHERE ep.list_id = 75 AND ep.contact_id = r2.contact_id AND ep.final_status = 'READY'
  RETURNING ep.contact_id
)
INSERT INTO _stopped SELECT contact_id, 'duplicate person' FROM u;

-- b. One person per email (runs after c on purpose: if a keeper is stopped as a duplicate person, the other holder of
--    its address must not be stopped as well; this is also what s5_finalize_people would work out).
WITH ranked AS (
  SELECT ep.contact_id,
         row_number() OVER (
           PARTITION BY lower(btrim(ep.final_email))
           ORDER BY EXISTS (SELECT 1 FROM public.contact_emails ce
                            WHERE ce.email = lower(btrim(ep.final_email)) AND ce.contact_id = ep.contact_id) DESC,
                    (ep.email_source = 'apollo') DESC,
                    ep.contact_id) AS rk
  FROM public.enrich_people ep
  WHERE ep.list_id = 75 AND ep.final_status = 'READY' AND btrim(COALESCE(ep.final_email, '')) <> ''
), u AS (
  UPDATE public.enrich_people ep
     SET final_status = 'STOPPED', final_reason = 'duplicate email', finalized_at = now(), updated_at = now()
    FROM ranked r
   WHERE ep.list_id = 75 AND ep.contact_id = r.contact_id AND r.rk > 1 AND ep.final_status = 'READY'
  RETURNING ep.contact_id
)
INSERT INTO _stopped SELECT contact_id, 'duplicate email' FROM u;

-- Assertions. Any failure aborts the transaction (nothing is saved).
DO $$
DECLARE
  b record; n_rows bigint; n_ready bigint; n_stopped bigint; n_shared bigint; n_other bigint;
BEGIN
  SELECT * INTO b FROM _before;
  SELECT count(*) INTO n_rows    FROM public.enrich_people WHERE list_id = 75;
  SELECT count(*) INTO n_ready   FROM public.enrich_people WHERE list_id = 75 AND final_status = 'READY';
  SELECT count(*) INTO n_stopped FROM _stopped;
  SELECT count(*) INTO n_shared  FROM (SELECT 1 FROM public.enrich_people WHERE list_id = 75 AND final_status = 'READY'
                                       GROUP BY lower(btrim(final_email)) HAVING count(*) > 1) s;
  -- rows changed outside the three reasons (compare with the backup)
  SELECT count(*) INTO n_other
    FROM public.enrich_people ep JOIN public.bak_enrich_people_75_cleanup_20261207 k USING (list_id, contact_id)
   WHERE ep.list_id = 75
     AND (ep.final_status, ep.final_reason) IS DISTINCT FROM (k.final_status, k.final_reason)
     AND ep.contact_id NOT IN (SELECT contact_id FROM _stopped);
  IF n_rows <> b.rows_total THEN RAISE EXCEPTION 'row count changed % -> %', b.rows_total, n_rows; END IF;
  IF n_ready <> b.ready - n_stopped THEN RAISE EXCEPTION 'READY % is not % - %', n_ready, b.ready, n_stopped; END IF;
  IF n_shared <> 0 THEN RAISE EXCEPTION '% READY emails still shared', n_shared; END IF;
  IF n_other <> 0 THEN RAISE EXCEPTION '% rows changed that were not stopped here', n_other; END IF;
  RAISE NOTICE 'OK: rows %, READY % -> %, stopped %, distinct READY emails before %, now %',
    n_rows, b.ready, n_ready, n_stopped, b.ready_emails, n_ready;
END $$;

SELECT reason, count(*) AS rows_stopped FROM _stopped GROUP BY reason ORDER BY reason;

COMMIT;
