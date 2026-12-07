# Stage 1: scrape companies (`forestleads.leadgen.s1_scrape_companies`)

Reads the next batch of companies of list 75 (bucket `dify-enriched`, skipping people on list 80),
runs `forestleads.tools.scrape_site` on each domain, and saves one row per company in
`public.enrich_companies` (key: `list_id` + `company_id`) as each one finishes. Everything described here is applied and in use
(SQL files 001 to 004 in `kestra/sql/`; the Kestra container is on the leads database network; secrets exist).

## 1. Setup (done; kept for a rebuild, apply in this order)

1. **Database** (as the `leads` owner role). Pick a password for the new login role `kestra_enrich`:
   ```
   docker exec -i homelab-leadsdb-postgres-1 psql -U leads -d leads -v ON_ERROR_STOP=1 -v kestra_pw='PASSWORD' < kestra/sql/001_enrich_companies.sql
   ```
   Creates the table and the role, and grants it SELECT on `list_members`, `contacts`, `companies`, `lists` plus SELECT/INSERT/UPDATE on `enrich_companies`. Rollback is commented at the bottom of the file.
2. **Network.** The Kestra container is not on the leads database network. Attach `homelab-kestra-1` to `homelab_leadsdb-internal`
   (compose change in `/opt/homelab/stacks/kestra/compose.yaml`: add that network, `external: true`, to the kestra service, then recreate the container).
   The database is then reachable as `leadsdb-postgres:5432` (aliases `leadsdb-postgres`, `leadsdb`). The flow uses `jdbc:postgresql://leadsdb-postgres:5432/leads` (flow variable `jdbc_url`).
   Do not publish the Postgres port instead.
3. **Secrets** (Kestra env vars `SECRET_<NAME>`, base64 values):
   - `LEADSDB_USER` = `kestra_enrich`
   - `LEADSDB_PASSWORD` = the password from step 1
   - `TREG_TOKEN` already exists (used by `scrape_site`).
4. **Deploy the flow** `kestra/leadgen/s1_scrape_companies.yaml` (namespace `forestleads.leadgen`).

## 2. First run of 5

Run the flow with inputs `batch_size = 5`, `concurrency = 2`, everything else default. Leave `retry_errors` false.
Expect the log line `Batch <id>: picked 5, ...` and flow outputs `picked, ok_count, stopped_count, error_count, cost_usd, remaining`
(`remaining` should be 10,854 after five companies). Each company costs real treg money, so keep the first run small.

## 3. Check the rows

```
SELECT company_id, domain, scrape_status, left(scrape_error, 80) AS error, page_count, scrape_cost_usd,
       jev_asked, jev_picks, site_map_asked, scrape_seconds, length(site_text) AS chars, scrape_batch_id
FROM public.enrich_companies WHERE list_id = 75 ORDER BY scrape_finished_at DESC LIMIT 10;

SELECT scrape_status, count(*), sum(scrape_cost_usd) FROM public.enrich_companies WHERE list_id = 75 GROUP BY 1;
```
Check that `pages` is a JSON array and `site_text` is not empty for `OK` rows. `STOPPED` = site unreadable (reason in `scrape_error`).
`ERROR` = the subflow itself failed or returned nothing; run again with `retry_errors = true` to pick those up.

To use another table name, change the flow variable `results_table` (and the table name in the SQL file).

# Conveyor mode (flows `conveyor_s1` .. `conveyor_s5`, `conveyor_control`, `conveyor_status`)

Instead of starting `pipeline` by hand, a list can be put on a "conveyor": every 2 minutes each stage looks for a small batch of
work for every switched-on list and runs it, so the stages overlap and the list moves through on its own.

- **Settings** live in `public.enrich_conveyor` (one row per list, SQL `004_conveyor.sql`): `enabled`, `email_cap_usd`, `personalize_cap_usd`,
  batch size and concurrency per stage (defaults scrape 48/16, fit check 24/8, emails 24/8, personalize 18/6), `idle_checks` (3), idle counters,
  `started_at`, `stopped_at`, `stop_reason`, `notes`, `bucket`.
- **Ticks:** `conveyor_s1` (scrape, `s1_scrape_fast`), `_s2` (ICP fit), `_s3` (emails, paid), `_s4` (personalize, paid), `_s5` (finalize + auto-off).
  Each has a schedule `*/2 * * * *` and `concurrency` limit 1 with behavior CANCEL (Kestra has no SKIP: a tick that starts while the
  previous one still runs is cancelled). With no switched-on list a tick is one cheap query.
- **Turn on:** run `conveyor_control` with `list_id`, `action = on`, `email_cap_usd`, `personalize_cap_usd` (and `bucket`, default `dify-enriched`).
  **Turn off:** same flow, `action = off` (a batch already running finishes). Do not switch on a list that `pipeline` is running at the same time.
- **Status:** run `conveyor_status` with `list_id`. It returns JSON: per stage pending / ok / stopped / error, spend against each cap,
  READY people, enabled state, stop reason, idle counters. No alerts; look here.
- **Caps:** before stage 3 and 4 pick a batch, the tick adds up the list's spend (`sum(email_cost_usd)`, `sum(pers_cost_usd)`),
  takes cap minus spend, and shrinks the batch to what fits (stage 3: the dry-run estimate per person, find rate 0.18; stage 4: $0.006 per company).
  If not even one row fits, that stage does not run and `stop_reason` gets `email cap reached` / `personalize cap reached`; the other stages go on.
  Scrape and fit-check spend is not capped.
- **Retry once:** a row saved as ERROR is put back after 10 minutes, once (`scrape_retries`, `icp_retries`, `email_retries`, `pers_retries`). After that it stays ERROR.
- **Finalize last:** `s5_finalize_people` only gives READY when email, personalization and company results are all OK, and STOPPED only for settled
  reasons; ERROR and pending rows stay empty (checked: no change needed).
- **Auto-off:** when every stage has had nothing to pick for 3 ticks in a row and no ERROR row is waiting for its retry, the list gets
  `enabled = false`, `stopped_at`, `stop_reason = 'done'` (plus a cap reason if one was recorded).
- Kestra changes to the stage flows: `s1_scrape_fast` and `s3_email_people` also pick rows put back for retry (status NULL and retries above 0). Nothing else.
