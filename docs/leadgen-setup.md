# Stage 1: scrape companies (`forestleads.leadgen.s1_scrape_companies`)

Reads the next batch of companies of list 75 (bucket `dify-enriched`, skipping people on list 80),
runs `forestleads.tools.scrape_site` on each domain, and saves one row per company in
`public.enrich_companies` (key: `list_id` + `company_id`) as each one finishes. Nothing here has been applied yet.

## 1. Apply, in this order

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
