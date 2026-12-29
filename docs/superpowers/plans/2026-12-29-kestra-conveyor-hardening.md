# Kestra Conveyor Hardening & Throughput Upgrade Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Fix all five functional/isolation bugs in the live Kestra enrichment conveyor (`S1` → `S6`), wire homepage-first `s1_scrape_fit` and continuous back-to-back batch draining into the conveyor, add missing Postgres indexes and 30-day Kestra metadata cleanup, and cut 10,000-lead end-to-end runtime from ~65 minutes down to ~12–18 minutes under full Git version control with per-step rollback safety.

**Architecture:** First snapshot the drifted live Kestra + LeadsDB state on `lip5i` into `https://github.com/wesley-forestleads/systems` as an immutable Git tag (`baseline-live-2026-12-29`) and work on an isolated branch/worktree (`feat/conveyor-hardening`). Fix P0/P1 logic bugs and DB indexes/30d purge first (Tasks 1–5), then upgrade `plain_fetch.py` + `plain_fetch_split.py` with a pre-baked scraper Docker image and fast-fail timeouts, decouple `treg_fallback` into `s1b_treg_fallback`, wire `s1_scrape_fit` (parameterized by `icp_tool_flow_id` so any vertical works) into `conveyor_s1` alongside `LoopUntil` continuous self-draining + downstream stage wake-up nudges (Tasks 6–7), and finally replace per-row Kestra `Loop`+`Subflow` overhead in ICP/Email/Personalization with batch Python workers (`Bouncer Batch API` + async `httpx`) selectable via `enrich_conveyor` flow-ID columns so rollback is a one-column toggle (Task 8).

**Tech Stack:** Kestra OSS `v2.1.1` (YAML flows, Pebble, GraalVM JS, Docker task runner), PostgreSQL `18.7` (`homelab-leadsdb-postgres-1` & `homelab-kestra-postgres-1` on `lip5i`), Python `3.13` (`requests`, `httpx`, `beautifulsoup4`, `lxml`, `pytest`), Node.js `22` (`node:test`), Git + `gh` CLI (`wesley-forestleads/systems`).

**Spec:** Live audit findings from conversation `8a7b913b-e20f-4ccc-8e00-e7ca6cfb5c5f` (`2026-12-29`), against live Kestra flows in `forestleads.leadgen`, `forestleads.tools`, and `system` on `lip5i`.

## Global Constraints

- **Zero external sends or live campaign mutations:** Never launch, resume, or push leads to any real Instantly campaign (`dry_run: true` only on `s6_push_instantly`). Never email external domains.
- **Hard test-spend ceiling:** Total paid API spend across all verification/smoke tests in this plan must stay **<= $0.50** (use a 5-domain fixture list and `email_cap_usd <= 0.10`, `personalize_cap_usd <= 0.05`).
- **Protect live production lists:** Never mutate or delete rows belonging to `list_id = 75` (Creative Agencies), `list_id = 80` (Global Exclude List), or `list_id = 95` (Commercial Electrical). All live pipeline tests run against `test_mode: true` tables or a dedicated test list (`name = '__kestra_ci_fixture'`).
- **Database migration rule:** Every schema/index change on `homelab-leadsdb-postgres-1` is committed as a numbered idempotent SQL file (`sql/010_*.sql` .. `sql/013_*.sql`) and backed up via `/opt/homelab/stacks/leadsdb/backup.sh` before execution.
- **No secrets in Git, logs, or prompts:** Read credentials exclusively from `/opt/homelab/stacks/kestra/` env/secrets, `~/.kestractl/config.yaml`, or Kestra `{{ secret(...) }}`.
- **Git & rollback gate per task:** Commit each task atomically on `feat/conveyor-hardening` only after its selective verification command passes; document the exact `git checkout baseline-live-2026-12-29 -- <file>` + Kestra API `PUT` revert command if a live smoke test fails.

## Review Focus

1. **Legacy lists without `target_icp` (`list_id = 75`, `95`) vs. rev-4 lists with `target_icp`:** `s5_finalize_people` must still mark legacy rows (`target_icp IS NULL`) `READY`, and `s6_push_instantly` must omit `"Target ICP"` via `json_strip_nulls` when `NULL` while emitting `"Target ICP"` when populated. *(Tested in Task 2)*
2. **Partial Pass-1 success followed by Pass-2 `type: "none"` or HTTP 429/500 in `personalize_one_call`:** Pass 2 returning `type: "none"` must not leave Pass 1's `case_study` opener paired with unaligned `target_icp`/`variable_1` and overwritten `research_json`; Pass 2 returning HTTP 429/500/timeout must return `ok: false` (`pers_status = 'ERROR'`) rather than freezing generic fallbacks as `OK`. *(Tested in Task 3)*
3. **Spending-cap pause (`email_cap_usd` hit while S1/S2 finish) followed by cap top-up:** `conveyor_s5.auto_off` must keep `enabled = true` whenever un-enriched rows remain blocked by a cap, `slack_conveyor_watch` must treat cap-paused lists as `:warning:` (never `:white_check_mark:`), and increasing the cap in `enrich_conveyor` must resume enrichment on the next tick. *(Tested in Task 4)*
4. **Multi-account suppression & duplicate-contact self-collision:** A domain suppressed under `account_id = 4` must block `account_id = 4` lists without blocking `account_id = 1` lists (while `account_id IS NULL` blocks all accounts); `find_verify_email.check_found_email` must not reject a found email held by another `contact_id` representing the same normalized first+last name at the same `company_id`. *(Tested in Task 5)*
5. **Packet-dropping dead hosts in decoupled `s1_scrape_fast` → `s1b_treg_fallback`:** A host that drops TCP SYN packets must fail `plain_fetch.py` in `< 15s` (skipping `http://` after `https://` connect-timeout), write `scrape_status = 'FALLBACK'` so `s1_scrape_fast` exits immediately without waiting on Treg, stay invisible to `s2` while `'FALLBACK'`, and resolve to `'OK'` or `'STOPPED'` via `s1b_treg_fallback`. *(Tested in Tasks 6 & 7)*

---

## File Structure

**Repository:** `C:\dev\systems` (cloned from `https://github.com/wesley-forestleads/systems`), worktree `.worktrees/conveyor-hardening` on branch `feat/conveyor-hardening`.

- **Create:**
  - `docs/superpowers/plans/2026-12-29-kestra-conveyor-hardening.md` — repository copy of this plan
  - `sql/010_conveyor_flow_ids.sql` — codifies live `s2_flow_id` and `s4_flow_id` columns on `public.enrich_conveyor`
  - `sql/011_indexes_and_hygiene.sql` — expression indexes on `enrich_people`, `list_members`, and `suppression`
  - `sql/012_account_isolation.sql` — adds nullable `exclude_list_id` to `public.enrich_conveyor`
  - `sql/013_decouple_s1b_fallback.sql` — allows `'FALLBACK'` in `enrich_companies_scrape_status_check` and adds `s1_flow_id` (default `'s1_scrape_fit'`), `icp_tool_flow_id` (default `'check_icp_fit'`), `s3_flow_id` (default `'s3_email_people'`), and `idle_s1b` to `public.enrich_conveyor`
  - `docker/scraper/Dockerfile` — `python:3.13-slim` with `requests`, `httpx`, `beautifulsoup4`, `lxml`, `charset-normalizer` pre-installed
  - `scripts/plain_fetch.py` & `scripts/plain_fetch_split.py` — tracked sources of truth for Kestra namespace files `forestleads/leadgen/_files/scripts/plain_fetch*.py`
  - `scripts/personalize_validator.js` — single shared validator module for `personalize_one_call` and `batch_s4_personalize.py`
  - `scripts/batch_s2_icp.py` — async Jev batch worker for Stage 2
  - `scripts/batch_s3_email.py` — Bouncer Batch API + async TryKitt worker for Stage 3
  - `scripts/batch_s4_personalize.py` — async DeepSeek 2-pass worker for Stage 4
  - `scripts/kestra_deploy.py` — deterministic CLI helper to validate (`POST /api/v1/main/flows/validate`), deploy, and sync namespace files to `lip5i`
  - `flows/leadgen/s1b_treg_fallback.yml` & `flows/leadgen/conveyor_s1b.yml` — decoupled Treg fallback stage and tick
  - `flows/leadgen/s2_icp_batch.yml`, `flows/leadgen/s3_email_batch.yml`, `flows/leadgen/s4_personalize_batch.yml` — batch-worker stage flows (selectable via `enrich_conveyor`)
  - `system-flows/purge_old_executions.yml` — nightly 30-day Kestra execution/log retention flow
  - `tests/personalize_validator.test.mjs` — Node unit tests for Pass-1/Pass-2 personalization logic
  - `tests/test_plain_fetch.py` — pytest unit tests for fast-fail timeout and HTTP-skip rules
  - `tests/test_batch_workers.py` — pytest unit tests for S2/S3/S4 batch workers
  - `tests/verify_sql_gates.py` — live Postgres/Kestra integration checks against `__kestra_ci_fixture`
- **Modify:**
  - `flows/leadgen/conveyor_control.yml`, `conveyor_s1.yml`, `conveyor_s2.yml`, `conveyor_s3.yml`, `conveyor_s4.yml`, `conveyor_s5.yml`, `conveyor_status.yml`
  - `flows/leadgen/s1_scrape_fast.yml`, `s1_scrape_fit.yml`, `s3_email_people.yml`, `s4_personalize_companies.yml`, `s5_finalize_people.yml`, `s6_push_instantly.yml`
  - `flows/tools/personalize_one_call.yml`, `find_verify_email.yml`, `scrape_site.yml`
  - `system-flows/slack_conveyor_watch.yml`

---

### Task 0: Capture Live Baseline in Git, Back Up Databases & Create Isolated Worktree + Fixture

**Files:**
- Create: `C:\dev\systems` (clone), `sql/010_conveyor_flow_ids.sql`, `scripts/plain_fetch.py`, `scripts/kestra_deploy.py`, `tests/verify_sql_gates.py`

**Interfaces:**
- Produces: Git tag `baseline-live-2026-12-29` capturing exact live Kestra YAML + namespace files; worktree `C:\dev\systems\.worktrees\conveyor-hardening` on branch `feat/conveyor-hardening`; DB dump on `lip5i`; `scripts/kestra_deploy.py` (`validate_flow(yaml_path) -> bool`, `deploy_flow(yaml_path) -> dict`, `upload_ns_file(ns, rel_path, local_path) -> None`); fixture list `__kestra_ci_fixture` in `public.lists`.

- [ ] **Step 1: Back up LeadsDB and Kestra Postgres on `lip5i` and verify Zero Active Conveyor Runs**

Run:
```bash
ssh lip5i "/opt/homelab/stacks/leadsdb/backup.sh && docker exec homelab-kestra-postgres-1 pg_dump -U kestra -Fc kestra > /opt/homelab/backups/kestra-pre-audit-$(date +%F).dump && docker exec homelab-leadsdb-postgres-1 psql -U leads -d leads -At -c 'SELECT count(*) FROM public.enrich_conveyor WHERE enabled;'"
```
Expected: exit `0`, active enabled conveyor count `0`. (If non-zero, stop and report before touching live flows.)

- [ ] **Step 2: Clone `wesley-forestleads/systems`, export all live Kestra flows & `plain_fetch*.py`, and tag `baseline-live-2026-12-29`**

Clone `https://github.com/wesley-forestleads/systems` to `C:\dev\systems`. Export every active flow (`forestleads.leadgen`, `forestleads.tools`, `forestleads.sandbox`, `system`) from `homelab-kestra-postgres-1` into `flows/` and `system-flows/` (preserving `.yml` filenames) plus `/app/storage/main/forestleads/leadgen/_files/scripts/plain_fetch.py` and `plain_fetch_split.py` into `scripts/`, and write `sql/010_conveyor_flow_ids.sql` (`ALTER TABLE public.enrich_conveyor ADD COLUMN IF NOT EXISTS s2_flow_id ...`). Commit on `main` (local) and create annotated tag `baseline-live-2026-12-29`.

- [ ] **Step 3: Create isolated worktree (`using-git-worktrees`) and `scripts/kestra_deploy.py` + `__kestra_ci_fixture`**

Ensure `.worktrees/` is in `.gitignore`, run `git worktree add .worktrees/conveyor-hardening -b feat/conveyor-hardening`, and copy this plan to `docs/superpowers/plans/2026-12-29-kestra-conveyor-hardening.md`. Implement `scripts/kestra_deploy.py` reading `~/.kestractl/config.yaml` and verify `python scripts/kestra_deploy.py --validate-all` exits `0` with `0` validation errors on all baseline flows. Create idempotent fixture setup in `tests/verify_sql_gates.py --setup-fixture` inserting 5 deterministic companies/contacts under `lists.name = '__kestra_ci_fixture'` (`account_id = 1`, `bucket = 'ci-test'`).

- [ ] **Step 4: Commit Task 0 scaffolding**

```bash
git add .gitignore docs/superpowers/plans/2026-12-29-kestra-conveyor-hardening.md scripts/kestra_deploy.py tests/verify_sql_gates.py
git commit -m "chore: add kestra deploy validator and isolated ci fixture harness"
```

---

### Task 1: Add Missing LeadsDB Indexes, Vacuum Bloated Tables & Add Nightly Kestra Purge

**Files:**
- Create: `sql/011_indexes_and_hygiene.sql`, `system-flows/purge_old_executions.yml`
- Modify: `tests/verify_sql_gates.py`

**Interfaces:**
- Consumes: `scripts/kestra_deploy.py`
- Produces: Indexes `enrich_people_final_email_lower_idx`, `list_members_list_bucket_contact_idx`, `suppression_lower_email_idx`, `suppression_lower_domain_idx`; live flow `system/purge_old_executions`.

- [ ] **Step 1: Write failing index & bloat verification test in `tests/verify_sql_gates.py`**

Add `--check-hygiene` asserting:
1. All 4 indexes exist in `pg_indexes` on `public` (`enrich_people_final_email_lower_idx`, `list_members_list_bucket_contact_idx`, `suppression_lower_email_idx`, `suppression_lower_domain_idx`).
2. `EXPLAIN (FORMAT JSON)` for `SELECT 1 FROM public.enrich_people WHERE lower(btrim(final_email)) = 'test@example.com'` uses `Index Scan` / `Bitmap Heap Scan` (not `Seq Scan`).
3. `pg_stat_user_tables` dead tuples on `contact_emails` `< 1000`.
4. Kestra flow `system/purge_old_executions` exists and validates cleanly.

- [ ] **Step 2: Run verification to confirm RED**

Run: `python tests/verify_sql_gates.py --check-hygiene`
Expected: FAIL (`enrich_people_final_email_lower_idx` missing, `Seq Scan` on `enrich_people`, `contact_emails` dead tuples `> 40000`).

- [ ] **Step 3: Implement `sql/011_indexes_and_hygiene.sql` and `system-flows/purge_old_executions.yml`**

In `sql/011_indexes_and_hygiene.sql`:
- `CREATE INDEX CONCURRENTLY IF NOT EXISTS enrich_people_final_email_lower_idx ON public.enrich_people (lower(btrim(final_email))) WHERE final_email IS NOT NULL;`
- `CREATE INDEX CONCURRENTLY IF NOT EXISTS list_members_list_bucket_contact_idx ON public.list_members (list_id, bucket, contact_id);`
- `CREATE INDEX CONCURRENTLY IF NOT EXISTS suppression_lower_email_idx ON public.suppression (lower(email)) WHERE email IS NOT NULL;`
- `CREATE INDEX CONCURRENTLY IF NOT EXISTS suppression_lower_domain_idx ON public.suppression (lower(domain)) WHERE domain IS NOT NULL;`

Apply `sql/011_indexes_and_hygiene.sql` to `homelab-leadsdb-postgres-1`, then run `VACUUM (ANALYZE) public.contact_emails, public.companies, public.enrich_companies, public.enrich_people;`.
Create `system-flows/purge_old_executions.yml` scheduled daily at `03:30` (`io.kestra.plugin.core.execution.PurgeExecutions` + `io.kestra.plugin.core.log.PurgeLogs` with `endDate: "{{ now() | dateAdd(-30, 'DAYS') }}"`, `inputs.dry_run` defaulting to `false`, `states: [SUCCESS, WARNING, CANCELLED, KILLED]`), validate and deploy via `scripts/kestra_deploy.py`.

- [ ] **Step 4: Run verification to confirm GREEN**

Run: `python tests/verify_sql_gates.py --check-hygiene`
Expected: PASS (all 4 indexes present, Index Scan confirmed, `contact_emails` dead tuples `< 1000`, `system/purge_old_executions` validated & deployed).

- [ ] **Step 5: Commit**

```bash
git add sql/011_indexes_and_hygiene.sql system-flows/purge_old_executions.yml tests/verify_sql_gates.py
git commit -m "perf(db): add missing enrichment indexes, vacuum bloat, and schedule kestra purge"
```

---

### Task 2: Wire `target_icp` Through `s5_finalize_people` & `s6_push_instantly` (Backward-Compatible)

**Files:**
- Modify: `flows/leadgen/s5_finalize_people.yml`, `flows/leadgen/s6_push_instantly.yml`, `tests/verify_sql_gates.py`

**Interfaces:**
- Consumes: `enrich_companies.target_icp` (populated by `s4_personalize_companies` rev 4; `NULL` on legacy lists 75 & 95)
- Produces: `custom_variables["Target ICP"]` in `s6_push_instantly` when `btrim(ec.target_icp) <> ''` (omitted when `NULL`/blank via `json_strip_nulls`), configurable via flow input `target_icp_var_name` (default `"Target ICP"`).

- [ ] **Step 1: Write failing integration test `--check-target-icp` in `tests/verify_sql_gates.py`**

Seed two contacts on `__kestra_ci_fixture`: Company A with `target_icp = 'regional healthcare systems'`, `variable_1 = 'local SEO services'`, and Company B (legacy shape) with `target_icp = NULL`, `variable_1 = 'commercial electrical services'`. Run `s5_finalize_people` on `__kestra_ci_fixture`, then run `s6_push_instantly` (`dry_run: true`) and parse the `SAMPLE_LEADS` log output:
- Assert both contacts reach `final_status = 'READY'`.
- Assert Company A's `custom_variables` contains `"Target ICP": "regional healthcare systems"` AND `"Variable 1": "local SEO services"`.
- Assert Company B's `custom_variables` omits `"Target ICP"` (not `null` or `""`) and contains `"Variable 1": "commercial electrical services"`.

- [ ] **Step 2: Run test to confirm RED**

Run: `python tests/verify_sql_gates.py --check-target-icp`
Expected: FAIL (`"Target ICP"` missing from Company A's `SAMPLE_LEADS` `custom_variables`).

- [ ] **Step 3: Update `s6_push_instantly.yml` and `s5_finalize_people.yml` and deploy**

In `flows/leadgen/s6_push_instantly.yml`:
- Add input `target_icp_field` (`STRING`, `defaults: "Target ICP"`).
- In both `sample` and `build` SQL queries, select `NULLIF(btrim(COALESCE(ec.target_icp, '')), '') AS target_icp` and build `custom_variables` with `json_strip_nulls(json_build_object('Variable 1', btrim(ec.variable_1), :target_icp_field, NULLIF(btrim(COALESCE(ec.target_icp, '')), ''), 'linkedIn', NULLIF(btrim(COALESCE(ct.linkedin_url, '')), '')))`.
- In `record`, also store a concise note in `final_reason` (or `push_run_id` log) leaving `push_status` check constraints intact.
Validate and deploy via `scripts/kestra_deploy.py`.

- [ ] **Step 4: Run test to confirm GREEN (including legacy regression check on `list_id = 95` dry-run)**

Run: `python tests/verify_sql_gates.py --check-target-icp`
Expected: PASS (Company A carries `"Target ICP"`, Company B omits `"Target ICP"`, both `READY`).

- [ ] **Step 5: Commit**

```bash
git add flows/leadgen/s5_finalize_people.yml flows/leadgen/s6_push_instantly.yml tests/verify_sql_gates.py
git commit -m "fix(s6): pass target_icp custom variable to instantly with legacy null compatibility"
```

---

### Task 3: Fix `personalize_one_call` Pass-1/Pass-2 Desync, HTTP-Error Masking & Deduplicate Validator

**Files:**
- Create: `scripts/personalize_validator.js`, `tests/personalize_validator.test.mjs`
- Modify: `flows/tools/personalize_one_call.yml`

**Interfaces:**
- Produces: Pure deterministic evaluator `evaluatePersonalizationPasses({ siteText, pass1Code, pass1Body, pass2Code, pass2Body, prices }) -> PersonalizeResult` in `scripts/personalize_validator.js`, embedded once (no duplicate 230-line copies) in `flows/tools/personalize_one_call.yml`.

- [ ] **Step 1: Write failing unit tests in `tests/personalize_validator.test.mjs`**

Test cases using real website text fixtures:
1. `test_pass1_valid_case_study_pass2_none_does_not_desync`: Pass 1 returns valid `case_study` (`"grew Nike's ROAS 310% in 90 days"`, valid evidence, `target_icp: "enterprise footwear brands"`, invalid `ai_variable_1: "growth solutions"`). Pass 2 returns `type: "none"`, `target_icp: "local dentists"`, `ai_variable_1: "local SEO services"`. Assert result does **not** pair Nike's case-study opener with `"local dentists"` or overwrite `research_json` with `type: "none"` while keeping `personalization_source: "case_study"` (if Pass 2 drops the case study to `none`, either fall back opener to `GENERIC` so the whole email matches Pass 2's tuple, or keep Pass 1's opener + Pass 1's valid `target_icp` + Pass 1's `research_json` and only adopt Pass 2's `ai_variable_1` if Pass 2 kept the same client/case study).
2. `test_pass2_http_429_returns_ok_false_for_retry`: Pass 1 triggers `needs_retry: true`, Pass 2 returns `pass2Code: 429` (rate limit) or `null` (timeout). Assert `result.ok === false` so `s4_personalize_companies` marks `pers_status = 'ERROR'` for conveyor retry instead of saving generic fallbacks as `OK`.
3. `test_pass1_clean_hit_skips_retry`: Valid Pass 1 returns `needs_retry === false`, `ok === true`, exact token cost math.

- [ ] **Step 2: Run unit tests against current rev-4 logic to confirm RED**

Run: `node --test tests/personalize_validator.test.mjs`
Expected: FAIL on tests 1 and 2.

- [ ] **Step 3: Implement `scripts/personalize_validator.js` and update `flows/tools/personalize_one_call.yml`**

Enforce tuple coherence:
- When `needs_retry` is true and `pass2Code !== 200` (or reply truncated/non-JSON), return `ok: false` with the retry HTTP error so `conveyor_s4` retries cleanly.
- Evaluate Pass 2 as a complete coherent tuple `{opener, target_icp, variable_1, research_json}` first; only fall back field-by-field to Pass 1 if both passes share the same `type === 'none'` or same `client_name`, never mixing a Pass-1 named-client `case_study` opener with an unanchored Pass-2 `target_icp`/`research_json`.
- Generate/sync the single validator function into `flows/tools/personalize_one_call.yml` (eliminating the duplicated 230-line block), validate via Kestra API, and deploy.

- [ ] **Step 4: Run unit tests and 1 live Kestra subflow execution to confirm GREEN**

Run: `node --test tests/personalize_validator.test.mjs && python tests/verify_sql_gates.py --probe-personalize`
Expected: PASS (all Node tests pass, Kestra `personalize_one_call` probe returns `ok: true` with coherent outputs).

- [ ] **Step 5: Commit**

```bash
git add scripts/personalize_validator.js tests/personalize_validator.test.mjs flows/tools/personalize_one_call.yml tests/verify_sql_gates.py
git commit -m "fix(s4): prevent pass1/pass2 tuple desync and http error masking in personalize_one_call"
```

---

### Task 4: Fix Spending-Cap Premature `auto_off` & False "Done" Slack Alert

**Files:**
- Modify: `flows/leadgen/conveyor_s3.yml`, `flows/leadgen/conveyor_s4.yml`, `flows/leadgen/conveyor_s5.yml`, `system-flows/slack_conveyor_watch.yml`, `tests/verify_sql_gates.py`

**Interfaces:**
- Produces: Cap-safe `auto_off` in `conveyor_s5` (`enabled` stays `true` when cap-paused rows remain; raising `email_cap_usd` or `personalize_cap_usd` clears the corresponding cap `stop_reason` and resumes automatically) and accurate Slack alert routing in `slack_conveyor_watch`.

- [ ] **Step 1: Write failing cap-pause test `--check-cap-pause` in `tests/verify_sql_gates.py`**

On `__kestra_ci_fixture` (with 2 scraped ICP-fit companies whose contacts have unverified emails):
1. Set `enabled = true, email_cap_usd = 0.001, personalize_cap_usd = 0.05, idle_s1 = 3, idle_s2 = 3, idle_s4 = 3, idle_s5 = 3`.
2. Execute `conveyor_s3` once (hits cap -> `stop_reason = 'email cap reached'`) and `conveyor_s5` three times.
3. Assert `enabled` is **still `true`**, `stop_reason` is `'email cap reached'` (NOT `'done (email cap reached)'`), and `slack_conveyor_watch` renders `:warning:` (not `:white_check_mark:`).
4. Update `email_cap_usd = 0.05`, run `conveyor_s3` once, and assert `stop_reason` clears `'email cap reached'` and processes the pending contacts.

- [ ] **Step 2: Run test to confirm RED**

Run: `python tests/verify_sql_gates.py --check-cap-pause`
Expected: FAIL (`enabled` flipped to `false`, `stop_reason` rewritten to `'done (email cap reached)'`).

- [ ] **Step 3: Update `conveyor_s3.yml`, `conveyor_s4.yml`, `conveyor_s5.yml`, and `slack_conveyor_watch.yml`**

- In `conveyor_s3` (`note_idle`): when `allowed > 0` and `NOT cap_hit`, strip `'email cap reached'` from `stop_reason` so topping up the cap self-heals `stop_reason`.
- In `conveyor_s4` (`note_idle`): same self-heal for `'personalize cap reached'`.
- In `conveyor_s5` (`auto_off`): add `AND COALESCE(c.stop_reason, '') NOT LIKE '%cap reached%'` so a budget-paused list stays `enabled = true` (zero paid calls occur while capped because `allowed = 0`) until either the cap is raised or `conveyor_control(action='off')` is called.
- In `system-flows/slack_conveyor_watch.yml`: change `{% if r.stop_reason contains 'done' %}` to `{% if r.stop_reason == 'done' %}` so cap-related stop reasons always render `:warning:`.
Validate and deploy all 4 flows via `scripts/kestra_deploy.py`.

- [ ] **Step 4: Run test to confirm GREEN**

Run: `python tests/verify_sql_gates.py --check-cap-pause`
Expected: PASS (cap pause keeps `enabled = true`, `stop_reason = 'email cap reached'`, top-up self-heals and drains, true drain sets `enabled = false, stop_reason = 'done'`).

- [ ] **Step 5: Commit**

```bash
git add flows/leadgen/conveyor_s3.yml flows/leadgen/conveyor_s4.yml flows/leadgen/conveyor_s5.yml system-flows/slack_conveyor_watch.yml tests/verify_sql_gates.py
git commit -m "fix(conveyor): keep cap-paused lists resumable and fix false done slack alert"
```

---

### Task 5: Multi-Account Isolation (`suppression.account_id`, Same-Human Colleague Guard & Parameterized `exclude_list_id`)

**Files:**
- Create: `sql/012_account_isolation.sql`
- Modify: `flows/leadgen/s6_push_instantly.yml`, `flows/tools/find_verify_email.yml`, `flows/leadgen/conveyor_control.yml`, `flows/leadgen/conveyor_s1.yml`, `flows/leadgen/conveyor_s3.yml`, `flows/leadgen/conveyor_status.yml`, `flows/leadgen/s1_scrape_fast.yml`, `flows/leadgen/s3_email_people.yml`, `flows/leadgen/s5_finalize_people.yml`, `tests/verify_sql_gates.py`

**Interfaces:**
- Produces: `enrich_conveyor.exclude_list_id bigint DEFAULT 80` (nullable: `NULL` disables list-80 exclusion for client lists); account-scoped `suppression` filter `(s.account_id IS NULL OR s.account_id = l.account_id)` in `s6_push_instantly`; same-human exemption in `find_verify_email.check_found_email`.

- [ ] **Step 1: Write failing isolation tests `--check-isolation` in `tests/verify_sql_gates.py`**

1. Insert a temporary `suppression` row for `account_id = 4` (`domain = 'ci-isolated-test.example'`), run `s6_push_instantly` (`dry_run: true`) on `__kestra_ci_fixture` (`account_id = 1`), and assert the lead at `ci-isolated-test.example` is **picked** (not suppressed by account 4's blocklist), whereas a `suppression` row with `account_id = 1` or `account_id IS NULL` **does** suppress it. Clean up temp `suppression` rows in `finally`.
2. Insert two duplicate `contacts` rows (`Jane Doe` at the same `company_id`), give contact 1 `jane@ci-isolated-test.example` in `contact_emails`, and run `find_verify_email`'s `check_found_email` query for contact 2: assert `taken_by = ''` (same human at same company is NOT rejected as a colleague collision), while `Bob Smith` at the same company gets `taken_by = 'contact_emails'`.

- [ ] **Step 2: Run test to confirm RED**

Run: `python tests/verify_sql_gates.py --check-isolation`
Expected: FAIL (account 4 suppression blocks account 1 lead; duplicate `Jane Doe` contact row triggers false colleague rejection).

- [ ] **Step 3: Apply `sql/012_account_isolation.sql` and update flows**

- Apply `sql/012_account_isolation.sql`: `ALTER TABLE public.enrich_conveyor ADD COLUMN IF NOT EXISTS exclude_list_id bigint DEFAULT 80;`.
- Update `s6_push_instantly.yml` (`pick`): join `public.lists l ON l.id = p.list_id` and filter `suppression s` with `AND (s.account_id IS NULL OR s.account_id = l.account_id)`.
- Update `find_verify_email.yml` (`check_found_email`): scope `enrich_people` check to the same account (`JOIN public.lists l1 ... JOIN public.lists l2 ... WHERE l1.account_id = l2.account_id`) and exclude candidate holder rows where `holder_ct.company_id = target_ct.company_id` and normalized `first_name || last_name` is non-empty and identical.
- Pass `exclude_list_id` from `enrich_conveyor` (default `80`, `NULL` = skip exclusion) into `s1_scrape_fast`, `s3_email_people`, `s5_finalize_people`, and `conveyor_status`.
Validate and deploy all modified flows via `scripts/kestra_deploy.py`.

- [ ] **Step 4: Run test to confirm GREEN**

Run: `python tests/verify_sql_gates.py --check-isolation`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add sql/012_account_isolation.sql flows/ tests/verify_sql_gates.py
git commit -m "fix(isolation): scope suppression by account, allow same-human contacts, parameterize exclude_list_id"
```

---

### Task 6: Pre-Baked Scraper Docker Image + Fast-Fail `plain_fetch.py` / `plain_fetch_split.py` & `scrape_site` Timeouts

**Files:**
- Create: `docker/scraper/Dockerfile`, `tests/test_plain_fetch.py`
- Modify: `scripts/plain_fetch.py`, `scripts/plain_fetch_split.py`, `flows/leadgen/s1_scrape_fast.yml`, `flows/leadgen/s1_scrape_fit.yml`, `flows/tools/scrape_site.yml`

**Interfaces:**
- Produces: Local Docker image `forestleads/scraper:1.0` on `lip5i` (`requests`, `httpx`, `beautifulsoup4`, `lxml`, `charset-normalizer`); hardened `plain_fetch.py` and `plain_fetch_split.py` (`PAGE_TIMEOUT = (5, 12)`, `SITE_BUDGET = 40`, no retry on connect-timeout, skip `http://` when `https://` connect-times-out in both `do_site` and `do_home`); single-parse `scrape_site.yml` (`PT40S` homepage timeout).

- [ ] **Step 1: Write failing unit tests in `tests/test_plain_fetch.py`**

Using mocked `requests.Session.get` timing/exceptions:
1. `test_connect_timeout_is_not_retried_and_skips_http_same_host`: When `https://deadhost.example` raises `ConnectTimeout`, assert `fetch_retry` makes **1** attempt (not 2), and both `plain_fetch.do_site` and `plain_fetch_split.do_home` skip `http://deadhost.example` and try `https://www.deadhost.example` once, finishing in `<= 2 calls` total (not 6 calls!).
2. `test_read_timeout_or_503_retries_once`: When `https://flaky.example` returns `503` on call 1 and `200` on call 2, assert `fetch_retry` retries and succeeds.
3. `test_site_budget_capped_at_40s`: Assert `SITE_BUDGET <= 45` and `PAGE_TIMEOUT[0] <= 5`.

- [ ] **Step 2: Run `pytest tests/test_plain_fetch.py` to confirm RED**

Run: `pytest tests/test_plain_fetch.py -v`
Expected: FAIL (`ConnectTimeout` currently retried 6 times across 3 URLs; `SITE_BUDGET` is `120`).

- [ ] **Step 3: Build `forestleads/scraper:1.0` on `lip5i` and update `plain_fetch*.py`, `s1_scrape_fast.yml`, `s1_scrape_fit.yml`, `scrape_site.yml`**

- Build `docker/scraper/Dockerfile` on `lip5i` as `forestleads/scraper:1.0` and verify `docker run --rm forestleads/scraper:1.0 python -c "import requests, httpx, bs4, lxml, charset_normalizer; print('OK')"` prints `OK`.
- Update `scripts/plain_fetch.py` and `scripts/plain_fetch_split.py`: distinguish `connect_timeout` vs `read_timeout` in `fetch()`, only retry `("connection", "read_timeout")` or `status >= 500` in `fetch_retry()`, skip `http://` when `attempts[-1]["err"]` starts with `("dns", "refused", "connect_timeout")`, set `PAGE_TIMEOUT = (5, 12)`, `FETCH_SECONDS = 18`, `SITE_BUDGET = 40`, and upload both files to Kestra namespace `forestleads.leadgen` (`scripts/`).
- Update `flows/leadgen/s1_scrape_fast.yml` and `flows/leadgen/s1_scrape_fit.yml` (`plain_home` and `plain_inner`): set `containerImage: forestleads/scraper:1.0`, `pullPolicy: NEVER`, and remove `beforeCommands: [pip install ...]`.
- Update `flows/tools/scrape_site.yml`: tighten `scrape_homepage` timeout from `PT90S` (`readIdleTimeout: PT60S`) to `PT40S` (`readIdleTimeout: PT25S`), and pass `outputs.cap_homepage.outputs.body` into `choose_inner_pages` (extracting links in `cap_homepage` so the 1–4 MB raw file is read and `JSON.parse`d **once**, not twice).
Validate and deploy via `scripts/kestra_deploy.py`.

- [ ] **Step 4: Run unit tests + live `s1_scrape_fast` & `s1_scrape_fit` (`test_mode: true`) benchmark on 5 domains (including 1 unreachable RFC 5737 `203.0.113.1` / dead domain) to confirm GREEN**

Run: `pytest tests/test_plain_fetch.py -v && python tests/verify_sql_gates.py --probe-s1-testmode`
Expected: PASS (`plain_fetch` / `plain_fetch_split` start in `< 2s` with zero `pip install`, dead domain fails fast in `< 15s`).

- [ ] **Step 5: Commit**

```bash
git add docker/scraper/Dockerfile scripts/plain_fetch.py scripts/plain_fetch_split.py flows/leadgen/s1_scrape_fast.yml flows/leadgen/s1_scrape_fit.yml flows/tools/scrape_site.yml tests/test_plain_fetch.py tests/verify_sql_gates.py
git commit -m "perf(s1): pre-bake scraper image, fast-fail dead tcp timeouts, deduplicate scrape_site parse"
```

---

### Task 7: Wire `s1_scrape_fit` Into the Conveyor, Decouple `s1b_treg_fallback`, & Add Continuous Self-Draining (`LoopUntil`)

**Files:**
- Create: `sql/013_decouple_s1b_fallback.sql`, `flows/leadgen/s1b_treg_fallback.yml`, `flows/leadgen/conveyor_s1b.yml`
- Modify: `flows/leadgen/s1_scrape_fit.yml`, `flows/leadgen/s1_scrape_fast.yml`, `flows/leadgen/conveyor_s1.yml`, `flows/leadgen/conveyor_s2.yml`, `flows/leadgen/conveyor_s3.yml`, `flows/leadgen/conveyor_s4.yml`, `flows/leadgen/conveyor_s5.yml`, `flows/leadgen/conveyor_control.yml`, `flows/leadgen/conveyor_status.yml`, `tests/verify_sql_gates.py`

**Interfaces:**
- Produces:
  1. `s1_scrape_fit` wired into `conveyor_s1` as the default (`enrich_conveyor.s1_flow_id DEFAULT 's1_scrape_fit'`, with `'s1_scrape_fast'` retained as a 1-column fallback) and parameterized with `icp_tool_flow_id` (`enrich_conveyor.icp_tool_flow_id DEFAULT 'check_icp_fit'`, e.g. `'check_icp_fit_electrical'` for custom verticals) so homepage-first early-stop works for any vertical.
  2. `enrich_companies.scrape_status = 'FALLBACK'` queue state (ignored by `s2`, `s3`, `s4`, `s5` until resolved by `forestleads.leadgen/s1b_treg_fallback` + `conveyor_s1b`; once `s1b_treg_fallback` saves `scrape_status = 'OK'` with `icp_status IS NULL`, `conveyor_s2` automatically runs the ICP check on those Treg-rescued sites).
  3. Continuous self-draining in `conveyor_s1`, `conveyor_s1b`, `conveyor_s2`, `conveyor_s3`, and `conveyor_s4` via `io.kestra.plugin.core.flow.LoopUntil` (`maxIterations: 25`, re-checking `enabled` and `allowed` remaining budget before every batch so a stage immediately grabs the next waiting batch with `< 1s` gap while still stopping immediately on cap hit or `conveyor_control(off)`), plus non-blocking wake-up nudges (`Subflow` `wait: false` to downstream stage on batch completion and from `conveyor_control(on)` to `conveyor_s1`, keeping 2-minute staggered cron schedules as a self-healing safety heartbeat).

- [ ] **Step 1: Write failing `s1_scrape_fit` + `s1b` + continuous-drain tests `--check-s1b-decoupled` in `tests/verify_sql_gates.py`**

On `__kestra_ci_fixture` (containing 1 obvious non-fit homepage, 1 ICP-fit domain, 1 free-builder host, and 1 thin/403 fallback domain, with `s1_batch = 2` so draining requires 2 back-to-back batches in a single `conveyor_s1` tick):
1. Run `conveyor_s1` once (configured with `s1_flow_id = 's1_scrape_fit'`, `s1_batch = 2`).
2. Assert `conveyor_s1`'s `LoopUntil` drains **both** batches back-to-back in a single execution without waiting 2 minutes for cron.
3. Assert `s1_scrape_fit` skips HTTP + Jev on the free-builder host (`fit_path = 'free_builder'`), early-stops the obvious non-fit homepage without fetching inner pages (`fit_path = 'early_stop'`, `page_count = 1`), full-reads and marks the fit company (`fit_path = 'full_read'`, `icp_status = 'OK'`), and queues the 403 domain as `scrape_status = 'FALLBACK'` **without** blocking on Treg.
4. Assert `conveyor_s5.auto_off` refuses to switch the list off while the `'FALLBACK'` row exists, then run `s1b_treg_fallback` -> `conveyor_s2` and assert the `'FALLBACK'` row resolves cleanly to `'OK'` (with ICP checked by `s2`) or `'STOPPED'`.

- [ ] **Step 2: Run test to confirm RED**

Run: `python tests/verify_sql_gates.py --check-s1b-decoupled`
Expected: FAIL (`'FALLBACK'` constraint / `s1b_treg_fallback` missing, `s1_scrape_fit` not wired into `conveyor_s1`, `conveyor_s1` stops after 1 batch of `2` rows).

- [ ] **Step 3: Apply `sql/013_decouple_s1b_fallback.sql`, parameterize & wire `s1_scrape_fit` + `s1b_treg_fallback`, and add `LoopUntil` continuous draining + wake-up nudges**

- Apply `sql/013_decouple_s1b_fallback.sql`: update `enrich_companies_scrape_status_check` to `ANY (ARRAY['OK', 'STOPPED', 'ERROR', 'FALLBACK'])`; add `idle_s1b integer NOT NULL DEFAULT 0`, `s1_flow_id text NOT NULL DEFAULT 's1_scrape_fit'`, `icp_tool_flow_id text NOT NULL DEFAULT 'check_icp_fit'`, and `s3_flow_id text NOT NULL DEFAULT 's3_email_people'` to `public.enrich_conveyor` (ensure `sql/009_s1_scrape_fit.sql` columns/staging tables exist idempotently).
- Update `s1_scrape_fit.yml`: add inputs `icp_tool_flow_id` (`STRING`, `defaults: check_icp_fit`), `exclude_list_id` (`INT`, `defaults: 80`), and `async_fallback` (`BOOL`, `defaults: true`). Replace hardcoded `flowId: check_icp_fit` with `"{{ inputs.icp_tool_flow_id }}"`. When `async_fallback: true`, save `s.outcome = 'FALLBACK' OR f.outcome = 'FALLBACK'` rows to `enrich_companies` with `scrape_status = 'FALLBACK', scrape_method = 'fallback_queued', icp_status = NULL` and skip inline `treg_fallback`.
- Update `s1_scrape_fast.yml` similarly with `async_fallback` (`defaults: true`) so fallback decoupling works identically if a list sets `s1_flow_id = 's1_scrape_fast'`.
- Create `s1b_treg_fallback.yml` & `conveyor_s1b.yml`: picks `scrape_status = 'FALLBACK'` rows (`LIMIT 40`, `concurrency: 12`), runs `scrape_site`, updates to `'OK'` (leaving `icp_status IS NULL` for `conveyor_s2` to pick up!) / `'STOPPED'` / `'ERROR'`, and tracks `idle_s1b`.
- Wrap the batch execution inside `conveyor_s1`, `conveyor_s1b`, `conveyor_s2`, `conveyor_s3`, and `conveyor_s4` in `io.kestra.plugin.core.flow.LoopUntil` (`maxIterations: 25`, checking `enabled` + `allowed == 0` exit condition so stages immediately grab the next batch while work & budget remain), and fire a non-blocking downstream wake-up `Subflow` (`wait: false, allowFailure: true`) whenever a batch processes `> 0` rows (plus from `conveyor_control(action='on')` -> `conveyor_s1`). Because each `conveyor_s*` has `concurrency: { behavior: CANCEL, limit: 1 }`, duplicate nudges while a downstream stage is already draining cancel harmlessly, while an idle downstream stage wakes up in `< 1s`.
- Update `conveyor_s5.auto_off`, `conveyor_control`, and `conveyor_status` to include `idle_s1b >= idle_checks`, `s1_flow_id`, `icp_tool_flow_id`, `s3_flow_id`, and `NOT EXISTS (scrape_status = 'FALLBACK')`.
Validate and deploy via `scripts/kestra_deploy.py`.

- [ ] **Step 4: Run `--check-s1b-decoupled` to confirm GREEN**

Run: `python tests/verify_sql_gates.py --check-s1b-decoupled`
Expected: PASS (2 batches drained back-to-back in 1 tick, free-builder skipped, non-fit early-stopped on homepage, fallback queued to `s1b` and ICP-checked by `s2`).

- [ ] **Step 5: Commit**

```bash
git add sql/013_decouple_s1b_fallback.sql flows/leadgen/ tests/verify_sql_gates.py
git commit -m "perf(conveyor): wire s1_scrape_fit, decouple s1b treg fallback, and add LoopUntil continuous draining"
```

---

### Task 8: Batch Python Workers for Stages 2–4 (`Bouncer Batch API` + Async `httpx`) & Incremental S3 Dedupe

**Files:**
- Create: `scripts/batch_s2_icp.py`, `scripts/batch_s3_email.py`, `scripts/batch_s4_personalize.py`, `flows/leadgen/s2_icp_batch.yml`, `flows/leadgen/s3_email_batch.yml`, `flows/leadgen/s4_personalize_batch.yml`, `tests/test_batch_workers.py`
- Modify: `flows/leadgen/s3_email_people.yml`

**Interfaces:**
- Consumes: `forestleads/scraper:1.0` Docker image (`httpx` pre-installed), `scripts/personalize_validator.js` rules, `enrich_conveyor` columns `s2_flow_id`, `s3_flow_id`, `s4_flow_id` (allowing instant 1-column rollback to `s2_icp_companies`, `s3_email_people`, `s4_personalize_companies`).
- Produces: Batch flows `s2_icp_batch`, `s3_email_batch`, `s4_personalize_batch` executing 200–500 items in 1 container + 1 bulk SQL upsert (`jsonb_to_recordset` / `CopyIn`), eliminating ~95% of Kestra `Loop`+`Subflow` executions.

- [ ] **Step 1: Write failing unit tests in `tests/test_batch_workers.py`**

1. `test_s3_bouncer_batch_lifecycle_and_trykitt_colleague_guard`: Mock Bouncer Batch API (`POST /v1.1/email/verify/batch` -> `batchId`, poll `GET /v1.1/email/verify/batch/{id}` -> `completed`, download results; plus fallback to sync `GET /v1.1/email/verify` when batch size `< 10` or batch creation returns 429) and TryKitt `POST /job/find_email`. Assert exact parity with `find_verify_email` rules (Rule 4: risky/undeliverable Apollo email never falls back to TryKitt; unknown Bouncer verdict = `$0` cost; colleague guard skips Bouncer on taken emails).
2. `test_s2_jev_decision_tree_parity`: Feed 5 recorded `icp_answers` payloads from `list_id = 75` into `batch_s2_icp.py`'s decision tree and assert bit-for-bit parity on `icp_fit`, `icp_gate`, `icp_confidence`, and `icp_primary_service`.
3. `test_s4_async_2pass_parity`: Feed Pass-1 rejection + Pass-2 cached retry into `batch_s4_personalize.py` and assert exact match with `personalize_validator.js`.

- [ ] **Step 2: Run `pytest tests/test_batch_workers.py` to confirm RED**

Run: `pytest tests/test_batch_workers.py -v`
Expected: FAIL (worker modules do not exist yet).

- [ ] **Step 3: Fix `s3_email_people.dedupe_people` incremental guard and implement `batch_s2_icp.py`, `batch_s3_email.py`, `batch_s4_personalize.py` + Kestra batch flows**

- In `flows/leadgen/s3_email_people.yml` (and shared pre-step in `s3_email_batch.yml`): add a fast `EXISTS` short-circuit to `dedupe_people` so the full-list regex/window scan only executes when at least one un-enriched contact (`ep.contact_id IS NULL`) exists at an `icp_fit = true` company.
- Implement the 3 Python batch scripts using `asyncio` + `httpx.AsyncClient` (respecting concurrency caps: Jev `8`, Bouncer Batch chunk `500` / sync `16`, TryKitt `12`, DeepSeek `16`), writing results as JSON/CSV for a single set-based Postgres `INSERT ... ON CONFLICT DO UPDATE` task (zero per-row JDBC loops, zero per-row Kestra subflows), and also use `batch_s2_icp.py` inside `s1_scrape_fit` (`home` and `full` fit checks) when running default ICP prompts so `s1_scrape_fit` sheds its per-row Kestra subflow overhead too.
- Upload scripts to Kestra namespace `forestleads.leadgen` (`scripts/`), deploy `s2_icp_batch`, `s3_email_batch`, `s4_personalize_batch`, and wire `conveyor_s3` to use `COALESCE(NULLIF(btrim(s3_flow_id), ''), 's3_email_people')`.

- [ ] **Step 4: Run unit tests + full end-to-end conveyor smoke test (`S1 (s1_scrape_fit)` → `S1b` → `S2_batch` → `S3_batch` → `S4_batch` → `S5` → `S6 dry_run`) on `__kestra_ci_fixture`**

Run: `pytest tests/test_plain_fetch.py tests/test_batch_workers.py -v && node --test tests/personalize_validator.test.mjs && python tests/verify_sql_gates.py --e2e-conveyor-smoke`
Expected: PASS (all unit tests green; `__kestra_ci_fixture` runs automatically through `conveyor_control(on)` to `stop_reason = 'done'` with `0` errors, `< $0.05` spend, and `s6_push_instantly` `dry_run: true` emits valid `SAMPLE_LEADS` including `"Target ICP"` and `"Variable 1"`, then cleans up `__kestra_ci_fixture` test rows).

- [ ] **Step 5: Commit, verify `system/git_push_flows` (`dry_run: true`), and produce Acceptance Criteria Disposition Table**

```bash
git add scripts/ flows/ tests/
git commit -m "perf(s2-s4): add async batch workers with bouncer batch api and incremental s3 dedupe"
```
Run `system/git_push_flows` with `dry_run: true` to verify Kestra-to-GitHub sync readiness (do not force-push `main` without Wesley's sign-off; push branch `feat/conveyor-hardening` to `wesley-forestleads/systems` so a clean PR/revert diff is on GitHub).
