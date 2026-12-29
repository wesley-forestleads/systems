"""Live Postgres & Kestra integration verification harness against isolated `__kestra_ci_fixture`.

Safety invariant: NEVER mutates or deletes rows belonging to live lists (list_id = 75, 80, 95).
All fixture companies use reserved `.ci-fixture.invalid` / synthetic domains or test_mode tables,
and `--cleanup-fixture` deletes only `__kestra_ci_fixture` and its `ci-fixture-*` synthetic rows.
"""
from __future__ import annotations

import argparse
import json
import pathlib
import subprocess
import sys


REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "scripts"))
import kestra_deploy as kd  # noqa: E402

PROTECTED_LIST_IDS = {75, 80, 95}
FIXTURE_LIST_NAME = "__kestra_ci_fixture"
FIXTURE_BUCKET = "ci-test"


def psql(sql: str, db: str = "leads", user: str = "leads", container: str = "homelab-leadsdb-postgres-1") -> str:
    cmd = ["ssh", "lip5i", f"docker exec -i {container} psql -q -v ON_ERROR_STOP=1 -U {user} -d {db} -At -F '|'"]
    p = subprocess.run(cmd, input=sql.replace("\r\n", "\n").encode("utf-8"), capture_output=True)
    out = p.stdout.decode("utf-8", errors="replace").strip()
    err = p.stderr.decode("utf-8", errors="replace").strip()
    if p.returncode != 0:
        raise RuntimeError(f"psql failed (exit {p.returncode}):\n{err}\n{out}")
    return out


def psql_json(sql: str) -> object:
    wrapped = f"SELECT COALESCE(json_agg(t), '[]'::json) FROM ({sql.rstrip().rstrip(';')}) t;"
    raw = psql(wrapped)
    return json.loads(raw) if raw else []


def apply_sql_file(rel_path: str) -> None:
    sql_text = (REPO_ROOT / rel_path).read_text(encoding="utf-8")
    psql(sql_text)
    print(f"APPLIED SQL: {rel_path}")


def setup_fixture() -> int:
    sql = f"""
    INSERT INTO public.lists (account_id, name, notes)
    VALUES (1, '{FIXTURE_LIST_NAME}', 'Automated CI fixture list for Kestra conveyor hardening tests')
    ON CONFLICT (account_id, name) DO UPDATE SET notes = EXCLUDED.notes
    RETURNING id;
    """
    raw_id = psql(sql).splitlines()[0].strip()
    list_id = int(raw_id)
    if list_id in PROTECTED_LIST_IDS:
        raise RuntimeError(f"SAFETY ABORT: fixture list resolved to protected list_id={list_id}!")

    seed_sql = f"""
    -- Clean previous fixture state on this isolated list_id only
    DELETE FROM public.enrich_conveyor WHERE list_id = {list_id};
    DELETE FROM public.enrich_people WHERE list_id = {list_id};
    DELETE FROM public.enrich_companies WHERE list_id = {list_id};
    DELETE FROM public.list_members WHERE list_id = {list_id};

    -- Upsert 5 deterministic synthetic companies
    INSERT INTO public.companies (domain, name) VALUES
      ('alpha-agency.ci-fixture.invalid', 'Alpha Digital Agency'),
      ('beta-electric.ci-fixture.invalid', 'Beta Commercial Electric'),
      ('gamma-free.wixsite.com', 'Gamma Solo Freelancer'),
      ('delta-blocked.ci-fixture.invalid', 'Delta Protected Corp'),
      ('ci-isolated-test.example', 'Epsilon Account Test Co')
    ON CONFLICT (domain) DO UPDATE SET name = EXCLUDED.name;

    -- Create deterministic contacts for those 5 companies (tagged lead_list = '{FIXTURE_LIST_NAME}')
    DELETE FROM public.contacts WHERE lead_list = '{FIXTURE_LIST_NAME}';

    INSERT INTO public.contacts (company_id, first_name, last_name, full_name, title, linkedin_url, lead_list)
    SELECT id, 'Alice', 'Morgan', 'Alice Morgan', 'Founder', 'https://www.linkedin.com/in/ci-fixture-alice-morgan', '{FIXTURE_LIST_NAME}'
    FROM public.companies WHERE domain = 'alpha-agency.ci-fixture.invalid';

    INSERT INTO public.contacts (company_id, first_name, last_name, full_name, title, linkedin_url, lead_list)
    SELECT id, 'Brian', 'Cole', 'Brian Cole', 'President', NULL, '{FIXTURE_LIST_NAME}'
    FROM public.companies WHERE domain = 'beta-electric.ci-fixture.invalid';

    INSERT INTO public.contacts (company_id, first_name, last_name, full_name, title, linkedin_url, lead_list)
    SELECT id, 'Cara', 'Lane', 'Cara Lane', 'Owner', NULL, '{FIXTURE_LIST_NAME}'
    FROM public.companies WHERE domain = 'gamma-free.wixsite.com';

    INSERT INTO public.contacts (company_id, first_name, last_name, full_name, title, linkedin_url, lead_list)
    SELECT id, 'Derek', 'Shaw', 'Derek Shaw', 'CEO', NULL, '{FIXTURE_LIST_NAME}'
    FROM public.companies WHERE domain = 'delta-blocked.ci-fixture.invalid';

    INSERT INTO public.contacts (company_id, first_name, last_name, full_name, title, linkedin_url, lead_list)
    SELECT id, 'Jane', 'Doe', 'Jane Doe', 'Managing Partner', 'https://www.linkedin.com/in/ci-fixture-jane-doe-1', '{FIXTURE_LIST_NAME}'
    FROM public.companies WHERE domain = 'ci-isolated-test.example';

    INSERT INTO public.list_members (list_id, contact_id, bucket)
    SELECT {list_id}, id, '{FIXTURE_BUCKET}'
    FROM public.contacts WHERE lead_list = '{FIXTURE_LIST_NAME}';
    """
    psql(seed_sql)
    cnt = int(psql(f"SELECT count(*) FROM public.list_members WHERE list_id = {list_id};").strip())
    assert cnt == 5, f"Expected 5 fixture list_members, got {cnt}"
    print(f"FIXTURE READY: list_id={list_id} ({FIXTURE_LIST_NAME}), members={cnt}")
    return list_id


def get_fixture_list_id() -> int:
    raw = psql(f"SELECT id FROM public.lists WHERE account_id = 1 AND name = '{FIXTURE_LIST_NAME}';").strip()
    if not raw:
        return setup_fixture()
    lid = int(raw)
    if lid in PROTECTED_LIST_IDS:
        raise RuntimeError(f"SAFETY ABORT: protected list_id={lid}")
    return lid


def cleanup_fixture() -> None:
    raw = psql(f"SELECT id FROM public.lists WHERE account_id = 1 AND name = '{FIXTURE_LIST_NAME}';").strip()
    if raw:
        lid = int(raw)
        assert lid not in PROTECTED_LIST_IDS
        psql(f"""
        DELETE FROM public.enrich_conveyor WHERE list_id = {lid};
        DELETE FROM public.enrich_people WHERE list_id = {lid};
        DELETE FROM public.enrich_companies WHERE list_id = {lid};
        DELETE FROM public.list_members WHERE list_id = {lid};
        DELETE FROM public.contacts WHERE lead_list = '{FIXTURE_LIST_NAME}';
        DELETE FROM public.lists WHERE id = {lid};
        DELETE FROM public.companies WHERE domain IN (
          'alpha-agency.ci-fixture.invalid',
          'beta-electric.ci-fixture.invalid',
          'gamma-free.wixsite.com',
          'delta-blocked.ci-fixture.invalid',
          'ci-isolated-test.example'
        ) AND NOT EXISTS (SELECT 1 FROM public.contacts ct WHERE ct.company_id = public.companies.id);
        """)
        print(f"CLEANED UP fixture list_id={lid}")


def check_hygiene() -> None:
    expected_indexes = {
        "enrich_people_final_email_lower_idx",
        "list_members_list_bucket_contact_idx",
        "suppression_lower_email_idx",
        "suppression_lower_domain_idx",
        "contact_emails_domain_lower_idx",
        "enrich_people_final_domain_lower_idx",
    }
    rows = psql_json(
        "SELECT indexname FROM pg_indexes WHERE schemaname = 'public' "
        "AND indexname IN ('enrich_people_final_email_lower_idx','list_members_list_bucket_contact_idx',"
        "'suppression_lower_email_idx','suppression_lower_domain_idx',"
        "'contact_emails_domain_lower_idx','enrich_people_final_domain_lower_idx')"
    )
    found = {r["indexname"] for r in rows}
    missing = sorted(expected_indexes - found)

    explain_raw = psql(
        "EXPLAIN (FORMAT JSON) SELECT 1 FROM public.enrich_people "
        "WHERE lower(btrim(final_email)) = 'test@example.com' AND final_email IS NOT NULL;"
    )
    plan_json = json.loads(explain_raw)
    node_type = plan_json[0]["Plan"]["Node Type"]

    dead_raw = psql(
        "SELECT COALESCE(n_dead_tup, 0) FROM pg_stat_user_tables "
        "WHERE schemaname = 'public' AND relname = 'contact_emails';"
    )
    dead_tuples = int(dead_raw.strip() or "0")

    host, auth = kd.load_kestra_config()
    code, body = kd.http_request(f"{host}/api/v1/main/flows/system/purge_old_executions", "GET", auth)
    purge_src = body.decode("utf-8", "replace") if code == 200 else ""

    failures = []
    if missing:
        failures.append(f"Missing indexes: {missing}")
    if node_type == "Seq Scan":
        failures.append(f"enrich_people lower(btrim(final_email)) still uses Seq Scan (got {node_type})")
    if dead_tuples >= 1000:
        failures.append(f"contact_emails dead_tuples={dead_tuples} (expected < 1000)")
    if code != 200 or "-30" not in purge_src:
        failures.append(f"system/purge_old_executions missing or not 30d (HTTP {code})")

    if failures:
        raise AssertionError("HYGIENE CHECK FAILED:\n  - " + "\n  - ".join(failures))
    print(f"HYGIENE CHECK PASSED: indexes={sorted(found)}, plan={node_type}, contact_emails_dead={dead_tuples}, purge_flow=HTTP {code} (30d)")


def check_target_icp() -> None:
    lid = setup_fixture()
    seed_sql = f"""
    INSERT INTO public.enrich_companies (
      list_id, company_id, domain, company, scrape_status, icp_status, icp_fit,
      pers_status, personalization, variable_1, target_icp
    )
    SELECT {lid}, id, domain, name, 'OK', 'OK', true,
           'OK', 'Loved your Nike ROAS case study.', 'local SEO services', 'regional healthcare systems'
    FROM public.companies WHERE domain = 'alpha-agency.ci-fixture.invalid'
    UNION ALL
    SELECT {lid}, id, domain, name, 'OK', 'OK', true,
           'OK', 'Noticed your design-build electrical work.', 'commercial electrical bids', NULL
    FROM public.companies WHERE domain = 'beta-electric.ci-fixture.invalid';

    INSERT INTO public.enrich_people (list_id, contact_id, company_id, email_status, final_email, email_source)
    SELECT {lid}, ct.id, ct.company_id, 'OK', 'alice@alpha-agency.ci-fixture.invalid', 'apollo'
    FROM public.contacts ct
    JOIN public.companies co ON co.id = ct.company_id
    WHERE ct.lead_list = '{FIXTURE_LIST_NAME}' AND co.domain = 'alpha-agency.ci-fixture.invalid'
    UNION ALL
    SELECT {lid}, ct.id, ct.company_id, 'OK', 'brian@beta-electric.ci-fixture.invalid', 'apollo'
    FROM public.contacts ct
    JOIN public.companies co ON co.id = ct.company_id
    WHERE ct.lead_list = '{FIXTURE_LIST_NAME}' AND co.domain = 'beta-electric.ci-fixture.invalid';
    """
    psql(seed_sql)

    r_s5 = kd.run_flow("forestleads.leadgen", "s5_finalize_people", {"list_id": lid, "bucket": FIXTURE_BUCKET})
    assert r_s5["state"] == "SUCCESS", f"s5_finalize_people failed: {r_s5}"
    ready_cnt = int(psql(f"SELECT count(*) FROM public.enrich_people WHERE list_id = {lid} AND final_status = 'READY';").strip())
    assert ready_cnt == 2, f"Expected 2 READY contacts in DB, got {ready_cnt}"

    r_s6 = kd.run_flow(
        "forestleads.leadgen",
        "s6_push_instantly",
        {"list_id": lid, "campaign_id": "00000000-0000-0000-0000-000000000000", "dry_run": True},
    )
    assert r_s6["state"] == "SUCCESS", f"s6_push_instantly dry_run failed: {r_s6}"

    sample_json = None
    for entry in r_s6["logs"]:
        msg = entry.get("message") or ""
        if msg.startswith("SAMPLE_LEADS "):
            sample_json = json.loads(msg[len("SAMPLE_LEADS "):])
            break
    assert sample_json is not None, f"SAMPLE_LEADS log not found in s6 logs: {r_s6['logs']}"

    by_email = {item["email"]: item for item in sample_json}
    alice_cv = by_email["alice@alpha-agency.ci-fixture.invalid"]["custom_variables"]
    brian_cv = by_email["brian@beta-electric.ci-fixture.invalid"]["custom_variables"]

    assert alice_cv.get("Variable 1") == "local SEO services", f"Alice Variable 1 mismatch: {alice_cv}"
    assert alice_cv.get("Target ICP") == "regional healthcare systems", f"Alice missing Target ICP: {alice_cv}"
    assert brian_cv.get("Variable 1") == "commercial electrical bids", f"Brian Variable 1 mismatch: {brian_cv}"
    assert "Target ICP" not in brian_cv, f"Legacy NULL Target ICP should be stripped, got: {brian_cv}"
    print(f"TARGET ICP CHECK PASSED: Alice={alice_cv}, Brian={brian_cv}")


def probe_personalize() -> None:
    lid = setup_fixture()
    sample_site = (
        "## https://alpha-agency.ci-fixture.invalid\n\n"
        "Alpha Digital Agency is a B2B paid search agency. "
        "Case Study: Alpha Digital Agency grew HubSpot's SQL pipeline 240% in 6 months through paid search management. "
        "We specialize in paid search management and B2B SEO for B2B SaaS companies."
    )
    safe_site = sample_site.replace("'", "''")
    psql(f"""
    INSERT INTO public.enrich_companies (list_id, company_id, domain, company, scrape_status, site_text, icp_status, icp_fit)
    SELECT {lid}, id, domain, name, 'OK', '{safe_site}', 'OK', true
    FROM public.companies WHERE domain = 'alpha-agency.ci-fixture.invalid';

    INSERT INTO public.enrich_people (list_id, contact_id, company_id, email_status, final_email, email_source)
    SELECT {lid}, ct.id, ct.company_id, 'OK', 'alice@alpha-agency.ci-fixture.invalid', 'apollo'
    FROM public.contacts ct
    JOIN public.companies co ON co.id = ct.company_id
    WHERE ct.lead_list = '{FIXTURE_LIST_NAME}' AND co.domain = 'alpha-agency.ci-fixture.invalid';
    """)
    r = kd.run_flow(
        "forestleads.leadgen",
        "s4_personalize_companies",
        {"list_id": lid, "batch_size": 1, "concurrency": 1},
    )
    assert r["state"] == "SUCCESS", f"s4_personalize_companies probe failed: {r}"
    rows = psql_json(
        f"SELECT pers_status, personalization, personalization_source, target_icp, variable_1, pers_cost_usd, pers_error "
        f"FROM public.enrich_companies WHERE list_id = {lid} AND domain = 'alpha-agency.ci-fixture.invalid';"
    )
    assert len(rows) == 1, f"Expected 1 personalized row, got {rows}"
    outs = rows[0]
    assert outs["pers_status"] == "OK", f"Expected pers_status=OK, got: {outs}"
    assert (outs["personalization"] or "").startswith("I "), f"Unexpected personalization: {outs}"
    assert outs["target_icp"], f"Missing target_icp: {outs}"
    assert outs["variable_1"], f"Missing variable_1: {outs}"
    print(
        f"PERSONALIZE PROBE PASSED: status={outs['pers_status']}, src={outs['personalization_source']}, "
        f"opener={outs['personalization']!r}, icp={outs['target_icp']!r}, v1={outs['variable_1']!r}, cost=${outs['pers_cost_usd']}"
    )


def check_cap_pause() -> None:
    lid = setup_fixture()
    sample_site = (
        "## https://alpha-agency.ci-fixture.invalid\n\n"
        "Alpha Digital Agency grew HubSpot's SQL pipeline 240% in 6 months through paid search management for B2B SaaS companies."
    ).replace("'", "''")
    try:
        # Seed 1 scraped ICP-fit company + primary work email on contact_emails so conveyor_s3 sees est=$0.008 > cap=$0.001
        psql(f"""
        INSERT INTO public.enrich_companies (list_id, company_id, domain, company, scrape_status, site_text, icp_status, icp_fit)
        SELECT {lid}, id, domain, name, 'OK', '{sample_site}', 'OK', true
        FROM public.companies WHERE domain = 'alpha-agency.ci-fixture.invalid';

        DELETE FROM public.contact_emails WHERE email = 'alice@alpha-agency.ci-fixture.invalid';
        INSERT INTO public.contact_emails (contact_id, email, is_primary, kind)
        SELECT ct.id, 'alice@alpha-agency.ci-fixture.invalid', true, 'work'
        FROM public.contacts ct
        JOIN public.companies co ON co.id = ct.company_id
        WHERE ct.lead_list = '{FIXTURE_LIST_NAME}' AND co.domain = 'alpha-agency.ci-fixture.invalid';

        -- Mark the other 4 fixture companies STOPPED so only alpha-agency is pending
        INSERT INTO public.enrich_companies (list_id, company_id, domain, company, scrape_status)
        SELECT {lid}, co.id, co.domain, co.name, 'STOPPED'
        FROM public.companies co
        JOIN public.contacts ct ON ct.company_id = co.id
        WHERE ct.lead_list = '{FIXTURE_LIST_NAME}' AND co.domain <> 'alpha-agency.ci-fixture.invalid';

        INSERT INTO public.enrich_conveyor (
          list_id, enabled, bucket, email_cap_usd, personalize_cap_usd,
          idle_checks, idle_s1, idle_s1b, idle_s2, idle_s3, idle_s4, idle_s5, started_at
        ) VALUES (
          {lid}, true, '{FIXTURE_BUCKET}', 0.001, 0.001,
          1, 1, 1, 1, 0, 1, 0, now()
        );
        """)

        r3 = kd.run_flow("forestleads.leadgen", "conveyor_s3", {})
        assert r3["state"] == "SUCCESS", f"conveyor_s3 failed: {r3}"
        # Tick 1 of s5 finalizes the 4 STOPPED companies; Tick 2 of s5 hits idle_s5 >= idle_checks (1) and tests auto_off!
        kd.run_flow("forestleads.leadgen", "conveyor_s5", {})
        r5 = kd.run_flow("forestleads.leadgen", "conveyor_s5", {})
        assert r5["state"] == "SUCCESS", f"conveyor_s5 failed: {r5}"

        row = psql_json(f"SELECT enabled, stop_reason, idle_s3, idle_s5 FROM public.enrich_conveyor WHERE list_id = {lid};")[0]
        assert row["enabled"] is True, f"Cap-paused list prematurely auto-disabled! row={row}"
        assert row["stop_reason"] == "email cap reached", f"Expected stop_reason='email cap reached', got {row}"

        # Check slack_conveyor_watch YAML template no longer matches substring `contains 'done'`
        watch_yml = (REPO_ROOT / "system-flows" / "slack_conveyor_watch.yml").read_text(encoding="utf-8")
        assert "contains 'done'" not in watch_yml, "slack_conveyor_watch still uses `contains 'done'` substring check!"
        assert "r.stop_reason == 'done'" in watch_yml, "slack_conveyor_watch must check `r.stop_reason == 'done'`"

        # Now simulate email stage completed + top up both caps, verify self-heal clears cap stop_reason and resumes S4 -> done
        psql(f"""
        INSERT INTO public.enrich_people (list_id, contact_id, company_id, email_status, final_email, email_source, email_cost_usd)
        SELECT {lid}, ct.id, ct.company_id, 'OK', 'alice@alpha-agency.ci-fixture.invalid', 'apollo', 0.008
        FROM public.contacts ct
        JOIN public.companies co ON co.id = ct.company_id
        WHERE ct.lead_list = '{FIXTURE_LIST_NAME}' AND co.domain = 'alpha-agency.ci-fixture.invalid';

        UPDATE public.enrich_conveyor
        SET email_cap_usd = 0.05, personalize_cap_usd = 0.05, idle_checks = 1
        WHERE list_id = {lid};
        """)

        kd.run_flow("forestleads.leadgen", "conveyor_s3", {})
        kd.run_flow("forestleads.leadgen", "conveyor_s4", {})
        # Second s4 tick marks idle_s4 >= 1 after personalizing alpha-agency
        kd.run_flow("forestleads.leadgen", "conveyor_s4", {})
        # First s5 tick finalizes Alice to READY (idle_s5=0); second s5 tick sees idle_s5=1 and cleanly switches off with 'done'
        kd.run_flow("forestleads.leadgen", "conveyor_s5", {})
        kd.run_flow("forestleads.leadgen", "conveyor_s5", {})

        row_after = psql_json(f"SELECT enabled, stop_reason FROM public.enrich_conveyor WHERE list_id = {lid};")[0]
        assert row_after["enabled"] is False, f"Expected list to auto-off cleanly after top-up drain, got {row_after}"
        assert row_after["stop_reason"] == "done", f"Expected clean stop_reason='done' after top-up self-heal, got {row_after}"
        print(f"CAP PAUSE & TOP-UP SELF-HEAL CHECK PASSED: paused={row}, finished={row_after}")
    finally:
        psql(f"""
        DELETE FROM public.enrich_conveyor WHERE list_id = {lid};
        DELETE FROM public.contact_emails WHERE email = 'alice@alpha-agency.ci-fixture.invalid';
        """)


def extract_yaml_task_sql(rel_yaml_path: str, task_id: str) -> str:
    txt = (REPO_ROOT / rel_yaml_path).read_text(encoding="utf-8").replace("\r\n", "\n")
    marker = f"- id: {task_id}\n"
    idx = txt.find(marker)
    assert idx >= 0, f"Task {task_id} not found in {rel_yaml_path}"
    after = txt[idx + len(marker):]
    sql_idx = after.find("sql: |\n")
    assert sql_idx >= 0, f"sql: | not found in {task_id}"
    after_sql = after[sql_idx + len("sql: |\n"):]
    lines = after_sql.split("\n")
    indent = None
    out = []
    for ln in lines:
        if not ln.strip():
            out.append("")
            continue
        cur_indent = len(ln) - len(ln.lstrip(" "))
        if indent is None:
            indent = cur_indent
        if cur_indent < indent:
            break
        out.append(ln[indent:])
    return "\n".join(out).strip()


def check_isolation() -> None:
    lid = setup_fixture()
    try:
        # 1. Seed Jane Doe at ci-isolated-test.example as READY on list_id=96 (account_id=1)
        psql(f"""
        INSERT INTO public.enrich_companies (
          list_id, company_id, domain, company, scrape_status, icp_status, icp_fit,
          pers_status, personalization, variable_1, target_icp
        )
        SELECT {lid}, id, domain, name, 'OK', 'OK', true,
               'OK', 'Saw your recent growth.', 'consulting services', 'mid-market firms'
        FROM public.companies WHERE domain = 'ci-isolated-test.example';

        INSERT INTO public.enrich_people (
          list_id, contact_id, company_id, email_status, final_email, email_source, final_status
        )
        SELECT {lid}, ct.id, ct.company_id, 'OK', 'jane@ci-isolated-test.example', 'apollo', 'READY'
        FROM public.contacts ct
        JOIN public.companies co ON co.id = ct.company_id
        WHERE ct.lead_list = '{FIXTURE_LIST_NAME}' AND co.domain = 'ci-isolated-test.example';

        DELETE FROM public.suppression WHERE domain = 'ci-isolated-test.example';
        INSERT INTO public.suppression (account_id, domain, reason)
        VALUES (4, 'ci-isolated-test.example', 'ci_test_acct4');
        """)

        r_acct4 = kd.run_flow(
            "forestleads.leadgen",
            "s6_push_instantly",
            {"list_id": lid, "campaign_id": "00000000-0000-0000-0000-000000000000", "dry_run": True},
        )
        assert r_acct4["state"] == "SUCCESS", r_acct4
        has_sample_acct4 = any((l.get("message") or "").startswith("SAMPLE_LEADS ") for l in r_acct4["logs"])
        assert has_sample_acct4, "Account 4 suppression leaked and blocked Account 1's lead in s6_push_instantly!"

        # Same-account (account_id=1) suppression MUST block
        psql("UPDATE public.suppression SET account_id = 1 WHERE domain = 'ci-isolated-test.example';")
        r_acct1 = kd.run_flow(
            "forestleads.leadgen",
            "s6_push_instantly",
            {"list_id": lid, "campaign_id": "00000000-0000-0000-0000-000000000000", "dry_run": True},
        )
        has_sample_acct1 = any((l.get("message") or "").startswith("SAMPLE_LEADS ") for l in r_acct1["logs"])
        assert not has_sample_acct1, "Same-account suppression failed to block Account 1 lead!"

        # Global (account_id IS NULL) suppression MUST block
        psql("UPDATE public.suppression SET account_id = NULL WHERE domain = 'ci-isolated-test.example';")
        r_global = kd.run_flow(
            "forestleads.leadgen",
            "s6_push_instantly",
            {"list_id": lid, "campaign_id": "00000000-0000-0000-0000-000000000000", "dry_run": True},
        )
        has_sample_global = any((l.get("message") or "").startswith("SAMPLE_LEADS ") for l in r_global["logs"])
        assert not has_sample_global, "Global (NULL account_id) suppression failed to block lead!"

        # 2. Same-human duplicate contact vs real colleague collision in find_verify_email.check_found_email
        ids_raw = psql(f"""
        DELETE FROM public.contact_emails WHERE email = 'jane@ci-isolated-test.example';
        INSERT INTO public.contact_emails (contact_id, email, is_primary, kind)
        SELECT ct.id, 'jane@ci-isolated-test.example', true, 'work'
        FROM public.contacts ct
        JOIN public.companies co ON co.id = ct.company_id
        WHERE ct.lead_list = '{FIXTURE_LIST_NAME}' AND co.domain = 'ci-isolated-test.example' AND ct.first_name = 'Jane'
        RETURNING contact_id;
        """).strip()
        jane1_id = int(ids_raw.splitlines()[0])

        jane2_id = int(psql(f"""
        INSERT INTO public.contacts (company_id, first_name, last_name, full_name, title, lead_list)
        SELECT id, 'Jane', 'Doe', 'Jane Doe', 'Partner', '{FIXTURE_LIST_NAME}'
        FROM public.companies WHERE domain = 'ci-isolated-test.example'
        RETURNING id;
        """).strip())

        bob_id = int(psql(f"""
        INSERT INTO public.contacts (company_id, first_name, last_name, full_name, title, lead_list)
        SELECT id, 'Bob', 'Smith', 'Bob Smith', 'VP Sales', '{FIXTURE_LIST_NAME}'
        FROM public.companies WHERE domain = 'ci-isolated-test.example'
        RETURNING id;
        """).strip())

        guard_sql_tpl = extract_yaml_task_sql("flows/tools/find_verify_email.yml", "check_found_email")

        def eval_guard(cid: int) -> str:
            q = (
                guard_sql_tpl
                .replace(":email", "'jane@ci-isolated-test.example'")
                .replace(":contact_id", f"'{cid}'")
                .replace(":list_id", f"'{lid}'")
            )
            return psql(q).strip()

        jane2_taken = eval_guard(jane2_id)
        bob_taken = eval_guard(bob_id)
        assert jane2_taken == "", f"Same-human duplicate Jane Doe #{jane2_id} (holder #{jane1_id}) falsely blocked: taken_by={jane2_taken!r}"
        assert bob_taken == "contact_emails", f"Different colleague Bob Smith #{bob_id} should be blocked by contact_emails, got {bob_taken!r}"

        # 3. Verify enrich_conveyor.exclude_list_id column exists
        col_chk = psql(
            "SELECT column_default FROM information_schema.columns "
            "WHERE table_schema='public' AND table_name='enrich_conveyor' AND column_name='exclude_list_id';"
        ).strip()
        assert "80" in col_chk, f"Expected enrich_conveyor.exclude_list_id default 80, got {col_chk!r}"

        print(f"ISOLATION CHECK PASSED: acct4_suppression_isolated=True, jane2_taken={jane2_taken!r}, bob_taken={bob_taken!r}, exclude_list_id_default={col_chk}")
    finally:
        psql("""
        DELETE FROM public.suppression WHERE domain = 'ci-isolated-test.example';
        DELETE FROM public.contact_emails WHERE email = 'jane@ci-isolated-test.example';
        """)


def probe_s1_testmode() -> None:
    import time as _time

    lid = setup_fixture()
    psql("TRUNCATE TABLE public.enrich_scrape_test;")
    t0 = _time.monotonic()
    r = kd.run_flow(
        "forestleads.leadgen",
        "s1_scrape_fast",
        {
            "list_id": lid,
            "bucket": FIXTURE_BUCKET,
            "batch_size": 3,
            "concurrency": 4,
            "test_mode": True,
            "domains": "alpha-agency.ci-fixture.invalid,gamma-free.wixsite.com",
        },
    )
    elapsed = _time.monotonic() - t0
    assert r["state"] == "SUCCESS", f"s1_scrape_fast test_mode failed: {r}"
    rows = psql_json(
        f"SELECT domain, scrape_status, scrape_method, scrape_seconds "
        f"FROM public.enrich_scrape_test WHERE list_id = {lid} ORDER BY domain;"
    )
    assert len(rows) == 2, f"Expected 2 rows in enrich_scrape_test, got {rows}"
    by_dom = {row["domain"]: row for row in rows}
    assert by_dom["gamma-free.wixsite.com"]["scrape_method"] == "skipped"
    assert by_dom["alpha-agency.ci-fixture.invalid"]["scrape_status"] == "STOPPED"
    assert elapsed < 30, f"Expected pre-baked s1_scrape_fast to finish in < 30s without pip install, took {elapsed:.1f}s"
    psql(f"DELETE FROM public.enrich_scrape_test WHERE list_id = {lid};")
    print(f"S1 PRE-BAKED TEST_MODE PROBE PASSED in {elapsed:.1f}s: {rows}")


def check_s1b_decoupled() -> None:
    lid = setup_fixture()
    s1b_bucket = "s1b-test"
    test_domains = [
        ("gamma-free.wixsite.com", "Gamma Solo Freelancer"),
        ("alpha-agency.ci-fixture.invalid", "Alpha Dead Host"),
        ("basecamp.com", "Basecamp Project Management SaaS"),
        ("example.com", "Example IANA Thin Site"),
    ]
    try:
        for dom, name in test_domains:
            psql(f"""
            INSERT INTO public.companies (domain, name) VALUES ('{dom}', '{name}')
            ON CONFLICT (domain) DO NOTHING;
            INSERT INTO public.contacts (company_id, first_name, last_name, full_name, title, lead_list)
            SELECT id, 'Test', 'User', 'Test User', 'Owner', '{FIXTURE_LIST_NAME}_s1b'
            FROM public.companies WHERE domain = '{dom}';
            """)
        psql(f"""
        INSERT INTO public.list_members (list_id, contact_id, bucket)
        SELECT {lid}, id, '{s1b_bucket}'
        FROM public.contacts WHERE lead_list = '{FIXTURE_LIST_NAME}_s1b'
        ON CONFLICT (list_id, contact_id) DO UPDATE SET bucket = '{s1b_bucket}';
        """)

        # Part A: Direct s1_scrape_fit run with async_fallback=True must queue example.com as scrape_status='FALLBACK'
        r_fit = kd.run_flow(
            "forestleads.leadgen",
            "s1_scrape_fit",
            {
                "list_id": lid,
                "bucket": s1b_bucket,
                "batch_size": 4,
                "concurrency": 4,
                "jev_concurrency": 4,
                "icp_tool_flow_id": "check_icp_fit",
                "async_fallback": True,
            },
        )
        assert r_fit["state"] == "SUCCESS", f"s1_scrape_fit failed: {r_fit}"

        rows = psql_json(
            f"SELECT domain, scrape_status, scrape_method, icp_status, icp_fit, fit_path, page_count "
            f"FROM public.enrich_companies WHERE list_id = {lid} ORDER BY domain;"
        )
        by_dom = {r["domain"]: r for r in rows}
        assert by_dom["gamma-free.wixsite.com"]["fit_path"] == "free_builder", by_dom
        assert by_dom["alpha-agency.ci-fixture.invalid"]["fit_path"] == "dead", by_dom
        assert by_dom["basecamp.com"]["fit_path"] == "early_stop", f"Expected basecamp.com early_stop on homepage, got {by_dom['basecamp.com']}"
        assert by_dom["basecamp.com"]["page_count"] == 1, f"Expected page_count=1 on early_stop, got {by_dom['basecamp.com']}"
        assert by_dom["example.com"]["scrape_status"] == "FALLBACK", f"Expected example.com queued as FALLBACK, got {by_dom['example.com']}"
        assert by_dom["example.com"]["scrape_method"] == "fallback_queued", by_dom["example.com"]

        # Part B: conveyor_s5.auto_off must NOT switch off while a FALLBACK row is still pending
        psql(f"""
        INSERT INTO public.enrich_conveyor (
          list_id, enabled, bucket, email_cap_usd, personalize_cap_usd,
          s1_flow_id, icp_tool_flow_id, s1_batch, s1_conc,
          idle_checks, idle_s1, idle_s1b, idle_s2, idle_s3, idle_s4, idle_s5, started_at
        ) VALUES (
          {lid}, true, '{s1b_bucket}', 0.05, 0.05,
          's1_scrape_fit', 'check_icp_fit', 2, 4,
          1, 1, 1, 1, 1, 1, 0, now()
        );
        """)
        kd.run_flow("forestleads.leadgen", "conveyor_s5", {})
        kd.run_flow("forestleads.leadgen", "conveyor_s5", {})
        cv_mid = psql_json(f"SELECT enabled, stop_reason FROM public.enrich_conveyor WHERE list_id = {lid};")[0]
        assert cv_mid["enabled"] is True, f"auto_off turned off list while FALLBACK row still pending! {cv_mid}"

        # Part C: s1b_treg_fallback resolves example.com from FALLBACK -> OK or STOPPED (method='treg')
        r_s1b = kd.run_flow("forestleads.leadgen", "s1b_treg_fallback", {"list_id": lid, "batch_size": 10, "concurrency": 2})
        assert r_s1b["state"] == "SUCCESS", f"s1b_treg_fallback failed: {r_s1b}"
        ex_after = psql_json(
            f"SELECT scrape_status, scrape_method FROM public.enrich_companies WHERE list_id = {lid} AND domain = 'example.com';"
        )[0]
        assert ex_after["scrape_status"] in ("OK", "STOPPED"), f"Expected FALLBACK resolved, got {ex_after}"
        assert ex_after["scrape_method"] == "treg", ex_after

        # Part D: Continuous LoopUntil drain test — reset enrich_companies, set s1_batch=2 for 4 companies,
        # run ONE conveyor_s1 execution, and assert all 4 companies are processed back-to-back without waiting for cron!
        psql(f"""
        DELETE FROM public.enrich_companies WHERE list_id = {lid};
        UPDATE public.enrich_conveyor
        SET enabled = true, s1_batch = 2, idle_s1 = 0, stop_reason = NULL
        WHERE list_id = {lid};
        """)
        r_drain = kd.run_flow("forestleads.leadgen", "conveyor_s1", {"nudge_downstream": False})
        assert r_drain["state"] == "SUCCESS", f"conveyor_s1 drain failed: {r_drain}"
        drained_cnt = int(psql(f"SELECT count(*) FROM public.enrich_companies WHERE list_id = {lid};").strip())
        assert drained_cnt == 4, f"Expected LoopUntil in conveyor_s1 to drain all 4 companies across 2 batches of 2, got {drained_cnt}"

        print(f"S1_SCRAPE_FIT + S1B + LOOP_UNTIL DRAIN CHECK PASSED: early_stop={by_dom['basecamp.com']['fit_path']}, s1b={ex_after}, drained={drained_cnt}/4")
    finally:
        psql(f"""
        DELETE FROM public.enrich_conveyor WHERE list_id = {lid};
        DELETE FROM public.enrich_people WHERE list_id = {lid};
        DELETE FROM public.enrich_companies WHERE list_id = {lid};
        DELETE FROM public.list_members WHERE list_id = {lid} AND bucket = '{s1b_bucket}';
        DELETE FROM public.contacts WHERE lead_list = '{FIXTURE_LIST_NAME}_s1b';
        DELETE FROM public.companies WHERE domain IN ('basecamp.com', 'example.com')
          AND NOT EXISTS (SELECT 1 FROM public.contacts ct WHERE ct.company_id = public.companies.id);
        """)


def e2e_conveyor_smoke() -> None:
    """Task 8 E2E live conveyor check: S1 (s1_scrape_fit) -> S1b -> S2_batch -> S3_batch -> S4_batch -> S5 -> S6 dry_run."""
    import time

    lid = setup_fixture()
    e2e_bucket = "ci-e2e"
    try:
        # Assert unlogged batch staging tables exist
        stg = psql_json("""
        SELECT table_name FROM information_schema.tables
        WHERE table_schema = 'public'
          AND table_name IN ('enrich_icp_batch_stage', 'enrich_email_batch_stage', 'enrich_pers_batch_stage')
        ORDER BY table_name;
        """)
        assert len(stg) == 3, f"Expected 3 batch staging tables from 014_batch_worker_stages.sql, got {stg}"

        # Seed 4 companies into ci-e2e:
        # 1) gamma-free.wixsite.com (free builder -> free_builder)
        # 2) basecamp.com (SaaS -> homepage early_stop via batch_s2_icp)
        # 3) example.com (thin homepage -> FALLBACK -> s1b_treg_fallback -> s2_icp_batch)
        # 4) knightbrands.com (existing contact_id=437440 -> ICP fit -> s3_email_batch -> s4_personalize_batch -> s5 -> s6 dry_run)
        psql(f"""
        DELETE FROM public.enrich_conveyor WHERE list_id = {lid};
        DELETE FROM public.enrich_people WHERE list_id = {lid};
        DELETE FROM public.enrich_companies WHERE list_id = {lid};
        DELETE FROM public.list_members WHERE list_id = {lid} AND bucket = '{e2e_bucket}';

        INSERT INTO public.companies (domain, name) VALUES
          ('basecamp.com', 'Basecamp'),
          ('example.com', 'Example Domain')
        ON CONFLICT (domain) DO NOTHING;

        WITH c_bc AS (SELECT id FROM public.companies WHERE domain = 'basecamp.com'),
             c_ex AS (SELECT id FROM public.companies WHERE domain = 'example.com'),
             ins_ct AS (
               INSERT INTO public.contacts (company_id, first_name, last_name, full_name, title, lead_list)
               SELECT c_bc.id, 'Jason', 'Fried', 'Jason Fried', 'CEO', '{FIXTURE_LIST_NAME}_e2e' FROM c_bc
               UNION ALL
               SELECT c_ex.id, 'iana', 'Admin', 'IANA Admin', 'Owner', '{FIXTURE_LIST_NAME}_e2e' FROM c_ex
               RETURNING id
             )
        INSERT INTO public.list_members (list_id, contact_id, bucket)
        SELECT {lid}, id, '{e2e_bucket}' FROM ins_ct
        ON CONFLICT (list_id, contact_id) DO UPDATE SET bucket = EXCLUDED.bucket;

        INSERT INTO public.list_members (list_id, contact_id, bucket)
        SELECT {lid}, ct.id, '{e2e_bucket}'
        FROM public.contacts ct
        JOIN public.companies co ON co.id = ct.company_id
        WHERE (ct.lead_list = '{FIXTURE_LIST_NAME}' AND co.domain = 'gamma-free.wixsite.com')
           OR ct.id = 437440
        ON CONFLICT (list_id, contact_id) DO UPDATE SET bucket = EXCLUDED.bucket;
        """)

        r_on = kd.run_flow(
            "forestleads.leadgen",
            "conveyor_control",
            {
                "list_id": lid,
                "action": "on",
                "bucket": e2e_bucket,
                "s1_flow_id": "s1_scrape_fit",
                "icp_tool_flow_id": "check_icp_fit",
                "s2_flow_id": "s2_icp_batch",
                "s3_flow_id": "s3_email_batch",
                "s4_flow_id": "s4_personalize_batch",
                "email_cap_usd": 0.08,
                "personalize_cap_usd": 0.05,
                "exclude_list_id": 80,
            },
        )
        assert r_on["state"] == "SUCCESS", f"conveyor_control on failed: {r_on}"

        cv_cfg = psql_json(
            f"SELECT s1_flow_id, s2_flow_id, s3_flow_id, s4_flow_id FROM public.enrich_conveyor WHERE list_id = {lid};"
        )[0]
        assert cv_cfg == {
            "s1_flow_id": "s1_scrape_fit",
            "s2_flow_id": "s2_icp_batch",
            "s3_flow_id": "s3_email_batch",
            "s4_flow_id": "s4_personalize_batch",
        }, f"Unexpected conveyor flow IDs: {cv_cfg}"

        psql(f"UPDATE public.enrich_conveyor SET idle_checks = 1 WHERE list_id = {lid};")

        # Drive/monitor conveyor stages through to completion (nudges already fire async; step through stages cleanly
        # so we don't wait 2+ minutes on cron tick boundaries for final idle confirmation).
        deadline = time.monotonic() + 240
        while time.monotonic() < deadline:
            cv_now = psql_json(f"SELECT enabled, stop_reason FROM public.enrich_conveyor WHERE list_id = {lid};")[0]
            if not cv_now["enabled"]:
                break
            for stg_flow in ("conveyor_s1", "conveyor_s1b", "conveyor_s2", "conveyor_s3", "conveyor_s4", "conveyor_s5"):
                kd.run_flow("forestleads.leadgen", stg_flow, {}, timeout_s=180)
                cv_now = psql_json(f"SELECT enabled, stop_reason FROM public.enrich_conveyor WHERE list_id = {lid};")[0]
                if not cv_now["enabled"]:
                    break
            time.sleep(1.0)

        cv_end = psql_json(f"SELECT enabled, stop_reason FROM public.enrich_conveyor WHERE list_id = {lid};")[0]
        assert cv_end["enabled"] is False and cv_end["stop_reason"] == "done", f"Expected conveyor done, got {cv_end}"

        ec_rows = psql_json(
            f"SELECT domain, scrape_status, scrape_method, icp_status, icp_fit, fit_path, pers_status, target_icp, variable_1, "
            f"COALESCE(scrape_cost_usd,0) + COALESCE(icp_cost_usd,0) + COALESCE(pers_cost_usd,0) AS co_cost "
            f"FROM public.enrich_companies WHERE list_id = {lid} ORDER BY domain;"
        )
        by_dom = {r["domain"]: r for r in ec_rows}
        assert len(by_dom) == 4, f"Expected 4 companies processed, got {by_dom}"
        for dom, r in by_dom.items():
            assert r["scrape_status"] != "ERROR" and r["icp_status"] == "OK" and r["pers_status"] != "ERROR", (
                f"Unexpected error on {dom}: {r}"
            )
        assert by_dom["gamma-free.wixsite.com"]["fit_path"] == "free_builder", by_dom
        assert by_dom["basecamp.com"]["fit_path"] == "early_stop", by_dom["basecamp.com"]
        assert by_dom["example.com"]["scrape_method"] == "treg", by_dom["example.com"]
        assert by_dom["knightbrands.com"]["icp_fit"] is True, by_dom["knightbrands.com"]
        assert by_dom["knightbrands.com"]["pers_status"] == "OK", by_dom["knightbrands.com"]
        assert (by_dom["knightbrands.com"]["target_icp"] or "").strip(), by_dom["knightbrands.com"]
        assert (by_dom["knightbrands.com"]["variable_1"] or "").strip(), by_dom["knightbrands.com"]

        ep_rows = psql_json(
            f"SELECT contact_id, email_status, final_email, final_status, COALESCE(email_cost_usd,0) AS em_cost "
            f"FROM public.enrich_people WHERE list_id = {lid};"
        )
        assert len(ep_rows) >= 1, f"Expected enrich_people row for knightbrands, got {ep_rows}"
        kb_ep = [r for r in ep_rows if r["contact_id"] == 437440][0]
        assert kb_ep["email_status"] == "OK" and kb_ep["final_status"] == "READY", kb_ep

        # Verify staging tables left completely clean for this list
        leftover = psql_json(f"""
        SELECT
          (SELECT count(*) FROM public.enrich_icp_batch_stage WHERE list_id = {lid}) AS icp_left,
          (SELECT count(*) FROM public.enrich_email_batch_stage WHERE list_id = {lid}) AS em_left,
          (SELECT count(*) FROM public.enrich_pers_batch_stage WHERE list_id = {lid}) AS pers_left;
        """)[0]
        assert leftover == {"icp_left": 0, "em_left": 0, "pers_left": 0}, f"Leftover staging rows: {leftover}"

        total_cost = sum(float(r["co_cost"] or 0) for r in ec_rows) + sum(float(r["em_cost"] or 0) for r in ep_rows)
        assert total_cost <= 0.10, f"E2E smoke spend ${total_cost:.4f} exceeded $0.10 cap!"

        # Verify S6 push dry_run emits Target ICP and Variable 1
        r_s6 = kd.run_flow(
            "forestleads.leadgen",
            "s6_push_instantly",
            {"list_id": lid, "campaign_id": "00000000-0000-0000-0000-000000000000", "dry_run": True},
        )
        assert r_s6["state"] == "SUCCESS", f"s6 dry_run failed: {r_s6}"
        sample_leads = None
        for entry in r_s6["logs"]:
            msg = entry.get("message") or ""
            if "SAMPLE_LEADS " in msg:
                sample_leads = json.loads(msg.split("SAMPLE_LEADS ", 1)[1])
            elif "SAMPLE_LEADS=" in msg:
                sample_leads = json.loads(msg.split("SAMPLE_LEADS=", 1)[1])
        assert sample_leads and len(sample_leads) == 1, f"Expected 1 lead in S6 dry_run, got {sample_leads}"
        cv_vars = sample_leads[0]["custom_variables"]
        assert cv_vars.get("Target ICP") and cv_vars.get("Variable 1"), f"Missing custom_variables in S6: {cv_vars}"

        print(f"E2E CONVEYOR SMOKE PASSED: 4/4 companies, 1 READY lead, S6 Target ICP={cv_vars['Target ICP']!r}, total_cost=${total_cost:.6f}")
    finally:
        psql(f"""
        DELETE FROM public.enrich_conveyor WHERE list_id = {lid};
        DELETE FROM public.enrich_people WHERE list_id = {lid};
        DELETE FROM public.enrich_companies WHERE list_id = {lid};
        DELETE FROM public.list_members WHERE list_id = {lid} AND bucket = '{e2e_bucket}';
        DELETE FROM public.contacts WHERE lead_list = '{FIXTURE_LIST_NAME}_e2e';
        DELETE FROM public.companies WHERE domain IN ('basecamp.com', 'example.com')
          AND NOT EXISTS (SELECT 1 FROM public.contacts ct WHERE ct.company_id = public.companies.id);
        """)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--setup-fixture", action="store_true")
    ap.add_argument("--cleanup-fixture", action="store_true")
    ap.add_argument("--check-hygiene", action="store_true")
    ap.add_argument("--check-target-icp", action="store_true")
    ap.add_argument("--probe-personalize", action="store_true")
    ap.add_argument("--check-cap-pause", action="store_true")
    ap.add_argument("--check-isolation", action="store_true")
    ap.add_argument("--probe-s1-testmode", action="store_true")
    ap.add_argument("--check-s1b-decoupled", action="store_true")
    ap.add_argument("--e2e-conveyor-smoke", action="store_true")
    args = ap.parse_args()

    ran = False
    if args.setup_fixture:
        setup_fixture()
        ran = True
    if args.check_hygiene:
        check_hygiene()
        ran = True
    if args.check_target_icp:
        check_target_icp()
        ran = True
    if args.probe_personalize:
        probe_personalize()
        ran = True
    if args.check_cap_pause:
        check_cap_pause()
        ran = True
    if args.check_isolation:
        check_isolation()
        ran = True
    if args.probe_s1_testmode:
        probe_s1_testmode()
        ran = True
    if args.check_s1b_decoupled:
        check_s1b_decoupled()
        ran = True
    if args.e2e_conveyor_smoke:
        e2e_conveyor_smoke()
        ran = True
    if args.cleanup_fixture:
        cleanup_fixture()
        ran = True
    if not ran:
        ap.print_help()
    return 0


if __name__ == "__main__":
    sys.exit(main())
