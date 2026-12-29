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
    cmd = ["ssh", "lip5i", f"docker exec -i {container} psql -v ON_ERROR_STOP=1 -U {user} -d {db} -At -F '|'"]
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
    }
    rows = psql_json(
        "SELECT indexname FROM pg_indexes WHERE schemaname = 'public' "
        "AND indexname IN ('enrich_people_final_email_lower_idx','list_members_list_bucket_contact_idx',"
        "'suppression_lower_email_idx','suppression_lower_domain_idx')"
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


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--setup-fixture", action="store_true")
    ap.add_argument("--cleanup-fixture", action="store_true")
    ap.add_argument("--check-hygiene", action="store_true")
    args = ap.parse_args()

    if args.setup_fixture:
        setup_fixture()
        return 0
    if args.cleanup_fixture:
        cleanup_fixture()
        return 0
    if args.check_hygiene:
        check_hygiene()
        return 0
    ap.print_help()
    return 0


if __name__ == "__main__":
    sys.exit(main())
