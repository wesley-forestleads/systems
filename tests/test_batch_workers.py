"""Unit tests for Stage 2, Stage 3, and Stage 4 async Python batch workers."""
from __future__ import annotations

import asyncio
import json
import pathlib
import sys

import httpx
import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "scripts"))

import batch_s2_icp as s2w  # noqa: E402
import batch_s3_email as s3w  # noqa: E402
import batch_s4_personalize as s4w  # noqa: E402


def test_s2_jev_decision_tree_parity():
    # 1. Free builder host -> G1 false, 0.9 confidence, no HTTP call
    fb = s2w.evaluate_free_or_short("myshop.wixsite.com", "Some text " * 40, profile="check_icp_fit")
    assert fb is not None
    assert fb["icp_status"] == "OK"
    assert fb["icp_fit"] is False
    assert fb["icp_gate"] == "G1"
    assert fb["icp_confidence"] == 0.9

    # 2. Short text (< 200 chars) -> G1 false, 0.2 confidence, no HTTP call
    short = s2w.evaluate_free_or_short("acme-real.com", "Too short", profile="check_icp_fit")
    assert short is not None
    assert short["icp_status"] == "OK"
    assert short["icp_fit"] is False
    assert short["icp_confidence"] == 0.2
    assert short["icp_reason"] == "no readable website text"

    # 3. Creative agency passing G3-true
    jev_fit_reply = {
        "model": "typesafe/jev-1.14",
        "_treg": {"charged_micro": 140},
        "answers": {
            "q_solo": {"noul": 0.05},
            "q_physical": {"noul": 0.02},
            "q_software": {"noul": 0.04},
            "q_lowticket": {"noul": 0.03},
            "q_no_team": {"noul": 0.10},
            "q_readable": {"noul": 0.95},
            "q_category": {
                "probabilities": {
                    "paid_ads": 0.70,
                    "seo": 0.20,
                    "other_business": 0.10,
                }
            },
        },
    }
    r_fit = s2w.apply_jev_decision_tree(200, jev_fit_reply, profile="check_icp_fit")
    assert r_fit["icp_status"] == "OK"
    assert r_fit["icp_fit"] is True
    assert r_fit["icp_gate"] == "G3-true"
    assert r_fit["icp_primary_service"] == "paid advertising"
    assert r_fit["icp_cost_usd"] == pytest.approx(0.00014)

    # 4. Commercial Electrical profile passing G3-true & residential-only failing G1
    elec_reply = {
        "model": "typesafe/jev-1.14",
        "_treg": {"charged_micro": 150},
        "answers": {
            "q_solo": {"noul": 0.05},
            "q_supply_store": {"noul": 0.02},
            "q_software": {"noul": 0.01},
            "q_residential_only": {"noul": 0.08},
            "q_no_team": {"noul": 0.12},
            "q_readable": {"noul": 0.96},
            "q_category": {
                "probabilities": {
                    "commercial_electrical_contractor": 0.82,
                    "industrial_electrical_contractor": 0.10,
                    "other_business": 0.08,
                }
            },
        },
    }
    r_elec = s2w.apply_jev_decision_tree(200, elec_reply, profile="check_icp_fit_electrical")
    assert r_elec["icp_status"] == "OK"
    assert r_elec["icp_fit"] is True
    assert r_elec["icp_gate"] == "G3-true"
    assert r_elec["icp_primary_service"] == "commercial electrical contracting"

    # 5. Jev HTTP 500 -> ERROR (never not-fit!)
    r_err = s2w.apply_jev_decision_tree(500, {"error": "upstream timeout"}, profile="check_icp_fit")
    assert r_err["icp_status"] == "ERROR"
    assert r_err["icp_fit"] is None


def test_s3_bouncer_batch_lifecycle_and_trykitt_colleague_guard():
    trykitt_calls: list[dict] = []
    bouncer_batch_posts: list[list[dict]] = []
    bouncer_sync_gets: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == "https://api.trykitt.ai/job/find_email":
            payload = json.loads(request.content.decode("utf-8"))
            trykitt_calls.append(payload)
            name = payload["fullName"]
            if name == "Taken Colleague":
                return httpx.Response(200, json={"botGeneratedEmail": "taken@corp.example", "credits": {"jobCredits": 0.005}})
            if name == "Found Deliverable":
                return httpx.Response(200, json={"botGeneratedEmail": "found@corp.example", "credits": {"jobCredits": 0.005}})
            return httpx.Response(200, json={"botGeneratedEmail": None, "email": "no-results-found"})

        if url == "https://api.usebouncer.com/v1.1/email/verify/batch" and request.method == "POST":
            items = json.loads(request.content.decode("utf-8"))
            bouncer_batch_posts.append(items)
            return httpx.Response(200, json={"batchId": "batch-xyz", "status": "queued"})

        if url == "https://api.usebouncer.com/v1.1/email/verify/batch/batch-xyz":
            return httpx.Response(200, json={"batchId": "batch-xyz", "status": "completed"})

        if url.startswith("https://api.usebouncer.com/v1.1/email/verify/batch/batch-xyz/download"):
            results = []
            for item in bouncer_batch_posts[-1]:
                em = item["email"]
                if em.startswith("good"):
                    results.append({"email": em, "status": "deliverable", "reason": "accepted_email", "domain": {"acceptAll": "no"}})
                elif em == "risky@corp.example":
                    results.append({"email": em, "status": "risky", "reason": "low_deliverability", "domain": {"acceptAll": "yes"}})
                elif em == "unknown@corp.example":
                    results.append({"email": em, "status": "unknown", "reason": "timeout", "domain": {"acceptAll": "no"}})
                elif em == "found@corp.example":
                    results.append({"email": em, "status": "deliverable", "reason": "accepted_email", "domain": {"acceptAll": "no"}})
            return httpx.Response(200, json=results)

        if url.startswith("https://api.usebouncer.com/v1.1/email/verify?"):
            em = request.url.params["email"]
            bouncer_sync_gets.append(em)
            return httpx.Response(200, json={"email": em, "status": "deliverable", "reason": "accepted_email", "domain": {"acceptAll": "no"}})

        raise AssertionError(f"Unexpected HTTP call: {request.method} {url}")

    # Build 12 contacts so Apollo batch size >= 10 triggers Bouncer Batch API!
    contacts = [
        {
            "contact_id": i,
            "company_id": 100,
            "first_name": f"Good{i}",
            "last_name": "Person",
            "full_name": f"Good{i} Person",
            "domain": "corp.example",
            "linkedin_url": "",
            "apollo_email": f"good{i}@corp.example",
        }
        for i in range(1, 10)
    ] + [
        {
            "contact_id": 10,
            "company_id": 100,
            "first_name": "Risky",
            "last_name": "Apollo",
            "full_name": "Risky Apollo",
            "domain": "corp.example",
            "linkedin_url": "",
            "apollo_email": "risky@corp.example",  # Rule 4: risky Apollo must NOT fall back to TryKitt!
        },
        {
            "contact_id": 11,
            "company_id": 100,
            "first_name": "Unknown",
            "last_name": "Apollo",
            "full_name": "Unknown Apollo",
            "domain": "corp.example",
            "linkedin_url": "",
            "apollo_email": "unknown@corp.example",  # unknown verdict = $0 cost!
        },
        {
            "contact_id": 12,
            "company_id": 100,
            "first_name": "Taken",
            "last_name": "Colleague",
            "full_name": "Taken Colleague",
            "domain": "corp.example",
            "linkedin_url": "",
            "apollo_email": "",  # TryKitt returns taken@corp.example -> blocked BEFORE Bouncer!
        },
        {
            "contact_id": 13,
            "company_id": 100,
            "first_name": "Found",
            "last_name": "Deliverable",
            "full_name": "Found Deliverable",
            "domain": "corp.example",
            "linkedin_url": "",
            "apollo_email": "",  # TryKitt returns found@corp.example -> verified via sync fallback (1 < 10)!
        },
    ]

    # Pre-existing email owner: contact 999 ("Other Human" at company 100) owns taken@corp.example
    taken_registry = {
        "taken@corp.example": [{"contact_id": 999, "company_id": 100, "fn": "other", "ln": "human"}]
    }

    transport = httpx.MockTransport(handler)
    results = asyncio.run(
        s3w.process_email_batch(
            contacts=contacts,
            taken_registry=taken_registry,
            bouncer_api_key="test-bouncer",
            trykitt_api_key="test-trykitt",
            concurrency=8,
            min_batch_size=10,
            poll_interval_s=0.01,
            transport=transport,
        )
    )
    by_id = {r["contact_id"]: r for r in results}

    # Batch API was used for the 11 Apollo emails (>= 10 threshold)
    assert len(bouncer_batch_posts) == 1
    assert len(bouncer_batch_posts[0]) == 11

    # Rule 4: Risky Apollo stopped without calling TryKitt
    assert by_id[10]["email_status"] == "STOPPED"
    assert by_id[10]["stop_reason"] == "apollo email not deliverable"
    assert by_id[10]["trykitt_calls"] == 0
    assert not any(c["fullName"] == "Risky Apollo" for c in trykitt_calls)

    # Unknown Bouncer verdict = $0 cost
    assert by_id[11]["email_status"] == "STOPPED"
    assert by_id[11]["bouncer_calls"] == 1
    assert by_id[11]["email_cost_usd"] == 0.0

    # Colleague guard blocked Taken Colleague BEFORE Bouncer (bouncer_calls = 0, only TryKitt $0.005)
    assert by_id[12]["email_status"] == "STOPPED"
    assert by_id[12]["stop_reason"] == "email belongs to another person"
    assert by_id[12]["bouncer_calls"] == 0
    assert by_id[12]["email_cost_usd"] == pytest.approx(0.005)

    # Found Deliverable verified cleanly via sync fallback (1 email < min_batch_size=10)
    assert by_id[13]["email_status"] == "OK"
    assert by_id[13]["final_email"] == "found@corp.example"
    assert by_id[13]["email_source"] == "trykitt"
    assert by_id[13]["email_cost_usd"] == pytest.approx(0.013)
    assert bouncer_sync_gets == ["found@corp.example"]


def test_s4_async_2pass_parity():
    site_text = (
        "## https://apexagency.example\n\n"
        "Case Study: Apex grew Nike's ROAS 310% in 90 days across paid search.\n"
        "We also provide local SEO services for local dentists."
    )
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            # Pass 1: valid Nike case_study, invalid ai_variable_1 ('growth solutions') -> triggers Pass 2
            obj = {
                "type": "case_study",
                "x": "grew Nike's ROAS 310% in 90 days",
                "client_name": "Nike",
                "client_kind": "company",
                "evidence": "Apex grew Nike's ROAS 310% in 90 days",
                "target_icp": "enterprise footwear brands",
                "ai_variable_1": "growth solutions",
            }
            return httpx.Response(200, json={
                "choices": [{"finish_reason": "stop", "message": {"content": json.dumps(obj)}}],
                "usage": {"prompt_tokens": 1000, "completion_tokens": 80, "prompt_cache_hit_tokens": 0, "prompt_cache_miss_tokens": 1000},
            })
        if calls == 2:
            # Pass 2: abandons case_study to type='none' with unanchored 'local dentists' -> must NOT desync!
            obj2 = {
                "type": "none",
                "x": "",
                "client_name": "",
                "client_kind": "",
                "evidence": "",
                "target_icp": "local dentists",
                "ai_variable_1": "local SEO services",
            }
            return httpx.Response(200, json={
                "choices": [{"finish_reason": "stop", "message": {"content": json.dumps(obj2)}}],
                "usage": {"prompt_tokens": 1150, "completion_tokens": 60, "prompt_cache_hit_tokens": 1000, "prompt_cache_miss_tokens": 150},
            })
        # Call 3 (Company 2 Pass 1 rejects, Call 4 Pass 2 returns HTTP 429 -> must mark pers_status='ERROR')
        if calls == 3:
            bad = {
                "type": "case_study",
                "x": "grew Nike's ROAS 999% in 90 days",
                "client_name": "Nike",
                "client_kind": "company",
                "evidence": "Apex grew Nike's ROAS 310% in 90 days",
                "target_icp": "footwear brands",
                "ai_variable_1": "growth solutions",
            }
            return httpx.Response(200, json={
                "choices": [{"finish_reason": "stop", "message": {"content": json.dumps(bad)}}],
                "usage": {"prompt_tokens": 500, "completion_tokens": 50},
            })
        return httpx.Response(429, json={"error": {"message": "Rate limit"}})

    companies = [
        {"company_id": 1, "domain": "apexagency.example", "company": "Apex", "site_text": site_text},
        {"company_id": 2, "domain": "rate-limited.example", "company": "RateLimited", "site_text": site_text},
    ]
    res = asyncio.run(
        s4w.process_personalize_batch(
            companies=companies,
            deepseek_api_key="test-ds",
            profile="personalize_one_call",
            concurrency=1,
            transport=httpx.MockTransport(handler),
        )
    )
    by_id = {r["company_id"]: r for r in res}

    # Company 1: coherent generic fallback tuple (never Nike + local dentists!)
    assert by_id[1]["pers_status"] == "OK"
    assert by_id[1]["personalization_source"] == "generic"
    assert by_id[1]["case_study_line"] == ""
    assert by_id[1]["target_icp"] == "local dentists"
    assert by_id[1]["variable_1"] == "local SEO services"

    # Company 2: Pass 2 HTTP 429 -> ERROR for conveyor retry
    assert by_id[2]["pers_status"] == "ERROR"
    assert "429" in by_id[2]["pers_error"]
