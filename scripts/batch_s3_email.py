"""Async Python batch worker for Stage 3 email finding & verification (Bouncer Batch API + TryKitt).

Eliminates per-row Kestra Loop+Subflow overhead and uses Bouncer's v1.1 Batch Verification API
(`POST /v1.1/email/verify/batch` -> poll -> download) when >= min_batch_size emails need verification,
falling back transparently to concurrent sync `GET /v1.1/email/verify` for small batches or 429 batch limits.
Preserves exact Bitscale / find_verify_email rules (Rule 4 no Apollo->TryKitt fallback, same-human colleague guard,
unknown Bouncer verdict = $0 cost).
"""
from __future__ import annotations

import argparse
import asyncio
import csv
from datetime import datetime, timezone
import json
import os
import re
import sys

import httpx

csv.field_size_limit(10 ** 9)

STAGE_CSV_COLUMNS = [
    "batch_id", "list_id", "contact_id", "company_id", "email_status", "final_email",
    "email_source", "stop_reason", "apollo_email", "apollo_status", "apollo_reason",
    "trykitt_email", "trykitt_status", "is_accept_all", "bouncer_calls", "trykitt_calls",
    "email_cost_usd", "email_error", "started_at", "finished_at",
]

BOUNCER_BATCH_URL = "https://api.usebouncer.com/v1.1/email/verify/batch"
BOUNCER_SYNC_URL = "https://api.usebouncer.com/v1.1/email/verify"
TRYKITT_URL = "https://api.trykitt.ai/job/find_email"

BOUNCER_USD = 0.008
TRYKITT_USD = 0.005
VALID_STATUSES = {"deliverable", "risky", "undeliverable", "unknown"}
EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def norm_alpha(s: str | None) -> str:
    return re.sub(r"[^a-z]", "", str(s or "").strip().lower())


def is_taken_by_other_person(
    email: str,
    contact: dict,
    taken_registry: dict[str, list[dict]],
) -> bool:
    holders = taken_registry.get(email.lower().strip()) or []
    if not holders:
        return False
    my_cid = int(contact["contact_id"])
    raw_comp = contact.get("company_id")
    my_comp = int(raw_comp) if raw_comp not in (None, "") else None
    my_fn = norm_alpha(contact.get("first_name"))
    my_ln = norm_alpha(contact.get("last_name"))

    for h in holders:
        h_cid = int(h["contact_id"])
        if h_cid == my_cid:
            continue
        # Same-human exemption: duplicate contact row of the same first+last name at the same company
        if (
            my_comp is not None
            and h.get("company_id") == my_comp
            and my_fn != ""
            and my_ln != ""
            and h.get("fn") == my_fn
            and h.get("ln") == my_ln
        ):
            continue
        return True
    return False


def parse_bouncer_item(obj: dict | None) -> dict:
    if not isinstance(obj, dict):
        return {"ok": False, "status": "", "reason": "", "accept_all": False}
    if "status" not in obj and isinstance(obj.get("data"), dict):
        obj = obj["data"]
    st = str(obj.get("status") or "").strip().lower()
    if st not in VALID_STATUSES:
        return {"ok": False, "status": "", "reason": "", "accept_all": False}
    dom = obj.get("domain")
    aa = isinstance(dom, dict) and str(dom.get("acceptAll") or "").lower() == "yes"
    return {
        "ok": True,
        "status": st,
        "reason": str(obj.get("reason") or "")[:500],
        "accept_all": aa,
    }


def extract_trykitt_holder(obj: object, depth: int = 0) -> dict | None:
    if depth > 3 or not isinstance(obj, dict):
        return None
    if "botGeneratedEmail" in obj or "email" in obj:
        return obj
    for k in ("output", "raw", "data"):
        sub = obj.get(k)
        if isinstance(sub, str):
            try:
                sub = json.loads(sub)
            except Exception:
                sub = None
        h = extract_trykitt_holder(sub, depth + 1)
        if h is not None:
            return h
    return None


async def verify_emails_bouncer(
    emails: list[str],
    client: httpx.AsyncClient,
    bouncer_api_key: str,
    sync_concurrency: int = 16,
    min_batch_size: int = 10,
    poll_interval_s: float = 3.0,
    max_poll_s: float = 360.0,
) -> dict[str, dict]:
    unique_emails = sorted({e.strip().lower() for e in emails if e and e.strip()})
    if not unique_emails:
        return {}

    headers = {"x-api-key": bouncer_api_key, "Content-Type": "application/json"}
    results: dict[str, dict] = {}

    async def verify_sync_subset(subset: list[str]) -> None:
        sem = asyncio.Semaphore(max(1, min(sync_concurrency, 16)))

        async def one_sync(em: str) -> None:
            async with sem:
                for attempt in range(2):
                    try:
                        resp = await client.get(
                            BOUNCER_SYNC_URL,
                            headers={"x-api-key": bouncer_api_key},
                            params={"email": em, "timeout": "20"},
                        )
                        if resp.status_code == 200:
                            results[em] = parse_bouncer_item(resp.json())
                            return
                        if resp.status_code not in (429, 500, 502, 503, 504) or attempt == 1:
                            results[em] = {"ok": False, "status": "", "reason": f"HTTP {resp.status_code}", "accept_all": False}
                            return
                    except Exception as e:
                        if attempt == 1:
                            results[em] = {"ok": False, "status": "", "reason": str(e)[:200], "accept_all": False}
                            return
                    await asyncio.sleep(1.5)

        await asyncio.gather(*(one_sync(em) for em in subset))

    if len(unique_emails) < min_batch_size:
        await verify_sync_subset(unique_emails)
        return results

    # Chunk up to 1,000 emails per Bouncer Batch API call
    for start in range(0, len(unique_emails), 1000):
        chunk = unique_emails[start : start + 1000]
        payload = [{"email": em} for em in chunk]
        batch_id = None
        try:
            r_create = await client.post(BOUNCER_BATCH_URL, headers=headers, json=payload)
            if r_create.status_code in (200, 201, 202):
                b_obj = r_create.json()
                batch_id = b_obj.get("batchId")
        except Exception:
            batch_id = None

        if not batch_id:
            # Transparent fallback to sync verification if batch endpoint is rate-limited or unavailable
            await verify_sync_subset(chunk)
            continue

        # Poll batch completion — NEVER re-submit an in-flight batch via sync (avoids double-charging credits).
        completed = False
        terminal_aborted = False
        max_iters = max(2, int(max_poll_s / max(0.001, poll_interval_s)))
        for _ in range(max_iters):
            try:
                r_stat = await client.get(f"{BOUNCER_BATCH_URL}/{batch_id}", headers={"x-api-key": bouncer_api_key})
                if r_stat.status_code == 200:
                    st = str(r_stat.json().get("status") or "").lower()
                    if st == "completed":
                        completed = True
                        break
                    if st in ("failed", "cancelled", "deleted"):
                        terminal_aborted = True
                        break
            except Exception:
                pass
            await asyncio.sleep(poll_interval_s)

        if not completed:
            if terminal_aborted:
                await verify_sync_subset(chunk)
            else:
                for em in chunk:
                    results[em] = {"ok": False, "status": "", "reason": f"batch {batch_id} poll timeout", "accept_all": False}
            continue

        dl_ok = False
        for attempt in range(3):
            try:
                r_dl = await client.get(
                    f"{BOUNCER_BATCH_URL}/{batch_id}/download",
                    headers={"x-api-key": bouncer_api_key},
                    params={"download": "all"},
                )
                if r_dl.status_code == 200:
                    dl_items = r_dl.json()
                    if isinstance(dl_items, list):
                        for item in dl_items:
                            em_key = str((item or {}).get("email") or "").strip().lower()
                            if em_key:
                                results[em_key] = parse_bouncer_item(item)
                        missing = [em for em in chunk if em not in results]
                        if missing:
                            await verify_sync_subset(missing)
                        dl_ok = True
                        break
            except Exception:
                pass
            if attempt < 2:
                await asyncio.sleep(min(2.0, max(0.01, poll_interval_s)))

        if not dl_ok:
            for em in chunk:
                if em not in results:
                    results[em] = {"ok": False, "status": "", "reason": f"batch {batch_id} download failed", "accept_all": False}

    return results


async def find_trykitt_one(
    contact: dict,
    client: httpx.AsyncClient,
    trykitt_api_key: str,
    sem: asyncio.Semaphore,
) -> dict:
    full_name = str(contact.get("full_name") or "").strip()
    if not full_name:
        full_name = f"{str(contact.get('first_name') or '').strip()} {str(contact.get('last_name') or '').strip()}".strip()
    domain = str(contact.get("domain") or "").strip()
    if not full_name or not domain:
        return {"ran": False, "failed": False, "has_email": False, "email": "", "cost_usd": 0.0, "missing_input": True}

    body: dict[str, object] = {"fullName": full_name, "domain": domain, "realtime": True}
    li = str(contact.get("linkedin_url") or "").strip()
    if li:
        body["linkedinStandardProfileURL"] = li

    async with sem:
        try:
            resp = await client.post(
                TRYKITT_URL,
                headers={"x-api-key": trykitt_api_key, "Content-Type": "application/json"},
                json=body,
            )
            if resp.status_code >= 300:
                return {"ran": True, "failed": True, "has_email": False, "email": "", "cost_usd": 0.0, "missing_input": False}
            h = extract_trykitt_holder(resp.json())
            if h is None:
                return {"ran": True, "failed": True, "has_email": False, "email": "", "cost_usd": 0.0, "missing_input": False}
            cand = ""
            if isinstance(h.get("botGeneratedEmail"), str) and EMAIL_RE.match(h["botGeneratedEmail"].strip()):
                cand = h["botGeneratedEmail"].strip().lower()
            elif isinstance(h.get("email"), str) and EMAIL_RE.match(h["email"].strip()):
                cand = h["email"].strip().lower()
            if not cand:
                return {"ran": True, "failed": False, "has_email": False, "email": "", "cost_usd": 0.0, "missing_input": False}
            jc = (h.get("credits") or {}).get("jobCredits") if isinstance(h.get("credits"), dict) else None
            cost = float(jc) if isinstance(jc, (int, float)) and 0 <= jc < 1 else TRYKITT_USD
            return {"ran": True, "failed": False, "has_email": True, "email": cand, "cost_usd": cost, "missing_input": False}
        except Exception:
            return {"ran": True, "failed": True, "has_email": False, "email": "", "cost_usd": 0.0, "missing_input": False}


async def process_email_batch(
    contacts: list[dict],
    taken_registry: dict[str, list[dict]],
    bouncer_api_key: str,
    trykitt_api_key: str,
    concurrency: int = 16,
    min_batch_size: int = 10,
    poll_interval_s: float = 3.0,
    max_poll_s: float = 360.0,
    transport: httpx.AsyncBaseTransport | None = None,
) -> list[dict]:
    started_ts = now_iso()
    apollo_contacts = [c for c in contacts if str(c.get("apollo_email") or "").strip() != ""]
    non_apollo_contacts = [c for c in contacts if str(c.get("apollo_email") or "").strip() == ""]

    async with httpx.AsyncClient(timeout=httpx.Timeout(60.0, connect=10.0), transport=transport) as client:
        tk_sem = asyncio.Semaphore(max(1, min(concurrency, 12)))

        apollo_emails = [str(c["apollo_email"]).strip().lower() for c in apollo_contacts]
        apollo_bouncer_task = verify_emails_bouncer(
            apollo_emails,
            client,
            bouncer_api_key,
            sync_concurrency=concurrency,
            min_batch_size=min_batch_size,
            poll_interval_s=poll_interval_s,
            max_poll_s=max_poll_s,
        )
        trykitt_tasks = asyncio.gather(
            *(find_trykitt_one(c, client, trykitt_api_key, tk_sem) for c in non_apollo_contacts)
        )
        apollo_verdicts, tk_results = await asyncio.gather(apollo_bouncer_task, trykitt_tasks)

        # Register deliverable Apollo emails into taken_registry so TryKitt finds in the same batch respect them
        live_registry: dict[str, list[dict]] = {k: list(v) for k, v in (taken_registry or {}).items()}
        for c in apollo_contacts:
            em = str(c["apollo_email"]).strip().lower()
            v = apollo_verdicts.get(em) or {"ok": False}
            if v.get("ok") and v.get("status") == "deliverable":
                live_registry.setdefault(em, []).append({
                    "contact_id": int(c["contact_id"]),
                    "company_id": c.get("company_id"),
                    "fn": norm_alpha(c.get("first_name")),
                    "ln": norm_alpha(c.get("last_name")),
                })

        # Screen TryKitt hits through colleague guard BEFORE calling Bouncer!
        tk_to_verify: list[str] = []
        tk_taken_flags: dict[int, bool] = {}
        for c, tk in zip(non_apollo_contacts, tk_results):
            cid = int(c["contact_id"])
            if tk["has_email"]:
                em = tk["email"]
                if is_taken_by_other_person(em, c, live_registry):
                    tk_taken_flags[cid] = True
                else:
                    tk_taken_flags[cid] = False
                    tk_to_verify.append(em)
                    live_registry.setdefault(em, []).append({
                        "contact_id": cid,
                        "company_id": c.get("company_id"),
                        "fn": norm_alpha(c.get("first_name")),
                        "ln": norm_alpha(c.get("last_name")),
                    })

        tk_verdicts = await verify_emails_bouncer(
            tk_to_verify,
            client,
            bouncer_api_key,
            sync_concurrency=concurrency,
            min_batch_size=min_batch_size,
            poll_interval_s=poll_interval_s,
            max_poll_s=max_poll_s,
        )

    finished_ts = now_iso()
    out_rows: list[dict] = []

    for c in apollo_contacts:
        raw_ap = str(c["apollo_email"]).strip()
        em = raw_ap.lower()
        v = apollo_verdicts.get(em) or {"ok": False, "status": "", "reason": "", "accept_all": False}
        charged = 1 if (v["ok"] and v["status"] != "unknown") else 0
        cost = round(charged * BOUNCER_USD, 6)
        if not v["ok"]:
            status, final_em, src, stop, err = "ERROR", "", "", "bouncer failed", "bouncer failed"
        elif v["status"] == "deliverable":
            status, final_em, src, stop, err = "OK", raw_ap, "apollo", "", ""
        else:
            status, final_em, src, stop, err = "STOPPED", "", "", "apollo email not deliverable", ""
        out_rows.append({
            "contact_id": int(c["contact_id"]),
            "company_id": c.get("company_id"),
            "email_status": status,
            "final_email": final_em,
            "email_source": src,
            "stop_reason": stop,
            "apollo_email": raw_ap,
            "apollo_status": v["status"],
            "apollo_reason": v["reason"],
            "trykitt_email": "",
            "trykitt_status": "",
            "is_accept_all": bool(v["accept_all"]),
            "bouncer_calls": 1,
            "trykitt_calls": 0,
            "email_cost_usd": cost,
            "email_error": err,
            "started_at": started_ts,
            "finished_at": finished_ts,
        })

    for c, tk in zip(non_apollo_contacts, tk_results):
        cid = int(c["contact_id"])
        tk_calls = 1 if tk["ran"] else 0
        tk_cost = float(tk["cost_usd"] or 0.0)
        if tk["missing_input"]:
            status, final_em, src, stop, err = "STOPPED", "", "", "missing name or domain", ""
            b_calls, b_status, aa, b_charged = 0, "", False, 0
        elif tk["failed"]:
            status, final_em, src, stop, err = "ERROR", "", "", "trykitt failed", "trykitt failed"
            b_calls, b_status, aa, b_charged = 0, "", False, 0
        elif not tk["has_email"]:
            status, final_em, src, stop, err = "STOPPED", "", "", "no email found", ""
            b_calls, b_status, aa, b_charged = 0, "", False, 0
        elif tk_taken_flags.get(cid):
            status, final_em, src, stop, err = "STOPPED", "", "", "email belongs to another person", ""
            b_calls, b_status, aa, b_charged = 0, "", False, 0
        else:
            em = tk["email"]
            v = tk_verdicts.get(em) or {"ok": False, "status": "", "reason": "", "accept_all": False}
            b_calls = 1
            b_status = v["status"]
            aa = bool(v["accept_all"])
            b_charged = 1 if (v["ok"] and v["status"] != "unknown") else 0
            if not v["ok"]:
                status, final_em, src, stop, err = "ERROR", "", "", "bouncer failed", "bouncer failed"
            elif v["status"] == "deliverable":
                status, final_em, src, stop, err = "OK", em, "trykitt", "", ""
            else:
                status, final_em, src, stop, err = "STOPPED", "", "", "found email not deliverable", ""

        total_cost = round(tk_cost + b_charged * BOUNCER_USD, 6)
        out_rows.append({
            "contact_id": cid,
            "company_id": c.get("company_id"),
            "email_status": status,
            "final_email": final_em,
            "email_source": src,
            "stop_reason": stop,
            "apollo_email": "",
            "apollo_status": "",
            "apollo_reason": "",
            "trykitt_email": tk["email"] if tk["has_email"] else "",
            "trykitt_status": b_status,
            "is_accept_all": aa,
            "bouncer_calls": b_calls,
            "trykitt_calls": tk_calls,
            "email_cost_usd": total_cost,
            "email_error": err,
            "started_at": started_ts,
            "finished_at": finished_ts,
        })

    out_rows.sort(key=lambda r: r["contact_id"])
    return out_rows


def _csv_val(v: object) -> str:
    if v is None:
        return ""
    if isinstance(v, bool):
        return "true" if v else "false"
    return str(v).replace("\x00", "")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--contacts")
    ap.add_argument("--contacts-csv")
    ap.add_argument("--taken")
    ap.add_argument("--taken-csv")
    ap.add_argument("--out-json")
    ap.add_argument("--out-csv")
    ap.add_argument("--batch-id", default="local")
    ap.add_argument("--list-id", type=int, default=0)
    ap.add_argument("--concurrency", type=int, default=16)
    ap.add_argument("--min-batch-size", type=int, default=10)
    args = ap.parse_args()

    bouncer_key = os.environ.get("BOUNCER_API_KEY", "").strip()
    trykitt_key = os.environ.get("TRYKITT_API_KEY", "").strip()
    if not bouncer_key or not trykitt_key:
        raise RuntimeError("Missing BOUNCER_API_KEY or TRYKITT_API_KEY environment variable")

    if args.contacts_csv:
        with open(args.contacts_csv, encoding="utf-8", newline="") as f:
            contacts = [
                {
                    **row,
                    "contact_id": int(row["contact_id"]),
                    "company_id": int(row["company_id"]) if row.get("company_id") else None,
                }
                for row in csv.DictReader(f)
            ]
    elif args.contacts:
        with open(args.contacts, encoding="utf-8") as f:
            contacts = json.load(f)
    else:
        raise RuntimeError("Must provide --contacts or --contacts-csv")

    if args.taken_csv:
        with open(args.taken_csv, encoding="utf-8", newline="") as f:
            taken_rows = list(csv.DictReader(f))
    elif args.taken:
        with open(args.taken, encoding="utf-8") as f:
            taken_rows = json.load(f)
    else:
        taken_rows = []

    taken_reg: dict[str, list[dict]] = {}
    for tr in taken_rows:
        em = str(tr.get("email") or "").strip().lower()
        if em and tr.get("contact_id"):
            taken_reg.setdefault(em, []).append({
                "contact_id": int(tr["contact_id"]),
                "company_id": int(tr["company_id"]) if tr.get("company_id") not in (None, "") else None,
                "fn": norm_alpha(tr.get("first_name")),
                "ln": norm_alpha(tr.get("last_name")),
            })

    results = asyncio.run(
        process_email_batch(
            contacts=contacts,
            taken_registry=taken_reg,
            bouncer_api_key=bouncer_key,
            trykitt_api_key=trykitt_key,
            concurrency=args.concurrency,
            min_batch_size=args.min_batch_size,
        )
    )
    if args.out_json:
        with open(args.out_json, "w", encoding="utf-8") as f:
            json.dump(results, f, ensure_ascii=False)
    if args.out_csv:
        with open(args.out_csv, "w", encoding="utf-8", newline="") as f:
            w = csv.writer(f)
            w.writerow(STAGE_CSV_COLUMNS)
            for r in results:
                row_map = dict(r)
                row_map["batch_id"] = args.batch_id
                row_map["list_id"] = args.list_id
                w.writerow([_csv_val(row_map.get(col)) for col in STAGE_CSV_COLUMNS])

    ok_c = sum(1 for r in results if r["email_status"] == "OK")
    st_c = sum(1 for r in results if r["email_status"] == "STOPPED")
    er_c = sum(1 for r in results if r["email_status"] == "ERROR")
    cost = round(sum(float(r["email_cost_usd"] or 0.0) for r in results), 6)
    print(f"DONE batch_s3_email: n={len(results)} ok={ok_c} stopped={st_c} err={er_c} cost=${cost}", flush=True)
    print("::" + json.dumps({"outputs": {"processed": len(results), "ok_count": ok_c, "stopped_count": st_c, "error_count": er_c, "cost_usd": cost}}) + "::", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
