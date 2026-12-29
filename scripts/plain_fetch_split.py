"""plain_fetch_split.py - plain_fetch.py split in two phases, for forestleads.leadgen.s1_scrape_fit.

Imports plain_fetch.py (same folder, namespace file scripts/plain_fetch.py) and reuses its fetch, text, page-choice and
classification functions unchanged. Only the order of work differs:

  phase home   per site: free-builder host check (no fetch) -> DNS dead check -> homepage fetch.
               Writes home.csv (one row per site) and state.jsonl (HOME_OK sites: homepage url, text, links).
               Outcomes: FREE_BUILDER, DEAD, FALLBACK (blocked / no response / parked-thin, goes to treg), HOME_OK.
  phase inner  per site given in --companies: reads the inner pages like do_site (up to 5 pages by keyword, then
               sitemap), builds the same combined text (homepage first, capped at 30,000 characters) and the same
               outcome (OK / DEAD / FALLBACK, MIN_CHARS rule). Writes full.csv.

stdout: one Kestra outputs line  ::{"outputs": {...}}::  with counts only (never page text).
"""
import argparse
import csv
import json
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urlparse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import plain_fetch as pf  # noqa: E402

HOME_COLUMNS = ["batch_id", "list_id", "company_id", "domain", "company", "outcome", "reason", "home_text",
                "home_url", "home_chars", "home_seconds", "started_at", "finished_at"]
FULL_COLUMNS = ["batch_id", "list_id", "company_id", "method", "outcome", "scrape_status", "scrape_error", "reason",
                "site_text", "pages", "page_count", "chars", "site_map_asked", "site_map_url_count", "seconds",
                "started_at", "finished_at"]


def free_builder_match(domain, hosts):
    """Same rule as check_icp_fit: host equals a listed entry or ends with '.' + entry."""
    host = pf.clean_domain(domain)
    host = host[4:] if host.startswith("www.") else host
    for fh in hosts:
        fh = str(fh).lower().strip()
        if fh and (host == fh or (len(host) > len(fh) and host.endswith("." + fh))):
            return fh
    return ""


def home_block(url, text):
    return ("## " + url + "\n\n" + text)[:pf.CAP].replace("\x00", "")


# ---------------------------------------------------------------- phase home
def do_home(domain, hosts):
    t0 = time.monotonic()
    started = pf.now_iso()
    domain = pf.clean_domain(domain)
    res = {"outcome": "FALLBACK", "reason": "", "home_text": "", "home_url": "", "home_chars": 0, "state": None,
           "started_at": started}

    def done():
        res["seconds"] = round(time.monotonic() - t0, 3)
        res["finished_at"] = pf.now_iso()
        return res

    fb = free_builder_match(domain, hosts)
    if fb:
        res["outcome"], res["reason"] = "FREE_BUILDER", fb
        return done()

    attempts, home = [], None
    for url in (f"https://{domain}", f"http://{domain}", f"https://www.{domain}"):
        if url.startswith("http://") and attempts and attempts[-1]["err"].startswith(("dns", "refused", "connect_timeout")):
            continue
        r = pf.fetch_retry(url)
        attempts.append({"url": url, "status": r["status"], "err": r["err"]})
        if r["ok"]:
            if home is None or (r["status"] < 400 <= (home["status"] or 0)):
                home = r
            if r["status"] < 400 and len(r["html"]) > 500:
                break
    if home is None:
        errs = "; ".join(f'{a["url"]}: {a["err"]}' for a in attempts)
        if all(a["err"].startswith("dns") for a in attempts) and pf.dns_dead(domain) and pf.dns_dead("www." + domain):
            res["outcome"], res["reason"] = "DEAD", "no DNS record (NXDOMAIN / no address / SERVFAIL) - " + errs
        else:
            res["reason"] = "no response - " + errs
        res["reason"] = res["reason"][:500]
        return done()

    home_text, links, home_raw = pf.page_text_and_links(home["html"], home["url"])
    home_text = home_text[:pf.MAX_PAGE_CHARS]
    chars = len(home_text)
    kind, why = pf.home_problem(home_raw, home["status"])
    res["home_url"] = home["url"]
    res["home_chars"] = chars
    res["home_text"] = home_block(home["url"], home_text)
    # A blocked / parked homepage with too little text: inner pages would not help (same result as plain_fetch,
    # which then ends under MIN_CHARS). Parked / coming-soon -> DEAD, blocked / server error -> treg fallback.
    if kind == "DEAD" and chars < pf.MIN_CHARS:
        res["outcome"], res["reason"] = "DEAD", why
        return done()
    if kind == "FALLBACK" and chars < pf.MIN_CHARS:
        res["outcome"], res["reason"] = "FALLBACK", why
        return done()
    res["outcome"] = "HOME_OK"
    res["state"] = {"home_url": home["url"], "home_status": home["status"], "home_text": home_text,
                    "links": links[:600], "home_seconds": round(time.monotonic() - t0, 3), "started_at": started}
    return done()


def run_home(args):
    with open(args.input, encoding="utf-8") as f:
        companies = json.load(f)
    with open(args.free_hosts, encoding="utf-8") as f:
        hosts = json.load(f)
    t_start = time.monotonic()
    results = {}
    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as ex:
        futs = {ex.submit(do_home, c["domain"], hosts): c for c in companies}
        for fut in as_completed(futs):
            c = futs[fut]
            try:
                r = fut.result()
            except Exception as e:
                r = {"outcome": "FALLBACK", "reason": f"plain_fetch_split exception: {e!r}"[:500], "home_text": "",
                     "home_url": "", "home_chars": 0, "state": None, "seconds": 0, "started_at": pf.now_iso(),
                     "finished_at": pf.now_iso()}
            results[str(c["company_id"])] = r
            print(f'{r["outcome"]:<12} {r["seconds"]:>6.1f}s c={r["home_chars"]:>6} {c["domain"]} {r["reason"][:80]}',
                  flush=True)
    wall = time.monotonic() - t_start
    counts = {"FREE_BUILDER": 0, "DEAD": 0, "FALLBACK": 0, "HOME_OK": 0}
    with open(args.out_csv, "w", newline="", encoding="utf-8") as fc, \
            open(args.out_state, "w", encoding="utf-8") as fs:
        w = csv.writer(fc)
        w.writerow(HOME_COLUMNS)
        for c in companies:
            r = results[str(c["company_id"])]
            counts[r["outcome"]] += 1
            row = {"batch_id": args.batch_id, "list_id": args.list_id, "company_id": c["company_id"],
                   "domain": pf.clean_domain(c["domain"]), "company": (c.get("company") or "").replace("\x00", ""),
                   "outcome": r["outcome"], "reason": r["reason"], "home_text": r["home_text"],
                   "home_url": r["home_url"], "home_chars": r["home_chars"], "home_seconds": r["seconds"],
                   "started_at": r["started_at"], "finished_at": r["finished_at"]}
            w.writerow([row[k] for k in HOME_COLUMNS])
            if r["state"]:
                st = dict(r["state"])
                st["company_id"] = c["company_id"]
                fs.write(json.dumps(st, ensure_ascii=False) + "\n")
    print(f"DONE home phase {len(companies)} sites in {wall:.1f}s wall: {counts}", flush=True)
    print("::" + json.dumps({"outputs": {"picked": len(companies), "free_builder": counts["FREE_BUILDER"],
                                         "dead": counts["DEAD"], "fallback": counts["FALLBACK"],
                                         "home_ok": counts["HOME_OK"], "wall_seconds": round(wall, 1)}}) + "::",
          flush=True)


# ---------------------------------------------------------------- phase inner
def do_inner(st):
    """Inner pages of one site. st = state line of the homepage phase."""
    t0 = time.monotonic() - float(st.get("home_seconds") or 0)   # the 120 s site budget counts the homepage too
    res = {"outcome": "FALLBACK", "reason": "", "site_text": "", "pages": [], "page_count": 0, "chars": 0,
           "site_map_asked": False, "site_map_url_count": 0, "started_at": st.get("started_at") or pf.now_iso()}
    home_url = st["home_url"]
    texts, urls = [st["home_text"][:pf.MAX_PAGE_CHARS]], [home_url]
    picked, extra = pf.pick_pages(home_url, [tuple(x) for x in st["links"]])
    host = urlparse(home_url).netloc
    tried = {pf.bare(host)}

    def try_inner(cands):
        for u in cands:
            if len(urls) - 1 >= pf.MAX_INNER or len(tried) >= pf.MAX_TRIED or time.monotonic() - t0 > pf.SITE_BUDGET:
                return
            sc = pf.screen(u, host)
            if not sc or sc[2] in tried:
                continue
            tried.add(sc[2])
            r = pf.fetch_retry(u)
            if not r["ok"] or r["status"] >= 400:
                continue
            fs = pf.screen(r["url"], host)
            if fs and fs[2] != sc[2] and fs[2] in tried:
                continue
            if fs:
                tried.add(fs[2])
            t, _, _ = pf.page_text_and_links(r["html"], r["url"])
            if len(re.sub(r"\s", "", t)) < 80:
                continue
            texts.append(t[:pf.MAX_PAGE_CHARS])
            urls.append(r["url"])

    try_inner(picked)
    if len(urls) - 1 < pf.MAX_INNER and time.monotonic() - t0 < pf.SITE_BUDGET:
        res["site_map_asked"] = True
        sm = pf.sitemap_links(home_url)
        res["site_map_url_count"] = len(sm)
        cand = []
        for u in sm:
            sc = pf.screen(u, host)
            if not sc:
                continue
            cat, rank = pf.category(sc[1], "")
            cand.append((rank if cat else 60, sc[1].count("/"), len(sc[1]), sc[0]))
        cand.sort()
        try_inner([c[3] for c in cand if c[0] < 60])
        try_inner(extra)
        try_inner([c[3] for c in cand if c[0] >= 60 and c[1] <= 1])

    texts = pf.dedupe_lines(texts)
    kept = [(u, t) for u, t in zip(urls, texts) if t.strip()]
    body_chars = sum(len(t) for _, t in kept)
    share = pf.CAP // len(kept) if kept and body_chars > pf.CAP else pf.CAP
    parts = [("## " + u + "\n\n" + t)[:share] for u, t in kept]
    combined = "\n\n".join(parts)[:pf.CAP].replace("\x00", "")
    res["pages"] = [{"url": u, "ok": True, "provider": "plain", "cost_usd": 0, "chars": len(t), "error": ""}
                    for u, t in kept]
    res["page_count"] = len(kept)
    res["chars"] = body_chars
    res["site_text"] = combined
    if body_chars < pf.MIN_CHARS:
        res["outcome"], res["reason"] = "FALLBACK", f"thin text: {body_chars} chars from {len(kept)} page(s)"
    else:
        res["outcome"], res["reason"] = "OK", ""
    res["seconds"] = round(time.monotonic() - t0, 3)   # homepage + inner pages
    res["finished_at"] = pf.now_iso()
    return res


def run_inner(args):
    with open(args.companies, encoding="utf-8") as f:
        companies = json.load(f)
    states = {}
    with open(args.state, encoding="utf-8") as f:
        for line in f:
            if line.strip():
                s = json.loads(line)
                states[str(s["company_id"])] = s
    work = [c for c in companies if str(c["company_id"]) in states]
    t_start = time.monotonic()
    results = {}
    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as ex:
        futs = {ex.submit(do_inner, states[str(c["company_id"])]): c for c in work}
        for fut in as_completed(futs):
            c = futs[fut]
            try:
                r = fut.result()
            except Exception as e:
                r = {"outcome": "FALLBACK", "reason": f"plain_fetch_split exception: {e!r}"[:500], "site_text": "",
                     "pages": [], "page_count": 0, "chars": 0, "site_map_asked": False, "site_map_url_count": 0,
                     "seconds": 0, "started_at": pf.now_iso(), "finished_at": pf.now_iso()}
            results[str(c["company_id"])] = r
            print(f'{r["outcome"]:<8} {r["seconds"]:>6.1f}s p={r["page_count"]} c={r["chars"]:>6} '
                  f'{c["domain"]} {r["reason"][:80]}', flush=True)
    wall = time.monotonic() - t_start
    counts = {"OK": 0, "FALLBACK": 0}
    with open(args.out_csv, "w", newline="", encoding="utf-8") as fc:
        w = csv.writer(fc)
        w.writerow(FULL_COLUMNS)
        for c in work:
            r = results[str(c["company_id"])]
            counts[r["outcome"]] += 1
            status = {"OK": "OK", "FALLBACK": ""}[r["outcome"]]
            row = {"batch_id": args.batch_id, "list_id": args.list_id, "company_id": c["company_id"],
                   "method": "plain", "outcome": r["outcome"], "scrape_status": status, "scrape_error": "",
                   "reason": r["reason"], "site_text": r["site_text"],
                   "pages": json.dumps(r["pages"]) if r["pages"] else "", "page_count": r["page_count"],
                   "chars": r["chars"], "site_map_asked": "true" if r["site_map_asked"] else "false",
                   "site_map_url_count": r["site_map_url_count"], "seconds": r["seconds"],
                   "started_at": r["started_at"], "finished_at": r["finished_at"]}
            w.writerow([row[k] for k in FULL_COLUMNS])
    print(f"DONE inner phase {len(work)} sites in {wall:.1f}s wall: {counts}", flush=True)
    print("::" + json.dumps({"outputs": {"picked": len(work), "ok": counts["OK"], "fallback": counts["FALLBACK"],
                                         "wall_seconds": round(wall, 1)}}) + "::", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("phase", choices=["home", "inner"])
    ap.add_argument("--input")
    ap.add_argument("--free-hosts")
    ap.add_argument("--companies")
    ap.add_argument("--state", default="state.jsonl")
    ap.add_argument("--out-state", default="state.jsonl")
    ap.add_argument("--workers", type=int, default=16)
    ap.add_argument("--batch-id", default="local")
    ap.add_argument("--list-id", type=int, default=0)
    ap.add_argument("--out-csv", required=True)
    args = ap.parse_args()
    if args.phase == "home":
        run_home(args)
    else:
        run_inner(args)


if __name__ == "__main__":
    sys.exit(main())
