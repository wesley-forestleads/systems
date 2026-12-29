"""plain_fetch.py - read company websites with plain HTTP requests (no browser, no paid API).

Used by forestleads.leadgen.s1_scrape_fast (namespace file). Adapted from scrape-benchmark/scraper.py.

Input  (--input):  JSON array of {company_id, domain, company?}.
Output (--out-csv): one CSV row per site, columns = STAGE_COLUMNS, ready for Postgres COPY ... CSV HEADER
                    into public.enrich_scrape_stage.
       (--out-jsonl): same rows without site_text (for inspection).
       stdout: one Kestra outputs line  ::{"outputs": {...}}::  with counts and the FALLBACK list
               (company_id, domain, company, reason, seconds) - small, never the page text.

Per site:
  homepage: https://d, then http://d, then https://www.d
  up to 5 inner pages chosen by keywords (about, services, work, team, clients), then sitemap.xml if fewer than 5
  were read; junk links skipped (mirror of scrape_site.yaml screen() plus blog/news/contact/shop rules)
  pages fetched one at a time; 30 s per fetch; one retry only for a dropped connection or a 5xx answer
  repeated lines dropped across pages; text capped at 30,000 characters (equal share per page if over the cap)

Outcome:
  OK        at least MIN_CHARS characters of page text
  DEAD      no DNS record for the domain or its www. host, or a parked / coming-soon / expired page
  FALLBACK  blocked (401/403/429/challenge), server error, no response, or under MIN_CHARS characters
"""
import argparse
import csv
import json
import re
import socket
import sys
import threading
import time
import warnings
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from urllib.parse import urldefrag, urljoin, urlparse

import requests
from bs4 import BeautifulSoup

warnings.filterwarnings("ignore")
csv.field_size_limit(10 ** 9)

# A Firefox User-Agent: with a Chrome UA about 10 % of the benchmark sites dropped the connection.
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:128.0) Gecko/20100101 Firefox/128.0"
HEADERS = {
    "User-Agent": UA,
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}
try:
    BeautifulSoup("<p>x</p>", "lxml")
    PARSER = "lxml"
except Exception:
    PARSER = "html.parser"

FETCH_SECONDS = 18            # hard limit per fetch (connect + download)
PAGE_TIMEOUT = (5, 12)        # requests connect / read-idle timeouts, both inside FETCH_SECONDS
SITE_BUDGET = 40              # stop starting new inner-page fetches after this many seconds on one site
MAX_BYTES = 4 * 1024 * 1024
MAX_PAGE_CHARS = 40000
CAP = 30000
MAX_INNER = 5
MAX_TRIED = 14
MIN_CHARS = 1500

# ---------------------------------------------------------------- link filter (mirror of scrape_site.yaml screen)
# An entry matches one whole path segment; an entry ending in * matches a segment that starts with it.
BAD = ['privacy*', 'terms*', 'cookie*', 'login*', 'signin', 'cart', 'checkout', 'account', 'careers*',
       'jobs', 'wp-content', 'feed', 'tag', 'category', 'author',
       'logout', 'sign-in', 'signup', 'register', 'user', 'wp-json', 'wp-admin', 'wp-login.php', 'xmlrpc.php',
       'rss', 'cdn-cgi', 'sitemap*', 'search', 'home-old', 'disclaimer*', 'legal*',
       # extra rules from the plain benchmark scraper: blog posts, news, shop, contact, jobs, pagination
       'blog*', 'news*', 'press*', 'article*', 'post', 'posts', 'events', 'event', 'shop*', 'store*', 'product',
       'products', 'contact*', 'faq*', 'job*', 'career*', 'vacanc*', 'join-us', 'join-our-team', 'hiring',
       'gdpr*', 'accessibility*', 'page', 'comments', 'wp-includes', 'cgi-bin', 'admin', 'my-account', 'basket']
TEMPLATE_MARKS = ['{{', '}}', '{%', '${', '<%', '%7b%7b', '%7d%7d', '%7b%25', '%3c%25']
EXT = ('.jpg', '.jpeg', '.png', '.gif', '.svg', '.webp', '.pdf', '.zip', '.css', '.js', '.mp4', '.mp3', '.ico',
       '.xml', '.doc', '.docx', '.ppt', '.pptx', '.xls', '.xlsx', '.json', '.txt')
DATE_PATH = re.compile(r"/(19|20)\d{2}/\d{1,2}(/|$)")


def bare(host):
    host = (host or "").lower().split(":")[0]
    return host[4:] if host.startswith("www.") else host


def bad_path(path):
    for seg in path.split("/"):
        if not seg:
            continue
        for b in BAD:
            if (b.endswith("*") and seg.startswith(b[:-1])) or seg == b:
                return True
    return False


def screen(raw, host):
    """Usable same-site link -> (url, path, key); junk -> None."""
    r = str(raw or "").strip()
    low = r.lower()
    if any(t in low for t in TEMPLATE_MARKS):
        return None
    u = re.sub(r"(?:%20|\s|/)+$", "", r.split("#")[0].split("?")[0], flags=re.I)
    m = re.match(r"^(https?)://([^/]*)(/.*)?$", u, re.I)
    if not m or bare(m.group(2)) != bare(host):
        return None
    path = (m.group(3) or "").lower()
    if path in ("", "/"):
        return None
    if path.endswith(EXT) or bad_path(path) or DATE_PATH.search(path):
        return None
    if path.count("/") > 3:
        return None
    key_path = re.sub(r"/index\.(php|html?)$", "", path)
    key_path = re.sub(r"\.html?$", "", key_path)
    return u, path, bare(m.group(2)) + key_path


JUNK_ANCHOR = re.compile(r"(career|hiring|join us|join our team|vacanc|\bjobs?\b|apply now|open role|"
                         r"privacy|cookie|terms of|log ?in|sign ?in|sign ?up|read more|continue reading)", re.I)

CATS = [
    ("about", re.compile(r"(about|who[\-_ ]?we[\-_ ]?are|our[\-_ ]?story|company|philosophy|mission|"
                         r"our[\-_ ]?approach)", re.I)),
    ("services", re.compile(r"(service|what[\-_ ]?we[\-_ ]?do|solution|capabilit|expertise|offering|practice|"
                            r"specialt|disciplin|strategy|content|marketing|advertis|brand|design|video|web|seo|"
                            r"social|media|industr)", re.I)),
    ("work", re.compile(r"(work|portfolio|case[\-_ ]?stud|project|results|campaign|showcase|gallery)", re.I)),
    ("team", re.compile(r"(team|people|leadership|staff|founder|crew)", re.I)),
    ("clients", re.compile(r"(client|customer|testimonial|review|success[\-_ ]?stor|partner|award)", re.I)),
]

# ---------------------------------------------------------------- page classification markers
PARKED_MARKERS = [
    "this domain is for sale", "buy this domain", "domain for sale", "domain is parked", "parked free",
    "this domain has expired", "domain has expired", "website expired", "website has expired",
    "account suspended", "website is under construction", "site under construction", "coming soon",
    "future home of", "default web site page", "this web page is parked", "domain parking", "hugedomains",
    "sedoparking", "no website at this address", "launching soon",
]
BLOCK_MARKERS = [
    "just a moment", "attention required", "access denied", "request blocked",
    "enable javascript and cookies to continue", "ddos protection by", "checking your browser",
    "verify you are human", "security check", "you have been blocked", "unusual traffic", "captcha",
]
BOILER_COOKIE_RE = re.compile(r"(cookie|consent|gdpr|ccpa|onetrust|cookiebot|termly|iubenda|skip[\-_]?link|"
                              r"newsletter|subscribe)", re.I)
BOILER_POPUP_RE = re.compile(r"(popup|modal|overlay|banner|toast|backdrop|notification|chat[\-_]?widget|"
                             r"intercom|drift|livechat|tawk)", re.I)
DROP_TAGS = ["script", "style", "noscript", "svg", "canvas", "iframe", "form", "button", "select", "input",
             "template", "figure"]
BLOCK_TAGS = {"address", "article", "aside", "blockquote", "dd", "div", "dl", "dt", "fieldset", "figcaption",
              "figure", "footer", "form", "h1", "h2", "h3", "h4", "h5", "h6", "header", "hr", "li", "main", "nav",
              "ol", "p", "pre", "section", "table", "tbody", "td", "tfoot", "th", "thead", "tr", "ul"}

# ---------------------------------------------------------------- HTTP
_tls = threading.local()


def sess():
    if not hasattr(_tls, "s"):
        s = requests.Session()
        s.headers.update(HEADERS)
        s.max_redirects = 6
        _tls.s = s
    return _tls.s


def _err(url, status, kind, msg=""):
    return {"ok": False, "status": status, "url": url, "html": None, "err": kind + (": " + msg[:140] if msg else "")}


def dns_dead(host):
    """Return True when DNS definitively has no address / NXDOMAIN for host."""
    h = clean_domain(host)
    if not h:
        return True
    try:
        socket.getaddrinfo(h, None)
        return False
    except socket.gaierror as e:
        # EAI_NONAME (-2 on Linux, 11001 WSAHOST_NOT_FOUND on Windows) / EAI_NODATA (-5)
        if e.errno in (-2, -5, 11001, 11004):
            return True
        msg = str(e).lower()
        return "name or service not known" in msg or "no address associated" in msg or "getaddrinfo failed" in msg
    except Exception:
        return False


def fetch(url):
    """dict(ok, status, url, html, err). err kinds: dns, dns_temp, refused, connect_timeout, read_timeout, ssl, connection, ..."""
    t0 = time.monotonic()
    try:
        r = sess().get(url, timeout=PAGE_TIMEOUT, allow_redirects=True, verify=False, stream=True)
    except requests.exceptions.SSLError as e:
        return _err(url, None, "ssl", str(e))
    except requests.exceptions.ConnectTimeout:
        return _err(url, None, "connect_timeout")
    except requests.exceptions.ReadTimeout:
        return _err(url, None, "read_timeout")
    except requests.exceptions.Timeout:
        return _err(url, None, "read_timeout")
    except requests.exceptions.ConnectionError as e:
        msg = str(e)
        low = msg.lower()
        if "name or service not known" in low or "no address associated" in low or "nodename nor servname" in low:
            return _err(url, None, "dns")
        if "temporary failure in name resolution" in low or "nameresolutionerror" in low or "getaddrinfo" in low:
            return _err(url, None, "dns_temp")
        if "refused" in low:
            return _err(url, None, "refused")
        if "connect timeout" in low or "connecttimeout" in low:
            return _err(url, None, "connect_timeout")
        if "timed out" in low:
            return _err(url, None, "read_timeout")
        return _err(url, None, "connection", msg)
    except requests.exceptions.TooManyRedirects:
        return _err(url, None, "too_many_redirects")
    except requests.exceptions.RequestException as e:
        return _err(url, None, "request", str(e))

    ctype = (r.headers.get("content-type") or "").lower()
    try:
        chunks, size = [], 0
        for chunk in r.iter_content(65536):
            chunks.append(chunk)
            size += len(chunk)
            if size >= MAX_BYTES or time.monotonic() - t0 > FETCH_SECONDS:
                break
        body = b"".join(chunks)
    except Exception as e:
        return _err(r.url, r.status_code, "read", str(e))
    finally:
        r.close()

    if ctype and "html" not in ctype and "xml" not in ctype:
        return _err(r.url, r.status_code, "not_html", ctype.split(";")[0])
    if not body:
        return _err(r.url, r.status_code, "empty_body")
    enc = r.encoding
    if not enc or enc.lower() in ("iso-8859-1", "ascii"):
        try:
            from charset_normalizer import from_bytes
            best = from_bytes(body[:200000]).best()
            enc = best.encoding if best is not None else "utf-8"
        except Exception:
            enc = "utf-8"
    try:
        html = body.decode(enc, errors="replace")
    except (LookupError, TypeError):
        html = body.decode("utf-8", errors="replace")
    return {"ok": True, "status": r.status_code, "url": r.url, "html": html, "err": ""}


def fetch_retry(url):
    """One retry, only for a dropped connection / read_timeout or a 5xx answer (never connect_timeout)."""
    r = fetch(url)
    dropped = (not r["ok"]) and r["err"].split(":")[0] in ("connection", "read_timeout", "read")
    server = r["status"] is not None and r["status"] >= 500
    if dropped or server:
        time.sleep(0.5)
        r = fetch(url)
    return r


# ---------------------------------------------------------------- HTML -> text
def walk_text(node, out):
    for child in node.children:
        name = getattr(child, "name", None)
        if name is None:
            s = str(child)
            if s.strip():
                out.append(s.strip() + " ")
        elif name in ("script", "style", "noscript", "template"):
            continue
        elif name == "br":
            out.append("\n")
        elif name in BLOCK_TAGS:
            out.append("\n")
            walk_text(child, out)
            out.append("\n")
        else:
            walk_text(child, out)


def html_to_text(soup):
    out = []
    walk_text(soup.body or soup, out)
    lines = []
    for ln in "".join(out).split("\n"):
        ln = " ".join(ln.replace("\xa0", " ").split())
        if len(ln) >= 2 and re.search(r"[A-Za-z0-9]", ln):
            lines.append(ln)
    return "\n".join(lines)


def is_menuish(el):
    text = " ".join(el.get_text(" ", strip=True).split())
    if len(text) < 200:
        return True
    links = el.find_all("a")
    return len(links) >= 3 and len(text.split()) / max(len(links), 1) < 10


def page_text_and_links(html, base_url):
    soup = BeautifulSoup(html, PARSER)
    links = []
    for a in soup.find_all("a", href=True):
        href = a["href"].strip()
        if not href or href.startswith(("#", "mailto:", "tel:", "javascript:")):
            continue
        try:
            full, _ = urldefrag(urljoin(base_url, href))
        except ValueError:
            continue
        links.append((full, " ".join(a.get_text(" ", strip=True).split())[:120]))
    title = soup.title.get_text(" ", strip=True) if soup.title else ""
    raw = (title + " " + " ".join((soup.body or soup).get_text(" ", strip=True).split())).strip()

    for t in soup(DROP_TAGS):
        t.decompose()
    for el in soup.find_all(["nav", "header", "footer", "aside"]):
        if is_menuish(el):
            el.decompose()
    for el in soup.find_all(True):
        if el.attrs is None or el.name in ("html", "body", "main"):
            continue
        ident = " ".join(filter(None, [el.get("id") if isinstance(el.get("id"), str) else "",
                                       " ".join(el.get("class")) if el.get("class") else ""]))
        if not ident:
            continue
        if BOILER_COOKIE_RE.search(ident):
            el.decompose()
        elif BOILER_POPUP_RE.search(ident) and len(el.get_text(" ", strip=True)) < 400:
            el.decompose()
    return html_to_text(soup), links, raw


# ---------------------------------------------------------------- page choice
def category(path, anchor):
    if anchor and JUNK_ANCHOR.search(anchor):
        return None, 99
    blob = (path + " " + (anchor or "")).lower()
    for i, (name, rx) in enumerate(CATS):
        if rx.search(blob):
            return name, i
    return None, 99


def pick_pages(home_url, links):
    """Keyword picks first (one per category until 2 are picked), then shallow same-site links."""
    host = urlparse(home_url).netloc
    ranked, extra, seen = [], [], {bare(host)}  # bare(host) = key of the homepage itself
    for url, anchor in links:
        sc = screen(url, host)
        if not sc or sc[2] in seen:
            continue
        seen.add(sc[2])
        cat, rank = category(sc[1], anchor)
        if cat:
            ranked.append((rank, len(sc[1]), sc[0], cat))
        elif sc[1].count("/") <= 2 and anchor and not JUNK_ANCHOR.search(anchor):
            extra.append(sc[0])
    ranked.sort()
    picked, used = [], set()
    for rank, _, url, cat in ranked:
        if cat in used and len(picked) >= 2:
            continue
        picked.append(url)
        used.add(cat)
        if len(picked) >= 8:
            break
    return picked, extra[:8]


def sitemap_links(home_url):
    pu = urlparse(home_url)
    base = f"{pu.scheme}://{pu.netloc}"
    out = []
    for path in ("/sitemap.xml", "/sitemap_index.xml", "/wp-sitemap.xml"):
        r = fetch(base + path)
        if r["ok"] and r["status"] == 200:
            out = re.findall(r"<loc>\s*([^<\s]+)\s*</loc>", r["html"], re.I)
            if out:
                break
    if out and all(u.lower().split("?")[0].endswith(".xml") for u in out[:3]):
        child = []
        for u in [x for x in out if "post" not in x.lower() or "page" in x.lower()][:3]:
            rr = fetch(u)
            if rr["ok"]:
                child += re.findall(r"<loc>\s*([^<\s]+)\s*</loc>", rr["html"], re.I)
        out = child
    return out[:500]


def dedupe_lines(pages):
    seen, out = set(), []
    for txt in pages:
        kept = []
        for ln in txt.split("\n"):
            s = ln.strip()
            if not s:
                continue
            k = s.lower()[:300]
            if k in seen:
                continue
            seen.add(k)
            kept.append(s)
        out.append("\n".join(kept))
    return out


def home_problem(raw, status):
    """Classify a thin homepage: ('DEAD'|'FALLBACK', reason) or (None, None)."""
    low = raw.lower()
    n = len(re.sub(r"\s", "", raw))
    if status in (401, 403, 429, 451) or (status == 503 and n < 2500):
        return "FALLBACK", f"blocked: HTTP {status}"
    if status is not None and status >= 500:
        return "FALLBACK", f"server error: HTTP {status}"
    if n < 1500:
        for m in BLOCK_MARKERS:
            if m in low:
                return "FALLBACK", f"blocked/challenge page ({m})"
        for m in PARKED_MARKERS:
            if m in low:
                return "DEAD", f"parked/coming-soon page ({m})"
    if status is not None and status >= 400:
        return "FALLBACK", f"HTTP {status} on homepage"
    return None, None


# ---------------------------------------------------------------- one site
def now_iso():
    return datetime.now(timezone.utc).isoformat()


def clean_domain(d):
    d = str(d or "").strip().lower()
    d = re.sub(r"^[a-z][a-z0-9+.-]*://", "", d)
    d = d.split("/")[0].split("?")[0].split("#")[0]
    d = re.sub(r"^[^@]*@", "", d)
    d = re.sub(r":\d+$", "", d).rstrip(".")
    return d


def do_site(domain):
    t0 = time.monotonic()
    started = now_iso()
    domain = clean_domain(domain)
    res = {"outcome": "FALLBACK", "reason": "", "site_text": "", "pages": [], "page_count": 0, "chars": 0,
           "site_map_asked": False, "site_map_url_count": 0, "started_at": started}

    def done():
        res["seconds"] = round(time.monotonic() - t0, 3)
        res["finished_at"] = now_iso()
        return res

    attempts, home = [], None
    for url in (f"https://{domain}", f"http://{domain}", f"https://www.{domain}"):
        if url.startswith("http://") and attempts and attempts[-1]["err"].startswith(("dns", "refused", "connect_timeout")):
            continue  # same host as https://, no new information
        r = fetch_retry(url)
        attempts.append({"url": url, "status": r["status"], "err": r["err"]})
        if r["ok"]:
            if home is None or (r["status"] < 400 <= (home["status"] or 0)):
                home = r
            if r["status"] < 400 and len(r["html"]) > 500:
                break
    if home is None:
        errs = "; ".join(f'{a["url"]}: {a["err"]}' for a in attempts)
        if all(a["err"] == "dns" for a in attempts):
            res["outcome"], res["reason"] = "DEAD", "no DNS record - " + errs
        else:
            res["reason"] = "no response - " + errs
        res["reason"] = res["reason"][:500]
        return done()

    home_text, links, home_raw = page_text_and_links(home["html"], home["url"])
    texts, urls = [home_text[:MAX_PAGE_CHARS]], [home["url"]]
    picked, extra = pick_pages(home["url"], links)
    host = urlparse(home["url"]).netloc
    tried = {bare(host)}

    def try_inner(cands):
        for u in cands:
            if len(urls) - 1 >= MAX_INNER or len(tried) >= MAX_TRIED or time.monotonic() - t0 > SITE_BUDGET:
                return
            sc = screen(u, host)
            if not sc or sc[2] in tried:
                continue
            tried.add(sc[2])
            r = fetch_retry(u)
            if not r["ok"] or r["status"] >= 400:
                continue
            fs = screen(r["url"], host)
            if fs and fs[2] != sc[2] and fs[2] in tried:
                continue
            if fs:
                tried.add(fs[2])
            t, _, _ = page_text_and_links(r["html"], r["url"])
            if len(re.sub(r"\s", "", t)) < 80:
                continue
            texts.append(t[:MAX_PAGE_CHARS])
            urls.append(r["url"])

    try_inner(picked)
    if len(urls) - 1 < MAX_INNER and time.monotonic() - t0 < SITE_BUDGET:
        res["site_map_asked"] = True
        sm = sitemap_links(home["url"])
        res["site_map_url_count"] = len(sm)
        cand = []
        for u in sm:
            sc = screen(u, host)
            if not sc:
                continue
            cat, rank = category(sc[1], "")
            cand.append((rank if cat else 60, sc[1].count("/"), len(sc[1]), sc[0]))
        cand.sort()
        try_inner([c[3] for c in cand if c[0] < 60])
        try_inner(extra)
        try_inner([c[3] for c in cand if c[0] >= 60 and c[1] <= 1])

    texts = dedupe_lines(texts)
    kept = [(u, t) for u, t in zip(urls, texts) if t.strip()]
    body_chars = sum(len(t) for _, t in kept)
    share = CAP // len(kept) if kept and body_chars > CAP else CAP
    parts = [("## " + u + "\n\n" + t)[:share] for u, t in kept]
    combined = "\n\n".join(parts)[:CAP].replace("\x00", "")

    res["pages"] = [{"url": u, "ok": True, "provider": "plain", "cost_usd": 0, "chars": len(t), "error": ""}
                    for u, t in kept]
    res["page_count"] = len(kept)
    res["chars"] = body_chars
    res["site_text"] = combined

    kind, why = home_problem(home_raw, home["status"])
    if kind == "DEAD" and body_chars < MIN_CHARS:
        res["outcome"], res["reason"] = "DEAD", why
    elif kind == "FALLBACK" and body_chars < MIN_CHARS:
        res["outcome"], res["reason"] = "FALLBACK", why
    elif body_chars < MIN_CHARS:
        res["outcome"], res["reason"] = "FALLBACK", f"thin text: {body_chars} chars from {len(kept)} page(s)"
    else:
        res["outcome"], res["reason"] = "OK", ""
    return done()


# ---------------------------------------------------------------- batch
STAGE_COLUMNS = ["batch_id", "list_id", "company_id", "domain", "company", "outcome", "scrape_status",
                 "scrape_error", "reason", "site_text", "pages", "page_count", "chars", "site_map_asked",
                 "site_map_url_count", "seconds", "started_at", "finished_at"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--workers", type=int, default=16)
    ap.add_argument("--batch-id", default="local")
    ap.add_argument("--list-id", type=int, default=0)
    ap.add_argument("--out-csv", default="stage.csv")
    ap.add_argument("--out-jsonl", default="plain_results.jsonl")
    args = ap.parse_args()

    with open(args.input, encoding="utf-8") as f:
        companies = json.load(f)
    t_start = time.monotonic()
    results = {}
    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as ex:
        futs = {ex.submit(do_site, c["domain"]): c for c in companies}
        for fut in as_completed(futs):
            c = futs[fut]
            try:
                r = fut.result()
            except Exception as e:  # a bug on one site must not lose the batch: send it to treg
                r = {"outcome": "FALLBACK", "reason": f"plain_fetch exception: {e!r}"[:500], "site_text": "",
                     "pages": [], "page_count": 0, "chars": 0, "site_map_asked": False, "site_map_url_count": 0,
                     "seconds": 0, "started_at": now_iso(), "finished_at": now_iso()}
            results[str(c["company_id"])] = r
            print(f'{r["outcome"]:<8} {r["seconds"]:>6.1f}s p={r["page_count"]} c={r["chars"]:>6} '
                  f'{c["domain"]} {r["reason"][:100]}', flush=True)
    wall = time.monotonic() - t_start

    counts = {"OK": 0, "DEAD": 0, "FALLBACK": 0}
    fallback = []
    with open(args.out_csv, "w", newline="", encoding="utf-8") as fc, \
            open(args.out_jsonl, "w", encoding="utf-8") as fj:
        w = csv.writer(fc)
        w.writerow(STAGE_COLUMNS)
        for c in companies:
            r = results[str(c["company_id"])]
            counts[r["outcome"]] += 1
            status = {"OK": "OK", "DEAD": "STOPPED", "FALLBACK": ""}[r["outcome"]]
            row = {
                "batch_id": args.batch_id, "list_id": args.list_id, "company_id": c["company_id"],
                "domain": clean_domain(c["domain"]), "company": (c.get("company") or "").replace("\x00", ""),
                "outcome": r["outcome"], "scrape_status": status,
                "scrape_error": r["reason"] if r["outcome"] == "DEAD" else "",
                "reason": r["reason"], "site_text": r["site_text"],
                "pages": json.dumps(r["pages"]) if r["pages"] else "",
                "page_count": r["page_count"], "chars": r["chars"],
                "site_map_asked": "true" if r["site_map_asked"] else "false",
                "site_map_url_count": r["site_map_url_count"], "seconds": r["seconds"],
                "started_at": r["started_at"], "finished_at": r["finished_at"],
            }
            w.writerow([row[k] for k in STAGE_COLUMNS])
            fj.write(json.dumps({k: v for k, v in row.items() if k != "site_text"}, ensure_ascii=False) + "\n")
            if r["outcome"] == "FALLBACK":
                fallback.append({"company_id": c["company_id"], "domain": row["domain"], "company": row["company"],
                                 "reason": r["reason"][:200], "plain_seconds": r["seconds"]})

    print(f"DONE {len(companies)} sites in {wall:.1f}s wall: {counts}", flush=True)
    outputs = {"picked": len(companies), "ok": counts["OK"], "dead": counts["DEAD"],
               "fallback_count": counts["FALLBACK"], "wall_seconds": round(wall, 1), "fallback": fallback}
    print("::" + json.dumps({"outputs": outputs}) + "::", flush=True)


if __name__ == "__main__":
    sys.exit(main())
