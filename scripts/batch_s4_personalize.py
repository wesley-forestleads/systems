"""Async Python batch worker for Stage 4 cold-email personalization (DeepSeek).

Eliminates per-row Kestra Loop+Subflow overhead by running concurrent DeepSeek calls in one container
and writing results for a single set-based Postgres jsonb_to_recordset UPDATE.
Implements exact tuple-coherence and HTTP-error retry parity with `scripts/personalize_validator.js`
for `personalize_one_call`, plus native support for `personalize_one_call_electrical`.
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
    "batch_id", "list_id", "company_id", "pers_status", "personalization",
    "personalization_source", "case_study_line", "achievement_line", "target_icp",
    "variable_1", "research_json", "pers_input_tokens", "pers_output_tokens",
    "pers_cost_usd", "pers_error", "started_at", "finished_at",
]

DEEPSEEK_URL = "https://api.deepseek.com/chat/completions"
DEEPSEEK_MODEL = "deepseek-flash"

P_IN = 0.30
P_HIT = 0.006
P_OUT = 1.20
GENERIC_OPENER = "I was just checking out your website and I had a quick question."

INSTRUCTIONS_AGENCY = """Task: from the website text above, return ONE JSON object with two coordinated jobs (JOB A and JOB B).

JOB A, an opener fragment. Write ONE short fragment for a cold email opener "I saw you ___, impressive." about the company named above, using ONLY the website text above. You cannot browse. Do not use outside knowledge.

Priority:
1. "case_study": the best case study or testimonial where the company achieved a concrete, measurable business outcome for a client that is a named B2B or commercial company or brand (never a person, never a placeholder such as XYZ Corp, Acme, Client A, Company X, never an unnamed "a health clinic" or "an eCommerce brand", and never a personal or non-commercial project like a wedding, motorhome graphics, Cub Scout pack, or small childcare). A person who gives a testimonial is NOT the client: use the company or brand they represent, and if the text names only the person, skip it.
REQUIRED FOR case_study: It MUST contain a real, impressive quantified metric or specific measurable result copied from the site (e.g., revenue growth, lead/booking count, % increase, ROAS/ROI multiple, #1 Google ranking, or concrete production volume like "40 educational videos"). NEVER pick a bare deliverable or vague outcome without a concrete number (skip "built a new website", "created a logo", "packaging design", "streamlined their online presence", "upgraded website for better functionality", "increased website traffic", "massive jump in ROI", "gain new clients each month", "outperform competitors online"). NEVER pick an embarrassingly small metric (e.g., under $10,000 in annual revenue) or meaningless analytics jargon ("tracked events"). If no case study has a strong quantified result for a commercial client, skip case_study and move on to achievement, then none.
2. else "achievement": the best concrete achievement of the company itself (a named award, a named notable client or brand they work with, a measurable result, a scale figure). Not years in business, founding story, founder background, degrees, services offered, free offers or generic claims.
3. else "none".

Rules for x: ONLY the fragment that completes "I saw you ___, impressive." Start with a lowercase past-tense verb (examples: "grew Acme's leads 211% in 6 months", "won the 2024 Webby Award for Best Branding"). No leading "I saw you", no trailing ", impressive.", no quotes. Keep x short so the whole sentence "I saw you " + x + ", impressive." is at most 110 characters for case_study (x at most 85 characters) and at most 120 for achievement (x at most 95 characters). Be terse. Copy every number exactly as written on the site (same digits, same commas, same symbols). Never round, shorten or abbreviate a number (no "215M" for "215,608,479"). If you cannot fit the number, pick another fact. Use no em dashes. Name the client the way the site does.

JOB B, target_icp and ai_variable_1 (coordinated with JOB A). Follow the TARGET ICP & SERVICE OFFERED INSTRUCTIONS below so BOTH fields work together with JOB A. The "lead" is the company named above.

Return ONLY JSON: {"type": "case_study"|"achievement"|"none", "x": "...", "client_name": "name of the client company or brand for case_study, else empty", "client_kind": "company"|"person"|"", "evidence": "an exact quote copied verbatim from the website text that supports x", "target_icp": "...", "ai_variable_1": "..."}. If type is none, x, client_name, client_kind and evidence are empty strings. target_icp and ai_variable_1 are ALWAYS filled (target_icp fallback: 'businesses'; ai_variable_1 fallback: 'services').

TARGET ICP & SERVICE OFFERED INSTRUCTIONS (these go into the target_icp and ai_variable_1 fields of the JSON above, as plain strings, not as separate JSON objects):
    CONTEXT:
    Three parties exist in this workflow: the AGENCY (runs the campaign), the SENDER (the agency's client, who sends the outreach email), and the LEAD (the company being researched and emailed). As background only: the sender sells a done-for-you appointment-setting service to agencies like the lead, helping the lead get more customers. This describes the SENDER, not the lead. Do not assume the values you are looking for relate to the sender. Both values are always attributes of the LEAD. You are enriching ONE lead at a time using ONLY the lead's website text provided above (text already collected from the homepage and up to 5 inner pages of the lead's website). You cannot browse. Do not use outside knowledge and do not use LinkedIn.

    EXACT EMAIL FRAMES (verbatim, do not alter):
    [email body] If I could find you 15-25 <<TARGET_ICP>> ready to talk about <<SERVICE_OFFERED>> within the next 30 days, would you be open to a short conversation?
    [follow-up 1] If I focused purely on <<TARGET_ICP>> already actively looking for your <<SERVICE_OFFERED>>, would a short call make sense this week?

    COORDINATION WITH JOB A (CRITICAL):
    - When JOB A's type is "case_study": ANCHOR BOTH target_icp AND ai_variable_1 directly to the chosen case study so the opener and body read as one coherent email:
      * target_icp = plural buyer/company type matching the client in that case study (2-4 words max, no commas; the more specific the better, e.g., "home service companies", "regional healthcare systems", "B2B SaaS brands", "local law firms", "commercial paving contractors", "airport parking operators" -- NEVER a single company name, NEVER singular).
      * ai_variable_1 = the specific service delivered in that case study (2-4 words max, one core service or at most two short ones joined by "and" -- NEVER a 3-item comma list, no commas, e.g., "local SEO services", "paid search management", "brand and web design").
    - When JOB A's type is "achievement" or "none": Extract the sharpest, most specific target_icp (who the lead wants to work with, plural, 2-4 words max) and ai_variable_1 (the core service the lead sells, 2-4 words max) from the website overall. Only fall back to broader terms (e.g., "B2B companies", "growing businesses") when the lead's site genuinely serves everyone broadly.

    RULES FOR target_icp (fills <<TARGET_ICP>>):
    - MUST be a plural buyer/company type, 2-4 words max (never singular, never a specific client company name, NO comma-separated lists, never a person's job title alone like "CEOs" unless paired with company type; company types like "B2B SaaS brands" or "manufacturing companies" are preferred).
    - Bare phrase: NO leading article ('a' / 'an' / 'the'), NO trailing punctuation, NO quotes, NO markers, NO commas.
    - Use natural casing: keep acronyms capitalized (e.g. 'B2B', 'SaaS', 'HVAC', 'CPG'); keep ordinary nouns lowercase.
    - Do NOT repeat fixed words touching the blank ('15-25', 'ready', 'purely', 'on', 'already').
    - FALLBACK: if genuinely unknown or nothing passes the frame check, output 'businesses'.

    RULES FOR ai_variable_1 (fills <<SERVICE_OFFERED>>):
    - Bare phrase naming the specific service or offering the lead sells (the service delivered in the case study when type is "case_study", or the lead's core service overall otherwise).
    - MUST be 2-4 words max: one core service, or at most two short ones joined by "and" -- NEVER a comma-separated list (no commas at all).
    - NO leading article ('a' / 'an' / 'the'), NO trailing punctuation, NO quotes, NO markers.
    - EXPLICITLY BANNED vague filler nouns: NEVER use 'solutions', 'solution', 'system', 'systems', 'operating system', 'action plans', 'action plan', 'customer acquisition', bare 'services', 'growth', 'success', or 'results'. Always name the concrete service (e.g., 'local SEO services', 'brand and web design', 'paid search management', 'content marketing', 'website development').
    - Use natural casing: keep acronyms and brand names capitalized (e.g. 'SEO', 'PPC', 'HVAC', 'SaaS'); keep ordinary nouns lowercase.
    - Must read naturally after 'talk about' AND after 'looking for your' (e.g., 'local SEO services', 'brand and web design', 'paid search campaigns').
    - FALLBACK: only if genuinely nothing concrete exists on the site, output 'services'.

    SILENT GRAMMAR & COHERENCE CHECK:
    Plug BOTH target_icp into <<TARGET_ICP>> AND ai_variable_1 into <<SERVICE_OFFERED>> in BOTH sentences above and read them aloud:
    1. "If I could find you 15-25 <target_icp> ready to talk about <ai_variable_1> within the next 30 days, would you be open to a short conversation?"
    2. "If I focused purely on <target_icp> already actively looking for your <ai_variable_1>, would a short call make sense this week?"
    Both sentences must be natural, grammatical, specific English, and if type is "case_study", both must clearly match the client type and work done in x. Revise until both pass cleanly."""

INSTRUCTIONS_ELECTRICAL = """Task: from the website text above, return ONE JSON object with two jobs.

JOB A, an opener fragment. Write ONE short fragment for a cold email opener "I saw you ___, impressive." about the company named above, using ONLY the website text above. You cannot browse. Do not use outside knowledge.

Priority:
1. "case_study": the best case study or testimonial where the company achieved a concrete result for a client that is a named company or brand (never a person, never a placeholder such as XYZ Corp, Acme, Client A, Company X, never an unnamed "a health clinic" or "an eCommerce brand"). A person who gives a testimonial is NOT the client: use the company or brand they represent, and if the text names only the person, skip it. If an item has no named company or brand, skip it and move on to the next best case study, then achievement, then none.
Skip any case study without a concrete result or deliverable.
2. else "achievement": the best concrete achievement of the company itself (a named award, a named notable client or brand they work with, a measurable result, a scale figure). Not years in business, founding story, founder background, degrees, services offered, free offers or generic claims.
3. else "none".

Rules for x: ONLY the fragment that completes "I saw you ___, impressive." Start with a lowercase past-tense verb (examples: "completed the switchgear upgrade for Memorial Hospital", "won the 2024 ABC Excellence in Construction Award"). No leading "I saw you", no trailing ", impressive.", no quotes. Keep x short so the whole sentence "I saw you " + x + ", impressive." is at most 110 characters for case_study (x at most 85 characters) and at most 120 for achievement (x at most 95 characters). Be terse. Copy every number exactly as written on the site (same digits, same commas, same symbols). Never round, shorten or abbreviate a number (no "215M" for "215,608,479"). If you cannot fit the number, pick another fact. Use no em dashes. Name the client the way the site does.

JOB B, ai_variable_1. Follow the VARIABLE 1 INSTRUCTIONS below exactly, independent of job A. The "lead" is the company named above.

Return ONLY JSON: {"type": "case_study"|"achievement"|"none", "x": "...", "client_name": "name of the client company or brand for case_study, else empty", "client_kind": "company"|"person"|"", "evidence": "an exact quote copied verbatim from the website text that supports x", "ai_variable_1": "..."}. If type is none, x, client_name, client_kind and evidence are empty strings. ai_variable_1 is always filled (the phrase, or 'commercial electrical work').

VARIABLE 1 INSTRUCTIONS (the output goes in the ai_variable_1 field of the JSON above, as a plain string, not as a separate JSON object):
    CONTEXT:
    Three parties exist in this workflow: the AGENCY (runs the campaign), the SENDER (the agency's client, who sends the outreach email), and the LEAD (the company being researched and emailed). As background only: the sender sells a done-for-you outbound appointment-setting service to commercial electrical contractors like the lead, helping them book site walkthroughs and scope calls with facility, property, and plant managers. This describes the SENDER, not the lead. Do not assume the value you are looking for relates to the sender. The value you must find is always an attribute of the LEAD. You are enriching ONE lead at a time using ONLY the lead's website text provided above (text already collected from the homepage and up to 5 inner pages of the lead's website). You cannot browse. Do not use outside knowledge and do not use LinkedIn.

    OBJECTIVE:
    Produce ONE bare phrase naming the specific service or offering that the lead itself sells. This phrase will be pasted verbatim into the token <<FILL_THIS>> inside fixed outreach sentences, and the surrounding wording will never be edited. Your phrase must read as natural, grammatical, lead-specific English in every sentence below once inserted.

    INSTRUCTIONS:
    The exact sentences your answer will be inserted into (verbatim, do not alter):
    [email body] If I could book your team 15-25 site walkthroughs or scope calls with facility managers, property managers, and plant managers needing <<FILL_THIS>> in the next 30 days, would you be open to a quick chat?
    [follow-up 1] If I focused strictly on owner-direct facility and plant managers actively pricing <<FILL_THIS>>, would a short call make sense this week?

    MARKER MEANING:
    <<FILL_THIS>> is the ONE spot where your answer goes. You output ONLY the bare phrase that belongs there -- never the full sentence, never the marker itself.

    STEP 1 -- CATEGORY CHECK (silent):
    Two clues fix the category: (a) the HEAD NOUN behind this field is 'service' -- the lead's own service or offering; (b) the words touching <<FILL_THIS>> in the sentences above: 'needing <<FILL_THIS>>' and 'actively pricing <<FILL_THIS>>' (both confirm the blank is a specific commercial electrical service or project scope the lead sells and prices).

    STEP 2 -- RESEARCH:
    Read the lead's website text provided above to identify the specific service(s) the lead sells -- look for named service lines, specializations, or offerings, not just a generic industry label. Pick the most specific, lead-particular service description available.

    STEP 3 -- FORM THE CANDIDATE as a bare phrase (no leading article, no trailing punctuation).

    STEP 4 -- GRAMMAR FIT TEST (silent): Replace <<FILL_THIS>> with the candidate in EVERY sentence above and read each full sentence. It must be natural, grammatical English: correct singular/plural agreement, no doubled or missing article, correct fit after 'needing' and after 'pricing', natural casing. The candidate must NOT repeat any fixed word already touching the blank. If it fails in even one sentence, revise until it passes in all.

    STEP 5 -- LOGIC CHECK (silent): Plug the candidate into each sentence and confirm it makes sense, not just reads grammatically. The blank must be a service/offering the lead sells -- not who the lead serves, not an internal metric, not a vague abstraction.

    STEP 6 -- SPECIFICITY TEST (silent): Reject vague marketing abstractions ('growth', 'success', 'solutions', 'results') and anything that would read identically for every lead in the campaign. Pick the concrete, lead-specific service the frame calls for.

    EXAMPLES (BAD -> GOOD):
    1. Lead: a commercial roofing company. BAD: 'roofing' -- fails because it reads like raw material rather than a service scope. GOOD: 'commercial roofing upgrades'.
    2. Lead: a fleet logistics company. BAD: 'growth' -- too generic, a vague marketing abstraction. GOOD: 'fleet maintenance services'.
    3. Lead: an industrial electrical contractor. BAD: 'qualified managers' -- names who the lead serves, not what it sells. GOOD: 'switchgear and panel upgrades'.
    4. Lead: a commercial lighting contractor. BAD: 'electricity' -- vague noun, not a bid scope. GOOD: 'LED lighting retrofits'.

    OUTPUT RULES:
    - The ai_variable_1 must be a bare phrase with NO leading article ('a' / 'an' / 'the') and NO trailing punctuation.
    - Use natural casing: keep acronyms and brand names capitalized (e.g. 'LED', 'HVAC', 'EV', 'PLC'); keep ordinary nouns lowercase.
    - FALLBACK: if the value genuinely cannot be found from the website text provided above, or if no candidate passes both the GRAMMAR FIT TEST and the LOGIC CHECK, output the fallback phrase 'commercial electrical work'.
    - Put the value in the ai_variable_1 field of the single JSON object described above. Do not output a second JSON object."""

QUOTES = {'"', "'", "`", "\u201c", "\u201d", "\u2018", "\u2019"}
BANNED_PATTERNS = [
    re.compile(p, flags)
    for p, flags in [
        (r"\bxyz corp", re.I), (r"\bacme\b", re.I), (r"\b[Cc]lient A\b", 0), (r"\b[Cc]ompany A\b", 0),
        (r"\b[Cc]ompany X\b", 0), (r"\b[Cc]ompany Y\b", 0), (r"\ban unknown client\b", re.I),
        (r"\bblind works\b", re.I), (r"\babc corp", re.I), (r"\babc industry\b", re.I), (r"\b[Cc]lient B\b", 0),
    ]
]
HARD_WEAK = [
    re.compile(r"\b(?:\d+\+?|over \d+|more than \d+|nearly \d+|almost \d+)\s*(?:years?|yrs?|decades?)\b", re.I),
    re.compile(r"\b(?:years?|decades?) of (?:experience|expertise|industry)", re.I),
    re.compile(r"\b(?:in business|in the industry|experience in)\b", re.I),
    re.compile(r"\bfirst in (?:my|your|his|her|their|the) family\b", re.I),
    re.compile(r"\bgraduat|\bdegree\b|\buniversity\b|\bcollege\b", re.I),
    re.compile(r"\blaunched as\b|\bfounded\b|\bfounder[- ]led\b|\bstarted (?:as|in|out)\b|\bstarted\s+\S+(?:\s+\S+)?\s+in\s+(?:19|20)\d\d\b|\bbegan as\b|\bborn\b", re.I),
    re.compile(r"\b(?:google|bing|meta|hubspot|shopify|facebook)\b.{0,25}\b(?:certified|partner)\b", re.I),
]
SOFT_WEAK = [
    re.compile(r"\bsince (?:19|20)\d\d\b", re.I),
    re.compile(r"\bover (?:a|the past|the last) decade\b", re.I),
    re.compile(r"\bcountries\b|\bpassport\b|\btravel|\bvisited\b|\blived in\b", re.I),
]
OFFER_WEAK = [
    re.compile(r"\byou (?:offer|provide|specializ\w*|specialis\w*|deliver)\b", re.I),
    re.compile(r"\d\s*%\s*(?:less|more|cheaper)\b", re.I),
]
AWARD_WORDS = re.compile(r"\b(?:winner|won|award|awards|awarded|award-winning|honou?r|recogni[sz]ed)\b", re.I)
CS_FLUFF = [
    re.compile(p, re.I)
    for p in [
        r"\bstreamlin\w* (?:their )?online presence\b", r"\bbetter functionality\b",
        r"\bhigh-performing (?:digital )?platform\b", r"\bprofessional website\b",
        r"\bnew (?:user-focused )?(?:website|site)\b", r"\bminimalistic logo\b",
        r"\bpackaging design\b", r"\boutperform competitors\b", r"\bmassive jump in\b",
        r"\bgain(?:ing)? (?:new|more) clients\b", r"\bincreased? website traffic\b",
        r"\btracked events\b", r"\bthe solo lawyer\b",
    ]
]
CS_NON_COMMERCIAL = re.compile(r"\b(?:cub scout|boy scout|girl scout|motorhome|wedding|bar mitzvah|childcare|daycare|pta\b|church youth)\b", re.I)
SUFFIX = {"inc", "llc", "co", "company", "corp", "corporation", "ltd", "limited", "the", "and", "of"}


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def strip_quotes(s: str) -> str:
    s = str(s or "").strip()
    changed = True
    while changed and len(s) >= 2:
        changed = False
        if s[0] in QUOTES and s[-1] in QUOTES:
            s = s[1:-1].strip()
            changed = True
    return s


def clean(s: object) -> str:
    return strip_quotes(re.sub(r"\s+", " ", str(s or "")).strip())


def is_emptyish(s: object) -> bool:
    t = re.sub(r"[\s.!?]+$", "", str(s or "").lower()).strip()
    return t in ("", "empty box", "nothing", "n/a", "null") or "empty box" in t


def is_banned(s: str) -> bool:
    return any(rx.search(s) for rx in BANNED_PATTERNS)


def num_tokens(t: str) -> list[str]:
    norm = str(t or "").lower().replace("\u00d7", "x")
    norm = re.sub(r"(\d),(?=\d)", r"\1", norm)
    norm = re.sub(r"(\d),(?=\d)", r"\1", norm)
    norm = re.sub(r"(\d)\s*(?:million|mil)\b", r"\1m", norm)
    norm = re.sub(r"(\d)\s*(?:thousand)\b", r"\1k", norm)
    norm = re.sub(r"(\d)\s*(?:billion)\b", r"\1b", norm)
    norm = re.sub(r"(\d)\s+(%|x\b)", r"\1\2", norm)
    norm = norm.replace("$", "")
    return re.findall(r"\d+(?:\.\d+)?(?:%|x|k|m|b)?(?![a-z0-9])", norm)


def alnum(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", str(s or "").lower())


def strip_md_links(s: str) -> str:
    return re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", str(s or ""))


def name_words(n: str) -> list[str]:
    s = str(n or "").lower().replace("\u2018", "'").replace("\u2019", "'")
    s = re.sub(r"'s\b", "", s)
    s = re.sub(r"s'(?=\s|$)", "s", s)
    s = re.sub(r"[^a-z0-9 ]+", " ", s)
    return [w for w in s.split() if w and w not in SUFFIX]


def words_in(text: str) -> set[str]:
    s = str(text or "").lower().replace("\u2018", "'").replace("\u2019", "'")
    s = re.sub(r"'s\b", "", s)
    s = re.sub(r"[^a-z0-9 ]+", " ", s)
    return {w for w in s.split() if w}


def same_client(a: str, b: str) -> bool:
    wa = [w for w in name_words(a) if len(w) >= 3]
    wb = [w for w in name_words(b) if len(w) >= 3]
    return bool(wa and wb and wa[0] == wb[0])


def is_generic_achievement(s: str) -> bool:
    body = re.sub(r", impressive\.$", "", re.sub(r"^I saw you", "", s))
    if re.search(r"\bfree\b", body, re.I):
        return True
    if re.search(r"\d", body) or re.search(r"(^|[\s(])[A-Z][A-Za-z]+", body):
        return False
    return bool(re.search(r"\b(offer|offers|offering|offered|provide|provides|providing|specializ\w*|specialis\w*|services?|solutions?|help|helps|helping|focus\w*)\b", body, re.I))


def is_weak_achievement(s: str) -> bool:
    body = re.sub(r", impressive\.$", "", re.sub(r"^I saw you", "", s))
    if any(rx.search(s) for rx in OFFER_WEAK):
        return True
    if any(rx.search(body) for rx in HARD_WEAK):
        return True
    has_award = bool(AWARD_WORDS.search(body))
    t_named = re.sub(r"\b(?:across|throughout|around|based in)\s+[A-Z][A-Za-z.\-']*(?:\s+[A-Z][A-Za-z.\-']*)*", " ", body)
    named = bool(re.search(r"(?:^|[\s(])[A-Z][A-Za-z0-9&.\-']*", t_named))
    t_scale = re.sub(r"\bsince (?:19|20)\d\d\b", " ", body, flags=re.I)
    scale = bool(re.search(r"(?:^|[\s(\$])\d[\d,.]*\+?[MKBmkb]?\s+[A-Za-z]", t_scale))
    if any(rx.search(body) and not (named or scale) for rx in SOFT_WEAK):
        return True
    if has_award and not named:
        return True
    return False


def weak_case_study_reason(line: str, client: str, require_metric: bool = True) -> str:
    body = re.sub(r",?\s*impressive\.?$", "", re.sub(r"^I saw you\s+", "", line, flags=re.I), flags=re.I)
    if CS_NON_COMMERCIAL.search(line):
        return "non-commercial or personal client/project"
    for rx in CS_FLUFF:
        if rx.search(body):
            return "vague case study fluff without concrete result"
    if not require_metric:
        return ""
    metric_text = body
    if client:
        metric_text = re.sub(re.escape(client), " ", metric_text, flags=re.I)
    metric_text = re.sub(r"\b(?:19|20)\d\d\b", " ", metric_text)
    if not re.search(r"\d", metric_text):
        return "case study lacks a concrete quantified metric"
    if re.search(r"\b(?:revenue|sales)\b", metric_text, re.I):
        dm = re.search(r"\$\s*(\d[\d,]*(?:\.\d+)?)(?!\s*[kmbKMB])", metric_text)
        if dm:
            val = float(dm.group(1).replace(",", ""))
            if val < 10000:
                return f"case study revenue figure too small (${dm.group(1)})"
    return ""


def weak_variable1_reason(cand: str, electrical: bool = False) -> str:
    if not cand or is_emptyish(cand):
        return "empty"
    if is_banned(cand):
        return "banned placeholder"
    if cand.lower() in ("services", "growth", "success", "results", "solutions", "solution"):
        return "bare generic filler"
    if "," in cand:
        return "contains comma list"
    if "<<" in cand:
        return "contains template marker"
    max_words = 6 if electrical else 5
    if len(cand.split()) > max_words:
        return f"too long (> {max_words} words)"
    if not electrical and re.search(r"\b(?:solutions?|systems?|operating system|action plans?|customer acquisition)\b", cand, re.I):
        return "vague filler noun"
    return ""


def weak_icp_reason(cand: str) -> str:
    if not cand or is_emptyish(cand):
        return "empty"
    if is_banned(cand):
        return "banned placeholder"
    if "," in cand:
        return "contains comma list"
    if "<<" in cand:
        return "contains template marker"
    if len(cand.split()) > 5:
        return "too long (> 5 words)"
    return ""


def score_candidate(o: dict, site_text: str, electrical: bool = False) -> dict:
    site_nums = set(num_tokens(site_text))
    site_alnum = alnum(strip_md_links(site_text))
    site_words = words_in(site_text)

    def evidence_in_site(ev: str) -> bool:
        if not ev:
            return False
        segs = [seg for seg in re.split(r"\s*(?:\.\.\.|\u2026)\s*", strip_md_links(ev)) if len(alnum(seg)) >= 8]
        return bool(segs) and all(alnum(seg) in site_alnum for seg in segs)

    def name_in_site(n: str) -> bool:
        w = [x for x in name_words(n) if len(x) >= 3]
        return bool(w) and w[0] in site_words

    def name_in_line(n: str, ln: str) -> bool:
        w = [x for x in name_words(n) if len(x) >= 3]
        return bool(w) and w[0] in words_in(ln)

    icp_cand = re.sub(r"[\s.,;:!?]+$", "", re.sub(r"^(?:a|an|the)\s+", "", clean(o.get("target_icp") if isinstance(o.get("target_icp"), str) else ""), flags=re.I)).strip()
    icp_why = "" if electrical else weak_icp_reason(icp_cand)

    v1_cand = re.sub(r"[\s.,;:!?]+$", "", re.sub(r"^(?:a|an|the)\s+", "", clean(o.get("ai_variable_1") if isinstance(o.get("ai_variable_1"), str) else ""), flags=re.I)).strip()
    v1_why = weak_variable1_reason(v1_cand, electrical=electrical)

    typ = str(o.get("type") or "none")
    x = clean(o.get("x"))
    client = clean(o.get("client_name"))
    kind = str(o.get("client_kind") or "").lower()
    ev = clean(o.get("evidence"))
    why = ""
    line = ""

    if typ == "none" or not x or is_emptyish(x):
        why = "model said none"
    elif typ not in ("case_study", "achievement"):
        why = "bad type"
    else:
        core_x = re.sub(r",?\s*impressive\.?$", "", re.sub(r"^I saw you\s+", "", x, flags=re.I), flags=re.I)
        line = f"I saw you {core_x}, impressive."
        if not ev or not evidence_in_site(ev):
            why = "evidence quote not in site text"
        elif is_banned(line):
            why = "placeholder client"
        elif not all(tok in site_nums for tok in num_tokens(line)):
            why = "number not in site text"
        elif typ == "case_study":
            if not client or is_banned(client):
                why = "no client name"
            elif kind == "person":
                why = "client is a person"
            elif not name_in_site(client):
                why = "client name not in site text"
            elif not name_in_line(client, line):
                why = "client name not in line"
            elif len(line) > 110:
                why = "too long (case study > 110)"
            else:
                cs_w = weak_case_study_reason(line, client, require_metric=not electrical)
                if cs_w:
                    why = cs_w
        else:
            if len(line) > 120:
                why = "too long (achievement > 120)"
            elif is_generic_achievement(line):
                why = "generic achievement"
            elif is_weak_achievement(line):
                why = "weak achievement"

    return {
        "type": typ, "x": x, "client": client, "ev": ev, "line": line, "why": why,
        "icpCand": icp_cand, "icpWhy": icp_why, "v1Cand": v1_cand, "v1Why": v1_why,
    }


def usage_cost(body: dict | None) -> tuple[int, int, float]:
    u = (body or {}).get("usage") if isinstance(body, dict) else None
    if not isinstance(u, dict):
        return 0, 0, 0.0
    in_tok = int(u.get("prompt_tokens") or 0)
    out_tok = int(u.get("completion_tokens") or 0)
    hit = int(u.get("prompt_cache_hit_tokens") or 0)
    miss_raw = u.get("prompt_cache_miss_tokens")
    miss = int(miss_raw) if isinstance(miss_raw, (int, float)) else (in_tok - hit)
    cost = round((miss * P_IN + hit * P_HIT + out_tok * P_OUT) / 1_000_000.0, 8)
    return in_tok, out_tok, cost


def parse_completion_json(code: int | None, body: dict | None) -> tuple[dict | None, str | None, str]:
    if code is None:
        return None, None, "no response"
    if code != 200 or not isinstance(body, dict):
        err_msg = ((body or {}).get("error") or {}).get("message") if isinstance(body, dict) else ""
        return None, None, f"HTTP {code}" + (f": {str(err_msg)[:120]}" if err_msg else "")
    choices = body.get("choices")
    ch = choices[0] if isinstance(choices, list) and choices else None
    txt = ((ch or {}).get("message") or {}).get("content") if isinstance(ch, dict) else None
    if not isinstance(txt, str):
        return None, None, "no content in reply"
    if ch.get("finish_reason") == "length":
        return None, None, "reply cut off at max_tokens"
    cleaned = re.sub(r"\s*```$", "", re.sub(r"^```(?:json)?\s*", "", txt.strip(), flags=re.I)).strip()
    try:
        obj = json.loads(cleaned)
    except Exception:
        return None, None, "reply is not JSON"
    if not isinstance(obj, dict):
        return None, None, "reply is not JSON object"
    return obj, cleaned, ""


async def _post_deepseek(
    client: httpx.AsyncClient,
    headers: dict[str, str],
    payload: dict,
    sem: asyncio.Semaphore,
    retry_delay_s: float = 1.5,
) -> tuple[int | None, dict | None, str | None]:
    last_code: int | None = None
    last_body: dict | None = None
    last_exc: str | None = None
    async with sem:
        for attempt in range(2):
            try:
                resp = await client.post(DEEPSEEK_URL, headers=headers, json=payload)
                last_code = resp.status_code
                last_exc = None
                if resp.content:
                    try:
                        parsed = resp.json()
                        last_body = parsed if isinstance(parsed, dict) else {"raw": str(parsed)[:300]}
                    except Exception:
                        last_body = {"error": {"message": resp.text[:300]}}
                else:
                    last_body = None
                if last_code not in (429, 500, 502, 503, 504) or attempt == 1:
                    break
            except Exception as e:
                last_code = None
                last_body = None
                last_exc = repr(e)
                if attempt == 1:
                    break
            await asyncio.sleep(retry_delay_s)
    return last_code, last_body, last_exc


async def personalize_one_company(
    item: dict,
    client: httpx.AsyncClient,
    deepseek_api_key: str,
    profile: str,
    sem: asyncio.Semaphore,
    retry_delay_s: float = 1.5,
) -> dict:
    started = now_iso()
    cid = item["company_id"]
    domain = str(item.get("domain") or "").strip()
    company = str(item.get("company") or domain).strip()
    site_text = str(item.get("site_text") or "")
    electrical = profile == "personalize_one_call_electrical"
    instructions = INSTRUCTIONS_ELECTRICAL if electrical else INSTRUCTIONS_AGENCY
    fallback_v1 = "commercial electrical work" if electrical else "services"

    def err_row(msg: str, in_t: int = 0, out_t: int = 0, cost: float = 0.0) -> dict:
        return {
            "company_id": cid,
            "pers_status": "ERROR",
            "personalization": None,
            "personalization_source": None,
            "case_study_line": None,
            "achievement_line": None,
            "target_icp": None,
            "variable_1": None,
            "research_json": None,
            "pers_input_tokens": in_t,
            "pers_output_tokens": out_t,
            "pers_cost_usd": cost,
            "pers_error": msg[:2000],
            "started_at": started,
            "finished_at": now_iso(),
        }

    if not site_text.strip():
        return err_row("site_text is empty, no call was made")

    user_msg_1 = f"Company = {company}\nWebsite: {domain}\n\nWEBSITE TEXT:\n{site_text}\n\n=====\n{instructions}"
    headers = {"Authorization": f"Bearer {deepseek_api_key}", "Content-Type": "application/json"}

    code1, body1, exc1 = await _post_deepseek(
        client,
        headers,
        {
            "model": DEEPSEEK_MODEL,
            "temperature": 0.2,
            "max_tokens": 500,
            "thinking": {"type": "disabled"},
            "response_format": {"type": "json_object"},
            "messages": [{"role": "user", "content": user_msg_1}],
        },
        sem,
        retry_delay_s=retry_delay_s,
    )
    if exc1 is not None:
        return err_row(f"call exception: {exc1}")

    in1, out1, cost1 = usage_cost(body1)
    o1, raw1, parse_err1 = parse_completion_json(code1, body1)
    if o1 is None:
        return err_row(f"call: {parse_err1}", in1, out1, cost1)

    sc1 = score_candidate(o1, site_text, electrical=electrical)
    p1_pers = sc1["line"] if sc1["why"] == "" else GENERIC_OPENER
    p1_src = sc1["type"] if sc1["why"] == "" else "generic"
    p1_cs = sc1["line"] if (sc1["why"] == "" and sc1["type"] == "case_study") else ""
    p1_ach = sc1["line"] if (sc1["why"] == "" and sc1["type"] == "achievement") else ""
    p1_icp = None if electrical else (sc1["icpCand"] if sc1["icpWhy"] == "" else "businesses")
    p1_v1 = sc1["v1Cand"] if sc1["v1Why"] == "" else fallback_v1

    if electrical:
        err_note = f"line check: {sc1['why']}" if (sc1["why"] and sc1["why"] != "model said none") else ""
        return {
            "company_id": cid,
            "pers_status": "OK",
            "personalization": p1_pers,
            "personalization_source": p1_src,
            "case_study_line": p1_cs or None,
            "achievement_line": p1_ach or None,
            "target_icp": None,
            "variable_1": p1_v1,
            "research_json": json.dumps(o1, ensure_ascii=False),
            "pers_input_tokens": in1,
            "pers_output_tokens": out1,
            "pers_cost_usd": cost1,
            "pers_error": err_note or None,
            "started_at": started,
            "finished_at": now_iso(),
        }

    reasons = []
    if sc1["why"] and sc1["why"] != "model said none":
        reasons.append("opener: " + sc1["why"])
    if sc1["icpWhy"]:
        reasons.append("target_icp: " + sc1["icpWhy"] + (f' ("{sc1["icpCand"]}")' if sc1["icpCand"] else ""))
    if sc1["v1Why"]:
        reasons.append("ai_variable_1: " + sc1["v1Why"] + (f' ("{sc1["v1Cand"]}")' if sc1["v1Cand"] else ""))

    if not reasons:
        return {
            "company_id": cid,
            "pers_status": "OK",
            "personalization": p1_pers,
            "personalization_source": p1_src,
            "case_study_line": p1_cs or None,
            "achievement_line": p1_ach or None,
            "target_icp": p1_icp,
            "variable_1": p1_v1,
            "research_json": json.dumps(o1, ensure_ascii=False),
            "pers_input_tokens": in1,
            "pers_output_tokens": out1,
            "pers_cost_usd": cost1,
            "pers_error": None,
            "started_at": started,
            "finished_at": now_iso(),
        }

    reject_reason = "; ".join(reasons)
    retry_prompt = (
        f"Your pass 1 output had issue(s): {reject_reason}. Fix ALL rejected field(s) while keeping any passing field(s) intact "
        "(unless you pick a new opener, in which case re-align target_icp and ai_variable_1 to it). "
        "target_icp MUST be 2-4 words max (plural buyer/company type, no commas). "
        "ai_variable_1 MUST be 2-4 words max (concrete service, no commas, never bare 'services', 'solutions', 'system(s)', "
        "'operating system', 'action plans', or 'customer acquisition'). Return ONLY the same JSON format."
    )
    code2, body2, exc2 = await _post_deepseek(
        client,
        headers,
        {
            "model": DEEPSEEK_MODEL,
            "temperature": 0.2,
            "max_tokens": 500,
            "thinking": {"type": "disabled"},
            "response_format": {"type": "json_object"},
            "messages": [
                {"role": "user", "content": user_msg_1},
                {"role": "assistant", "content": raw1},
                {"role": "user", "content": retry_prompt},
            ],
        },
        sem,
        retry_delay_s=retry_delay_s,
    )
    if exc2 is not None:
        return err_row(f"pass1 rejected: {reject_reason}; retry exception: {exc2}", in1, out1, cost1)

    in2, out2, cost2 = usage_cost(body2)
    tot_in = in1 + in2
    tot_out = out1 + out2
    tot_cost = round(cost1 + cost2, 8)

    o2, _, parse_err2 = parse_completion_json(code2, body2)
    if o2 is None:
        return err_row(f"pass1 rejected: {reject_reason}; retry {parse_err2}", tot_in, tot_out, tot_cost)

    sc2 = score_candidate(o2, site_text, electrical=False)
    if sc2["why"] == "":
        final_pers = sc2["line"]
        final_src = sc2["type"]
        final_cs = sc2["line"] if sc2["type"] == "case_study" else ""
        final_ach = sc2["line"] if sc2["type"] == "achievement" else ""
        allow_carry = (sc2["type"] != "case_study") or same_client(str(o1.get("client_name") or ""), sc2["client"])
        final_icp = sc2["icpCand"] if sc2["icpWhy"] == "" else (p1_icp if allow_carry else "businesses")
        final_v1 = sc2["v1Cand"] if sc2["v1Why"] == "" else (p1_v1 if allow_carry else "services")
        final_research = json.dumps(o2, ensure_ascii=False)
    elif p1_src == "case_study" and same_client(str(o1.get("client_name") or ""), sc2["client"]):
        final_pers = p1_pers
        final_src = "case_study"
        final_cs = p1_cs
        final_ach = ""
        final_icp = sc2["icpCand"] if sc2["icpWhy"] == "" else p1_icp
        final_v1 = sc2["v1Cand"] if sc2["v1Why"] == "" else p1_v1
        final_research = json.dumps({
            "type": "case_study", "x": o1.get("x") or "", "client_name": o1.get("client_name") or "",
            "client_kind": o1.get("client_kind") or "company", "evidence": o1.get("evidence") or "",
            "target_icp": final_icp, "ai_variable_1": final_v1,
        }, ensure_ascii=False)
    elif p1_src == "achievement":
        final_pers = p1_pers
        final_src = "achievement"
        final_cs = ""
        final_ach = p1_ach
        final_icp = sc2["icpCand"] if sc2["icpWhy"] == "" else p1_icp
        final_v1 = sc2["v1Cand"] if sc2["v1Why"] == "" else p1_v1
        final_research = json.dumps({
            "type": "achievement", "x": o1.get("x") or "", "client_name": "", "client_kind": "",
            "evidence": o1.get("evidence") or "", "target_icp": final_icp, "ai_variable_1": final_v1,
        }, ensure_ascii=False)
    else:
        final_pers = GENERIC_OPENER
        final_src = "generic"
        final_cs = ""
        final_ach = ""
        final_icp = sc2["icpCand"] if sc2["icpWhy"] == "" else "businesses"
        final_v1 = sc2["v1Cand"] if sc2["v1Why"] == "" else "services"
        final_research = json.dumps(o2, ensure_ascii=False)

    return {
        "company_id": cid,
        "pers_status": "OK",
        "personalization": final_pers,
        "personalization_source": final_src,
        "case_study_line": final_cs,
        "achievement_line": final_ach,
        "target_icp": final_icp,
        "variable_1": final_v1,
        "research_json": final_research,
        "pers_input_tokens": tot_in,
        "pers_output_tokens": tot_out,
        "pers_cost_usd": tot_cost,
        "pers_error": f"pass1 rejected: {reject_reason}; retried",
        "started_at": started,
        "finished_at": now_iso(),
    }


async def process_personalize_batch(
    companies: list[dict],
    deepseek_api_key: str,
    profile: str = "personalize_one_call",
    concurrency: int = 16,
    retry_delay_s: float = 1.5,
    transport: httpx.AsyncBaseTransport | None = None,
) -> list[dict]:
    if profile not in ("personalize_one_call", "personalize_one_call_electrical"):
        raise ValueError(f"Unsupported personalization profile: {profile!r}")
    sem = asyncio.Semaphore(max(1, concurrency))
    async with httpx.AsyncClient(timeout=httpx.Timeout(120.0, connect=10.0), transport=transport) as client:
        return list(
            await asyncio.gather(
                *(personalize_one_company(c, client, deepseek_api_key, profile, sem, retry_delay_s=retry_delay_s) for c in companies)
            )
        )


def _csv_val(v: object) -> str:
    if v is None:
        return ""
    if isinstance(v, bool):
        return "true" if v else "false"
    return str(v).replace("\x00", "")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input")
    ap.add_argument("--input-csv")
    ap.add_argument("--out-json")
    ap.add_argument("--out-csv")
    ap.add_argument("--batch-id", default="local")
    ap.add_argument("--list-id", type=int, default=0)
    ap.add_argument("--profile", default="personalize_one_call")
    ap.add_argument("--concurrency", type=int, default=16)
    args = ap.parse_args()

    ds_key = os.environ.get("DEEPSEEK_API_KEY", "").strip()
    if not ds_key:
        raise RuntimeError("Missing DEEPSEEK_API_KEY environment variable")

    if args.input_csv:
        with open(args.input_csv, encoding="utf-8", newline="") as f:
            companies = list(csv.DictReader(f))
    elif args.input:
        with open(args.input, encoding="utf-8") as f:
            companies = json.load(f)
    else:
        raise RuntimeError("Must provide --input or --input-csv")

    results = asyncio.run(
        process_personalize_batch(
            companies=companies,
            deepseek_api_key=ds_key,
            profile=args.profile,
            concurrency=args.concurrency,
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

    ok_c = sum(1 for r in results if r["pers_status"] == "OK")
    er_c = sum(1 for r in results if r["pers_status"] == "ERROR")
    cost = round(sum(float(r["pers_cost_usd"] or 0.0) for r in results), 6)
    print(f"DONE batch_s4_personalize ({args.profile}): n={len(results)} ok={ok_c} err={er_c} cost=${cost}", flush=True)
    print("::" + json.dumps({"outputs": {"processed": len(results), "ok_count": ok_c, "error_count": er_c, "cost_usd": cost}}) + "::", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
