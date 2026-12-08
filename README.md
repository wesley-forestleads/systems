# Lead enrichment pipeline

This repo holds Forest Leads' lead enrichment pipeline. It takes a raw list of people and companies, and turns it into cold-email-ready leads: a verified work email, a fit check on the company, and a personalized first line. Then it hands them to the sending tool.

The first half of this README describes **how the pipeline works**, in a way that doesn't depend on any one tool. You could rebuild it in Kestra, n8n, Dify, Airflow or plain Python, and swap any scraper, model or email provider. The second half describes **how we built it**: Kestra, Postgres and the providers we chose.

Updated 2026-12-08.

---

## Part 1: How it works (tool-agnostic)

### The big picture

```mermaid
flowchart TD
    IN[("Raw list<br/>people + companies + website domains")] --> ON["Switch the list on<br/>with spend caps"]
    ON --> S1

    subgraph S1["1 · Read the website (once per company)"]
        direction TB
        FB{"Free site builder or<br/>social profile domain?"} -->|yes| FBX["Not a fit · no fetch"]
        FB -->|no| DNS{"Domain resolves?"}
        DNS -->|no| DEAD["Dead · stop"]
        DNS -->|yes| CHEAP["Cheap fetch first<br/>homepage + up to 5 useful inner pages"]
        CHEAP -->|"blocked / too thin"| PAID["Paid scraper fallback"]
        CHEAP -->|ok| TXT["Site text saved"]
        PAID --> TXT
    end

    TXT --> S2
    subgraph S2["2 · Fit check (once per company)"]
        ICP["Small classifier model answers typed questions<br/>gate 1 disqualifiers → gate 2 excluded industries → gate 3 right type"]
    end
    ICP -->|not a fit| STOP1["Stop"]

    ICP -->|fit| S3
    subgraph S3["3 · Email (once per person) · email cap"]
        direction TB
        DD["Drop duplicate people"] --> HAS{"Email already<br/>on the record?"}
        HAS -->|yes| VER["Verify it"]
        HAS -->|no| FIND["Find one<br/>reject an address that belongs to a colleague"] --> VER
        VER --> OK["Keep 'deliverable' only"]
    end

    OK --> S4
    subgraph S4["4 · Personalize (once per company) · personalize cap"]
        PERS["One LLM call on the saved site text<br/>code checks the answer, falls back to a safe generic line"]
    end

    PERS --> S5
    subgraph S5["5 · Finalize (free, rules only)"]
        FIN["READY or STOPPED + reason<br/>one READY person per email address"]
        AUTO["Every stage idle → list switches off"]
    end

    FIN --> REVIEW["Human review"]
    REVIEW -->|"human go"| SEND["6 · Push to the sending tool"]
    SEND --> OUT(["Email campaign"])

    S3 -.->|cap hit| ALERT(["Alerts channel"])
    S4 -.->|cap hit| ALERT
    AUTO -.->|list finished| ALERT
    S1 -.->|any failed run| ALERT
```

### The ideas that matter more than the tools

1. **Flat stages over one database.** Each stage is a small job that asks the database "which rows need me?", does that one step, and writes the result straight back. No stage hands data to the next in memory. That makes everything resumable: kill it at any point, start it again, and it picks up where it stopped.
2. **Run the stages side by side (a "conveyor").** Each stage runs on a timer (every 2 minutes for us) and takes a small batch of whatever the stage before it has finished. A list streams through, instead of waiting for stage 1 to finish all 10,000 companies before stage 2 starts. When every stage finds nothing to do a few times in a row, the list switches itself off.
3. **Cheap filters before expensive steps.** The order is deliberate: free checks (domain, DNS) → free fetch → a fit check that costs about a hundredth of a cent → paid email finding → paid personalization. Every company dropped early saves all the paid work after it.
4. **Company work happens once per company, people work once per person.** Scraping, fit and personalization are per company, and every person at that company shares the result. Email is per person.
5. **An error is not a "no".** Every row ends up OK (done), STOPPED (done, with a reason, e.g. "not a fit" or "no deliverable email") or ERROR (a tool or network failure). Errors are retried automatically, once, after a short wait. They are never counted as a "no", because a "no" loses a lead for good.
6. **Spend caps per list.** The paid stages (email, personalization) add up what the list has spent so far before each batch, and only take as many rows as the remaining cap covers. When a cap is reached, that stage pauses and an alert goes out. The other stages keep going.
7. **Fallback chains, cheapest first.** For scraping: a plain fetch, then a paid scraper only for blocked or thin sites. For email: the email already on the record first, then a finder. Any step can be a chain like this.
8. **Code decides, models answer narrow questions.** The fit check asks a small model typed questions ("how likely is this a software company?") and code applies the thresholds. The personalization model returns structured fields, and code builds the sentence and checks it (the numbers are on the site, the client name is real, the length fits). If a check fails, the lead gets a safe generic line rather than a wrong one.
9. **A human gate before sending.** Nothing goes to the sending tool automatically. The ready leads are reviewed, then pushed on purpose.
10. **Stage outputs stay small.** Big text (website pages) goes to a file or a database column, never through the workflow engine's messages.

### Each stage: what it needs, what it gives back, what you can swap

Each stage is a contract: given this input, return these fields. Anything that meets the contract can replace what we use.

| # | Stage | Input | Output | Rules worth keeping | Swap options |
|---|---|---|---|---|---|
| 1 | **Read the website** | company id, domain | site text (homepage + up to 5 inner pages, about 30k characters max), page list, status, cost | Skip free-builder and social-profile domains (wix, weebly, webflow.io, linkedin.com…) and mark them not a fit. Check DNS before fetching. Pick inner pages by keywords (about, services, work, clients, team), then the sitemap, then a model for leftovers. Under ~1,500 characters counts as too thin. | Any HTTP client for the cheap fetch. Any scraper API for the fallback (Crawl4AI, Firecrawl, ScrapeGraphAI, Spider…). |
| 2 | **Fit check** | site text, company name, domain | fit yes/no, gate, confidence, reason, main service | Three gates in order: disqualifiers (solo, physical products, software, low-ticket, no team), excluded industries, and "clearly the right type". When unsure, the answer is no. Very little text means no verdict. | Any classifier or LLM. Typed probabilities plus code thresholds work better than free-text answers. |
| 3 | **Email** | person (name, company domain, any email already on the record) | verified email or a stop reason, cost | Drop duplicate people first. Verify an existing email before finding a new one. Only "deliverable" passes. Reject a found address that already belongs to a colleague. A bad verdict on an existing email does not fall back to the finder. | Any finder (TryKitt, Findymail, Prospeo…) and any verifier (Bouncer, MillionVerifier…). |
| 4 | **Personalize** | site text, company name | first line, a short "what they do" variable, source | One call, structured output. Code builds "I saw you ___, impressive." and checks it. Use only the provided site text, never browse. Fall back to a generic line rather than guess. | Any LLM. Put the site text first in the prompt so the provider can cache it. |
| 5 | **Finalize** | all stage results | READY / STOPPED + reason per person | READY = deliverable email + first name + personalization. Only one READY person per email address. Not finished yet = no status, never STOPPED. | Plain SQL, any language. |
| 6 | **Push** | READY people | pushed / skipped per person | Manual go only. Batches. Skip suppressed and already-pushed emails. Never create or start the campaign from here. | Any sending tool's API (Instantly, Smartlead…). |

### The data (four tables do the work)

| Table | One row per | Holds |
|---|---|---|
| companies working table | list + company | site text, pages, scrape status/cost; fit result; personalization result; retry counts |
| people working table | list + person | email status/cost/stop reason; final status and reason; push status |
| conveyor settings | list | on/off, spend caps, batch sizes, concurrency per stage, idle counters, stop reason |
| suppression | email | addresses never to push |

The source list (people, companies, domains) is read only. Working tables are separate, so a bad run never damages the source data.

### Running a list (any tool)

1. Load the list (people + company + domain) into the source tables.
2. Switch the list on with an email cap and a personalize cap.
3. Watch progress (counts per stage, spend against caps). Alerts tell you about failures, caps hit and the list finishing.
4. When it switches itself off, review the READY leads.
5. Push them to the sending tool, then watch the first sends and replies.

### What it costs (real numbers)

| | List 75, Creative Agencies (2026-12) | Estimate for the next 10,000 rows |
|---|---|---|
| Rows in | 13,473 people at 10,859 companies | 10,000 people (~8,000 companies) |
| Ready leads out | 4,933 | depends on fit and email find rates |
| Website reading | $20.21 (older all-paid scraper) | ~$0.50 (plain fetch is free for ~97% of sites) |
| Fit check | $1.49 | ~$1 |
| Email find + verify | $51.65 | ~$38–55 |
| Personalization | $21.77 (older 4-call version) | ~$6–8 (one call per company) |
| **Total** | **$95.11 (~$0.019 per ready lead)** | **AI work ~$8–9 + email ~$38–55** |

For comparison, the same AI work in Bitscale cost about $70 per 10,000 rows. The estimate column hasn't been proven on a full list yet.

---

## Part 2: How we built it

### Stack

| Part | What we use |
|---|---|
| Workflow engine | Kestra 2.0 (open source), self-hosted on the laptop `lip5i`, reached over Tailscale |
| Database | Postgres (the leads database). Kestra logs in as a limited role that can only read the source tables and write the working tables. |
| Cheap fetch | Python `requests` + BeautifulSoup inside Kestra (`tools/plain_fetch.py`, a namespace file) |
| Paid scraper | treg's web extract route (prefers Crawl4AI, cost cap ~$0.02 per call) |
| Fit check and link picking | Jev (typed-question model) through treg |
| Email | Apollo email from the source list, TryKitt to find, Bouncer to verify |
| Personalization | DeepSeek (flash model), plain HTTP calls, no thinking mode |
| Review | NocoDB views on the working tables |
| Sending | Instantly API v2 |
| Alerts | Slack incoming webhook through Kestra's Slack plugin |

### Which flow does what

| Stage | Batch flow (`forestleads.leadgen`) | Single-item tool (`forestleads.tools`) | Conveyor timer |
|---|---|---|---|
| 1 Read website | `s1_scrape_fast` | `scrape_site` (paid fallback) | `conveyor_s1` |
| 2 Fit check | `s2_icp_companies` | `check_icp_fit` | `conveyor_s2` |
| 3 Email | `s3_email_people` | `find_verify_email` | `conveyor_s3` |
| 4 Personalize | `s4_personalize_companies` | `personalize_one_call` | `conveyor_s4` |
| 5 Finalize | `s5_finalize_people` | (SQL only) | `conveyor_s5` (also switches finished lists off) |
| 6 Push | `s6_push_instantly` (manual, `dry_run` on by default) | | none, by design |

Control and reporting: `conveyor_control` (switch a list on/off, set caps), `conveyor_status` (progress and spend as JSON), `cost_report`.
Alerts (`system` namespace): `slack_alert_failed` (any failed run in `forestleads.*`, at most one message per flow per 30 minutes) and `slack_conveyor_watch` (cap hit, list finished; checks every 5 minutes).

Built but not in use: `s1_scrape_fit` (homepage-first fit check that skips inner pages on a confident "no". It lost no fits in testing but wasn't faster), `s1_scrape_companies` / `s1_run_all` (older all-paid scraper), `pipeline` (old manual runner), `personalize_company` (older 4-call personalization), `find_official_url` (finds a company's site when the list has no domain). Anything in `flows/sandbox/` is a test.

### Repo layout

| Folder | What |
|---|---|
| `flows/leadgen/`, `flows/tools/`, `flows/sandbox/` | Snapshots of every Kestra flow in `forestleads.*`, written by the Kestra flow `system.git_push_flows`. That push mirrors this folder, so a file added here by hand gets deleted. |
| `system-flows/` | Flows in Kestra's `system` namespace (alerts, Git sync). Uploaded by hand, outside `flows/` so the mirror leaves them alone. |
| `sql/` | Database changes in order (001–009). Most files note how to roll them back. |
| `docs/` | Setup notes for a rebuild (`leadgen-setup.md`). |

### Running a list on our setup

1. Load the list into the leads database (`list_members`, `contacts`, `companies`).
2. Run `conveyor_control` with `list_id`, `action = on`, `email_cap_usd`, `personalize_cap_usd`.
3. Check progress with `conveyor_status` (or wait for Slack).
4. When Slack says the list finished, review the READY leads in NocoDB.
5. Run `s6_push_instantly` with `dry_run = true`, check the counts and that the campaign is set up, then run it again with `dry_run = false`.

### Secrets

Kestra open source reads secrets from environment variables (`SECRET_<NAME>`, base64), and a new one needs a Kestra restart. We load them with a small PowerShell script that asks for each value and restarts Kestra. Keys are never put in flows, chat or this repo.
In use: `LEADSDB_USER`, `LEADSDB_PASSWORD`, `TREG_TOKEN`, `TRYKITT_API_KEY`, `BOUNCER_API_KEY`, `DEEPSEEK_API_KEY`, `INSTANTLY_API_KEY`, `SLACK_WEBHOOK_URL`, `GITHUB_TOKEN`, `KESTRA_API_USER`, `KESTRA_API_PASSWORD`.

### Gotchas we hit (Kestra 2.0)

- `ForEach` is gone in Kestra 2.0. Use `Loop` (with `item.value`), and set `concurrencyLimit` or every item runs at once.
- Flow outputs travel as messages with a ~1 MB limit. Keep page text in files or the database, not in outputs.
- Kestra has no "skip if already running" for schedules. `concurrency: CANCEL` with limit 1 is the closest: an overlapping tick is cancelled.
- `kestractl flows deploy` won't replace an existing flow without `--override`.
- Each Slack incoming webhook posts to exactly one channel.

### Changing a tool

To swap a provider, change the single-item tool flow in `forestleads.tools` and keep its inputs and outputs the same. The batch flows and conveyor never need to know. Test the tool on a handful of rows first. The batch flows have `test_mode` or `dry_run` inputs that write to test tables or only count.
