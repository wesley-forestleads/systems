# Lead enrichment conveyor (Kestra)

Updated 2026-12-08. One list runs through five stages at the same time: each stage has its own timer (every 2 minutes) and picks up whatever the stage before it finished. Errors are re-queued once after 10 minutes. Only the push to Instantly is manual.

```mermaid
flowchart TD
    %% ---------- Control ----------
    WES([Wes]) -->|"list on + spend caps"| CTRL["conveyor_control"]
    CTRL --> CONV[("enrich_conveyor<br/>enabled · caps · idle counts · stop_reason")]
    WES -.->|"check progress"| STATUS["conveyor_status"]
    STATUS -.-> CONV

    %% ---------- Timers ----------
    CONV --> T["5 timers, every 2 min<br/>conveyor_s1 … conveyor_s5<br/>(one tick at a time per stage)"]

    %% ---------- Stage 1 ----------
    T --> S1
    subgraph S1["Stage 1 · s1_scrape_fast"]
        direction TB
        P1["pick next companies"] --> FB{"free site builder<br/>(weebly, wix …)?"}
        FB -->|yes| FBX["skip fetch<br/>fit = NO (G1)"]
        FB -->|no| DNS{"DNS alive?"}
        DNS -->|no| DEAD["DEAD · stopped"]
        DNS -->|yes| PF["plain fetch, free<br/>homepage + up to 5 inner pages"]
        PF -->|"blocked / thin"| TREG["treg scrape_site<br/>Crawl4AI ~$0.002"]
        PF -->|ok| TXT["site text saved"]
        TREG --> TXT
    end

    %% ---------- Stage 2 ----------
    TXT --> S2
    subgraph S2["Stage 2 · s2_icp_companies"]
        ICP["check_icp_fit<br/>1 Jev call ~$0.0001<br/>G1 disqualifiers → G2 excluded → G3 agency type"]
    end
    ICP -->|no fit| OUT1["stopped"]

    %% ---------- Stage 3 ----------
    ICP -->|fit| S3
    subgraph S3["Stage 3 · s3_email_people · email cap"]
        direction TB
        DD["dedupe people"] --> AP{"Apollo email?"}
        AP -->|yes| BV["Bouncer verify<br/>$0.008"]
        AP -->|no| TK["TryKitt find $0.005<br/>+ colleague-email guard"] --> BV
        BV --> EOK["deliverable only"]
    end

    %% ---------- Stage 4 ----------
    EOK --> S4
    subgraph S4["Stage 4 · s4_personalize_companies · personalize cap"]
        PERS["personalize_one_call<br/>1 DeepSeek call per company ~$0.002"]
    end

    %% ---------- Stage 5 ----------
    PERS --> S5
    subgraph S5["Stage 5 · s5_finalize_people"]
        FIN["one READY per email<br/>suppression checked"]
        OFF["all stages idle → list switched off<br/>stop_reason = done"]
    end

    %% ---------- Out ----------
    FIN --> DB[("enrich_people · READY")]
    DB --> NOCO["NocoDB views<br/>review"]
    DB -->|"manual, Wes's go"| S6["s6_push_instantly<br/>batches of 1,000"]
    S6 --> INST(["Instantly campaign"])

    %% ---------- Alerts ----------
    S3 -.->|"cap hit"| CONV
    S4 -.->|"cap hit"| CONV
    OFF -.-> CONV
    CONV -.->|"every 5 min"| WATCH["slack_conveyor_watch"]
    T -.->|"any FAILED run"| FAIL["slack_alert_failed<br/>max 1 per flow / 30 min"]
    WATCH --> SLACK(["Slack alerts channel"])
    FAIL --> SLACK
```

Notes
- Flow sources: `flows/leadgen/`, `flows/tools/`, `system-flows/` in this repo. SQL: `sql/`.
- `s1_scrape_fit` (homepage-first fit check) is deployed but unused: it lost no fits in testing but was not faster.
- `pipeline` is the old manual runner (s1 to s5 with pauses).
