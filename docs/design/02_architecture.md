# 02 · Architecture (High-Level Design)

| | |
|---|---|
| **Project** | Delhi Bus Reliability Lakehouse |
| **Author** | Ravi Singh Raghuvanshi |
| **Status** | v1.2 |
| **Last updated** | 2026-12-28 |
| **Related** | [01 · Problem & Requirements](01_problem_and_requirements.md), [ADR-0008](../adr/0008-trip-matching-strategy.md), [ADR-0009](../adr/0009-bridge-on-aws-lambda.md), [Live-feed discovery notebook](../../notebooks/00_rt_feed_discovery.ipynb) |

## 1. Overview

The system collects three external sources, lands them unchanged as files, and refines them in a
lakehouse through layers of increasing quality until they answer the business questions in document 01.

- **Ingestion runs outside Databricks.** Free Edition cannot call external APIs or read our S3 bucket (C-03),
  so small serverless functions on AWS fetch the sources and write raw files to S3.
- **A scheduled bridge**, also an AWS Lambda function, copies new raw files hourly from S3 into Databricks
  volumes, which hold the permanent raw archive (NFR-04, ADR-0009).
- **Databricks does all processing** with PySpark: raw files → bronze (parsed) → silver (cleaned) →
  gold (business-ready), with the timetable versioned in a separate reference layer.
- **Gold verifies the feed before trusting it:** each bus's reported route is checked against the route's
  shape, and only verified stop arrivals feed the reliability marts (ADR-0008).
- **Outputs** are Delta tables and dashboards for planners, analysts and the pipeline owner, plus
  hourly batch predictions.

```mermaid
flowchart LR
  subgraph SRC["Sources"]
    RT["Delhi GTFS-Realtime API"]
    GT["Delhi static GTFS ZIP"]
    WX["Open-Meteo weather API"]
  end
  subgraph AWS["AWS free tier"]
    LB["Lambda pollers<br/>positions: every 1 min<br/>timetable: daily · weather: hourly"]
    S3[("S3 raw/<br/>14-day transit buffer")]
    BRG["Bridge Lambda<br/>hourly, new files only"]
  end
  subgraph DBX["Databricks Free Edition · catalog: transit"]
    VOL[("Volumes<br/>permanent raw archive")]
    BR["bronze<br/>parsed, 1:1 with raw"]
    REF["ref<br/>timetable versions (SCD2)"]
    SV["silver<br/>cleaned, deduplicated"]
    GD["gold<br/>verified stop arrivals,<br/>headway and reliability marts"]
    MLN["ml<br/>features, model, predictions"]
    OPS["ops<br/>data-quality results, run logs"]
  end
  OUT["Dashboards and SQL<br/>planners · analysts · pipeline owner"]

  RT --> LB
  GT --> LB
  WX --> LB
  LB --> S3 --> BRG --> VOL
  VOL --> BR --> SV --> GD --> MLN
  VOL --> REF --> GD
  GD --> OUT
  MLN --> OUT
  BR -.-> OPS
  SV -.-> OPS
  GD -.-> OPS
  OPS --> OUT
```

## 2. Components

| Component | Responsibility | Technology | Why it exists |
|---|---|---|---|
| Position poller | Fetch the vehicle-positions feed every 60 s with one quick retry within the same minute for connection errors and timeouts, write each snapshot unchanged plus a poll log entry | AWS Lambda (Python) on an EventBridge schedule; prototyped as `ingestion/poll_local.py` | Databricks Free Edition cannot call external APIs (C-03); Lambda requests are always free (C-01). FR-01, FR-02, F12 |
| Timetable and weather fetchers | Check daily for a new GTFS ZIP (by hash); fetch hourly weather | AWS Lambda (Python) | FR-03, FR-04; same reason as above |
| Raw buffer | Hold raw files until they are copied into Databricks | Amazon S3, 14-day lifecycle rule | Lambda needs a landing place; Databricks cannot receive files directly (C-03). NFR-04 |
| Bridge | Every hour, look at the last 26 hours of raw files in S3 and copy, up to 8 at a time, only those missing from the volume or whose size differs | AWS Lambda (Python) on an EventBridge schedule; a small standard-library client for the Databricks Files API | Free Edition cannot read S3 (C-03); runs within the Lambda free tier (C-01) and, unlike GitHub's scheduler, on time (ADR-0009). Copying only new files keeps transfer out of AWS at about 20 GB a month (§3.4) |
| Raw archive | Permanent, immutable copy of every source file | Unity Catalog volumes (`transit.raw.*`) | Enables full recomputation of any date (FR-10, FR-11, NFR-05) |
| Bronze layer | Parse raw files into tables, 1:1 with raw, with source-file and ingestion-time metadata | Auto Loader + PySpark → Delta | Replayable parsing, separate from cleaning (FR-05) |
| Reference layer | Keep every timetable version with its validity dates, including stops and shapes | PySpark + Delta MERGE (SCD Type 2) | Join each service date to the timetable valid then (FR-13); shapes are needed for route verification |
| Silver layer | Deduplicate, type, validate; quarantine invalid rows with a reason | PySpark Structured Streaming (availableNow) → Delta | FR-20 to FR-23 |
| Gold layer | Split vehicle tracks into fragments, verify each fragment's route against its shape, interpolate stop arrivals, match journeys to the timetable where exactly one trip fits; marts for headway regularity, bunching, segment travel times and on-time performance of matched journeys | PySpark + SQL → Delta | FR-24 to FR-35, ADR-0008; answers business questions 1 to 5 |
| ML layer | Build features, train and register the model, score in batch, monitor accuracy | Spark MLlib, MLflow, Unity Catalog model registry | FR-34, M7 |
| Orchestration | Schedule jobs, manage dependencies, retry failures, send alerts | Databricks Lakeflow Jobs | FR-40 to FR-42; quota-friendly schedules (C-04) |
| Observability | Record data-quality results and run logs; pipeline-health dashboard | Delta tables in `transit.ops` + Databricks SQL dashboard | FR-43, FR-44 |
| Source control and CI | Version all code, SQL and docs; changes via pull requests | GitHub | NFR-10 |
| Secrets | Store API keys and tokens outside code | `.env` (local), AWS SSM Parameter Store, Databricks secret scopes | NFR-07 |

## 3. Data flows

### 3.1 Bus position: from API to dashboard (latency budget)

| # | Stage | Component | Time spent | Cumulative (worst case) |
|---|---|---|---|---|
| 1 | Published | Delhi GTFS-Realtime API | – | 0 |
| 2 | Fetched and saved as a raw file | Position poller → S3 `raw/` | ≤ 1 min (polls every 60 s) | ~1 min |
| 3 | Waiting for the bridge | S3 | ≤ 60 min (bridge runs hourly at :07) | ~61 min |
| 4 | Copied into Databricks | Bridge → `transit.raw.landing` volume | < 1 min (a run copying a full hour of files measured 35 s, ADR-0009) | ~62 min |
| 5 | Parsed and cleaned | Hourly job: bronze → silver | ~10–20 min | **~80–90 min (silver, M2)** |
| 6 | Arrivals and reliability marts built | Nightly job → gold | until the nightly run | **≤ ~24 h (gold)** |
| 7 | Displayed | Dashboard reads gold | on refresh | – |

Silver meets the ≤ 90-minute freshness target (M2). Gold meets the planners' daily need (document 01, §2).
Hourly predictions use provisional stop arrivals computed hourly (see §4 and AQ-01).

### 3.2 Static timetable
A daily fetcher downloads the GTFS ZIP and compares its hash with the last version. Only a changed ZIP
is written to S3, copied by the bridge into the `transit.raw.gtfs_static` volume, validated (required
files present, junk entries ignored) and loaded as a new version into the reference layer (SCD Type 2).

### 3.3 Weather
An hourly fetcher stores the Open-Meteo response for Delhi as a raw JSON file. It follows the same path
(S3 → bridge → volume → bronze → silver) and is joined to stop arrivals by hour in gold.

### 3.4 Measured volumes and cost
Volumes measured during live-feed discovery (F13), at the midday rate. Full-day volume is still to be measured.

| Item | Per day | Per month | Over 2 months | Notes |
|---|---|---|---|---|
| Raw position snapshots | ~0.66 GB, 1,440 files | ~20 GB | ~40 GB | Permanent archive in the Databricks volume (OQ-07) |
| S3 transit buffer | | ~9 GB held at any time | | 14 days × 0.66 GB |
| Transfer out of AWS (bridge) | ~0.66 GB | ~20 GB | | Within AWS's 100 GB/month free transfer out, because only new files are copied |
| S3 write requests | 1,440 | ~43,000 | | One per snapshot |
| Bridge Lambda compute | ~210 GB-s | ~6,500 GB-s | | 24 runs of ~35 s at 256 MB; the free tier is 400,000 GB-s a month |
| Position rows, silver | ~5.3 M | ~160 M | ~320 M | After dedup (11.4% repeats removed) |

**Cost:** estimated well under USD 1 a month (S3 storage and write requests), covered by AWS Free plan
credits, so out-of-pocket spend stays at USD 0 (M8). Prices to be verified during the build (AQ-02).

## 4. Schedules and orchestration

All Databricks schedules use the Asia/Kolkata time zone. Each job has max concurrent runs = 1,
so a slow run never overlaps the next. Every task retries up to 3 times before the job fails and alerts (FR-40).

| Job | Runs | Tasks (in order) | Why this schedule |
|---|---|---|---|
| Position poller (AWS) | Every 1 min | Fetch (one retry within the minute) → save raw file → write poll log | FR-01, FR-02 |
| Weather fetcher (AWS) | Hourly at :05 | Fetch Delhi weather → save raw file | FR-04 |
| Timetable fetcher (AWS) | Daily at 05:00 | Download GTFS ZIP → compare hash → save only if changed | FR-03 |
| Bridge (AWS) | Hourly at :07 (EventBridge Scheduler, Asia/Kolkata) | List the last 26 hours of raw files in S3 → copy those missing from the volume, 8 in parallel | C-03; the 26-hour lookback makes the next run the retry, so a failed or missed run costs freshness, never data (ADR-0009) |
| hourly_pipeline (Databricks) | Hourly at :20 | bronze → silver → provisional verified stop arrivals (last 3 h) → score predictions → hourly DQ checks | Fresh current delays for hourly predictions (resolves AQ-01) |
| nightly_pipeline (Databricks) | Daily at 06:30 | refresh timetable version (if new) → final verified stop arrivals and journey matching for the previous service date (replace provisional) → gold marts (headway, bunching, segments, on-time) → compare yesterday's predictions with actuals → daily DQ checks → table maintenance | Runs after the service day has fully ended (see below) |
| weekly_retrain (Databricks) | Sundays at 07:30 | build features → train → evaluate vs champion → register if better | M7; promotes only better models |

**Why the nightly run starts at 06:30, not midnight:** GTFS service days run past midnight, with the
latest stop times at 28:xx (~04:xx next morning). Adding the bridge and hourly processing (~90 min, §3.1),
the previous service day's data is complete only after ~06:00.

## 5. Failure handling

| Failure | Detection | Impact | Recovery |
|---|---|---|---|
| Short network blip during a poll | Poll log records the failed attempt and the retry | None if the retry within the same minute succeeds | Automatic; if both attempts fail, a one-minute gap remains and is visible in M1 |
| Delhi API down or returning errors | Poller logs every attempt; alert when no new raw file for 15 min (FR-42) | **Permanent gap**: a live feed cannot be re-requested later | None possible for the gap; it is visible in M1 and lowers arrival detection for that period |
| Feed returns malformed or empty data | Parse errors flagged in bronze; quarantine-rate alert (M5) | Bad rows excluded from silver | Fix the parser if the format changed, then reprocess from raw |
| Feed reports a wrong route for a bus | Shape verification in gold; shape verification rate (M9) | Fewer verified arrivals for that period | Fragment quarantined with a reason (ADR-0008); recalibrate thresholds if the rate drops for no feed-related reason (OQ-10) |
| Poller (Lambda) fails or misses runs | Gaps in the poll log; feed-completeness drop (M1) | Same as an API gap | Fix and redeploy; gaps during the outage are permanent |
| Bridge fails (Lambda error, expired Databricks token, Databricks API down) | CloudWatch alarms by email: no invocations for 2 h, or errors in 2 consecutive hours | Processing pauses; **no data lost** while files remain in S3 (14 days) | Fix the cause; the next hourly run catches up through its 26-hour lookback. For a longer outage, invoke the function with `{"lookback_hours": N}` (up to 336) |
| Bridge run nears its timeout (large backlog) | `deferred` count in the run summary | Some files wait one more hour | Automatic: the run stops starting copies a minute before its timeout and the next run continues (copying is idempotent) |
| Databricks job fails or quota exhausted | Job retries; failure alert (FR-40) | Silver and gold fall behind | The next run catches up automatically (Auto Loader processes all pending files); nightly work is re-run for its run_date (FR-41) |
| Bad code deployed (logic bug) | DQ checks and sanity checks (e.g. median delay in hours, A-06) | Wrong numbers in silver and gold | Revert the commit, restore tables with Delta time travel if needed, then backfill affected dates from raw |
| New timetable published | Daily hash check | None: a new version is added | SCD2: each service date joins to the version valid on that date |
| Databricks workspace deleted (e.g. long inactivity) | — | **Raw archive lost**: after 14 days the volume is the only copy | Accepted risk; mitigation: monthly export of compressed raw files to personal storage |
| AWS Free plan ends (6 months) | Known date | Ingestion stops | Planned: the project's data collection fits within the window (C-02) |

## 6. Security

### 6.1 Secrets: where each one lives
| Secret | Used by | Stored in | Never in |
|---|---|---|---|
| Delhi API key | Position poller (sent in the `x-api-key` header) | AWS SSM Parameter Store (SecureString); `.env` for local development | Code, Git, logs, URLs |
| Databricks access token | Bridge Lambda | AWS SSM Parameter Store (SecureString); a token used by the bridge only, with a 90-day lifetime and a renewal reminder | Code, Git, Lambda environment variables, logs |
| AWS access for the bridge | Bridge Lambda | No stored keys: the function runs with its IAM execution role (temporary credentials supplied by Lambda) | Anywhere |

### 6.2 Least privilege (NFR-08)
| Identity | Allowed | Nothing else |
|---|---|---|
| Poller's IAM role | Write to `raw/` in the bucket; read its one SSM parameter | No read, no delete |
| Bridge's IAM role | List and read `raw/`; read its one SSM parameter; write its own log group | No write, no delete in S3 |
| Databricks GitHub credential | Selected repositories only | No access to other repositories |
| Developer laptops | One SSH key per machine | Keys never copied between machines |

### 6.3 Data protection
- The S3 bucket is private, with public access blocked and default encryption at rest.
- The data contains vehicle positions and timetables only: no personal data.
- Delhi data stays out of the public repository (licence, NFR-11).
- Revocation plan: if a laptop or token is lost, revoke that machine's SSH key and that token only.

## 7. Alternatives considered

| # | Decision | Chosen | Alternatives considered | Why chosen | ADR |
|---|---|---|---|---|---|
| D1 | Processing engine | PySpark on Databricks for all data processing | pandas, Polars or DuckDB on a laptop | Live data reaches ~320 M silver rows in 2 months (measured, F13); needs incremental processing, atomic Delta writes and scheduled jobs. Single-machine tools would be faster for one day of data but offer none of these | ADR-0001 |
| D2 | Platform tier | Databricks Free Edition + S3 + hourly bridge | Paid Databricks workspace reading S3 directly with Auto Loader | USD 0 budget (C-01). The bridge exists only because Free Edition cannot read S3 (C-03) | ADR-0002 |
| D3 | Where ingestion runs | AWS Lambda on a 1-minute schedule | GitHub Actions cron; always-on VM; Databricks job | Actions schedules run at most every 5 minutes and can be delayed; a VM costs money; Databricks cannot call external APIs (C-03). Lambda is always free at this volume | ADR-0003 |
| D4 | Processing mode | Structured Streaming with the `availableNow` trigger, run on a schedule | Continuously running stream; plain batch jobs | Keeps streaming's guarantees (each file processed exactly once via checkpoints) at batch cost; a continuous stream would exhaust the daily compute quota (C-04) | ADR-0004 |
| D5 | Stop-arrival computation | Provisional hourly (last 3 h) + final nightly recompute | Nightly only; hourly only | Nightly only makes predictions a day stale (AQ-01); hourly only would freeze incomplete data. Provisional + final gives freshness and completeness | ADR-0005 |
| D6 | Model serving | Hourly batch scoring into a Delta table | Real-time model-serving endpoint | Data arrives hourly, so an endpoint adds complexity without fresher answers; Free Edition limits serving endpoints | ADR-0006 |
| D7 | Bridge authentication to AWS | OIDC: short-lived credentials per run | Long-lived AWS access keys stored as GitHub secrets | Nothing long-lived to leak; recommended by AWS and GitHub; free. **Superseded by D9** | ADR-0007 |
| D8 | Trip matching | Verify the feed's route against its shape; headway regularity as the primary metric; on-time performance only for journeys matching exactly one scheduled trip | Trust the feed's trip and route IDs; full GPS map-matching | Discovery showed the feed's IDs cannot identify journeys (F1, F15, F16); full map-matching is too complex and compute-heavy for the zero-cost budget | ADR-0008 |
| D9 | Where the bridge runs | AWS Lambda on an hourly EventBridge schedule, with an IAM execution role | GitHub Actions cron with OIDC (D7); EventBridge triggering the GitHub workflow through GitHub's API; a Databricks job reading S3 | GitHub skipped most scheduled runs; Lambda runs on time, on the same platform as the poller, with no credentials shared between systems; Free Edition cannot read S3 (C-03) | ADR-0009 |

## 8. Open questions

| ID | Question | Why it matters | Status |
|---|---|---|---|
| AQ-01 | Hourly predictions need current delays, but gold stop arrivals are built nightly. How do predictions get fresh delays? | FR-34 cannot be met if current delays are a day old | Resolved: provisional stop arrivals hourly (last 3 h), final recompute nightly replaces them (§4) |
| AQ-02 | Do the measured volumes (§3.4) stay within AWS free transfer and Free plan credits for the whole project? | The USD 0 promise (M8) | Open: verify prices in the AWS pricing calculator and watch the AWS budget alert during the first month |
| AQ-03 | Are GitHub's scheduled runs frequent enough for silver freshness (M2)? On the first night only 2 of about 10 hourly runs happened | M2 (90 min or less) | Resolved: no. The bridge moved to AWS Lambda on EventBridge Scheduler (ADR-0009); the first scheduled run started on time on 2026-12-28 at 15:07 IST |

## Change log

| Version | Date | Changes |
|---|---|---|
| v0.1 | 2026-12-21 | First draft |
| v1.0 | 2026-12-25 | Updated from live-feed discovery (PR #10) and ADR-0008: poller retry within the minute; bridge copies only new files; gold verifies routes and builds headway marts; measured volumes and cost (§3.4); new failure rows; D8; AQ-02 |
| v1.1 | 2026-12-28 | Bridge runs three times an hour with a 26-hour lookback (GitHub skipped most hourly runs on the first night); AQ-03 |
| v1.2 | 2026-12-28 | Bridge moved from GitHub Actions to AWS Lambda on an hourly EventBridge schedule (ADR-0009, supersedes ADR-0007): diagram, components, latency, cost, schedules, failure handling, secrets, least privilege, D9; AQ-03 resolved |
