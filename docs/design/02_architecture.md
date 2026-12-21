# 02 · Architecture (High-Level Design)

| | |
|---|---|
| **Project** | Delhi Bus Reliability Lakehouse |
| **Author** | Ravi Singh Raghuvanshi |
| **Status** | Draft v0.1 |
| **Last updated** | 2026-12-21 |
| **Related** | [01 · Problem & Requirements](01_problem_and_requirements.md) |

## 1. Overview

The system collects three external sources, lands them unchanged as files, and refines them in a
lakehouse through layers of increasing quality until they answer the business questions in document 01.

- **Ingestion runs outside Databricks.** Free Edition cannot call external APIs or read our S3 bucket (C-03),
  so small serverless functions on AWS fetch the sources and write raw files to S3.
- **A scheduled bridge** copies new raw files hourly from S3 into Databricks volumes, which hold the
  permanent raw archive (NFR-04).
- **Databricks does all processing** with PySpark: raw files → bronze (parsed) → silver (cleaned) →
  gold (business-ready), with the timetable versioned in a separate reference layer.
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
  end
  GH["GitHub Actions bridge<br/>hourly copy"]
  subgraph DBX["Databricks Free Edition · catalog: transit"]
    VOL[("Volumes<br/>permanent raw archive")]
    BR["bronze<br/>parsed, 1:1 with raw"]
    REF["ref<br/>timetable versions (SCD2)"]
    SV["silver<br/>cleaned, deduplicated"]
    GD["gold<br/>stop arrivals, reliability marts"]
    MLN["ml<br/>features, model, predictions"]
    OPS["ops<br/>data-quality results, run logs"]
  end
  OUT["Dashboards and SQL<br/>planners · analysts · pipeline owner"]

  RT --> LB
  GT --> LB
  WX --> LB
  LB --> S3 --> GH --> VOL
  VOL --> BR --> SV --> GD --> MLN
  VOL --> REF --> GD
  GD --> OUT
  MLN --> OUT
  BR -.-> OPS
  SV -.-> OPS
  OPS --> OUT
```

## 2. Components

| Component | Responsibility | Technology | Why it exists |
|---|---|---|---|
| Position poller | Fetch the vehicle-positions feed every 60 s, retry failures, write each snapshot unchanged plus a poll log entry | AWS Lambda (Python) on an EventBridge schedule | Databricks Free Edition cannot call external APIs (C-03); Lambda requests are always free (C-01). FR-01, FR-02 |
| Timetable and weather fetchers | Check daily for a new GTFS ZIP (by hash); fetch hourly weather | AWS Lambda (Python) | FR-03, FR-04; same reason as above |
| Raw buffer | Hold raw files until they are copied into Databricks | Amazon S3, 14-day lifecycle rule | Lambda needs a landing place; Databricks cannot receive files directly (C-03). NFR-04 |
| Bridge | Copy new raw files hourly from S3 into Databricks volumes, re-copying the last 3 hours to catch late files | GitHub Actions + Databricks CLI | Free Edition cannot read S3 (C-03); free on a public repo (C-01) |
| Raw archive | Permanent, immutable copy of every source file | Unity Catalog volumes (`transit.raw.*`) | Enables full recomputation of any date (FR-10, FR-11, NFR-05) |
| Bronze layer | Parse raw files into tables, 1:1 with raw, with source-file and ingestion-time metadata | Auto Loader + PySpark → Delta | Replayable parsing, separate from cleaning (FR-05) |
| Reference layer | Keep every timetable version with its validity dates | PySpark + Delta MERGE (SCD Type 2) | Join each service date to the timetable valid then (FR-13) |
| Silver layer | Deduplicate, type, validate; quarantine invalid rows with a reason | PySpark Structured Streaming (availableNow) → Delta | FR-20 to FR-23 |
| Gold layer | Stop arrivals and delays; reliability marts (on-time %, bunching, segment delay) | PySpark + SQL → Delta | FR-24 to FR-33; answers business questions 1–5 |
| ML layer | Build features, train and register the model, score in batch, monitor accuracy | Spark MLlib, MLflow, Unity Catalog model registry | FR-34, M7 |
| Orchestration | Schedule jobs, manage dependencies, retry failures, send alerts | Databricks Lakeflow Jobs | FR-40 to FR-42; quota-friendly schedules (C-04) |
| Observability | Record data-quality results and run logs; pipeline-health dashboard | Delta tables in `transit.ops` + Databricks SQL dashboard | FR-43, FR-44 |
| Source control and CI | Version all code, SQL and docs; changes via pull requests | GitHub | NFR-10 |
| Secrets | Store API keys and tokens outside code | `.env` (local), AWS SSM Parameter Store, GitHub secrets, Databricks secret scopes | NFR-07 |

## 3. Data flows

### 3.1 Bus position: from API to dashboard (latency budget)

| # | Stage | Component | Time spent | Cumulative (worst case) |
|---|---|---|---|---|
| 1 | Published | Delhi GTFS-Realtime API | – | 0 |
| 2 | Fetched and saved as a raw file | Position poller → S3 `raw/` | ≤ 1 min (polls every 60 s) | ~1 min |
| 3 | Waiting for the bridge | S3 | ≤ 60 min (bridge runs hourly) | ~61 min |
| 4 | Copied into Databricks | Bridge → `transit.raw.landing` volume | ~1–2 min | ~63 min |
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

## 4. Schedules and orchestration

All Databricks schedules use the Asia/Kolkata time zone. Each job has max concurrent runs = 1,
so a slow run never overlaps the next. Every task retries up to 3 times before the job fails and alerts (FR-40).

| Job | Runs | Tasks (in order) | Why this schedule |
|---|---|---|---|
| Position poller (AWS) | Every 1 min | Fetch → save raw file → write poll log | FR-01 |
| Weather fetcher (AWS) | Hourly at :05 | Fetch Delhi weather → save raw file | FR-04 |
| Timetable fetcher (AWS) | Daily at 05:00 | Download GTFS ZIP → compare hash → save only if changed | FR-03 |
| Bridge (GitHub Actions) | Hourly at :07 | Copy the last 3 hours of raw files from S3 to volumes | C-03; re-copying 3 hours catches late files |
| hourly_pipeline (Databricks) | Hourly at :20 | bronze → silver → provisional stop arrivals (last 3 h) → score predictions → hourly DQ checks | Fresh current delays for hourly predictions (resolves AQ-01) |
| nightly_pipeline (Databricks) | Daily at 06:30 | refresh timetable version (if new) → final stop arrivals for the previous service date (replace provisional) → gold marts → compare yesterday's predictions with actuals → daily DQ checks → table maintenance | Runs after the service day has fully ended (see below) |
| weekly_retrain (Databricks) | Sundays at 07:30 | build features → train → evaluate vs champion → register if better | M7; promotes only better models |

**Why the nightly run starts at 06:30, not midnight:** GTFS service days run past midnight, with the
latest stop times at 28:xx (~04:xx next morning). Adding the bridge and hourly processing (~90 min, §3.1),
the previous service day's data is complete only after ~06:00.

## 5. Failure handling

| Failure | Detection | Impact | Recovery |
|---|---|---|---|
| Delhi API down or returning errors | Poller retries and logs every attempt; alert when no new raw file for 15 min (FR-42) | **Permanent gap**: a live feed cannot be re-requested later | None possible for the gap; it is visible in M1 and lowers arrival detection for that period |
| Feed returns malformed or empty data | Parse errors flagged in bronze; quarantine-rate alert (M5) | Bad rows excluded from silver | Fix the parser if the format changed, then reprocess from raw |
| Poller (Lambda) fails or misses runs | Gaps in the poll log; feed-completeness drop (M1) | Same as an API gap | Fix and redeploy; gaps during the outage are permanent |
| Bridge fails (GitHub Actions down, expired Databricks token) | Alert when the volume receives no new files for 2 h | Processing pauses; **no data lost** while files remain in S3 (14 days) | Fix the cause, then run the workflow manually for the missed hours |
| Databricks job fails or quota exhausted | Job retries; failure alert (FR-40) | Silver and gold fall behind | The next run catches up automatically (Auto Loader processes all pending files); nightly work is re-run for its run_date (FR-41) |
| Bad code deployed (logic bug) | DQ checks and sanity checks (e.g. median delay in hours, A-06) | Wrong numbers in silver and gold | Revert the commit, restore tables with Delta time travel if needed, then backfill affected dates from raw |
| New timetable published | Daily hash check | None: a new version is added | SCD2: each service date joins to the version valid on that date |
| Databricks workspace deleted (e.g. long inactivity) | — | **Raw archive lost**: after 14 days the volume is the only copy | Accepted risk; mitigation: monthly export of compressed raw files to personal storage |
| AWS Free plan ends (6 months) | Known date | Ingestion stops | Planned: the project's data collection fits within the window (C-02) |

## 6. Security

### 6.1 Secrets: where each one lives
| Secret | Used by | Stored in | Never in |
|---|---|---|---|
| Delhi API key | Position poller | AWS SSM Parameter Store (SecureString); `.env` for local development | Code, Git, logs |
| Databricks access token | Bridge | GitHub Actions secret, with an expiry date and a renewal reminder | Code, Git |
| AWS access for the bridge | Bridge | No stored keys: GitHub Actions assumes an AWS role via OIDC (short-lived credentials) | Anywhere |

### 6.2 Least privilege (NFR-08)
| Identity | Allowed | Nothing else |
|---|---|---|
| Poller's IAM role | Write to `raw/` in the bucket; read its one SSM parameter | No read, no delete |
| Bridge's IAM role | List and read `raw/` | No write, no delete |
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
| D1 | Processing engine | PySpark on Databricks for all data processing | pandas, Polars or DuckDB on a laptop | Live data grows to ~200 M rows in 2 months; needs incremental processing, atomic Delta writes and scheduled jobs. Single-machine tools would be faster for one day of data but offer none of these | ADR-0001 |
| D2 | Platform tier | Databricks Free Edition + S3 + hourly bridge | Paid Databricks workspace reading S3 directly with Auto Loader | USD 0 budget (C-01). The bridge exists only because Free Edition cannot read S3 (C-03) | ADR-0002 |
| D3 | Where ingestion runs | AWS Lambda on a 1-minute schedule | GitHub Actions cron; always-on VM; Databricks job | Actions schedules run at most every 5 minutes and can be delayed; a VM costs money; Databricks cannot call external APIs (C-03). Lambda is always free at this volume | ADR-0003 |
| D4 | Processing mode | Structured Streaming with the `availableNow` trigger, run on a schedule | Continuously running stream; plain batch jobs | Keeps streaming's guarantees (each file processed exactly once via checkpoints) at batch cost; a continuous stream would exhaust the daily compute quota (C-04) | ADR-0004 |
| D5 | Stop-arrival computation | Provisional hourly (last 3 h) + final nightly recompute | Nightly only; hourly only | Nightly only makes predictions a day stale (AQ-01); hourly only would freeze incomplete data. Provisional + final gives freshness and completeness | ADR-0005 |
| D6 | Model serving | Hourly batch scoring into a Delta table | Real-time model-serving endpoint | Data arrives hourly, so an endpoint adds complexity without fresher answers; Free Edition limits serving endpoints | ADR-0006 |
| D7 | Bridge authentication to AWS | OIDC: short-lived credentials per run | Long-lived AWS access keys stored as GitHub secrets | Nothing long-lived to leak; recommended by AWS and GitHub; free | ADR-0007 |

## 8. Open questions

| ID | Question | Why it matters | Status |
|---|---|---|---|
| AQ-01 | Hourly predictions need current delays, but gold stop arrivals are built nightly. How do predictions get fresh delays? | FR-34 cannot be met if current delays are a day old | Resolved: provisional stop arrivals hourly (last 3 h), final recompute nightly replaces them (4) |