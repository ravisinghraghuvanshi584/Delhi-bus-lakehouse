# 01 · Problem & Requirements

| | |
|---|---|
| **Project** | Delhi Bus Reliability Lakehouse |
| **Author** | Ravi Singh Raghuvanshi |
| **Status** | Draft v0.1 |
| **Last updated** | 2026-12-21 |

## 1. Problem statement
Delhi's bus commuters plan their day around published timetables, but they have no way of knowing how
reliable those timetables actually are. When buses run late, journeys are missed and plans fall apart.
Transport planners and operators face the same blind spot: they cannot see which routes, stops and times
of day are consistently unreliable, so they cannot target improvements.

The data needed to answer this already exists, but it is not connected. Delhi publishes the planned
timetable and, separately, the live GPS positions of its buses. Nobody combines the two to measure how
late each bus actually was at each stop.

This project builds a reliable, automated system that measures bus delays stop by stop, turns them into
reliability insights for planners, and uses the resulting history to predict delays at upcoming stops
for commuters.

## 2. Users and stakeholders

| User / stakeholder | What they need to know | How they will use the output | How fresh must it be? |
|---|---|---|---|
| Commuters (end users) | Will my bus be late at my stop? | Predicted delay for upcoming stops | Within the hour (see limitation in §8) |
| Transport planners / operators (DTC, DIMTS) | Which routes, stops and times of day have the most delay | Dashboard of worst routes and stops,schedule and route changes | Daily (1 day to 1 week old is acceptable) |
| Transport department analysts | What causes delays (weather, peak hours, holidays) and whether reliability is improving over time | Their own SQL analysis on clean tables,recommendations to planners | Daily |
| Data engineer (pipeline owner) | Did every job run? Did data arrive in normal volumes? Is it valid (quarantine %, trip match rate)? | Pipeline-health dashboard and alerts,troubleshoot and re-run | Feed gaps within 15 minutes; job failures within the hour |
| Data scientist | Clean history of actual delays with features; whether the model's predictions are accurate | Train and retrain the delay model; monitor its accuracy | Daily (model retrained weekly) |

## 3. Business questions

**For planners / operators**
1. Which 10 routes and 10 stops had the lowest on-time performance over the last 30 days (only counting those with at least 100 arrivals)?
2. Where and when does bus bunching happen (two buses on the same route reaching a stop within 2 minutes of each other)?
3. On each route, which segments between consecutive stops add the most delay?

**For analysts**
4. Which factors are associated with higher delay: time of day, day of week, rain vs dry hours, holidays? (Association only; the sources contain no cause codes.)
5. Is on-time performance improving or worsening week on week?

**For commuters**
6. How late is the next bus likely to be at my stop?

**For the data scientist**
7. Does the delay model predict more accurately than a simple historical-average baseline?

**For the pipeline owner**
8. Did today's data arrive in normal volumes, on time, and parse correctly? What share was quarantined, and what was the trip match rate?

## 4. Scope and non-goals

**In scope**
- **Buses covered:** all buses present in the Delhi GTFS-Realtime feed. Today that is cluster (DIMTS) buses;
  DTC buses are included automatically once the feed publishes them (no design change needed).
- **Data sources:** Delhi static GTFS timetable, GTFS-Realtime vehicle positions, hourly weather
  (Open-Meteo), and a manually maintained public-holiday calendar.
- **Core output:** measured actual arrival time and delay for every trip at every stop it served,
  joined to the timetable version valid on that service date.
- **Reliability insights:** on-time performance, bus bunching and segment-level delay, for planners
  and analysts (business questions 1–5).
- **Prediction:** a delay model scored in batch every hour, with accuracy monitored against a
  historical-average baseline (questions 6–7).
- **Operations:** automated scheduling, retries, data-quality checks, quarantine of bad records and a
  pipeline-health view (question 8).
- **Cost:** the whole system runs on free tiers at USD 0.

**Non-goals (and why)**
- **Real-time (sub-minute) data or predictions**: the zero-cost design moves data into the lakehouse
  hourly; seconds-level latency would need paid always-on infrastructure.
- **A commuter-facing app or live map**: this is a data engineering project; outputs are tables and
  dashboards that an app could consume later.
- **Identifying the causes of delay**: the sources contain no incident or cause codes, so analysis is
  limited to factors *associated* with delay.
- **Other transport modes (metro, rapid rail)**: they use different feeds and schedules; focusing on
  buses keeps the scope achievable.
- **Ridership, crowding and fares**: none of these are in the available sources.
- **Seasonal or year-over-year trends**: the project will collect only a few months of history.
- **A real-time model-serving API**: with hourly data, an API would add complexity without fresher
  answers (see the ML design).
- **Guaranteed uptime (SLA)**: free tiers come with no availability guarantees; the pipeline is
  designed to recover by re-running missed periods instead.

## 5. Success metrics

## 5. Success metrics

**Definition of on time:** an arrival is on time when its delay is between −1 minute (early) and +5 minutes (late).

| # | Metric | How it is measured | Target | Why this target |
|---|---|---|---|---|
| M1 | *Feed completeness* | % of expected 1-minute polls that produced a valid file in S3 | ≥ 95% per day, and no single gap longer than 15 minutes | Short gaps are harmless because buses are tracked across many polls; long gaps lose whole journeys |
| M2 | *Data freshness* | Time between a bus position being published and it appearing in the silver table | ≤ 90 minutes | Derived from the design: up to ~60 min waiting for the hourly bridge plus ~20 min processing. Exceeds the planners' daily need |
| M3 | *Trip match rate* | % of live pings matched to a planned trip | To be set after live-feed discovery (open question) | Depends on how well live trip IDs match the timetable, which has not been measured yet |
| M4 | *Arrival detection rate* | % of planned stop visits on matched trips for which an actual arrival was detected | ≥ 85% (provisional) | Some stops are ~30 s apart and polls are 1 min apart, so a few stops are passed between pings; revisit after the first build |
| M5 | *Quarantine rate* | % of rows rejected as invalid | ≤ 2% per day; alert above 5% | Bad rows should be rare exceptions; a sudden rise usually means the source changed its format |
| M6 | *Pipeline reliability* | % of scheduled job runs that succeed (including after automatic retries) | ≥ 95% | Free Edition can pause compute when its quota is exceeded; missed runs are recovered by re-running for the same run_date |
| M7 | *Model accuracy* | Mean absolute error (MAE) of predicted delay, compared with the baseline | MAE at least 15% lower than the historical-average baseline, on a time-based holdout | A relative target proves the model adds value; an absolute target (e.g. "under 2 min") cannot be promised before seeing the data |
| M8 | *Cost* | Monthly spend | USD 0 (AWS budget alert at USD 1) | Project constraint: free tiers only |

## 6. Functional requirements

**Ingestion**
- FR-01: The system shall fetch the GTFS-Realtime vehicle-positions feed every 60 seconds.
- FR-02: The system shall retry a failed fetch with increasing wait times, and log every attempt (time, HTTP status, number of vehicles, response time).
- FR-03: The system shall check daily for a new static GTFS timetable and ingest it only when it has changed (detected by file hash and feed_version).
- FR-04: The system shall fetch hourly weather observations for Delhi.
- FR-05: The system shall ignore non-data entries in source archives (e.g. `__MACOSX/` and `._` files) and verify that all required GTFS files are present before loading.

**Storage**
- FR-10: The system shall store every feed snapshot unmodified in the raw zone.
- FR-11: Pipeline code shall never modify or delete raw files; retention is handled only by storage lifecycle rules.
- FR-12: The system shall name raw files so that re-delivering the same snapshot overwrites it instead of creating a duplicate.
- FR-13: The system shall keep every timetable version with its validity period, so each service date is joined to the timetable that was valid on that date.

**Processing**
- FR-20: The system shall remove duplicate vehicle positions (same vehicle, same timestamp).
- FR-21: The system shall convert GTFS times of 24:00:00 and later into timestamps on the correct service date.
- FR-22: The system shall derive route direction from the route name when direction_id is missing, and flag routes with no detectable direction.
- FR-23: The system shall move invalid records to a quarantine table with a reason, and never drop them silently.
- FR-24: The system shall match each vehicle position to a planned trip, using trip_id first and route plus start time as a fallback, and record which method was used.
- FR-25: The system shall determine the actual arrival time of each matched trip at each of its stops from GPS positions.

**Outputs**
- FR-30: The system shall provide, for each trip, the actual arrival time and delay at every stop it served.
- FR-31: The system shall report on-time performance per route, stop, hour of day and day of week, using the on-time definition in section 5.
- FR-32: The system shall identify bus-bunching events (two buses on the same route reaching a stop within 2 minutes).
- FR-33: The system shall report how much delay each segment between consecutive stops adds.
- FR-34: The system shall publish predicted delays for upcoming stops every hour, and compare each prediction with the actual delay once known.

**Operations**
- FR-40: The system shall retry a failed job automatically before reporting it as failed.
- FR-41: The system shall allow any past date to be re-processed without creating duplicate data.
- FR-42: The system shall raise an alert when no new raw feed files have arrived for 15 minutes.
- FR-43: The system shall record data-quality results for every run (row counts, quarantine %, trip match rate) for the pipeline-health view.
- FR-44: The system shall raise an alert when any data-quality threshold in section 5 is breached.

## 7. Non-functional requirements

| ID | Category | Requirement |
|---|---|---|
| NFR-01 | *Volume* | ~2,300 buses × 1,440 polls/day ≈ 3.3 M rows/day before dedup (≈ 200 M in 2 months); ≈ 5 M/day once DTC buses join. Raw ≈ 150–250 MB/day. Bus count to be confirmed in live-feed discovery. |
| NFR-02 | *Scalability* | The design must handle growth to all Delhi buses (~3,500+ vehicles, once DTC GPS is added) without architectural change, only more compute |
| NFR-03 | *Freshness* | Silver data at most 90 minutes behind real time; gold reliability marts refreshed daily (see M2) |
| NFR-04 | *Retention* | S3 raw: 14 days (transit buffer only). Databricks landing volume: permanent raw archive, never deleted by code. Static GTFS ZIPs: all versions kept. Delta tables: project lifetime, with 7 days of version history for rollback. |
| NFR-05 | **Recoverability* | Any past service date can be fully recomputed from raw data and the timetable version valid on that date |
| NFR-06 | *Reliability* | Every job is idempotent and safe to retry; a missed run is recovered by re-running its run_date |
| NFR-07 | *Security* | Secrets (API keys, tokens) are never stored in code or Git; they live in .env locally, AWS / GitHub / Databricks secret stores in the cloud |
| NFR-08 | *Least privilege* | Each component gets only the permissions it needs (Lambda: write to raw/ only; bridge: read raw/ only; Databricks Git credential: selected repositories only) |
| NFR-09 | *Cost* | USD 0 per month on free tiers; AWS budget alert at USD 1 |
| NFR-10 | *Maintainability* | All infrastructure and transformation logic is version-controlled; every change goes through a pull request |
| NFR-11 | *Data licensing* | Delhi Transport Stack data is used for non-commercial learning and not redistributed; raw data never enters the public Git repository |

## 8. Constraints and assumptions

### Constraints (fixed limits)
| ID | Constraint | Design impact |
|---|---|---|
| C-01 | Total cost must be USD 0 | Free tiers only: AWS Free plan, Databricks Free Edition, public GitHub repo |
| C-02 | AWS Free plan lasts up to 6 months | The project must be built and its history collected within that window |
| C-03 | Databricks Free Edition cannot read our S3 bucket or call external APIs | Ingestion runs outside Databricks (Lambda → S3), with an hourly GitHub Actions bridge into a volume |
| C-04 | Databricks Free Edition has a daily compute quota and serverless-only compute | Jobs run on schedules (hourly/nightly), never continuously; heavy work is batched |
| C-05 | The live feed currently covers cluster (DIMTS) buses only | Delay measurement covers cluster buses until DTC GPS is published |
| C-06 | Delhi data is licensed for non-commercial use | Not redistributed; raw data never enters the public repository |

### Assumptions (to be verified)
| ID | Assumption | If it turns out wrong | How / when we verify |
|---|---|---|---|
| A-01 | Live trip_ids can be matched to timetable trip_ids | Fall back to matching by route + direction + nearest start time (FR-24) | Live-feed discovery |
| A-02 | The feed is available most of the day and its format stays stable | Gaps reduce arrival detection; format changes raise quarantine rates and trigger alerts | Continuous: M1, M5 |
| A-03 | GPS positions are accurate enough to tell which stop a bus is at | Tune the arrival radius; accept a lower detection rate (M4) | Live-feed discovery |
| A-04 | A new timetable is detectable by a changed file hash or feed_version | Daily hash check still catches changes even if feed_version is not updated | First timetable change |
| A-05 | One weather location represents Delhi well enough | Weather associations are approximate; could add several locations later | Analysis phase |
| A-06 | Live-feed timestamps are UTC epoch seconds, timetable times are local IST, and bus GPS clocks are accurate | Every delay shifts by a constant offset (e.g. +330 min if the feed used IST) | Sanity check: median delay across all arrivals should be within minutes, not hours |
| A-07 | The poller runs every 60 seconds as scheduled | Missed polls look like feed gaps and lower M1 | Poll log records every run; M1 alert |

### Known limitations (accepted)
- Predictions can be up to ~90 minutes old, too stale for a commuter deciding at the stop (see §2, M2).
- About two months of history: no seasonal or year-over-year analysis.
- Associations only, not causes: the sources contain no incident data.
- The timetable appears modelled (times to the second), so "delay" is measured against a modelled schedule rather than a hand-set promise.

## 9. Open questions

| ID | Question | Why it matters (what it decides) | How it will be resolved | Status |
|---|---|---|---|---|
| OQ-01 | What share of live trip_ids match timetable trip_ids? | Whether the core join uses trip_id directly or needs the fallback match (A-01, M3 target) | Live-feed discovery: 10 snapshots | Open |
| OQ-02 | How many vehicles does the feed contain per snapshot? | Confirms volume estimates (NFR-01) | Live-feed discovery | Open |
| OQ-03 | How often does each bus actually update its GPS position? | Expected duplicate rate and achievable arrival detection (M4) | Live-feed discovery: compare vehicle timestamps across polls | Open |
| OQ-04 | Is polling every 60 seconds within the API's usage terms? | Poll frequency (FR-01) | Read the access PDF and licence; ask the provider if unclear | Open |
| OQ-05 | Are feed timestamps UTC epoch seconds as the standard requires? | Correctness of every delay (A-06) | Live-feed discovery: compare feed time with real time | Open |
| OQ-06 | Do STL routes carry passengers or only depot positioning runs? | Whether they are included in on-time metrics | Check route names and live behaviour; ask the provider | Open |
| OQ-07 | Does Databricks Free Edition limit volume storage size? | Whether the permanent raw archive (NFR-04) fits for the whole project | Check the documentation; monitor volume size weekly | Open |
| OQ-08 | How often is the static timetable republished? | How often the SCD2 versioning is exercised | Daily hash check over the first weeks | Open |