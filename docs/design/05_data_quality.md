# 05 · Data Quality

| | |
|---|---|
| **Project** | Delhi Bus Reliability Lakehouse |
| **Author** | Ravi Singh Raghuvanshi |
| **Status** | v1.0 |
| **Last updated** | 2026-12-25 |
| **Related** | [01 · Requirements §5 (metrics)](01_problem_and_requirements.md), [03 · Data Model](03_data_model.md), [04 · Layer Rules](04_layer_rules_and_conventions.md), [ADR-0008](../adr/0008-trip-matching-strategy.md), [Live-feed discovery notebook](../../notebooks/00_rt_feed_discovery.ipynb) |

## 1. Principles

1. **Every task checks what it writes.** Results of every check, pass or fail, are written to `ops.dq_results` (FR-43).
2. **Four levels of response:**

| Level | Scope | Action |
|---|---|---|
| Record | A metric with no target (e.g. trip match rate, M3) | Measured and shown on the pipeline-health dashboard; no alert |
| Quarantine | A single invalid row | Row moved to a quarantine table with a reason code; the task continues |
| WARN | A dataset looks suspicious | Recorded and alerted; data is published |
| FAIL | A dataset is wrong | Task stops before publishing; previous good data remains; alert (FR-44) |

3. **Fail-open early, fail-closed late.** Bronze never fails on data problems: it must capture everything, because the
   live feed cannot be replayed. Gold fails closed: no data is better than wrong data.
4. **Write-Audit-Publish for gold.** New results are written to a staging table, checked, and only then published with
   `replaceWhere`. Consumers never see unchecked data.
5. **Thresholds come from document 01 (§5)**, so data quality and success metrics use the same numbers.
6. **Relative checks over fixed ones** where volumes vary: today's value is compared with the median of the
   previous 7 days, not with a fixed number.
7. **Quarantine is for broken rows; classification is for doubtful labels.** Fragments that fail shape verification
   keep a status in `silver.vehicle_fragments` and are measured by rate checks (M9), not quarantined (ADR-0008).

## 2. Check catalogue

Measured values from live-feed discovery (F-numbers) are shown where they informed a threshold. All thresholds are
reviewed after the first 2 weeks of running (DQQ-01).

### 2.1 Ingestion and bronze (fail-open: WARN only)
| ID | Table | Check | Type | Severity | Threshold | Protects |
|---|---|---|---|---|---|---|
| DQ-01 | `bronze.poll_log` | Successful polls per day ÷ 1,440 | Completeness | WARN | ≥ 95% (discovery: 99.2%, F12) | M1 |
| DQ-02 | `bronze.poll_log` | Longest gap between successful polls | Completeness | WARN + alert | ≤ 15 min | FR-42 |
| DQ-03 | `bronze.vehicle_positions` | Files with `parse_error = true` | Validity | WARN | ≤ 1% of files (discovery: 0%) | M5 |
| DQ-04 | `bronze.vehicle_positions` | Rows this hour vs median of the same hour over the previous 7 days | Completeness | WARN | within ±50% | NFR-01 |
| DQ-05 | `bronze.vehicle_positions` | Rows per file = `entity_count` in the poll log | Reconciliation | WARN | exact match | FR-10 |
| DQ-06 | `bronze.poll_log` | Polls that needed the retry within the minute, per day | Validity | WARN | ≤ 5% | FR-02 |

DQ-04 compares the same hour of day because the fleet in the feed varies from about 3,700 to 5,300 vehicles through
the day (F13); a single daily figure would raise false alarms every morning and evening.

### 2.2 Reference (blocks a new timetable version)
| ID | Table | Check | Type | Severity | Threshold | Protects |
|---|---|---|---|---|---|---|
| DQ-10 | GTFS ZIP | Required files present: agency, routes, trips, stops, stop_times, shapes, and calendar or calendar_dates | Completeness | FAIL | all present | FR-05; shapes are required for route verification (ADR-0008) |
| DQ-11 | `ref.*` | Primary key unique within each version | Uniqueness | FAIL | 0 duplicates | 03 §2.1 |
| DQ-12 | `ref.stop_times` | Every `trip_id` exists in `ref.trips`; every `stop_id` in `ref.stops` | Referential | FAIL | 0 orphans | FR-13 |
| DQ-13 | `ref.stop_times` | Times that fail to parse | Validity | WARN | 0 | FR-21 |
| DQ-14 | `ref.route_shapes` | Routes with no shape | Completeness | WARN | ≤ 2% of routes | ADR-0008: a route without a shape cannot be verified |

### 2.3 Silver
| ID | Table | Check | Type | Severity | Threshold | Protects |
|---|---|---|---|---|---|---|
| DQ-20 | `silver.vehicle_positions` | `(vehicle_id, vehicle_ts)` unique | Uniqueness | FAIL | 0 duplicates | FR-20 |
| DQ-21 | `silver.vehicle_positions_quarantine` | Quarantined ÷ bronze rows, per day | Validity | WARN + alert | target ≤ 2%, alert > 5% (discovery: about 0.3%, F6, F7) | M5 |
| DQ-22 | `silver.vehicle_positions` | Newest `vehicle_ts` vs now, during service hours | Freshness | WARN + alert | ≤ 90 min | M2 |
| DQ-23 | `silver.vehicle_positions` | Median `staleness_s` | Sanity | WARN | ≤ 120 s (discovery: 15 to 16 s, F6) | A-06 |
| DQ-24 | `silver.vehicle_positions` | Rows with `is_future_skew = true`, per day | Validity | WARN | ≤ 1% (discovery: below 0.1%, F6) | A-06 |
| DQ-25 | `silver.vehicle_positions` | Speeds set to null as GPS glitches (above 30 m/s), per day | Validity | WARN | ≤ 1% | F5 |
| DQ-26 | `silver.vehicle_fragments` | `fragment_id` unique | Uniqueness | FAIL | 0 duplicates | 03 §2.1 |
| DQ-27 | `silver.vehicle_fragments` | Shape verification rate: `VERIFIED` ÷ moving fragments (all except `STATIONARY`), per day | Validity | WARN | ≥ 50% (provisional), and within 20 percentage points of the previous 7-day median | M9 |
| DQ-28 | `silver.vehicle_fragments` | `STATIONARY` ÷ all fragments, per day | Sanity | WARN | within 15 percentage points of the previous 7-day median (discovery: 31.9%, F15) | ADR-0008 |
| DQ-29 | `silver.vehicle_fragments` | `ROUTE_NOT_IN_STATIC` ÷ all fragments, per day | Completeness | WARN | ≤ 5% (discovery: about 4%, F2) | OQ-09: a rise means a newer timetable is needed |

### 2.4 Gold (fail-closed, write-audit-publish)
| ID | Table | Check | Type | Severity | Threshold | Protects |
|---|---|---|---|---|---|---|
| DQ-30 | `gold.fact_stop_arrival` | Primary key `(journey_id, stop_sequence)` unique | Uniqueness | FAIL | 0 duplicates | FR-41 |
| DQ-31 | `gold.fact_stop_arrival` | Rows = sum of `stops_passed` over all journeys of the date | Completeness | FAIL | exact match | FR-30, M4 |
| DQ-32 | `gold.fact_stop_arrival` | Median `delay_s` across detected arrivals of matched journeys | Sanity | FAIL | between −10 and +60 min, on at least 1,000 matched arrivals (fewer = cannot verify = FAIL) | A-06; also catches service-date and unit bugs |
| DQ-33 | `gold.fact_journey` | Trip match rate: `MATCHED` ÷ all journeys | Completeness | Record + WARN | no target (M3); WARN if it drops by more than 20 percentage points against the previous 7-day median | M3; a sudden collapse usually means a time or date bug, which would also starve DQ-32 |
| DQ-34 | `gold.fact_stop_arrival` | Detected ÷ passed stops | Completeness | WARN | ≥ 85% | M4 |
| DQ-35 | `gold.mart_route_otp_daily` | Sum of `stops_detected` = detected arrivals of matched journeys in the fact, per date | Reconciliation | FAIL | exact match | FR-31 |
| DQ-36 | `gold.fact_journey` | `journey_id` unique | Uniqueness | FAIL | 0 duplicates | 03 §2.1 |
| DQ-37 | `gold.fact_stop_arrival` | Every `journey_id` exists in `gold.fact_journey` | Referential | FAIL | 0 orphans | 03 §2.2 |
| DQ-38 | `gold.fact_journey` | `matched_trip_id` is filled exactly when `match_status = MATCHED` | Consistency | FAIL | 0 violations | ADR-0008 |
| DQ-39 | `gold.mart_headway_daily` | Sum of `arrivals` = detected arrivals in the fact, per date | Reconciliation | FAIL | exact match | FR-35 |

### 2.5 ML
| ID | Table | Check | Type | Severity | Threshold | Protects |
|---|---|---|---|---|---|---|
| DQ-40 | `gold.delay_predictions` | Predictions with null `predicted_delay_s` | Validity | FAIL | 0 | FR-34 |
| DQ-41 | `ops.model_metrics` | Model MAE vs baseline MAE | Sanity | WARN | ≥ 15% better | M7 |

## 3. Alerting and response

Alerts fire where the problem can be seen first. Feed gaps are detected in AWS, because the poll log reaches
Databricks only after the hourly bridge (document 02, §3.1).

| Alert | Raised by | Channel | First response |
|---|---|---|---|
| No new raw file for 15 min (FR-42) | AWS CloudWatch alarm on poller errors / missing S3 writes | Email | Check the Delhi API, then the Lambda logs. The gap is permanent; note it |
| Bridge run failed | GitHub Actions | Email (workflow failure notification) | Check the Databricks token and the workflow log; re-run manually for missed hours |
| Databricks job or task failed | Lakeflow Jobs | Email (job notification) | Read the failed task's error; fix; re-run for the same `run_date` |
| Any FAIL check | Task stops (write-audit-publish) | Email (job failure) | Look up the check ID in §2 and `ops.dq_results`; fix; re-run |
| WARN check (e.g. DQ-04, DQ-21, DQ-27, DQ-34) | Databricks SQL alert on `ops.dq_results` | Email, daily summary | Investigate trends; tune thresholds if the warning is a false alarm |
| Record check (DQ-33) | None | Pipeline-health dashboard only | Review weekly alongside on-time figures |

WARN alerts are sent as a daily summary rather than immediately, to avoid alert fatigue.

## 4. Open questions

| ID | Question | Resolution |
|---|---|---|
| DQQ-01 | Are the thresholds realistic for Delhi's feed? Discovery measured several of them (DQ-01, DQ-21, DQ-23, DQ-24, DQ-28, DQ-29); DQ-04, DQ-27 and DQ-32 still rest on assumptions | Calibrate after the first 2 weeks of running |
| DQQ-02 | Does the CloudWatch alarm fit within AWS's always-free allowance? | Verify during the build |
| DQQ-03 | Do shape verification and journey stitching fit the Free Edition daily compute quota? | Measure in the first week of running; simplify shapes (fewer points) if needed |

## Change log

| Version | Date | Changes |
|---|---|---|
| v0.1 | 2026-12-22 | First draft |
| v1.0 | 2026-12-25 | Updated from live-feed discovery (PR #10) and ADR-0008: Record level for metrics without a target; principle 7 (classification is not quarantine); new checks DQ-06, DQ-14, DQ-24 to DQ-29, DQ-36 to DQ-39; DQ-10, DQ-30 to DQ-35 rewritten for journeys; measured values shown next to thresholds; DQQ-03 |; DQ-32 minimum sample and DQ-33 drop alert
