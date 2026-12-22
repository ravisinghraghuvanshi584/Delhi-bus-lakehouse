# 05 · Data Quality

| | |
|---|---|
| **Project** | Delhi Bus Reliability Lakehouse |
| **Author** | Ravi Singh Raghuvanshi |
| **Status** | Draft v0.1 |
| **Last updated** | 2026-12-22 |
| **Related** | [01 · Requirements §5 (metrics)](01_problem_and_requirements.md), [03 · Data Model](03_data_model.md), [04 · Layer Rules](04_layer_rules_and_conventions.md) |

## 1. Principles

1. **Every task checks what it writes.** Results of every check, pass or fail, are written to `ops.dq_results` (FR-43).
2. **Three levels of response:**

| Level | Scope | Action |
|---|---|---|
| Quarantine | A single invalid row | Row moved to a quarantine table with a reason code; the task continues |
| WARN | A dataset looks suspicious | Recorded and alerted; data is published |
| FAIL | A dataset is wrong | Task stops before publishing; previous good data remains; alert (FR-44) |

3. **Fail-open early, fail-closed late.** Bronze never fails on data problems: it must capture everything, because the
   live feed cannot be replayed. Gold fails closed: no data is better than wrong data.
4. **Write-Audit-Publish for gold.** New results are written to a staging table, checked, and only then published with
   `replaceWhere`. Consumers never see unchecked data.
5. **Thresholds come from document 01 (§5)**, so data quality and success metrics use the same numbers.
6. **Relative checks over fixed ones** where volumes vary: today's row count is compared with the median of the
   previous 7 days, not with a fixed number.

## 2. Check catalogue

### 2.1 Ingestion and bronze (fail-open: WARN only)
| ID | Table | Check | Type | Severity | Threshold | Protects |
|---|---|---|---|---|---|---|
| DQ-01 | `bronze.poll_log` | Successful polls per day ÷ 1,440 | Completeness | WARN | ≥ 95% | M1 |
| DQ-02 | `bronze.poll_log` | Longest gap between successful polls | Completeness | WARN + alert | ≤ 15 min | FR-42 |
| DQ-03 | `bronze.vehicle_positions` | Files with `parse_error = true` | Validity | WARN | ≤ 1% of files | M5 |
| DQ-04 | `bronze.vehicle_positions` | Rows this hour vs median of the same hour over the previous 7 days | Completeness | WARN | within ±50% | NFR-01 |
| DQ-05 | `bronze.vehicle_positions` | Rows per file = `entity_count` in the poll log | Reconciliation | WARN | exact match | FR-10 |

### 2.2 Reference (blocks a new timetable version)
| ID | Table | Check | Type | Severity | Threshold | Protects |
|---|---|---|---|---|---|---|
| DQ-10 | GTFS ZIP | All required files present | Completeness | FAIL | 5 of 5 | FR-05 |
| DQ-11 | `ref.*` | Primary key unique within each version | Uniqueness | FAIL | 0 duplicates | 03 §2.1 |
| DQ-12 | `ref.stop_times` | Every `trip_id` exists in `ref.trips`; every `stop_id` in `ref.stops` | Referential | FAIL | 0 orphans | FR-13 |
| DQ-13 | `ref.stop_times` | Times that fail to parse | Validity | WARN | 0 | FR-21 |

### 2.3 Silver
| ID | Table | Check | Type | Severity | Threshold | Protects |
|---|---|---|---|---|---|---|
| DQ-20 | `silver.vehicle_positions` | `(vehicle_id, vehicle_ts)` unique | Uniqueness | FAIL | 0 duplicates | FR-20 |
| DQ-21 | `silver.vehicle_positions_quarantine` | Quarantined ÷ bronze rows, per day | Validity | WARN + alert | target ≤ 2%, alert > 5% | M5 |
| DQ-22 | `silver.vehicle_positions` | Newest `vehicle_ts` vs now, during service hours | Freshness | WARN + alert | ≤ 90 min | M2 |
| DQ-23 | `silver.vehicle_positions` | Median `staleness_s` | Sanity | WARN | ≤ 120 s | A-06, OQ-03 |

### 2.4 Gold (fail-closed, write-audit-publish)
| ID | Table | Check | Type | Severity | Threshold | Protects |
|---|---|---|---|---|---|---|
| DQ-30 | `gold.fact_stop_arrival` | Primary key unique | Uniqueness | FAIL | 0 duplicates | FR-41 |
| DQ-31 | `gold.fact_stop_arrival` | Rows = planned stops of all matched trip runs | Completeness | FAIL | exact match | FR-30, M4 |
| DQ-32 | `gold.fact_stop_arrival` | Median `delay_s` across detected arrivals | Sanity | FAIL | between −10 and +60 min | A-06 |
| DQ-33 | `gold.fact_stop_arrival` | Trip match rate | Completeness | WARN | set after discovery | M3 |
| DQ-34 | `gold.fact_stop_arrival` | Detected ÷ planned stops | Completeness | WARN | ≥ 85% | M4 |
| DQ-35 | `gold.mart_route_otp_daily` | Sum of `stops_detected` = detected rows in the fact, per date | Reconciliation | FAIL | exact match | FR-31 |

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
| WARN check (e.g. DQ-04, DQ-21, DQ-34) | Databricks SQL alert on `ops.dq_results` | Email, daily summary | Investigate trends; tune thresholds if the warning is a false alarm |

WARN alerts are sent as a daily summary rather than immediately, to avoid alert fatigue.

## 4. Open questions

| ID | Question | Resolution |
|---|---|---|
| DQQ-01 | Are the thresholds (DQ-04 ±50%, DQ-23 120 s, DQ-32 −10 to +60 min) realistic for Delhi's feed? | Calibrate after the first 2 weeks of running |
| DQQ-02 | Does the CloudWatch alarm fit within AWS's always-free allowance? | Verify during the build |