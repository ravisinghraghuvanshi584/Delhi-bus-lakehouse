# 04 · Layer Rules & Conventions

| | |
|---|---|
| **Project** | Delhi Bus Reliability Lakehouse |
| **Author** | Ravi Singh Raghuvanshi |
| **Status** | Draft v0.1 |
| **Last updated** | 2026-12-22 |
| **Related** | [02 · Architecture](02_architecture.md), [03 · Data Model](03_data_model.md) |

## 1. Layer rules

**Dependency rule:** each layer reads only from the layer directly below it (raw → bronze → silver → gold), plus `ref`
for timetable lookups. No layer skips a level: gold never reads bronze or raw directly.

| Layer | Purpose | Allowed | Not allowed | Write mode |
|---|---|---|---|---|
| **raw** | Immutable source files | Add new files with deterministic names | Editing, deleting (except the S3 lifecycle rule), transforming | New file per snapshot |
| **bronze** | Faithful, queryable copy of raw | Decode, add `_` metadata, flag parse errors | Filtering rows, deduplication, changing values, business logic | Append-only (Auto Loader) |
| **ref** | Versioned timetable | Typing, derived columns (direction, seconds), new version rows | Overwriting or deleting older versions | SCD2 MERGE: add the new version, close the previous `valid_to` |
| **silver** | Clean, typed, trustworthy data | Type conversion, deduplication, validation, quarantine, source-level enrichment (H3 cell, event date) | Silent row drops, aggregations, business definitions (e.g. "on time") | MERGE on the natural key |
| **gold** | Business-ready answers | Business logic (delay, on-time definition), joins, aggregations, marts | Reading bronze or raw, rows that failed data-quality checks | Final: `replaceWhere` by `service_date`; provisional: MERGE |
| **ml** | Features, predictions, model metrics | Point-in-time feature building from gold | Using any information from after the prediction time | MERGE / append per scoring run |
| **ops** | Pipeline metadata | Recording runs, DQ results, model metrics | Business data | Append-only |

## 2. Naming conventions

### 2.1 Data objects
| Object | Rule | Examples |
|---|---|---|
| Catalog / schemas | Project catalog; one schema per layer | `transit`, `transit.silver` |
| Source-level tables (bronze, silver, ref) | snake_case, named after the source entity, plural | `vehicle_positions`, `stop_times` |
| Gold tables | `fact_` (events), `dim_` (descriptions), `mart_<subject>_<grain>` (aggregates), singular | `fact_stop_arrival`, `dim_stop`, `mart_route_otp_daily` |
| Columns | snake_case, lowercase | `route_id`, `service_date` |
| Metadata columns | Leading underscore | `_ingested_at`, `_source_file` |
| Reason and status codes | UPPER_SNAKE_CASE or fixed lowercase words, from a documented list | `OUT_OF_BOUNDS`, `provisional` |

### 2.2 Column suffixes and prefixes
| Pattern | Meaning | Examples |
|---|---|---|
| `_id` | Identifier | `trip_id`, `feed_version_id` |
| `_date` | DATE | `service_date`, `event_date` |
| `_ts` | Event time (when something happened in the real world) | `vehicle_ts`, `actual_arrival_ts` |
| `_at` | Pipeline time (when the system did something) | `_ingested_at`, `scored_at` |
| `is_` / `has_` | BOOLEAN | `is_on_time`, `is_rain` |
| Unit suffix on every measure | `_s` seconds, `_m` metres, `_mps` metres per second, `_mm` millimetres, `_c` °C, `_kmh` km/h, `_pct` percent | `delay_s`, `nearest_distance_m` |
| `_count` | Additive count | `on_time_count` |

### 2.3 Code, jobs and Git
| Object | Rule | Examples |
|---|---|---|
| Python modules | snake_case | `src/transit/gtfs_time.py` |
| Notebooks | `NN_short_description`, numbered in pipeline order | `10_bronze_vehicle_positions` |
| Jobs / tasks | snake_case; tasks as verb + object | `hourly_pipeline`, `build_silver_positions` |
| Branches | `feature/`, `fix/`, `docs/`, `chore/` + short description | `feature/bronze-vehicle-positions` |
| Commits | Conventional Commits | `feat(bronze): parse vehicle positions` |