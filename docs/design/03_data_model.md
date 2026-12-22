# 03 · Data Model (Low-Level Design)

| | |
|---|---|
| **Project** | Delhi Bus Reliability Lakehouse |
| **Author** | Ravi Singh Raghuvanshi |
| **Status** | Draft v0.1 |
| **Last updated** | 2026-12-21 |
| **Related** | [01 · Requirements](01_problem_and_requirements.md), [02 · Architecture](02_architecture.md) |

## 1. Table inventory

Every object lives in catalog `transit`. The grain states what exactly one row represents.

### raw (volumes: files, not tables)
| Object | Contents |
|---|---|
| `raw.landing` | Raw feed snapshots (`.pb`), weather responses (`.json`), poll logs, as received |
| `raw.gtfs_static` | Every static GTFS ZIP version, as received |
| `raw.checkpoints` | Streaming checkpoints (pipeline state, not data) |

### bronze: parsed, 1:1 with raw, nothing removed
| Table | Grain (one row = …) |
|---|---|
| `bronze.vehicle_positions` | one vehicle entity in one feed snapshot (duplicates and invalid values included) |
| `bronze.poll_log` | one poll attempt by the poller |
| `bronze.weather_hourly` | one hour of weather in one fetched response |

### ref: timetable versions (SCD Type 2)
| Table | Grain (one row = …) |
|---|---|
| `ref.feed_versions` | one timetable version (hash, feed_version, valid_from, valid_to) |
| `ref.routes` | one route in one timetable version |
| `ref.trips` | one trip in one timetable version |
| `ref.stops` | one stop in one timetable version |
| `ref.stop_times` | one scheduled stop of one trip in one timetable version |
| `ref.shapes` | one point of one route shape in one timetable version |
| `ref.service_days` | one service pattern active on one date |
| `ref.holidays` | one public holiday date (maintained manually) |

### silver: cleaned, typed, deduplicated
| Table | Grain (one row = …) |
|---|---|
| `silver.vehicle_positions` | one unique GPS report: one vehicle at one vehicle timestamp |
| `silver.vehicle_positions_quarantine` | one rejected bronze record, with the reason |
| `silver.weather_hourly` | one hour of Delhi weather (latest value per hour) |

### gold: business-ready (star schema)
| Table | Type | Grain (one row = …) |
|---|---|---|
| `gold.fact_stop_arrival` | Fact | one trip run (trip_id + service_date) at one stop, status provisional or final |
| `gold.fact_bunching_event` | Fact | one pair of same-route buses reaching a stop within 2 minutes |
| `gold.dim_route` | Dimension | one route (current and past versions) |
| `gold.dim_stop` | Dimension | one stop (current and past versions) |
| `gold.dim_date_hour` | Dimension | one hour of one date, with day-of-week, holiday and weather attributes |
| `gold.mart_route_otp_daily` | Mart | one route on one service date, per hour of day |
| `gold.mart_segment_delay_daily` | Mart | one segment (consecutive stop pair) of one route on one service date |
| `gold.delay_predictions` | Fact | one prediction for one trip run at one upcoming stop, from one scoring run |

### ml
| Object | Grain / contents |
|---|---|
| `ml.features_stop_delay` | one trip run at one stop, with features as known at prediction time |
| `ml.delay_model` | registered model (Unity Catalog model registry, not a table) |

### ops: pipeline metadata
| Table | Grain (one row = …) |
|---|---|
| `ops.dq_results` | one data-quality check in one pipeline run |
| `ops.pipeline_runs` | one task run (job, task, run_date, status, row counts, duration) |
| `ops.model_metrics` | one model version on one evaluation date |

## 2. Keys and relationships

Keys are natural (built from source data) and deterministic, so re-running any date produces the same keys and
idempotent MERGE writes never duplicate rows (FR-41). Primary keys are declared in Unity Catalog for documentation;
Databricks does not enforce them, so uniqueness is enforced by data-quality checks (document 05).

`feed_version_id` is a short hash of the timetable ZIP. It identifies a timetable version even if the operator's own
`feed_version` label is not updated (A-04).

### 2.1 Primary keys
| Table | Primary key | Note |
|---|---|---|
| `bronze.vehicle_positions` | `source_file`, `entity_index` | Technical key: duplicates across snapshots are kept by design |
| `bronze.poll_log` | `poll_started_at` | One row per poll attempt |
| `bronze.weather_hourly` | `source_file`, `weather_hour` | |
| `ref.feed_versions` | `feed_version_id` | |
| `ref.routes` | `feed_version_id`, `route_id` | Same pattern for every ref table: version + natural key |
| `ref.trips` | `feed_version_id`, `trip_id` | |
| `ref.stops` | `feed_version_id`, `stop_id` | |
| `ref.stop_times` | `feed_version_id`, `trip_id`, `stop_sequence` | |
| `ref.shapes` | `feed_version_id`, `shape_id`, `shape_pt_sequence` | |
| `ref.service_days` | `feed_version_id`, `service_id`, `service_date` | |
| `ref.holidays` | `holiday_date` | |
| `silver.vehicle_positions` | `vehicle_id`, `vehicle_ts` | Deduplication key (FR-20) |
| `silver.vehicle_positions_quarantine` | `source_file`, `entity_index`, `reject_reason` | |
| `silver.weather_hourly` | `weather_hour` | |
| `gold.fact_stop_arrival` | `trip_id`, `service_date`, `stop_sequence` | A trip run = trip_id + service_date |
| `gold.fact_bunching_event` | `route_id`, `stop_id`, `service_date`, `leader_trip_id`, `follower_trip_id` | |
| `gold.dim_route` | `feed_version_id`, `route_id` | |
| `gold.dim_stop` | `feed_version_id`, `stop_id` | |
| `gold.dim_date_hour` | `date_hour` | |
| `gold.mart_route_otp_daily` | `route_id`, `service_date`, `hour_of_day` | |
| `gold.mart_segment_delay_daily` | `route_id`, `from_stop_sequence`, `service_date` | Segment = consecutive stops |
| `gold.delay_predictions` | `scored_at`, `trip_id`, `service_date`, `stop_sequence` | Several scoring runs per stop |
| `ml.features_stop_delay` | `trip_id`, `service_date`, `stop_sequence` | Same grain as the fact it is built from |
| `ops.dq_results` | `run_id`, `check_name` | |
| `ops.pipeline_runs` | `run_id`, `task_name` | |
| `ops.model_metrics` | `model_version`, `eval_date` | |

### 2.2 Gold relationships (star schema)
Facts store `feed_version_id`, so each row joins to the dimension version that was valid on its service date (SCD2).

```mermaid
erDiagram
  DIM_ROUTE ||--o{ FACT_STOP_ARRIVAL : "feed_version_id, route_id"
  DIM_STOP ||--o{ FACT_STOP_ARRIVAL : "feed_version_id, stop_id"
  DIM_DATE_HOUR ||--o{ FACT_STOP_ARRIVAL : "date_hour"
  DIM_ROUTE ||--o{ FACT_BUNCHING_EVENT : "feed_version_id, route_id"
  DIM_STOP ||--o{ FACT_BUNCHING_EVENT : "feed_version_id, stop_id"
  FACT_STOP_ARRIVAL ||--o{ DELAY_PREDICTIONS : "trip_id, service_date, stop_sequence"
```

## 3. Column definitions

Types are Spark SQL types. TIMESTAMP values are stored as instants (UTC) and displayed in Asia/Kolkata.
Columns starting with `_` are pipeline metadata (lineage).

> **Provisional:** 3.1 (bronze) and 3.2 (silver) follow the GTFS-Realtime standard and will be confirmed
> against the real Delhi feed in live-feed discovery (OQ-01 to OQ-05). 3.3 (gold) is derived from the
> business questions in document 01 and is expected to be stable. Changes are made through pull requests.

### 3.1 `bronze.vehicle_positions`: as received, source types kept
| Column | Type | Null? | Description / source |
|---|---|---|---|
| `source_file` | STRING | No | Path of the raw `.pb` file |
| `entity_index` | INT | No | Position of the entity within the snapshot |
| `feed_ts` | BIGINT | Yes | `header.timestamp`: when the snapshot was generated (epoch seconds, UTC) |
| `entity_id` | STRING | Yes | `entity.id` |
| `vehicle_id` | STRING | Yes | `vehicle.vehicle.id` |
| `vehicle_label` | STRING | Yes | `vehicle.vehicle.label` (e.g. registration) |
| `trip_id` | STRING | Yes | `vehicle.trip.trip_id` |
| `route_id` | STRING | Yes | `vehicle.trip.route_id` |
| `trip_start_date` | STRING | Yes | `vehicle.trip.start_date`, as sent (YYYYMMDD) |
| `latitude`, `longitude` | DOUBLE | Yes | `vehicle.position` |
| `speed_mps` | DOUBLE | Yes | `vehicle.position.speed` (metres per second) |
| `bearing` | DOUBLE | Yes | `vehicle.position.bearing` (degrees) |
| `vehicle_ts` | BIGINT | Yes | `vehicle.timestamp`: when this bus last reported (epoch seconds, UTC) |
| `parse_error` | BOOLEAN | No | True when the file could not be decoded (other columns empty) |
| `_ingested_at` | TIMESTAMP | No | When the row was written to bronze |

### 3.2 `silver.vehicle_positions`: cleaned, typed, one row per unique GPS report
| Column | Type | Null? | Description / source |
|---|---|---|---|
| `vehicle_id` | STRING | No | From bronze |
| `vehicle_ts` | TIMESTAMP | No | From bronze `vehicle_ts`; falls back to `feed_ts` when missing |
| `ts_source` | STRING | No | `vehicle` or `feed`: which timestamp was used |
| `feed_ts` | TIMESTAMP | No | Snapshot time |
| `staleness_s` | INT | No | `feed_ts − vehicle_ts` in seconds (A-06 sanity check) |
| `trip_id`, `route_id` | STRING | Yes | Null when the feed did not provide them |
| `trip_start_date` | DATE | Yes | Parsed from bronze; the service date when present |
| `latitude`, `longitude` | DOUBLE | No | Validated: within the stops' bounding box plus margin |
| `speed_mps`, `bearing` | DOUBLE | Yes | |
| `h3_cell` | BIGINT | No | H3 index (resolution 10) of the position, for the stop join |
| `event_date` | DATE | No | `vehicle_ts` date in Asia/Kolkata; used for clustering |
| `_source_file` | STRING | No | Lineage back to the raw file |
| `_processed_at` | TIMESTAMP | No | When the row was written to silver |

### 3.3 `gold.fact_stop_arrival`: one trip run at one stop
| Column | Type | Null? | Description / source |
|---|---|---|---|
| `trip_id` | STRING | No | Key |
| `service_date` | DATE | No | Key: the service day the trip run belongs to |
| `stop_sequence` | INT | No | Key: from `ref.stop_times` |
| `feed_version_id` | STRING | No | Timetable version valid on `service_date` |
| `route_id`, `stop_id` | STRING | No | From the timetable |
| `direction` | STRING | Yes | `UP` or `DOWN`, parsed from the route name (FR-22); null if undetectable |
| `vehicle_id` | STRING | Yes | Bus that served the stop |
| `scheduled_arrival_ts` | TIMESTAMP | No | service_date midnight (IST) + scheduled seconds (FR-21) |
| `actual_arrival_ts` | TIMESTAMP | Yes | **Null = arrival not detected** |
| `delay_s` | INT | Yes | `actual − scheduled` in seconds; null when not detected |
| `is_on_time` | BOOLEAN | Yes | `delay_s` between −60 and +300 (document 01, §5) |
| `arrival_method` | STRING | Yes | `closest_ping` or `interpolated` |
| `match_method` | STRING | No | `trip_id` or `route_time_fallback` (FR-24) |
| `nearest_distance_m` | DOUBLE | Yes | Distance from the stop of the closest ping |
| `status` | STRING | No | `provisional` or `final` (ADR-0005) |
| `_computed_at` | TIMESTAMP | No | When the row was computed |

## 4. Partitioning and clustering

## 5. Open questions