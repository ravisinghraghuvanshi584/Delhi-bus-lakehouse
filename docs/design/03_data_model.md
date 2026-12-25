# 03 · Data Model (Low-Level Design)

| | |
|---|---|
| **Project** | Delhi Bus Reliability Lakehouse |
| **Author** | Ravi Singh Raghuvanshi |
| **Status** | v1.0 |
| **Last updated** | 2026-12-25 |
| **Related** | [01 · Requirements](01_problem_and_requirements.md), [02 · Architecture](02_architecture.md), [ADR-0008](../adr/0008-trip-matching-strategy.md), [Live-feed discovery notebook](../../notebooks/00_rt_feed_discovery.ipynb) |

## 1. Table inventory

Every object lives in catalog `transit`. The grain states what exactly one row represents.

The feed's `trip_id` cannot identify a journey (F1, F15, F16), so the model has two units of its own:
- a **fragment**: one continuous run of one vehicle under one feed `trip_id`, verified against its route's shape;
- a **journey**: consecutive verified fragments of one vehicle on one route and direction, stitched together.

Stop arrivals belong to journeys. A journey is linked to a scheduled trip only when exactly one fits (ADR-0008).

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
| `ref.route_shapes` | one shape used by one route in one timetable version, with its terminals and stop order |
| `ref.service_days` | one service pattern active on one date |
| `ref.holidays` | one public holiday date (maintained manually) |

### silver: cleaned, typed, deduplicated, verified
| Table | Grain (one row = …) |
|---|---|
| `silver.vehicle_positions` | one unique GPS report: one vehicle at one vehicle timestamp |
| `silver.vehicle_positions_quarantine` | one rejected bronze record, with the reason |
| `silver.vehicle_fragments` | one continuous run of one vehicle under one feed trip_id, with its verification status |
| `silver.weather_hourly` | one hour of Delhi weather (latest value per hour) |

### gold: business-ready (star schema)
| Table | Type | Grain (one row = …) |
|---|---|---|
| `gold.fact_journey` | Fact | one reconstructed journey: one vehicle on one route and direction, with its schedule match status |
| `gold.fact_stop_arrival` | Fact | one journey at one stop of its route, status provisional or final |
| `gold.fact_bunching_event` | Fact | one pair of same-route buses reaching a stop within 2 minutes |
| `gold.dim_route` | Dimension | one route (current and past versions) |
| `gold.dim_stop` | Dimension | one stop (current and past versions) |
| `gold.dim_date_hour` | Dimension | one hour of one date, with day-of-week, holiday and weather attributes |
| `gold.mart_headway_daily` | Mart | one route and direction at one stop, per hour of day, on one service date |
| `gold.mart_route_otp_daily` | Mart | one route on one service date, per hour of day (matched journeys only) |
| `gold.mart_segment_travel_daily` | Mart | one segment (consecutive stop pair) of one route on one service date |
| `gold.delay_predictions` | Fact | one prediction for one scheduled trip run at one stop, from one scoring run |

### ml
| Object | Grain / contents |
|---|---|
| `ml.features_stop_delay` | one scheduled trip run at one stop, with features as known at prediction time |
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

`fragment_id` and `journey_id` are built from the vehicle and the timestamp of its first position
(`vehicle_id` + `_` + epoch seconds), so the same data always produces the same IDs. Because the nightly job replaces
a whole service date at once, an ID that changes after late data arrives cannot leave duplicates behind.

### 2.1 Primary keys
| Table | Primary key | Note |
|---|---|---|
| `bronze.vehicle_positions` | `source_file`, `entity_index` | Technical key: duplicates across snapshots are kept by design |
| `bronze.poll_log` | `poll_started_at`, `attempt` | One row per attempt, including the retry within the minute |
| `bronze.weather_hourly` | `source_file`, `weather_hour` | |
| `ref.feed_versions` | `feed_version_id` | |
| `ref.routes` | `feed_version_id`, `route_id` | Same pattern for every ref table: version + natural key |
| `ref.trips` | `feed_version_id`, `trip_id` | |
| `ref.stops` | `feed_version_id`, `stop_id` | |
| `ref.stop_times` | `feed_version_id`, `trip_id`, `stop_sequence` | |
| `ref.shapes` | `feed_version_id`, `shape_id`, `shape_pt_sequence` | |
| `ref.route_shapes` | `feed_version_id`, `route_id`, `shape_id` | |
| `ref.service_days` | `feed_version_id`, `service_id`, `service_date` | |
| `ref.holidays` | `holiday_date` | |
| `silver.vehicle_positions` | `vehicle_id`, `vehicle_ts` | Deduplication key (FR-20); duplicates arise only across polls (F8) |
| `silver.vehicle_positions_quarantine` | `source_file`, `entity_index`, `reject_reason` | |
| `silver.vehicle_fragments` | `fragment_id` | |
| `silver.weather_hourly` | `weather_hour` | |
| `gold.fact_journey` | `journey_id` | |
| `gold.fact_stop_arrival` | `journey_id`, `stop_sequence` | `stop_sequence` follows the journey's route shape (`ref.route_shapes`) |
| `gold.fact_bunching_event` | `route_id`, `stop_id`, `service_date`, `leader_journey_id`, `follower_journey_id` | |
| `gold.dim_route` | `feed_version_id`, `route_id` | |
| `gold.dim_stop` | `feed_version_id`, `stop_id` | |
| `gold.dim_date_hour` | `date_hour` | |
| `gold.mart_headway_daily` | `route_id`, `stop_id`, `service_date`, `hour_of_day` | `route_id` already carries the direction (UP and DOWN are separate routes) |
| `gold.mart_route_otp_daily` | `route_id`, `service_date`, `hour_of_day` | |
| `gold.mart_segment_travel_daily` | `route_id`, `from_stop_sequence`, `service_date` | Segment = consecutive stops |
| `gold.delay_predictions` | `prediction_ts`, `trip_id`, `service_date`, `stop_sequence` | Several scoring runs per stop; `trip_id` is a timetable trip |
| `ml.features_stop_delay` | `trip_id`, `service_date`, `stop_sequence` | Training rows come from matched journeys |
| `ops.dq_results` | `run_id`, `check_name` | |
| `ops.pipeline_runs` | `run_id`, `task_name` | |
| `ops.model_metrics` | `model_version`, `eval_date` | |

### 2.2 Gold relationships (star schema)
Facts store `feed_version_id`, so each row joins to the dimension version that was valid on its service date (SCD2).
Predictions are compared with actuals through the journey's matched timetable trip.

```mermaid
erDiagram
  DIM_ROUTE ||--o{ FACT_JOURNEY : "feed_version_id, route_id"
  FACT_JOURNEY ||--o{ FACT_STOP_ARRIVAL : "journey_id"
  DIM_STOP ||--o{ FACT_STOP_ARRIVAL : "feed_version_id, stop_id"
  DIM_DATE_HOUR ||--o{ FACT_STOP_ARRIVAL : "date_hour"
  DIM_ROUTE ||--o{ FACT_BUNCHING_EVENT : "feed_version_id, route_id"
  DIM_STOP ||--o{ FACT_BUNCHING_EVENT : "feed_version_id, stop_id"
  FACT_STOP_ARRIVAL ||--o{ DELAY_PREDICTIONS : "matched_trip_id, service_date, stop_sequence"
```

## 3. Column definitions

Types are Spark SQL types. TIMESTAMP values are stored as instants (UTC) and displayed in Asia/Kolkata.
Columns starting with `_` are pipeline metadata (lineage).

Bronze and silver columns are confirmed against the live Delhi feed (F4, F5, F6). Fields the standard defines but the
feed leaves empty (`bearing`, `stop_id`) are kept in bronze so a future change in the feed is captured.

### 3.1 `bronze.vehicle_positions`: as received, source types kept
| Column | Type | Null? | Description / source |
|---|---|---|---|
| `source_file` | STRING | No | Path of the raw `.pb` file |
| `entity_index` | INT | No | Position of the entity within the snapshot |
| `feed_ts` | BIGINT | Yes | `header.timestamp`: when the snapshot was generated (epoch seconds, UTC) |
| `entity_id` | STRING | Yes | `entity.id` |
| `vehicle_id` | STRING | Yes | `vehicle.vehicle.id` (registration number) |
| `vehicle_label` | STRING | Yes | `vehicle.vehicle.label` (same as `vehicle_id` in the Delhi feed) |
| `trip_id` | STRING | Yes | `vehicle.trip.trip_id` (feed format `ROUTE_HH_MM_N`, never a timetable trip_id, F1) |
| `route_id` | STRING | Yes | `vehicle.trip.route_id` |
| `trip_start_date` | STRING | Yes | `vehicle.trip.start_date`, as sent (YYYYMMDD) |
| `trip_start_time` | STRING | Yes | `vehicle.trip.start_time`, as sent (HH:MM:SS): when the provider started the trip instance (F9) |
| `schedule_relationship` | STRING | Yes | `vehicle.trip.schedule_relationship` (always `ADDED` in discovery) |
| `latitude`, `longitude` | DOUBLE | Yes | `vehicle.position` |
| `speed_mps` | DOUBLE | Yes | `vehicle.position.speed`, metres per second (confirmed, F5) |
| `bearing` | DOUBLE | Yes | `vehicle.position.bearing` (degrees; empty in the Delhi feed, F4) |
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
| `staleness_s` | INT | No | `feed_ts − vehicle_ts` in seconds; negative when the device clock runs ahead |
| `is_future_skew` | BOOLEAN | No | True when `vehicle_ts` is 1 to 90 s ahead of `feed_ts` (device clock skew, kept; F6) |
| `trip_id`, `route_id` | STRING | Yes | Feed values, kept as hints; null when not provided |
| `trip_start_date` | DATE | Yes | Parsed from bronze |
| `latitude`, `longitude` | DOUBLE | No | Validated: within the stops' bounding box plus margin |
| `speed_mps` | DOUBLE | Yes | Set to null above 30 m/s (GPS glitch, F5); the position itself is kept |
| `h3_cell` | BIGINT | No | H3 index (resolution 10) of the position, to find candidate stops quickly |
| `event_date` | DATE | No | `vehicle_ts` date in Asia/Kolkata; used for clustering |
| `_source_file` | STRING | No | Lineage back to the raw file |
| `_processed_at` | TIMESTAMP | No | When the row was written to silver |

### 3.3 `silver.vehicle_fragments`: one continuous run under one feed trip_id
A new fragment starts whenever a vehicle's feed `trip_id` changes. Fragments are classified, never deleted, so the
shape verification rate (M9) is a simple count and a recalibrated threshold (OQ-10) only needs a recomputation.

| Column | Type | Null? | Description |
|---|---|---|---|
| `fragment_id` | STRING | No | `vehicle_id` + `_` + epoch seconds of `first_ts` |
| `vehicle_id` | STRING | No | |
| `trip_id`, `route_id` | STRING | Yes | Feed values for this fragment |
| `feed_version_id` | STRING | Yes | Timetable version valid on `event_date`; null if the route is not in it |
| `first_ts`, `last_ts` | TIMESTAMP | No | First and last position of the fragment |
| `n_positions` | INT | No | Positions in the fragment |
| `radius_m` | DOUBLE | No | Largest distance from the first position |
| `matched_shape_id` | STRING | Yes | Shape of the route that the track follows best |
| `pct_within_shape` | DOUBLE | Yes | Share of positions within the shape distance (100 m, OQ-10) of `matched_shape_id` |
| `verification_status` | STRING | No | `VERIFIED`, `STATIONARY` (radius ≤ 300 m), `ROUTE_SHAPE_MISMATCH`, `ROUTE_NOT_IN_STATIC` |
| `event_date` | DATE | No | Date of `first_ts` in Asia/Kolkata |
| `_processed_at` | TIMESTAMP | No | When the row was written |

### 3.4 `gold.fact_journey`: one reconstructed journey
Verified fragments of the same vehicle are stitched into one journey while the route stays the same and the gap
between fragments is small (DM-06). A direction flip (UP and DOWN) or a long gap starts a new journey.

| Column | Type | Null? | Description |
|---|---|---|---|
| `journey_id` | STRING | No | `vehicle_id` + `_` + epoch seconds of `start_ts` |
| `service_date` | DATE | No | The matched trip's service date; if unmatched, the IST date of `start_ts` minus 4 hours (service days end around 04:00, DM-07) |
| `vehicle_id` | STRING | No | |
| `route_id` | STRING | No | Verified route |
| `direction` | STRING | Yes | `UP` or `DOWN`, parsed from the route name (FR-22) |
| `feed_version_id` | STRING | No | Timetable version valid on `service_date` |
| `matched_shape_id` | STRING | No | |
| `start_ts`, `end_ts` | TIMESTAMP | No | First and last position of the journey |
| `fragment_count` | INT | No | Fragments stitched into the journey |
| `stops_passed`, `stops_detected` | INT | No | Stops of the route passed, and those with a detected arrival (M4) |
| `match_status` | STRING | No | `MATCHED` (exactly one scheduled trip fits), `AMBIGUOUS` (several fit), `NO_CANDIDATE` (none fits) |
| `matched_trip_id` | STRING | Yes | Timetable trip; only when `match_status = MATCHED` |
| `status` | STRING | No | `provisional` or `final` (ADR-0005) |
| `_computed_at` | TIMESTAMP | No | When the row was computed |

### 3.5 `gold.fact_stop_arrival`: one journey at one stop
| Column | Type | Null? | Description / source |
|---|---|---|---|
| `journey_id` | STRING | No | Key |
| `stop_sequence` | INT | No | Key: order of the stop along the journey's shape (`ref.route_shapes`) |
| `service_date` | DATE | No | From the journey |
| `feed_version_id` | STRING | No | Timetable version valid on `service_date` |
| `route_id`, `stop_id` | STRING | No | |
| `direction` | STRING | Yes | From the journey |
| `vehicle_id` | STRING | No | Bus that served the stop |
| `actual_arrival_ts` | TIMESTAMP | Yes | **Null = arrival not detected** |
| `arrival_method` | STRING | Yes | `interpolated` (between the positions before and after the stop, F14) or `closest_position` |
| `distance_to_stop_m` | DOUBLE | Yes | Distance from the stop of the closest position |
| `matched_trip_id` | STRING | Yes | From the journey; null unless matched |
| `scheduled_arrival_ts` | TIMESTAMP | Yes | Matched journeys only: service_date midnight (IST) + scheduled seconds (FR-21) |
| `delay_s` | INT | Yes | `actual − scheduled` in seconds; null when not detected or not matched |
| `is_on_time` | BOOLEAN | Yes | `delay_s` between −60 and +300 (document 01, §5) |
| `status` | STRING | No | `provisional` or `final` (ADR-0005) |
| `_computed_at` | TIMESTAMP | No | When the row was computed |

### 3.6 `bronze.poll_log`
Columns follow the prototype poller (`ingestion/poll_local.py`).

| Column | Type | Null? | Description |
|---|---|---|---|
| `poll_started_at` | TIMESTAMP | No | When the poll began |
| `attempt` | INT | No | 1 = first try, 2 = retry within the same minute (FR-02) |
| `status` | STRING | No | `ok`, `parse_error`, `error` (temporary) or `fatal` (retrying will not help) |
| `http_status` | INT | Yes | Null when no response was received |
| `bytes` | INT | No | Size of the saved snapshot (0 when nothing was saved) |
| `entity_count` | INT | Yes | Vehicles in the snapshot |
| `feed_ts` | BIGINT | Yes | `header.timestamp` of the snapshot |
| `duration_ms` | INT | No | Time taken by the attempt |
| `raw_file` | STRING | Yes | Key of the saved snapshot |
| `error` | STRING | Yes | Error message, never containing the URL or key |

### 3.7 Reference tables (`ref.*`)
All `ref` tables keep the GTFS source columns (IDs as STRING) plus `feed_version_id`. Additions:

| Table | Added / derived columns |
|---|---|
| `ref.feed_versions` | `feed_version_id` (first 12 characters of the ZIP's SHA-256), `operator_feed_version` (e.g. `v32`), `file_sha256`, `source_file`, `valid_from` (DATE), `valid_to` (DATE, null = current), `loaded_at` |
| `ref.routes` | `direction` (`UP` / `DOWN` / null, FR-22), `route_base_name` (name without the direction suffix, to detect direction flips), `is_stl` (BOOLEAN) |
| `ref.trips` | `trip_type` (`FULL` / `SHORT`, parsed from `trip_id`), `start_secs` (INT, first stop's departure from `ref.stop_times`, never parsed from the ID) |
| `ref.stop_times` | `arrival_secs`, `departure_secs` (INT, seconds since service-day start, FR-21) |
| `ref.stops` | `latitude`, `longitude` (DOUBLE), `h3_cell` (BIGINT, resolution 10) |
| `ref.route_shapes` | `route_id`, `shape_id`, `representative_trip_id` (gives the stop order), `first_stop_id`, `last_stop_id`, `stop_count` |
| `ref.service_days` | `service_id`, `service_date` (DATE): calendar and calendar_dates expanded to one row per active date |
| `ref.holidays` | `holiday_date` (DATE), `holiday_name` (STRING) |

### 3.8 `silver.vehicle_positions_quarantine`
All bronze columns, plus:
| Column | Type | Null? | Description |
|---|---|---|---|
| `reject_reason` | STRING | No | `PARSE_ERROR`, `NULL_VEHICLE_ID`, `NULL_POSITION`, `OUT_OF_BOUNDS`, `STALE_OVER_600S`, `FUTURE_TS_OVER_90S` |
| `_rejected_at` | TIMESTAMP | No | When the row was quarantined |

### 3.9 `silver.weather_hourly`
| Column | Type | Null? | Description |
|---|---|---|---|
| `weather_hour` | TIMESTAMP | No | Start of the hour |
| `temperature_c` | DOUBLE | Yes | |
| `precipitation_mm` | DOUBLE | Yes | |
| `is_rain` | BOOLEAN | Yes | `precipitation_mm ≥ 0.5` |
| `wind_kmh` | DOUBLE | Yes | |

### 3.10 Gold dimensions
| Table | Columns |
|---|---|
| `gold.dim_route` | `feed_version_id`, `route_id`, `route_short_name`, `route_desc`, `agency_id`, `direction`, `route_base_name`, `is_stl` |
| `gold.dim_stop` | `feed_version_id`, `stop_id`, `stop_code`, `stop_name`, `latitude`, `longitude` |
| `gold.dim_date_hour` | `date_hour` (TIMESTAMP), `date`, `hour_of_day`, `day_of_week`, `is_weekend`, `is_holiday`, `holiday_name`, `precipitation_mm`, `is_rain` |

### 3.11 Gold facts and marts
| Table | Columns |
|---|---|
| `gold.fact_bunching_event` | `route_id`, `stop_id`, `service_date`, `feed_version_id`, `leader_journey_id`, `follower_journey_id`, `leader_arrival_ts`, `follower_arrival_ts`, `headway_s` (INT) |
| `gold.mart_headway_daily` | `route_id`, `stop_id`, `service_date`, `hour_of_day`, `arrivals` (INT), `headways_measured` (INT), `mean_headway_s`, `sd_headway_s`, `headway_cv` (DOUBLE, = sd ÷ mean, document 01 §5), `bunching_count` (INT, headways under 120 s) |
| `gold.mart_route_otp_daily` | `route_id`, `service_date`, `hour_of_day`, `journeys_total`, `journeys_matched` (INT), `trip_match_pct` (DOUBLE, M3), `stops_detected`, `on_time_count` (INT), `on_time_pct` (DOUBLE, = on_time_count ÷ stops_detected, matched journeys only), `median_delay_s`, `p90_delay_s` |
| `gold.mart_segment_travel_daily` | `route_id`, `service_date`, `from_stop_sequence`, `from_stop_id`, `to_stop_id`, `journeys_measured` (INT), `median_travel_s`, `p90_travel_s`, `travel_cv` (DOUBLE) |
| `gold.delay_predictions` | `prediction_ts`, `trip_id`, `service_date`, `stop_sequence`, `as_of_ts`, `model_version`, `predicted_delay_s` (document 06, §5) |

Feature columns of `ml.features_stop_delay` are defined in document 06 (ML design).

### 3.12 Operations tables
| Table | Columns |
|---|---|
| `ops.dq_results` | `run_id`, `check_name`, `table_name`, `severity` (`WARN` / `FAIL`), `metric_value`, `threshold`, `passed` (BOOLEAN), `checked_at` |
| `ops.pipeline_runs` | `run_id`, `job_name`, `task_name`, `run_date`, `status`, `rows_in`, `rows_out`, `rows_quarantined`, `started_at`, `ended_at`, `error_message` |
| `ops.model_metrics` | `model_version`, `eval_date`, `n_predictions`, `mae_s`, `baseline_mae_s`, `improvement_pct` |

## 4. Partitioning and clustering

Large tables use Delta liquid clustering (`CLUSTER BY`) on the columns most queries filter on, so the engine reads
only the relevant files (data skipping). No table uses Hive-style partitioning: daily volumes (about 5 M silver rows,
under 1 GB, F13) are too small for it and would create many small files. Small tables (ref, dimensions, ops) are not
clustered. Clustered tables are maintained with `OPTIMIZE` in the nightly job.

| Table | Cluster by | Why |
|---|---|---|
| `bronze.vehicle_positions` | `_ingested_at` date | Incremental reads and re-processing by ingestion time |
| `silver.vehicle_positions` | `event_date`, `vehicle_id` | Fragments are built one vehicle track at a time |
| `silver.vehicle_positions_quarantine` | none | Small by design (target ≤ 2% of rows) |
| `silver.vehicle_fragments` | `event_date` | Read one date at a time |
| `gold.fact_journey` | `service_date`, `route_id` | Nightly replace by service date; filtered by route |
| `gold.fact_stop_arrival` | `service_date`, `route_id` | Nightly replace by service date; dashboards filter by route and date |
| `gold.fact_bunching_event` | `service_date` | Filtered by date range |
| `gold.mart_*` | `service_date` | Dashboards filter by date range |
| `gold.delay_predictions` | `service_date`, `prediction_ts` | Accuracy checks compare one service date at a time |
| `ref.*`, `gold.dim_*`, `ops.*` | none | Small tables: thousands to a few million rows |

## 5. Open questions

| ID | Question | Affects | Status |
|---|---|---|---|
| DM-01 | Which GTFS-Realtime fields does the Delhi feed actually fill? | Bronze and silver columns (3.1, 3.2) | **Resolved:** trip fields, position, speed, timestamp and vehicle id 100%; bearing and stop_id never (F4) |
| DM-02 | Do live route_ids and trip_ids use the same values as `ref.routes` and `ref.trips`? | Trip matching | **Resolved:** trip_ids never (F1); route_ids mostly (1,285 of 1,343, F2). Matching redesigned (ADR-0008) |
| DM-03 | Is `vehicle_id` stable across days (one physical bus = one ID)? | Vehicle-level analysis | Open: compare vehicle IDs across days |
| DM-04 | Are a 75 m arrival radius and H3 resolution 10 suitable for stops as close as ~30 s apart? | `fact_stop_arrival` accuracy (M4) | **Superseded:** arrivals are interpolated between positions (F14); the shape distance is calibrated under OQ-10 |
| DM-05 | Does liquid clustering plus nightly OPTIMIZE fit the Free Edition daily compute quota? | Section 4 | Open: measure in the first weeks of running |
| DM-06 | What gap between fragments still counts as one journey? | Journey stitching (3.4) | Open: start from the discovery figures (median gap 70 s, 92.7% of changes within 1 km, cell 8) and calibrate with OQ-10 |
| DM-07 | Is "start time minus 4 hours" the right service date for unmatched journeys? | `service_date` of unmatched journeys | Open: check against matched journeys, whose service date is known |

## Change log

| Version | Date | Changes |
|---|---|---|
| v0.1 | 2026-12-21 | First draft |
| v1.0 | 2026-12-25 | Updated from live-feed discovery (PR #10) and ADR-0008: fragments and journeys as the units of analysis; `fact_stop_arrival` keyed by journey; new `silver.vehicle_fragments`, `gold.fact_journey`, `gold.mart_headway_daily`, `ref.route_shapes`; segment mart measures travel time; bronze gains `trip_start_time`; silver gains `is_future_skew` and `FUTURE_TS_OVER_90S`; poll log aligned with the prototype poller; open questions resolved or added |