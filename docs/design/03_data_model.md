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

## 3. Column definitions

## 4. Partitioning and clustering

## 5. Open questions