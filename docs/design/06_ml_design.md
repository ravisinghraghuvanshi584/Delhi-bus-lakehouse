# 06 · ML Design

| | |
|---|---|
| **Project** | Delhi Bus Reliability Lakehouse |
| **Author** | Ravi Singh Raghuvanshi |
| **Status** | Draft v0.1 |
| **Last updated** | 2026-12-22 |
| **Related** | [01 · Requirements (BQ-6, BQ-7, M7)](01_problem_and_requirements.md), [02 · Architecture](02_architecture.md), [03 · Data Model](03_data_model.md), [ADR-0006](../adr/0006-batch-scoring-not-serving.md) |

## 1. Problem framing

**Why not predict delays of buses already running?** Silver data can be up to 90 minutes old and scoring runs hourly
(document 02, §3.1). A bus already on the road would usually reach the predicted stop before the prediction is
published. Real-time prediction would need streaming and model serving, which this project rules out to stay free
(ADR-0004, ADR-0006). The problem is therefore framed for trips that have not started yet.

| Item | Decision |
|---|---|
| **Task** | Regression |
| **Target** | `delay_s` at a stop: actual arrival minus scheduled arrival, from `gold.fact_stop_arrival` with `status = final` |
| **Unit of prediction** | One planned stop of one trip run (`trip_id`, `service_date`, `stop_sequence`) |
| **Prediction time** | The hourly scoring run |
| **Horizon** | Trip runs scheduled to start 60 to 180 minutes after the prediction time |
| **Allowed features** | Only information available at prediction time: timetable, calendar, history up to the latest silver data, and the weather forecast |
| **Baseline** | Median `delay_s` for the same route, stop, hour of day and day type (weekday / weekend) over the previous 28 days |
| **Primary metric** | MAE in seconds, on a time-based test set |
| **Success** | MAE at least 15% lower than the baseline (M7) |
| **Secondary metrics** | MAE by hour of day and by route; share of predictions within ±2 min |