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


## 2. Features

Every feature is computed as of the row's prediction time (`as_of_ts`). For training rows,
`as_of_ts` = scheduled trip start − 120 min, the middle of the horizon. One feature module in `src/transit/features.py`
is used by both training and scoring, to avoid train/serve skew.

| Group | Feature | Source | Known at prediction time because… |
|---|---|---|---|
| Timetable | `route_id`, `agency_id`, `trip_type` (FULL/SHORT), `stop_sequence`, `stops_in_trip` | `ref.*` | The timetable is published in advance |
| Timetable | `scheduled_hour`, `scheduled_min_from_trip_start_s` | `ref.stop_times` | As above |
| Calendar | `day_of_week`, `is_weekend`, `is_public_holiday` | `dim_date` | The calendar is known in advance |
| History | `hist_median_delay_s` (route, stop, hour, day type, 28 days) | `gold.fact_stop_arrival` | Uses only arrivals before `as_of_ts` |
| History | `hist_p90_delay_s` (same grouping, 28 days) | `gold.fact_stop_arrival` | As above |
| History | `route_median_delay_7d_s` | `gold.fact_stop_arrival` | As above |
| Recent | `route_median_delay_recent_s` (last 3 hours of available data) | `silver` + provisional arrivals | Uses only data with `vehicle_ts` < `as_of_ts` |
| Weather | `forecast_precip_mm`, `forecast_temp_c`, `forecast_is_rain` for the scheduled hour | `bronze.weather` (forecast as stored at `as_of_ts`) | The forecast is fetched hourly and stored with its fetch time |

**Not allowed:** anything observed during the trip run (positions, delays at earlier stops of the same trip run),
observed weather, and aggregates that include data after `as_of_ts`.

## 3. Training data and split

- **Training table:** `ml.training_set`, one row per planned stop of a final trip run, with features as of `as_of_ts`
  and the label `delay_s`. Rows with no detected arrival (null `delay_s`) are excluded from training.
- **Time-based split**, never random:

| Set | Data | Use |
|---|---|---|
| Train | Oldest weeks, up to week N−3 | Fit the model |
| Validation | Week N−2 | Tune hyperparameters, compare against the baseline |
| Test | Last week (N) | One final evaluation, reported in `ops.model_metrics` |

- **One-day gap** between sets, so trips running past midnight and recent-history features don't overlap two sets.
- **Minimum history:** training starts only once 6 weeks of final arrivals exist (28 days of history features plus the
  validation and test weeks).
- **Production model:** after evaluation, the model is retrained on all available data up to the latest final date,
  by the weekly retrain job (Sundays 07:30 IST).


## 4. Model and training

- **Algorithm:** gradient-boosted trees (`pyspark.ml.regression.GBTRegressor`) on serverless environment version 4 or
  later. They handle mixed numeric and categorical features and non-linear effects (e.g. rain matters more at peak
  hours) without feature scaling. Spark ML keeps the whole pipeline in PySpark.
- **Categorical features** (`route_id`, `agency_id`, `trip_type`) are encoded with `StringIndexer` inside a
  `pyspark.ml.Pipeline`, so the same encoding is saved with the model and reused when scoring.
- **Tracking:** every training run logs parameters, metrics (model MAE, baseline MAE, secondary metrics) and the
  model to MLflow.
- **Registry:** models are registered in Unity Catalog as `transit.ml.delay_model`. The scoring job loads the version
  with the `champion` alias.
- **Promotion (champion/challenger):** the weekly retrain job registers a challenger. It becomes champion only if its
  test MAE is (a) at least 15% better than the baseline (M7) and (b) no worse than the current champion's MAE on the
  same test week. Otherwise the alias stays and the run is recorded as "not promoted".
- **Rollback:** move the `champion` alias back to the previous version.
- **Limits:** Spark ML models on serverless are limited to 100 MB; the number of trees and their depth are capped
  accordingly.

## 5. Batch scoring

- **Job:** `hourly_pipeline`, a scoring task after silver (document 02, §4).
- **Input:** trip runs scheduled to start 60 to 180 minutes after the run, with features computed by
  `src/transit/features.py`.
- **Output:** `gold.delay_predictions`, one row per planned stop: `predicted_delay_s`, `model_version`,
  `prediction_ts`, `as_of_ts`. Written with write-audit-publish; DQ-40 must pass.
- **Fallback:** if no champion exists yet (first 6 weeks) or the model fails to load, the baseline prediction is
  written instead, with `model_version = 'baseline'`. Consumers always get a prediction.

## 6. Monitoring

| What | How | Where | Action |
|---|---|---|---|
| Live accuracy | Nightly: join yesterday's predictions to final actual delays; MAE for model and baseline | `ops.model_metrics` | WARN (DQ-41) if the model is less than 15% better than the baseline for 3 days in a row |
| Feature drift | Weekly: compare this week's feature distributions with the training data (e.g. median, share of rain hours) | `ops.model_metrics` | Investigate; retrain early if needed |
| Prediction coverage | Share of planned stops in the horizon that received a prediction | `ops.dq_results` | WARN below 95% |
| Fallback usage | Share of predictions from the baseline | `ops.model_metrics` | Investigate if above 0% after a champion exists |

## 7. Open questions

| ID | Question | Resolution |
|---|---|---|
| MLQ-01 | Forecast features need stored forecast history. Does Open-Meteo provide past forecasts, or do we wait until enough forecasts are stored? | Check Open-Meteo's historical-forecast data during the build; otherwise train without weather until 6 weeks are stored |
| MLQ-02 | Is the trip match rate (DQ-33) high enough to give enough training rows per route? | After live-feed discovery |
| MLQ-03 | Does a 6-week training window cover enough variety (holidays, rain)? | Review after the first retrains; extend the window as data grows |