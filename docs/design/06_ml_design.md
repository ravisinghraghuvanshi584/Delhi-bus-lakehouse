# 06 · ML Design

| | |
|---|---|
| **Project** | Delhi Bus Reliability Lakehouse |
| **Author** | Ravi Singh Raghuvanshi |
| **Status** | v1.0 |
| **Last updated** | 2026-12-25 |
| **Related** | [01 · Requirements (BQ-6, BQ-7, M7)](01_problem_and_requirements.md), [02 · Architecture](02_architecture.md), [03 · Data Model](03_data_model.md), [ADR-0006](../adr/0006-batch-scoring-not-serving.md), [ADR-0008](../adr/0008-trip-matching-strategy.md) |

## 1. Problem framing

**Why not predict delays of buses already running?** Silver data can be up to 90 minutes old and scoring runs hourly
(document 02, §3.1). A bus already on the road would usually reach the predicted stop before the prediction is
published. Real-time prediction would need streaming and model serving, which this project rules out to stay free
(ADR-0004, ADR-0006). The problem is therefore framed for trips that have not started yet.

| Item | Decision |
|---|---|
| **Task** | Regression |
| **Target** | `delay_s` at a stop: actual arrival minus scheduled arrival, from `gold.fact_stop_arrival` rows of journeys with `match_status = MATCHED` and `status = final` |
| **Unit of prediction** | One stop of one scheduled trip run (timetable `trip_id`, `service_date`, `stop_sequence`) |
| **Prediction time** | The hourly scoring run |
| **Horizon** | Trip runs scheduled to start 60 to 180 minutes after the prediction time |
| **Eligible routes** | Route and hour-of-day combinations whose trip match rate (M3) was at least 50% over the training window (§1.1) |
| **Allowed features** | Only information available at prediction time: timetable, calendar, history up to the latest silver data, and the weather forecast |
| **Baseline** | Median `delay_s` for the same route, stop, hour of day and day type (weekday / weekend) over the previous 28 days |
| **Primary metric** | MAE in seconds, on a time-based test set of matched journeys |
| **Success** | MAE at least 15% lower than the baseline (M7) |
| **Secondary metrics** | MAE by hour of day and by route; share of predictions within ±2 min |

### 1.1 Label availability and selection bias
Delay labels exist only for journeys matched to exactly one scheduled trip (ADR-0008). Badly delayed buses are the
hardest to match, because they are far from any scheduled time, so matched journeys are likely to be more punctual
than the fleet as a whole. A model trained on them would under-predict delay, and an evaluation on the same subset
would not reveal it.

The bias cannot be removed, because the delays of unmatched journeys are unknown. It is handled in three ways:
1. **Reduce it in the features:** recent-conditions features come from all verified journeys (travel times and
   headways need no timetable match), not only from matched ones (§2).
2. **Limit the model to representative data:** training and predictions cover only eligible route-hours, where at
   least 50% of journeys match, so the labelled set is most of the service rather than a minority (MLQ-05).
3. **Measure and disclose it:** compare matched and unmatched journeys on the measures both have (segment travel times,
   headways); report accuracy as "on matched journeys" and state the limitation (MLQ-04).

## 2. Features

Every feature is computed as of the row's prediction time (`as_of_ts`). For training rows,
`as_of_ts` = scheduled trip start − 120 min, the middle of the horizon. One feature module in `src/transit/features.py`
is used by both training and scoring, to avoid train/serve skew.

| Group | Feature | Source | Known at prediction time because… |
|---|---|---|---|
| Timetable | `route_id`, `agency_id`, `trip_type` (FULL/SHORT), `stop_sequence`, `stops_in_trip` | `ref.*` | The timetable is published in advance |
| Timetable | `scheduled_hour`, `scheduled_min_from_trip_start_s` | `ref.stop_times` | As above |
| Calendar | `day_of_week`, `is_weekend`, `is_public_holiday` | `gold.dim_date_hour` | The calendar is known in advance |
| History | `hist_median_delay_s` (route, stop, hour, day type, 28 days, matched journeys) | `gold.fact_stop_arrival` | Uses only arrivals before `as_of_ts` |
| History | `hist_p90_delay_s` (same grouping, 28 days) | `gold.fact_stop_arrival` | As above |
| History | `route_median_delay_7d_s` | `gold.fact_stop_arrival` | As above |
| History | `route_match_rate_28d` (share of the route's journeys matched, 28 days) | `gold.fact_journey` | As above; lets the model see how representative a route's labels are |
| Recent | `route_travel_ratio_recent` (segment travel times over the last 3 hours of available data, divided by their 28-day median; all verified journeys) | Provisional `gold.fact_stop_arrival` | Uses only arrivals before `as_of_ts`; needs no timetable match |
| Recent | `route_headway_cv_recent` (headway regularity over the last 3 hours; all verified journeys) | Provisional `gold.fact_stop_arrival` | As above |
| Weather | `forecast_precip_mm`, `forecast_temp_c`, `forecast_is_rain` for the scheduled hour | `bronze.weather` (forecast as stored at `as_of_ts`) | The forecast is fetched hourly and stored with its fetch time |

**Not allowed:** anything observed during the trip run (positions, delays at earlier stops of the same trip run),
observed weather, and aggregates that include data after `as_of_ts`.

## 3. Training data and split

- **Training table:** `ml.training_set`, one row per detected stop arrival of a final, matched journey on an eligible
  route-hour, with features as of `as_of_ts` and the label `delay_s`. Stops with no detected arrival (null `delay_s`)
  are excluded.
- **Time-based split**, never random:

| Set | Data | Use |
|---|---|---|
| Train | Oldest weeks, up to week N−3 | Fit the model |
| Validation | Week N−2 | Tune hyperparameters, compare against the baseline |
| Test | Last week (N) | One final evaluation, reported in `ops.model_metrics` |

- **One-day gap** between sets, so trips running past midnight and recent-history features don't overlap two sets.
- **Minimum history:** training starts only once 6 weeks of final arrivals exist (28 days of history features plus the
  validation and test weeks).
- **Fair comparison:** the model and the baseline are always evaluated on the same test rows.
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
- **Input:** trip runs on eligible route-hours scheduled to start 60 to 180 minutes after the run, with features
  computed by `src/transit/features.py`.
- **Output:** `gold.delay_predictions`, one row per scheduled stop: `predicted_delay_s`, `model_version`,
  `prediction_ts`, `as_of_ts`. Written with write-audit-publish; DQ-40 must pass.
- **Ineligible routes:** no prediction is published, rather than one trained on unrepresentative labels.
- **Fallback:** if no champion exists yet (first 6 weeks) or the model fails to load, the baseline prediction is
  written instead, with `model_version = 'baseline'`. Consumers always get a prediction for eligible routes.

## 6. Monitoring

| What | How | Where | Action |
|---|---|---|---|
| Live accuracy | Nightly: join yesterday's predictions to final actual delays of matched journeys; MAE for model and baseline | `ops.model_metrics` | WARN (DQ-41) if the model is less than 15% better than the baseline for 3 days in a row |
| Evaluation coverage | Share of yesterday's predictions whose trip was later matched by a journey, so the prediction could be checked | `ops.model_metrics` | Record; investigate if it falls, since unchecked predictions hide accuracy problems |
| Eligibility | Share of all scheduled trips in the horizon that are on eligible route-hours | `ops.model_metrics` | Record; shows how much of the service the model covers |
| Feature drift | Weekly: compare this week's feature distributions with the training data (e.g. median, share of rain hours) | `ops.model_metrics` | Investigate; retrain early if needed |
| Prediction coverage | Share of scheduled stops on eligible route-hours in the horizon that received a prediction | `ops.dq_results` | WARN below 95% |
| Fallback usage | Share of predictions from the baseline | `ops.model_metrics` | Investigate if above 0% after a champion exists |

## 7. Open questions

| ID | Question | Resolution |
|---|---|---|
| MLQ-01 | Forecast features need stored forecast history. Does Open-Meteo provide past forecasts, or do we wait until enough forecasts are stored? | Check Open-Meteo's historical-forecast data during the build; otherwise train without weather until 6 weeks are stored |
| MLQ-02 | Is the trip match rate high enough to give enough training rows per route? | Partly answered: before route verification, only 64.5% of buses started within 5 minutes of a scheduled start (F10). The real `MATCHED` rate per route is measured in the first 2 weeks of running (DQ-33) |
| MLQ-03 | Does a 6-week training window cover enough variety (holidays, rain)? | Review after the first retrains; extend the window as data grows |
| MLQ-04 | How strong is the selection bias between matched and unmatched journeys? | After 2 weeks: compare their segment travel times and headways on the same routes and hours |
| MLQ-05 | Is 50% the right eligibility threshold? | Choose from MLQ-02 and MLQ-04 results: high enough for representative labels, low enough to cover useful routes |

## Change log

| Version | Date | Changes |
|---|---|---|
| v0.1 | 2026-12-22 | First draft |
| v1.0 | 2026-12-25 | Updated from live-feed discovery (PR #10) and ADR-0008: labels from matched journeys only; §1.1 selection bias and how it is handled; eligible route-hours; recent features from all verified journeys (travel ratio, headway regularity); route match rate feature; fair comparison rule; no predictions for ineligible routes; evaluation coverage and eligibility monitoring; MLQ-02 updated, MLQ-04 and MLQ-05 added |