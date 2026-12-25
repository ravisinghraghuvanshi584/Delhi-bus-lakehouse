# ADR-0008: Verify feed routes against shapes; headway regularity as the primary metric

**Status:** Accepted
**Date:** 2026-12-25
**Evidence:** [`notebooks/00_rt_feed_discovery.ipynb`](../../notebooks/00_rt_feed_discovery.ipynb), findings F1, F2, F9, F10, F14, F15, F16

## Context
The design (documents 03 and 06) assumed live vehicles could be joined to the timetable by `trip_id`.
Discovery on the live feed showed otherwise:
- No live `trip_id` exists in the timetable (0 of 4,583), and 4.3% of live routes are missing from it (F1, F2).
- Matching on the nearest scheduled start reaches only 64.5% within 5 minutes, a fifth of those ambiguous,
  and on frequent routes it biases delay towards zero (F10).
- Trip instances are short: a third are stationary, and moving ones last a median of 20 minutes against
  100-minute timetabled journeys (F15).
- 98% of trip changes also change the route; only half happen near a terminal (F16).
- Vehicles report every 60 to 120 s, so arrivals must be interpolated (F14).

The feed's `trip_id` and `start_time` cannot identify a journey, and its `route_id` is right only part of the time.

## Options
1. **Trust the feed:** use `trip_id` and `route_id` as given. Rejected: contradicted by F1 and F16.
2. **Full map-matching:** ignore `route_id`; match every GPS track to route shapes. Most accurate, but complex
   and too compute-heavy for the Databricks Free Edition daily quota.
3. **Trust but verify:** use `route_id` as a candidate and keep only stop arrivals where the track follows that
   route's shape.
4. **Headway first:** make the gaps between consecutive buses at each stop the primary reliability metric, which
   needs no timetable matching.

## Decision
Options 3 and 4 together.
- **Stop arrivals:** for each vehicle fragment, detect arrivals at the stops of its reported route. An arrival is
  accepted only when the track is within 100 m of the route shape (initial threshold, to calibrate). Arrival time
  is interpolated between the last position before and the first position after the stop.
- **Rejections:** stationary fragments (never more than 0.3 km from their start) produce no arrivals. Fragments that
  do not follow their route's shape are quarantined as `ROUTE_SHAPE_MISMATCH`; routes missing from the timetable as
  `ROUTE_NOT_IN_STATIC`.
- **Primary metric:** headway regularity per route and stop, from accepted arrivals (including bunching, BQ-2).
- **Secondary metric:** schedule delay and OTP, only where a journey matches exactly one scheduled trip within a
  tolerance; always reported with its match rate.

## Consequences
**Positive**
- Every published arrival is verified against geography; feed errors are quarantined with a reason, not hidden.
- The headline metric does not depend on timetable matching, so it covers the whole verified fleet.
- Simple, explainable rules that fit the zero-cost compute budget.

**Negative**
- Arrivals that cannot be verified are lost, lowering coverage; the match rate must always be shown.
- Schedule-based OTP covers only a subset of the fleet.
- Thresholds (100 m, 0.3 km, matching tolerance) are initial guesses until calibrated on more data.

**Follow-up**
- Document 01: headway regularity as the primary metric; OTP secondary with match rate; known limitations (F14).
- Document 03: arrivals keyed by vehicle and fragment rather than `trip_id`; a headway mart; new quarantine reasons.
- Document 05: checks for shape-match rate and stationary share.
- Document 06: the ML target is affected, because delay labels exist only for matched journeys.