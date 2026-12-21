# ADR-0005: Compute stop arrivals provisionally every hour and finally every night

- **Status:** Accepted
- **Date:** 2026-12-21
- **Related:** [02 · Architecture §4 and AQ-01](../design/02_architecture.md), FR-24, FR-25, FR-34, FR-41

## Context
Hourly predictions need each bus's current delay (FR-34). Accurate stop arrivals need a complete service day,
which only ends around 04:00 the next morning, with data reaching silver about 90 minutes later.

## Options considered
1. **Nightly only**: complete and correct, but predictions would use day-old delays.
2. **Hourly only**: fresh, but would treat incomplete data (trips still running, late files) as final.
3. **Provisional hourly + final nightly**: hourly results for the last 3 hours, replaced by a full nightly recompute.

## Decision
Compute provisional stop arrivals hourly for the last 3 hours, and recompute the whole previous service day
at 06:30, replacing the provisional rows.

## Consequences
- **Positive:** fresh delays for predictions and correct, complete history for reporting and training.
- **Negative:** stop arrivals are computed twice; consumers must know which rows are final.
- **Follow-ups:** the stop-arrivals table carries a status column (provisional / final); reliability marts
  and model training use final rows only; the nightly replace must be idempotent (FR-41).