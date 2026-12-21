# ADR-0006: Score the delay model in hourly batches instead of a real-time endpoint

- **Status:** Accepted
- **Date:** 2026-12-21
- **Related:** [02 · Architecture §7 (D6)](../design/02_architecture.md), FR-34, M7, C-04

## Context
Predictions are needed for upcoming stops. Input data reaches the lakehouse hourly, and Databricks
Free Edition limits model-serving endpoints.

## Options considered
1. **Real-time model-serving endpoint**: answers on request in milliseconds, but its inputs are still up to
   ~90 minutes old, so answers are not fresher; adds an always-on component within Free Edition limits.
2. **Hourly batch scoring into a Delta table**: simple, cheap, and as fresh as the data allows.

## Decision
Score the registered `champion` model hourly and write predictions to `transit.gold.delay_predictions`.

## Consequences
- **Positive:** no serving infrastructure; predictions are queryable with SQL and easy to compare with actuals.
- **Negative:** predictions can be up to ~90 minutes old (known limitation, document 01 §8).
- **Follow-ups:** if freshness requirements tighten, serve the same registered model through an endpoint (no retraining needed).