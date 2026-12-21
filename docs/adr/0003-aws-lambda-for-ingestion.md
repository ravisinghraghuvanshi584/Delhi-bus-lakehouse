# ADR-0003: Run ingestion on AWS Lambda

- **Status:** Accepted
- **Date:** 2026-12-21
- **Related:** [02 · Architecture §7 (D3)](../design/02_architecture.md), FR-01, FR-02, C-01, C-03

## Context
The live feed must be polled every 60 seconds, around the clock (FR-01). A live feed cannot be replayed,
so every missed poll is a permanent gap. Databricks Free Edition cannot call external APIs (C-03).

## Options considered
1. **GitHub Actions scheduled workflow**: free, but schedules run at most every 5 minutes and can be delayed.
2. **Always-on virtual machine**: precise timing, but costs money and needs patching.
3. **Databricks job**: cannot reach the Delhi API on Free Edition.
4. **AWS Lambda on a 1-minute schedule**: precise, serverless, within the always-free request allowance.

## Decision
Run the pollers as AWS Lambda functions triggered every minute (positions), hourly (weather) and daily (timetable).

## Consequences
- **Positive:** no servers to manage; isolated from processing, so Databricks problems never stop data collection.
- **Negative:** tied to the AWS Free plan window (C-02); cold starts add small delays.
- **Follow-ups:** confirm the scheduler and Lambda usage stay within free allowances; poll log and 15-minute gap alert (FR-42).