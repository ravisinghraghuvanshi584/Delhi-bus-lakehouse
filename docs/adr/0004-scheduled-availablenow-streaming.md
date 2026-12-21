# ADR-0004: Use Structured Streaming with the availableNow trigger on a schedule

- **Status:** Accepted
- **Date:** 2026-12-21
- **Related:** [02 · Architecture §7 (D4)](../design/02_architecture.md), FR-41, C-04

## Context
New raw files arrive continuously. Each file must be processed exactly once, even across failures and
re-runs, while staying within the Free Edition daily compute quota (C-04).

## Options considered
1. **Continuously running stream**: lowest latency, but compute runs all day and exhausts the quota.
2. **Plain batch jobs**: cheap, but the pipeline must track processed files itself, which is error-prone.
3. **Structured Streaming with availableNow, run on a schedule**: processes everything new, then stops;
   checkpoints record which files were processed.

## Decision
Bronze and silver use Auto Loader / Structured Streaming with the availableNow trigger, run by the hourly job.

## Consequences
- **Positive:** exactly-once file processing via checkpoints; a missed run simply catches up on the next one; batch-level cost.
- **Negative:** latency is bounded by the job schedule (hourly), not seconds.
- **Follow-ups:** checkpoints in `transit.raw.checkpoints` must never be deleted by hand; schema changes
  must be planned with checkpoint compatibility in mind.