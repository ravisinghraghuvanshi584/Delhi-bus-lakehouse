# ADR-0002: Use Databricks Free Edition with an S3 buffer and an hourly bridge

- **Status:** Accepted
- **Date:** 2026-12-21
- **Related:** [02 · Architecture §7 (D2)](../design/02_architecture.md), C-01, C-03, NFR-04

## Context
The budget is USD 0 (C-01). Databricks Free Edition cannot call external APIs or read our own S3 bucket (C-03),
so it cannot ingest the Delhi feed or read files that AWS writes.

## Options considered
1. **Paid Databricks workspace**: Auto Loader reads S3 directly; no bridge; breaks the USD 0 budget.
2. **Free Edition with manual uploads**: free, but not automated; impossible at 1,440 files per day.
3. **Free Edition + S3 buffer + scheduled bridge**: free and automated; adds a component and latency.

## Decision
Land raw files in S3, and copy them hourly into Unity Catalog volumes with a GitHub Actions workflow.

## Consequences
- **Positive:** fully automated at USD 0; the S3 buffer decouples ingestion from processing, giving 14 days
  to recover from bridge or Databricks outages without data loss.
- **Negative:** adds up to ~60 minutes of latency (§3.1); one more component to monitor; a Databricks
  token must be renewed before it expires.
- **Follow-ups:** alert when no new files reach the volume for 2 hours; if the project moves to a paid
  workspace, supersede this ADR and let Auto Loader read S3 directly.