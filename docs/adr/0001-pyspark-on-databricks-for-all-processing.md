# ADR-0001: Use PySpark on Databricks for all data processing

- **Status:** Accepted
- **Date:** 2026-12-21
- **Related:** [02 · Architecture §7 (D1)](../design/02_architecture.md), NFR-01, NFR-02, FR-41, C-04

## Context
The live GTFS-Realtime feed adds about 3.3 million vehicle positions per day (≈ 200 million in two months),
rising to ≈ 5 million per day once DTC buses join the feed (NFR-01, NFR-02). The pipeline must process
only new data each hour, write results atomically so a failed run never leaves partial tables, and allow
any past date to be re-processed without duplicates (FR-41). Initial profiling of the static timetable was
done in pandas, which raised the question of which engine the project should standardise on.

## Options considered
1. **pandas on a laptop**: familiar and fast for small files; limited by memory, no incremental
   processing, no atomic table writes, no scheduling.
2. **Polars or DuckDB on a laptop**: faster than Spark for a single day of data; still single-machine,
   and would need extra tooling for incremental loads, table storage and scheduling.
3. **PySpark on Databricks**: scales across the full history; incremental processing (Auto Loader,
   Structured Streaming checkpoints), atomic Delta writes and scheduled jobs are built in; free on
   Databricks Free Edition.

## Decision
Use PySpark on Databricks for all data processing, from exploration through production, so the same code
moves from notebook to pipeline without a rewrite.

## Consequences
- **Positive:** handles growth to full-city volume with no architecture change; incremental, atomic and
  re-runnable processing out of the box; one platform for processing, storage and scheduling.
- **Negative:** Spark's startup and coordination overhead makes small jobs slower than single-machine tools;
  work must fit the Free Edition daily compute quota (C-04); the earlier pandas exploration was discarded.
- **Follow-ups:** all data notebooks live in the Databricks Git folder; static profiling (Step 1) is redone
  in PySpark; job schedules are designed to stay within the quota.