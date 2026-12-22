# 04 · Layer Rules & Conventions

| | |
|---|---|
| **Project** | Delhi Bus Reliability Lakehouse |
| **Author** | Ravi Singh Raghuvanshi |
| **Status** | Draft v0.1 |
| **Last updated** | 2026-12-22 |
| **Related** | [02 · Architecture](02_architecture.md), [03 · Data Model](03_data_model.md) |

## 1. Layer rules

**Dependency rule:** each layer reads only from the layer directly below it (raw → bronze → silver → gold), plus `ref`
for timetable lookups. No layer skips a level: gold never reads bronze or raw directly.

| Layer | Purpose | Allowed | Not allowed | Write mode |
|---|---|---|---|---|
| **raw** | Immutable source files | Add new files with deterministic names | Editing, deleting (except the S3 lifecycle rule), transforming | New file per snapshot |
| **bronze** | Faithful, queryable copy of raw | Decode, add `_` metadata, flag parse errors | Filtering rows, deduplication, changing values, business logic | Append-only (Auto Loader) |
| **ref** | Versioned timetable | Typing, derived columns (direction, seconds), new version rows | Overwriting or deleting older versions | SCD2 MERGE: add the new version, close the previous `valid_to` |
| **silver** | Clean, typed, trustworthy data | Type conversion, deduplication, validation, quarantine, source-level enrichment (H3 cell, event date) | Silent row drops, aggregations, business definitions (e.g. "on time") | MERGE on the natural key |
| **gold** | Business-ready answers | Business logic (delay, on-time definition), joins, aggregations, marts | Reading bronze or raw, rows that failed data-quality checks | Final: `replaceWhere` by `service_date`; provisional: MERGE |
| **ml** | Features, predictions, model metrics | Point-in-time feature building from gold | Using any information from after the prediction time | MERGE / append per scoring run |
| **ops** | Pipeline metadata | Recording runs, DQ results, model metrics | Business data | Append-only |