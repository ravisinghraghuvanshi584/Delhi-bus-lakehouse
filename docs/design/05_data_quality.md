# 05 · Data Quality

| | |
|---|---|
| **Project** | Delhi Bus Reliability Lakehouse |
| **Author** | Ravi Singh Raghuvanshi |
| **Status** | Draft v0.1 |
| **Last updated** | 2026-12-22 |
| **Related** | [01 · Requirements §5 (metrics)](01_problem_and_requirements.md), [03 · Data Model](03_data_model.md), [04 · Layer Rules](04_layer_rules_and_conventions.md) |

## 1. Principles

1. **Every task checks what it writes.** Results of every check, pass or fail, are written to `ops.dq_results` (FR-43).
2. **Three levels of response:**

| Level | Scope | Action |
|---|---|---|
| Quarantine | A single invalid row | Row moved to a quarantine table with a reason code; the task continues |
| WARN | A dataset looks suspicious | Recorded and alerted; data is published |
| FAIL | A dataset is wrong | Task stops before publishing; previous good data remains; alert (FR-44) |

3. **Fail-open early, fail-closed late.** Bronze never fails on data problems: it must capture everything, because the
   live feed cannot be replayed. Gold fails closed: no data is better than wrong data.
4. **Write-Audit-Publish for gold.** New results are written to a staging table, checked, and only then published with
   `replaceWhere`. Consumers never see unchecked data.
5. **Thresholds come from document 01 (§5)**, so data quality and success metrics use the same numbers.
6. **Relative checks over fixed ones** where volumes vary: today's row count is compared with the median of the
   previous 7 days, not with a fixed number.