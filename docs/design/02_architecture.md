# 02 · Architecture (High-Level Design)

| | |
|---|---|
| **Project** | Delhi Bus Reliability Lakehouse |
| **Author** | Ravi Singh Raghuvanshi |
| **Status** | Draft v0.1 |
| **Last updated** | 2026-12-21 |
| **Related** | [01 · Problem & Requirements](01_problem_and_requirements.md) |

## 1. Overview

The system collects three external sources, lands them unchanged as files, and refines them in a
lakehouse through layers of increasing quality until they answer the business questions in document 01.

- **Ingestion runs outside Databricks.** Free Edition cannot call external APIs or read our S3 bucket (C-03),
  so small serverless functions on AWS fetch the sources and write raw files to S3.
- **A scheduled bridge** copies new raw files hourly from S3 into Databricks volumes, which hold the
  permanent raw archive (NFR-04).
- **Databricks does all processing** with PySpark: raw files → bronze (parsed) → silver (cleaned) →
  gold (business-ready), with the timetable versioned in a separate reference layer.
- **Outputs** are Delta tables and dashboards for planners, analysts and the pipeline owner, plus
  hourly batch predictions.

```mermaid
flowchart LR
  subgraph SRC["Sources"]
    RT["Delhi GTFS-Realtime API"]
    GT["Delhi static GTFS ZIP"]
    WX["Open-Meteo weather API"]
  end
  subgraph AWS["AWS free tier"]
    LB["Lambda pollers<br/>positions: every 1 min<br/>timetable: daily · weather: hourly"]
    S3[("S3 raw/<br/>14-day transit buffer")]
  end
  GH["GitHub Actions bridge<br/>hourly copy"]
  subgraph DBX["Databricks Free Edition · catalog: transit"]
    VOL[("Volumes<br/>permanent raw archive")]
    BR["bronze<br/>parsed, 1:1 with raw"]
    REF["ref<br/>timetable versions (SCD2)"]
    SV["silver<br/>cleaned, deduplicated"]
    GD["gold<br/>stop arrivals, reliability marts"]
    MLN["ml<br/>features, model, predictions"]
    OPS["ops<br/>data-quality results, run logs"]
  end
  OUT["Dashboards and SQL<br/>planners · analysts · pipeline owner"]

  RT --> LB
  GT --> LB
  WX --> LB
  LB --> S3 --> GH --> VOL
  VOL --> BR --> SV --> GD --> MLN
  VOL --> REF --> GD
  GD --> OUT
  MLN --> OUT
  BR -.-> OPS
  SV -.-> OPS
  OPS --> OUT
```

## 2. Components

## 3. Data flows

## 4. Schedules and orchestration

## 5. Failure handling

## 6. Security

## 7. Alternatives considered

## 8. Open questions