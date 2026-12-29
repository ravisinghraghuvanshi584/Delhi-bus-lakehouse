-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Catalog setup
-- MAGIC Creates the schemas and volumes the pipelines need, in catalog `transit`.
-- MAGIC Safe to re-run: every statement uses `IF NOT EXISTS`.

-- COMMAND ----------

USE CATALOG transit;

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS raw;
COMMENT ON SCHEMA raw IS 'Source files as received (volumes) and streaming checkpoints';

CREATE SCHEMA IF NOT EXISTS bronze;
COMMENT ON SCHEMA bronze IS 'Parsed, 1:1 with raw, nothing removed';

CREATE SCHEMA IF NOT EXISTS ref;
COMMENT ON SCHEMA ref IS 'Timetable versions (SCD Type 2)';

CREATE SCHEMA IF NOT EXISTS silver;
COMMENT ON SCHEMA silver IS 'Cleaned, typed, deduplicated, verified';

CREATE SCHEMA IF NOT EXISTS gold;
COMMENT ON SCHEMA gold IS 'Business-ready facts, dimensions and marts';

CREATE SCHEMA IF NOT EXISTS ml;
COMMENT ON SCHEMA ml IS 'Features and model artefacts';

CREATE SCHEMA IF NOT EXISTS ops;
COMMENT ON SCHEMA ops IS 'Pipeline metadata: data-quality results and run logs';

-- COMMAND ----------

SELECT schema_name, comment
FROM information_schema.schemata
WHERE schema_name NOT IN ('default', 'information_schema')
ORDER BY schema_name;

-- COMMAND ----------

CREATE VOLUME IF NOT EXISTS raw.landing;
COMMENT ON VOLUME raw.landing IS 'Raw files as received from the bridge, in <source>/dt=YYYY-MM-DD/. Permanent archive: never modified';

CREATE VOLUME IF NOT EXISTS raw.gtfs_static;
COMMENT ON VOLUME raw.gtfs_static IS 'Every static GTFS ZIP version, as received';

CREATE VOLUME IF NOT EXISTS raw.checkpoints;
COMMENT ON VOLUME raw.checkpoints IS 'Streaming checkpoints: pipeline state, not data. Deleting one makes its stream reprocess everything';

-- COMMAND ----------

SELECT volume_name, volume_type, comment
FROM information_schema.volumes
WHERE volume_schema = 'raw'
ORDER BY volume_name;

-- COMMAND ----------


