# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze feasibility check: decode GTFS-RT with `from_protobuf`
# MAGIC
# MAGIC **Purpose:** prove that Spark's built-in `from_protobuf` can decode the landed snapshots before the bronze
# MAGIC pipeline is built on it (decision: Option A, Spark-native decoding).
# MAGIC
# MAGIC **Needs:** `ingestion/schemas/gtfs-realtime.desc` in this Git folder, and snapshots in
# MAGIC `/Volumes/transit/raw/landing/vehicle_positions/`.
# MAGIC
# MAGIC **Checks:** (1) one real snapshot decodes, with a plausible entity count and header time;
# MAGIC (2) vehicle fields come out as typed columns; (3) undecodable bytes give `null`, not a failed job
# MAGIC (the basis of `parse_error` in bronze).

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.protobuf.functions import from_protobuf

DESC_PATH = "../ingestion/schemas/gtfs-realtime.desc"      # relative to this notebook in the Git folder
MESSAGE = "transit_realtime.FeedMessage"
LANDING = "/Volumes/transit/raw/landing/vehicle_positions/"

with open(DESC_PATH, "rb") as f:
    DESC = f.read()
print(f"Descriptor loaded: {len(DESC)} bytes (expected 8154)")

# COMMAND ----------

# 1. Decode one real snapshot: the newest file of the newest date folder
day = sorted(f.path for f in dbutils.fs.ls(LANDING) if f.name.startswith("dt="))[-1]
newest = sorted(f.path for f in dbutils.fs.ls(day))[-1]
print("File:", newest)

raw = spark.read.format("binaryFile").load(newest)
decoded = raw.select(
    "path", "length",
    from_protobuf("content", MESSAGE, options={"mode": "PERMISSIVE"}, binaryDescriptorSet=DESC).alias("feed"),
)
display(decoded.select(
    "length",
    F.col("feed.header.gtfs_realtime_version").alias("gtfs_rt_version"),
    F.col("feed.header.incrementality").alias("incrementality"),
    F.from_unixtime(F.col("feed.header.timestamp")).alias("header_utc"),
    F.size("feed.entity").alias("entity_count"),
))

# COMMAND ----------

# 2. Vehicle fields as typed columns (first 10 vehicles)
vehicles = decoded.select(F.explode("feed.entity").alias("e")).select(
    F.col("e.vehicle.vehicle.id").alias("vehicle_id"),
    F.col("e.vehicle.trip.trip_id").alias("trip_id"),
    F.col("e.vehicle.trip.route_id").alias("route_id"),
    F.col("e.vehicle.trip.start_time").alias("trip_start_time"),
    F.col("e.vehicle.trip.schedule_relationship").alias("schedule_relationship"),
    F.col("e.vehicle.position.latitude").alias("latitude"),
    F.col("e.vehicle.position.longitude").alias("longitude"),
    F.col("e.vehicle.position.speed").alias("speed_mps"),
    F.col("e.vehicle.timestamp").alias("vehicle_ts"),
)
vehicles.printSchema()
display(vehicles.limit(10))

# COMMAND ----------

# 3. Undecodable bytes must give null (PERMISSIVE), not crash the job
bad = spark.createDataFrame([(bytearray(b"\xff\xfe this is not protobuf"),)], "content binary")
result = bad.select(from_protobuf("content", MESSAGE, options={"mode": "PERMISSIVE"}, binaryDescriptorSet=DESC).alias("feed"))
display(result.select(F.col("feed").isNull().alias("feed_is_null")))
