# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # IoT/Sensor Data — DLT Expectations
# MAGIC ## Data Quality & Observability Starter Kit
# MAGIC
# MAGIC This notebook implements a three-tier Delta Live Tables pipeline for IoT and sensor data,
# MAGIC applying progressively stricter data quality enforcement at each medallion layer.
# MAGIC
# MAGIC ### IoT-Specific Data Quality Challenges
# MAGIC
# MAGIC IoT and sensor pipelines face unique quality challenges that differ from traditional transactional data:
# MAGIC
# MAGIC - **Sensor drift**: Physical sensors degrade over time and produce readings that shift
# MAGIC   systematically away from true values. Readings may be individually plausible but
# MAGIC   trend outside physically meaningful bounds. Range checks catch gross drift failures.
# MAGIC - **Duplicate readings**: Edge devices often implement at-least-once delivery to guarantee
# MAGIC   no data loss over unreliable networks, resulting in duplicate messages with the same
# MAGIC   device ID and timestamp. Deduplication is essential before aggregation.
# MAGIC - **Stale data**: Disconnected or buffering devices can reconnect and flush large backlogs
# MAGIC   of old readings. Downstream consumers (dashboards, alerting) must distinguish between
# MAGIC   real-time data and delayed historical backfill.
# MAGIC - **Clock skew**: Device clocks drift or reset, producing timestamps in the future or
# MAGIC   implausibly far in the past. Timestamp validation guards aggregation correctness.
# MAGIC - **Signal quality degradation**: Wireless sensors report signal quality metrics (RSSI,
# MAGIC   SNR, link quality index). Low signal quality correlates with higher measurement error
# MAGIC   and should be flagged before readings are used in SLA calculations.
# MAGIC - **Sensor type misclassification**: Device firmware bugs or misconfiguration can cause
# MAGIC   a sensor to report under the wrong type, mixing incompatible units in the same column.
# MAGIC
# MAGIC ### Enforcement Tiers
# MAGIC
# MAGIC | Layer  | DLT Decorator              | Behavior                          | Purpose                                  |
# MAGIC |--------|----------------------------|-----------------------------------|------------------------------------------|
# MAGIC | Bronze | `@dlt.expect`              | WARN — retain all records         | Capture raw telemetry, surface anomalies |
# MAGIC | Silver | `@dlt.expect_or_drop`      | DROP — remove non-conforming rows | Business-rule validated, analytics-ready |
# MAGIC | Gold   | `@dlt.expect_or_fail`      | FAIL — abort pipeline on breach   | Zero-tolerance SLA metrics               |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pipeline Configuration

# COMMAND ----------

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType,
    IntegerType,
    LongType,
)

# COMMAND ----------

# Widget configuration — set these in the DLT pipeline settings or via dbutils when running interactively.
dbutils.widgets.text("catalog", "main", "Unity Catalog name")
dbutils.widgets.text("schema", "iot_dq", "Schema / database name")
dbutils.widgets.text("source_path", "/Volumes/main/iot_dq/raw_events", "Cloud storage path for raw JSON events")

# Physical sensor reading limits (configurable without code changes)
dbutils.widgets.text("reading_value_min", "-1000", "Minimum physically valid reading value")
dbutils.widgets.text("reading_value_max", "10000", "Maximum physically valid reading value")
dbutils.widgets.text("stale_data_days", "30", "Maximum age (days) before a reading is considered stale")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
SOURCE_PATH = dbutils.widgets.get("source_path")
READING_VALUE_MIN = float(dbutils.widgets.get("reading_value_min"))
READING_VALUE_MAX = float(dbutils.widgets.get("reading_value_max"))
STALE_DATA_DAYS = int(dbutils.widgets.get("stale_data_days"))

# Fully-qualified table name prefix for cross-layer references
FQN_PREFIX = f"{CATALOG}.{SCHEMA}"

# Canonical set of valid sensor types supported by this pipeline.
# Extend this list to onboard new sensor categories without changing expectation logic.
VALID_SENSOR_TYPES = (
    "TEMPERATURE",
    "HUMIDITY",
    "PRESSURE",
    "VIBRATION",
    "VOLTAGE",
    "FLOW_RATE",
    "CO2",
    "PM25",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Layer — Raw Sensor Readings (WARN)
# MAGIC
# MAGIC The Bronze layer ingests raw telemetry from cloud storage (or Event Hubs / Kafka) with
# MAGIC minimal transformation. Bad records are **retained** with warning metrics so that nothing
# MAGIC is silently dropped and root-cause investigation remains possible.
# MAGIC
# MAGIC All five presence checks use `@dlt.expect_all` with a single dictionary so that the
# MAGIC pass/fail counts are tracked individually in the DLT event log without requiring one
# MAGIC decorator per rule.

# COMMAND ----------


# Bronze-layer presence expectations.
# Each key becomes the expectation name shown in the DLT UI and event log.
BRONZE_PRESENCE_EXPECTATIONS = {
    "device_id is not null": "device_id IS NOT NULL",
    "sensor_type is not null": "sensor_type IS NOT NULL",
    "reading_value is not null": "reading_value IS NOT NULL",
    "reading_timestamp is not null": "reading_timestamp IS NOT NULL",
    "location_id is not null": "location_id IS NOT NULL",
}


@dlt.table(
    name="bronze_sensor_readings",
    comment=(
        "Raw IoT sensor telemetry ingested from cloud storage. "
        "Records with missing mandatory fields are retained but flagged via DLT WARN expectations. "
        "This layer is the system of record for all raw device output, including malformed events."
    ),
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
    },
)
@dlt.expect_all(BRONZE_PRESENCE_EXPECTATIONS)
def bronze_sensor_readings():
    """
    Streaming Bronze table for raw sensor readings.

    Reads Auto Loader JSON from SOURCE_PATH and applies lightweight type casting.
    No rows are dropped — the WARN-mode expectations surface quality metrics in the
    DLT event log and Pipeline UI without affecting record count.

    IoT quality notes
    -----------------
    - Missing device_id typically indicates a firmware bug or truncated UDP packet.
    - Missing reading_timestamp breaks all time-series joins and must be investigated
      at the device or gateway level.
    - Null reading_value can arise from sensor hardware faults (open-circuit thermistor,
      blocked flow sensor) or encoding errors in the edge gateway.
    """
    raw_schema = StructType(
        [
            StructField("device_id", StringType(), True),
            StructField("sensor_type", StringType(), True),
            StructField("reading_value", DoubleType(), True),
            StructField("reading_timestamp", TimestampType(), True),
            StructField("location_id", StringType(), True),
            StructField("signal_quality", IntegerType(), True),
            StructField("firmware_version", StringType(), True),
            StructField("battery_level", DoubleType(), True),
            StructField("unit", StringType(), True),
            StructField("metadata", StringType(), True),  # raw JSON blob pass-through
        ]
    )

    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "false")
        .schema(raw_schema)
        .load(SOURCE_PATH)
        .withColumn("_ingest_timestamp", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Layer — Validated Sensor Readings (DROP)
# MAGIC
# MAGIC The Silver layer applies business-rule validation. Records that fail any expectation
# MAGIC are **dropped** and counted in DLT metrics. This layer is safe for downstream analytics,
# MAGIC feature engineering, and operational dashboards.
# MAGIC
# MAGIC Rules address the four primary IoT failure modes:
# MAGIC 1. Out-of-range values (sensor drift / hardware failure)
# MAGIC 2. Invalid sensor type (firmware misconfiguration)
# MAGIC 3. Future or stale timestamps (clock skew / backfill flooding)
# MAGIC 4. Low signal quality (wireless degradation)
# MAGIC
# MAGIC Deduplication by (device_id, reading_timestamp) is applied as a DataFrame operation
# MAGIC before the table is materialised, since DLT expectations operate on rows and cannot
# MAGIC express set-level uniqueness constraints directly.

# COMMAND ----------


def _build_silver_expectations(
    value_min: float,
    value_max: float,
    stale_days: int,
    valid_sensor_types: tuple,
) -> dict:
    """
    Construct the Silver-layer DROP expectation dictionary at runtime so that
    configurable thresholds (widget values) are embedded in the SQL expressions.

    Parameters
    ----------
    value_min : float
        Lower physical limit for reading_value. Readings below this indicate sensor
        failure or severe drift and should be excluded from analytics.
    value_max : float
        Upper physical limit for reading_value.
    stale_days : int
        Readings older than this many days relative to pipeline execution time are
        considered stale backfill and dropped to protect real-time aggregations.
    valid_sensor_types : tuple
        Whitelist of canonical sensor type strings. Any value not in this set indicates
        misconfiguration or a new sensor category that has not yet been onboarded.

    Returns
    -------
    dict
        Mapping of expectation name -> SQL boolean expression, suitable for
        `@dlt.expect_all_or_drop`.
    """
    sensor_type_list = ", ".join(f"'{s}'" for s in valid_sensor_types)
    return {
        # ---- Value range (sensor drift / hardware failure) -------------------------
        "reading_value within physical limits": (
            f"reading_value BETWEEN {value_min} AND {value_max}"
        ),
        # ---- Valid sensor type (firmware / config correctness) ---------------------
        "sensor_type is a known type": (
            f"sensor_type IN ({sensor_type_list})"
        ),
        # ---- Timestamp validity (clock skew) ---------------------------------------
        "reading_timestamp is not in the future": (
            "reading_timestamp <= current_timestamp()"
        ),
        "reading_timestamp is not stale": (
            f"reading_timestamp >= current_timestamp() - INTERVAL {stale_days} DAYS"
        ),
        # ---- Signal quality (wireless degradation) ---------------------------------
        "signal_quality is valid (0-100)": (
            "signal_quality IS NULL OR (signal_quality >= 0 AND signal_quality <= 100)"
        ),
    }


SILVER_EXPECTATIONS = _build_silver_expectations(
    value_min=READING_VALUE_MIN,
    value_max=READING_VALUE_MAX,
    stale_days=STALE_DATA_DAYS,
    valid_sensor_types=VALID_SENSOR_TYPES,
)


@dlt.table(
    name="silver_sensor_readings",
    comment=(
        "Validated and deduplicated IoT sensor readings. "
        "Records failing any business-rule expectation are dropped and counted in DLT metrics. "
        "Safe for time-series analytics, feature engineering, and operational dashboards."
    ),
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
)
@dlt.expect_all_or_drop(SILVER_EXPECTATIONS)
def silver_sensor_readings():
    """
    Streaming Silver table with validated, deduplicated sensor readings.

    Reads from the Bronze streaming table and applies:
    1. Deduplication — removes duplicate (device_id, reading_timestamp) pairs that arise
       from at-least-once edge delivery guarantees. `dropDuplicatesWithinWatermark` is used
       in structured streaming to bound state size; adjust the watermark to match your
       expected maximum delivery delay.
    2. DROP expectations — any row failing a business-rule check is removed before
       materialisation, and the drop count is surfaced in the DLT pipeline event log.

    IoT quality notes
    -----------------
    - signal_quality is intentionally nullable (older firmware may omit it). The expectation
      uses `IS NULL OR (...)` so that legacy devices are not unfairly penalised.
    - The stale-data window (STALE_DATA_DAYS) should be set generously enough to accommodate
      legitimate maintenance reconnection scenarios but tight enough to prevent backfill
      events from poisoning real-time aggregations.
    - reading_value limits are wide by default (-1000 to 10000) to span all supported sensor
      types. Per-type narrower limits should be enforced in type-specific Gold views.
    """
    return (
        dlt.read_stream("bronze_sensor_readings")
        # Watermark bounds deduplication state; tune to your maximum expected network delay.
        .withWatermark("reading_timestamp", "72 hours")
        .dropDuplicates(["device_id", "reading_timestamp"])
        # Normalise sensor type to uppercase so downstream comparisons are case-insensitive.
        .withColumn("sensor_type", F.upper(F.trim(F.col("sensor_type"))))
        .withColumn("_silver_timestamp", F.current_timestamp())
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Layer — Hourly Device Health Metrics (FAIL)
# MAGIC
# MAGIC The Gold layer materialises pre-aggregated device health metrics consumed by
# MAGIC dashboards, alerting rules, and SLA reporting. Zero-tolerance `@dlt.expect_or_fail`
# MAGIC expectations guard the integrity of every aggregated row — a single breach halts the
# MAGIC pipeline so that corrupted metrics never reach downstream consumers.
# MAGIC
# MAGIC Aggregation is performed at the (device_id, sensor_type, hour) grain, producing
# MAGIC statistics that support anomaly detection (reading_value stddev spike indicates sensor
# MAGIC drift onset) and availability monitoring (reading_count drop indicates device
# MAGIC connectivity loss).

# COMMAND ----------


# Gold-layer zero-tolerance expectations.
# These guard the integrity of pre-aggregated metrics. A null key or impossible aggregate
# indicates a pipeline bug or severe upstream data corruption; halting is the safe response.
GOLD_HEALTH_EXPECTATIONS = {
    # ---- Key completeness -----------------------------------------------------------
    "device_id is not null in aggregation": "device_id IS NOT NULL",
    "sensor_type is not null in aggregation": "sensor_type IS NOT NULL",
    "hour_window is not null": "hour_window IS NOT NULL",
    # ---- Aggregate sanity -----------------------------------------------------------
    "reading_count is positive": "reading_count > 0",
    "avg_reading_value is not null": "avg_reading_value IS NOT NULL",
    "min_reading_value <= max_reading_value": (
        "min_reading_value <= max_reading_value"
    ),
    "avg_signal_quality is valid or null": (
        "avg_signal_quality IS NULL OR (avg_signal_quality >= 0 AND avg_signal_quality <= 100)"
    ),
}


@dlt.table(
    name="gold_device_health_hourly",
    comment=(
        "Hourly device health metrics aggregated from validated Silver sensor readings. "
        "Consumed by SLA dashboards, anomaly detection, and operational alerting. "
        "Pipeline halts on any expectation breach to prevent corrupted metrics reaching consumers."
    ),
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect_all_or_fail(GOLD_HEALTH_EXPECTATIONS)
def gold_device_health_hourly():
    """
    Materialized Gold view: hourly device health metrics per (device_id, sensor_type).

    Aggregation grain: one row per (device_id, sensor_type, hour_window).

    Metrics produced
    ----------------
    reading_count : long
        Number of valid readings in the hour. A drop relative to recent baseline indicates
        connectivity loss or device failure.
    avg_reading_value : double
        Mean sensor reading for the hour. Sustained drift from historical mean indicates
        sensor calibration decay.
    min_reading_value / max_reading_value : double
        Range within the hour. An unusually wide range indicates measurement instability
        (vibration interference, power fluctuation).
    stddev_reading_value : double
        Standard deviation of readings in the hour. A spike in stddev with no corresponding
        change in mean is a classic early indicator of sensor drift onset.
    avg_signal_quality : double
        Mean wireless link quality. Declining quality predicts future data gaps and should
        trigger preventive maintenance tickets.
    distinct_locations : long
        Number of distinct location_id values seen for the device in the hour.
        Values > 1 suggest device ID collision or erroneous location tagging.

    IoT quality notes
    -----------------
    - FAIL-mode expectations are appropriate here because Gold metrics feed SLA dashboards
      and automated alerting. A null device_id or negative reading_count would silently
      corrupt KPIs; halting the pipeline surfaces the issue immediately.
    - This view is intentionally wide (all sensor types in one table) to simplify dashboard
      queries. Per-type Gold views with narrower value-range checks can be layered on top.
    """
    return (
        dlt.read("silver_sensor_readings")
        .withColumn(
            "hour_window",
            F.date_trunc("hour", F.col("reading_timestamp")),
        )
        .groupBy("device_id", "sensor_type", "hour_window")
        .agg(
            F.count("reading_value").alias("reading_count"),
            F.avg("reading_value").alias("avg_reading_value"),
            F.min("reading_value").alias("min_reading_value"),
            F.max("reading_value").alias("max_reading_value"),
            F.stddev("reading_value").alias("stddev_reading_value"),
            F.avg("signal_quality").alias("avg_signal_quality"),
            F.min("battery_level").alias("min_battery_level"),
            F.countDistinct("location_id").alias("distinct_locations"),
            F.max("_silver_timestamp").alias("last_processed_timestamp"),
        )
        .withColumn("_gold_timestamp", F.current_timestamp())
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Pipeline Summary
# MAGIC
# MAGIC ```
# MAGIC Cloud Storage (JSON)
# MAGIC       |
# MAGIC       v
# MAGIC [bronze_sensor_readings]  — @dlt.expect_all (WARN)
# MAGIC   Presence checks: device_id, sensor_type, reading_value,
# MAGIC                     reading_timestamp, location_id
# MAGIC       |
# MAGIC       v  (deduplicate by device_id + reading_timestamp)
# MAGIC [silver_sensor_readings]  — @dlt.expect_all_or_drop (DROP)
# MAGIC   Business rules: value range, sensor type whitelist,
# MAGIC                   timestamp bounds, signal quality
# MAGIC       |
# MAGIC       v  (hourly aggregation)
# MAGIC [gold_device_health_hourly] — @dlt.expect_all_or_fail (FAIL)
# MAGIC   Integrity guards: non-null keys, positive count,
# MAGIC                     min <= max, valid avg signal quality
# MAGIC ```
# MAGIC
# MAGIC ### Key Configuration Widgets
# MAGIC
# MAGIC | Widget | Default | Purpose |
# MAGIC |---|---|---|
# MAGIC | `catalog` | `main` | Unity Catalog target |
# MAGIC | `schema` | `iot_dq` | Schema / database target |
# MAGIC | `source_path` | `/Volumes/main/iot_dq/raw_events` | Auto Loader source path |
# MAGIC | `reading_value_min` | `-1000` | Lower physical sensor limit |
# MAGIC | `reading_value_max` | `10000` | Upper physical sensor limit |
# MAGIC | `stale_data_days` | `30` | Maximum reading age before drop |
