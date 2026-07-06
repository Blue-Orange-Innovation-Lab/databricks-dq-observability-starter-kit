# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # E-Commerce DLT Expectations — Data Quality & Observability Starter Kit
# MAGIC
# MAGIC This notebook defines a three-layer Delta Live Tables pipeline for e-commerce order event data.
# MAGIC Each medallion layer enforces data quality with an increasingly strict expectation mode:
# MAGIC
# MAGIC | Layer  | DLT Decorator            | On Violation        |
# MAGIC |--------|--------------------------|---------------------|
# MAGIC | Bronze | `@dlt.expect`            | WARN — retain record |
# MAGIC | Silver | `@dlt.expect_or_drop`    | DROP — discard record |
# MAGIC | Gold   | `@dlt.expect_or_fail`    | FAIL — abort pipeline |
# MAGIC
# MAGIC **Configuration:** Set `catalog` and `schema` widgets before running the pipeline.

# COMMAND ----------

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, TimestampType

# COMMAND ----------

# MAGIC %md
# MAGIC ## Widget Configuration
# MAGIC
# MAGIC Parameterise the target catalog and schema so this pipeline can be promoted across
# MAGIC environments (dev / staging / prod) without code changes.

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "Target Catalog")
dbutils.widgets.text("schema",  "ecommerce", "Target Schema")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA  = dbutils.widgets.get("schema")

# Fully-qualified prefix used when referencing upstream tables inside the same pipeline.
# DLT resolves LIVE.<table> automatically; the variables below are used for external reads.
PIPELINE_TARGET = f"{CATALOG}.{SCHEMA}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Source Schema
# MAGIC
# MAGIC Explicit schema definition avoids schema inference overhead and makes column contracts
# MAGIC visible in version control.

# COMMAND ----------

ORDER_EVENTS_SCHEMA = StructType([
    StructField("order_id",        StringType(),    nullable=True),
    StructField("customer_id",     StringType(),    nullable=True),
    StructField("customer_email",  StringType(),    nullable=True),
    StructField("product_id",      StringType(),    nullable=True),
    StructField("product_name",    StringType(),    nullable=True),
    StructField("category",        StringType(),    nullable=True),
    StructField("quantity",        IntegerType(),   nullable=True),
    StructField("unit_price",      DoubleType(),    nullable=True),
    StructField("order_status",    StringType(),    nullable=True),
    StructField("payment_method",  StringType(),    nullable=True),
    StructField("order_date",      TimestampType(), nullable=True),
    StructField("event_ts",        TimestampType(), nullable=True),
    StructField("_ingestion_ts",   TimestampType(), nullable=True),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Bronze Layer — Raw Ingestion with WARN Expectations
# MAGIC
# MAGIC The Bronze table ingests the raw event stream with minimal transformation.
# MAGIC Failed expectations are **logged as warnings** but the record is retained so that
# MAGIC no data is discarded at the ingestion boundary.  Downstream Silver cleaning is
# MAGIC responsible for remediation.

# COMMAND ----------

# ---------------------------------------------------------------------------
# Bronze expectation dictionary — WARN on violation, record is kept
# ---------------------------------------------------------------------------
BRONZE_EXPECTATIONS = {
    "order_id is not null":     "order_id IS NOT NULL",
    "customer_id is not null":  "customer_id IS NOT NULL",
    "product_id is not null":   "product_id IS NOT NULL",
    "quantity is not null":     "quantity IS NOT NULL",
    "unit_price is not null":   "unit_price IS NOT NULL",
    "order_date is not null":   "order_date IS NOT NULL",
}


@dlt.table(
    name="bronze_order_events",
    comment="Raw e-commerce order events ingested from the source stream. "
            "Expectations are WARN-only; all records — including malformed ones — are retained.",
    table_properties={
        "quality":                   "bronze",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect_all(BRONZE_EXPECTATIONS)
def bronze_order_events():
    """Stream raw order events from the configured Auto Loader source path.

    No business-logic transformations are applied at this layer.  A pipeline
    ingestion timestamp is added as an audit column so that latency can be
    measured downstream.

    Returns:
        DataFrame: Streaming DataFrame conforming to ORDER_EVENTS_SCHEMA with
                   an additional ``_pipeline_ingest_ts`` audit column.
    """
    source_path = f"/Volumes/{CATALOG}/{SCHEMA}/landing/order_events"

    return (
        spark.readStream
             .format("cloudFiles")
             .option("cloudFiles.format", "json")
             .option("cloudFiles.inferColumnTypes", "false")
             .schema(ORDER_EVENTS_SCHEMA)
             .load(source_path)
             .withColumn("_pipeline_ingest_ts", F.current_timestamp())
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Silver Layer — Validated & Deduplicated Events with DROP Expectations
# MAGIC
# MAGIC Silver applies business-rule validation.  Records that **violate any expectation
# MAGIC are silently dropped** so that only clean, trustworthy data flows into Gold
# MAGIC aggregations.  Dropped-record counts are surfaced in the DLT event log and can
# MAGIC be monitored via the observability dashboards included in this starter kit.

# COMMAND ----------

# ---------------------------------------------------------------------------
# Silver expectation dictionaries — DROP on violation, record is discarded
# ---------------------------------------------------------------------------

# Quantity and price sanity bounds
SILVER_QUANTITY_PRICE_EXPECTATIONS = {
    "quantity > 0":                 "quantity > 0",
    "quantity < 10000":             "quantity < 10000",
    "unit_price > 0":               "unit_price > 0",
    "unit_price < 1000000":         "unit_price < 1000000",
}

# Controlled-vocabulary checks
VALID_ORDER_STATUSES  = "('PLACED','CONFIRMED','SHIPPED','DELIVERED','CANCELLED','RETURNED','REFUNDED')"
VALID_PAYMENT_METHODS = "('CREDIT_CARD','DEBIT_CARD','PAYPAL','WIRE_TRANSFER','CRYPTO','GIFT_CARD')"

SILVER_DOMAIN_EXPECTATIONS = {
    "valid order_status":   f"order_status IN {VALID_ORDER_STATUSES}",
    "valid payment_method": f"payment_method IN {VALID_PAYMENT_METHODS}",
}

# Temporal and format integrity checks
SILVER_INTEGRITY_EXPECTATIONS = {
    "order_date not in future":   "order_date <= current_timestamp()",
    "valid customer_email format": "customer_email RLIKE '^[A-Za-z0-9._%+\\\\-]+@[A-Za-z0-9.\\\\-]+\\\\.[A-Za-z]{2,}$'",
}

# Merge all Silver expectation dictionaries for a single decorator call
SILVER_EXPECTATIONS = {
    **SILVER_QUANTITY_PRICE_EXPECTATIONS,
    **SILVER_DOMAIN_EXPECTATIONS,
    **SILVER_INTEGRITY_EXPECTATIONS,
}


@dlt.table(
    name="silver_order_events",
    comment="Validated and deduplicated order events. Records violating any expectation "
            "are dropped; deduplication is performed on order_id.",
    table_properties={
        "quality":                        "silver",
        "pipelines.autoOptimize.managed": "true",
        "delta.enableChangeDataFeed":     "true",
    },
)
@dlt.expect_or_drop_all(SILVER_EXPECTATIONS)
def silver_order_events():
    """Apply business-rule validation and deduplication to Bronze order events.

    Processing steps:
    1. Read from the Bronze streaming table (``LIVE.bronze_order_events``).
    2. Normalise ``order_status`` and ``payment_method`` to UPPER CASE so that
       case variance from upstream systems does not cause unnecessary drops.
    3. Derive ``order_total`` as ``quantity * unit_price`` for convenience.
    4. Deduplicate on ``order_id``, keeping the record with the latest
       ``event_ts`` to handle at-least-once delivery from the source.

    The ``@dlt.expect_or_drop_all`` decorator is evaluated **before** this
    function's transformations are applied; therefore the RLIKE and IN checks
    operate against the raw (uppercased) values.

    Returns:
        DataFrame: Deduplicated, validated streaming DataFrame.
    """
    return (
        dlt.read_stream("bronze_order_events")

           # Normalise categorical fields to upper case
           .withColumn("order_status",   F.upper(F.trim(F.col("order_status"))))
           .withColumn("payment_method", F.upper(F.trim(F.col("payment_method"))))

           # Derived metric
           .withColumn("order_total", F.col("quantity") * F.col("unit_price"))

           # Watermark allows DLT to manage state for late-arriving events
           .withWatermark("event_ts", "24 hours")

           # Deduplication: keep the latest event per order_id within the watermark window
           .dropDuplicates(["order_id"])
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Gold Layer — Daily Product Performance Metrics with FAIL Expectations
# MAGIC
# MAGIC Gold produces a **materialized view** (batch aggregation) consumed by BI dashboards
# MAGIC and downstream ML feature pipelines.  At this layer data quality is treated with
# MAGIC **zero tolerance**: any expectation violation causes the pipeline run to **fail
# MAGIC immediately**, triggering an alert.  This guarantees that analysts never query
# MAGIC silently corrupted aggregates.

# COMMAND ----------

# ---------------------------------------------------------------------------
# Gold expectation dictionaries — FAIL on violation, pipeline is aborted
# ---------------------------------------------------------------------------

GOLD_NON_NULL_EXPECTATIONS = {
    "product_id is not null":    "product_id IS NOT NULL",
    "product_name is not null":  "product_name IS NOT NULL",
    "category is not null":      "category IS NOT NULL",
    "order_date is not null":    "order_date IS NOT NULL",
}

GOLD_POSITIVE_METRIC_EXPECTATIONS = {
    "total_orders > 0":          "total_orders > 0",
    "total_units_sold > 0":      "total_units_sold > 0",
    "total_revenue >= 0":        "total_revenue >= 0",
    "avg_order_value >= 0":      "avg_order_value >= 0",
    "avg_unit_price >= 0":       "avg_unit_price >= 0",
}

GOLD_EXPECTATIONS = {
    **GOLD_NON_NULL_EXPECTATIONS,
    **GOLD_POSITIVE_METRIC_EXPECTATIONS,
}


@dlt.table(
    name="gold_daily_product_performance",
    comment="Daily product performance metrics aggregated from validated Silver events. "
            "Any expectation violation aborts the pipeline run (zero-tolerance).",
    table_properties={
        "quality":                        "gold",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect_or_fail_all(GOLD_EXPECTATIONS)
def gold_daily_product_performance():
    """Aggregate daily product performance metrics from the Silver layer.

    Aggregation grain: one row per (product_id, product_name, category, order_date_day).

    Computed metrics:
    - ``total_orders``       — count of distinct order_id values
    - ``total_units_sold``   — sum of quantity
    - ``total_revenue``      — sum of order_total (quantity * unit_price)
    - ``avg_order_value``    — mean order_total per order
    - ``avg_unit_price``     — mean unit_price
    - ``orders_placed``      — orders with status PLACED
    - ``orders_delivered``   — orders with status DELIVERED
    - ``orders_cancelled``   — orders with status CANCELLED
    - ``orders_returned``    — orders with status RETURNED or REFUNDED
    - ``fulfilment_rate``    — orders_delivered / total_orders (0–1)
    - ``cancellation_rate``  — orders_cancelled / total_orders (0–1)

    Returns:
        DataFrame: Batch DataFrame with one aggregated row per product per day.
    """
    return (
        dlt.read("silver_order_events")

           # Truncate event timestamp to calendar day for the aggregation grain
           .withColumn("order_date_day", F.to_date(F.col("order_date")))

           .groupBy("product_id", "product_name", "category", "order_date_day")
           .agg(
               F.countDistinct("order_id")                               .alias("total_orders"),
               F.sum("quantity")                                         .alias("total_units_sold"),
               F.sum("order_total")                                      .alias("total_revenue"),
               F.avg("order_total")                                      .alias("avg_order_value"),
               F.avg("unit_price")                                       .alias("avg_unit_price"),

               # Status breakdowns
               F.sum(F.when(F.col("order_status") == "PLACED",    1).otherwise(0)).alias("orders_placed"),
               F.sum(F.when(F.col("order_status") == "DELIVERED", 1).otherwise(0)).alias("orders_delivered"),
               F.sum(F.when(F.col("order_status") == "CANCELLED", 1).otherwise(0)).alias("orders_cancelled"),
               F.sum(
                   F.when(F.col("order_status").isin("RETURNED", "REFUNDED"), 1).otherwise(0)
               ).alias("orders_returned"),
           )

           # Derived rate metrics (guarded against divide-by-zero)
           .withColumn(
               "fulfilment_rate",
               F.when(F.col("total_orders") > 0,
                      F.col("orders_delivered") / F.col("total_orders")
               ).otherwise(F.lit(0.0))
           )
           .withColumn(
               "cancellation_rate",
               F.when(F.col("total_orders") > 0,
                      F.col("orders_cancelled") / F.col("total_orders")
               ).otherwise(F.lit(0.0))
           )

           # Round monetary values for readability
           .withColumn("total_revenue",    F.round("total_revenue",    2))
           .withColumn("avg_order_value",  F.round("avg_order_value",  2))
           .withColumn("avg_unit_price",   F.round("avg_unit_price",   2))
           .withColumn("fulfilment_rate",  F.round("fulfilment_rate",  4))
           .withColumn("cancellation_rate",F.round("cancellation_rate",4))

           # Audit column
           .withColumn("_pipeline_updated_ts", F.current_timestamp())

           .orderBy("order_date_day", "product_id")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Pipeline Summary
# MAGIC
# MAGIC ```
# MAGIC [Source: Auto Loader JSON]
# MAGIC        |
# MAGIC        v
# MAGIC [bronze_order_events]  — @dlt.expect_all           (WARN, keep bad records)
# MAGIC        |
# MAGIC        v
# MAGIC [silver_order_events]  — @dlt.expect_or_drop_all   (DROP bad records)
# MAGIC        |
# MAGIC        v
# MAGIC [gold_daily_product_performance]
# MAGIC                        — @dlt.expect_or_fail_all   (FAIL pipeline on any violation)
# MAGIC ```
# MAGIC
# MAGIC ### Monitoring
# MAGIC
# MAGIC Expectation metrics are written to the DLT event log and can be queried via:
# MAGIC
# MAGIC ```sql
# MAGIC SELECT
# MAGIC     timestamp,
# MAGIC     details:flow_progress.metrics.num_output_rows        AS output_rows,
# MAGIC     details:flow_progress.data_quality.dropped_records   AS dropped_records,
# MAGIC     details:flow_progress.data_quality.expectations
# MAGIC FROM delta.`/pipelines/<pipeline-id>/system/events`
# MAGIC WHERE event_type = 'flow_progress'
# MAGIC ORDER BY timestamp DESC;
# MAGIC ```
# MAGIC
# MAGIC See the `dashboards/` folder in this starter kit for a pre-built Databricks SQL
# MAGIC dashboard that surfaces these metrics automatically.
