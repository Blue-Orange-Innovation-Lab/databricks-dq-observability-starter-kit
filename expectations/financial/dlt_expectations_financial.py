# Databricks notebook source

# MAGIC %md
# MAGIC # Financial Services DLT Expectations
# MAGIC
# MAGIC **Data Quality & Observability Starter Kit**
# MAGIC
# MAGIC This notebook implements Delta Live Tables (DLT) expectations for financial transaction data
# MAGIC across three pipeline layers, each with a progressively stricter enforcement mode:
# MAGIC
# MAGIC | Layer  | Enforcement           | Behavior                                      |
# MAGIC |--------|-----------------------|-----------------------------------------------|
# MAGIC | Bronze | `@dlt.expect`         | Retain bad records, log violations (WARN)     |
# MAGIC | Silver | `@dlt.expect_or_drop` | Drop records that fail business rules         |
# MAGIC | Gold   | `@dlt.expect_or_fail` | Fail the pipeline on any violation (FAIL)     |
# MAGIC
# MAGIC **Usage:** Attach this notebook to a DLT pipeline. Adjust widget defaults and expectation
# MAGIC dictionaries to match your schema and business rules before deploying to production.

# COMMAND ----------

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration
# MAGIC
# MAGIC Use widgets to parameterise the catalog, schema, and source path so this pipeline
# MAGIC can be promoted across environments (dev → staging → prod) without code changes.

# COMMAND ----------

# Widget definitions — set defaults appropriate for your environment.
# In a DLT pipeline these are passed via the pipeline's configuration JSON:
#   { "catalog": "prod_catalog", "schema": "financial", "source_path": "..." }

dbutils.widgets.text("catalog", "main", "Unity Catalog catalog name")
dbutils.widgets.text("schema", "financial_dq", "Target schema / database name")
dbutils.widgets.text(
    "source_path",
    "/databricks-datasets/iot-stream/data-device",  # replace with your source
    "Cloud storage path or table name for raw transaction data",
)

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
SOURCE_PATH = dbutils.widgets.get("source_path")

# Fully-qualified table name prefix used in DLT table references.
TABLE_PREFIX = f"{CATALOG}.{SCHEMA}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Layer — Raw Ingestion with WARN Expectations
# MAGIC
# MAGIC The Bronze table ingests raw transaction events from the configured source with
# MAGIC **no records dropped**. Expectation violations are logged as warnings in the DLT
# MAGIC event log so data teams can monitor data quality trends without blocking ingestion.
# MAGIC
# MAGIC This is the right place to detect structural issues (missing fields, malformed
# MAGIC timestamps) early, while preserving full fidelity of the source data for replay.

# COMMAND ----------

# Bronze-layer expectation dictionary.
# All rules use @dlt.expect_all — violations are LOGGED but records are RETAINED.
BRONZE_EXPECTATIONS = {
    # Completeness: core identity and value fields must never be null.
    "transaction_id is not null": "transaction_id IS NOT NULL",
    "account_id is not null": "account_id IS NOT NULL",
    "amount is not null": "amount IS NOT NULL",
    "currency is not null": "currency IS NOT NULL",
    "transaction_date is not null": "transaction_date IS NOT NULL",
    # Format: transaction_date must be castable to a timestamp.
    # Records that cannot be parsed will surface in the quality metrics dashboard.
    "transaction_date is valid timestamp": (
        "CAST(transaction_date AS TIMESTAMP) IS NOT NULL"
    ),
}


@dlt.table(
    name="bronze_transactions",
    comment=(
        "Raw financial transaction events ingested from the configured source. "
        "All records are retained regardless of quality; expectation violations are "
        "surfaced as warnings in the DLT event log for monitoring purposes."
    ),
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect_all(BRONZE_EXPECTATIONS)
def bronze_transactions():
    """
    Streaming Bronze table: raw ingestion from cloud storage or an external table.

    Reads Auto Loader (cloudFiles) from SOURCE_PATH. Adjust the format and schema
    hints below to match your source data. Common alternatives:
      - Replace 'json' with 'parquet', 'csv', or 'avro'.
      - Add cloudFiles.schemaLocation for schema evolution tracking.
      - Replace readStream with spark.read for batch pipelines.

    Returns:
        A Spark streaming DataFrame representing the raw source events.
    """
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .option(
            "cloudFiles.schemaLocation",
            f"{SOURCE_PATH}/_schema_bronze",
        )
        .load(SOURCE_PATH)
        # Carry ingestion metadata for lineage and debugging.
        .withColumn("_ingest_timestamp", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Layer — Validated & Deduplicated with DROP Expectations
# MAGIC
# MAGIC The Silver table reads from Bronze and applies **business rule validation**.
# MAGIC Records that fail any expectation are **silently dropped** (quarantined) and
# MAGIC counted in the DLT quality metrics. Downstream consumers receive only records
# MAGIC that conform to the agreed data contract.
# MAGIC
# MAGIC Deduplication on `transaction_id` is applied via `dropDuplicatesWithinWatermark`
# MAGIC to handle late-arriving duplicates within a configurable watermark window.

# COMMAND ----------

# Silver-layer expectation dictionary.
# All rules use @dlt.expect_all_or_drop — failing records are REMOVED from the output.
SILVER_EXPECTATIONS = {
    # Value integrity: financial amounts must be strictly positive.
    "amount is positive": "amount > 0",
    # Domain validity: restrict to the supported ISO 4217 currency codes.
    # Extend this list as your product expands to new markets.
    "currency is valid ISO code": (
        "currency IN ('USD', 'EUR', 'GBP', 'JPY', 'CAD', 'AUD', 'CHF')"
    ),
    # Temporal validity: reject records dated in the future (clock-skew tolerance
    # of a few seconds is acceptable; adjust the interval to your SLA).
    "transaction_date not in future": (
        "CAST(transaction_date AS TIMESTAMP) <= CURRENT_TIMESTAMP()"
    ),
    # Lifecycle validity: only recognised terminal / in-flight statuses are allowed.
    "status is valid": (
        "status IN ('PENDING', 'COMPLETE', 'FAILED', 'REVERSED')"
    ),
}


@dlt.table(
    name="silver_transactions",
    comment=(
        "Validated and deduplicated financial transactions. Records failing business "
        "rule expectations are dropped and counted in DLT quality metrics. "
        "Safe for consumption by downstream analytical and reporting workloads."
    ),
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true",
        # Retain dropped-record counts for observability dashboards.
        "pipelines.reset.allowed": "true",
    },
)
@dlt.expect_all_or_drop(SILVER_EXPECTATIONS)
def silver_transactions():
    """
    Streaming Silver table: business-rule validation and deduplication.

    Reads from the Bronze streaming table and applies:
      1. Column standardisation (timestamp parsing, string trimming).
      2. Deduplication within a 1-hour watermark to tolerate late arrivals.
      3. The SILVER_EXPECTATIONS rules — records that fail are dropped.

    Adjust the watermark duration to match the maximum expected late-arrival
    window for your event source.

    Returns:
        A Spark streaming DataFrame containing only valid, deduplicated records.
    """
    return (
        dlt.read_stream("bronze_transactions")
        # Standardise the timestamp column for reliable downstream comparisons.
        .withColumn(
            "transaction_timestamp",
            F.to_timestamp(F.col("transaction_date")),
        )
        # Normalise free-text fields to trim accidental whitespace.
        .withColumn("currency", F.trim(F.upper(F.col("currency"))))
        .withColumn("status", F.trim(F.upper(F.col("status"))))
        # Watermark enables stateful deduplication on streaming data.
        # Records arriving more than 1 hour late will not be deduplicated.
        .withWatermark("transaction_timestamp", "1 hour")
        .dropDuplicates(["transaction_id"])
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Layer — Aggregated Summary with FAIL Expectations
# MAGIC
# MAGIC The Gold materialized view produces a **daily account-level summary** consumed by
# MAGIC regulatory reporting, finance dashboards, and downstream ML feature stores.
# MAGIC
# MAGIC At this layer any expectation violation indicates a **pipeline or data contract
# MAGIC breach** that must be investigated immediately — the pipeline fails rather than
# MAGIC silently producing incorrect aggregations that could affect financial reporting.

# COMMAND ----------

# Gold-layer expectation dictionary.
# All rules use @dlt.expect_all_or_fail — a single violation FAILS the pipeline.
GOLD_EXPECTATIONS = {
    # Aggregation key completeness: null account_id or date means a join went wrong.
    "account_id is not null": "account_id IS NOT NULL",
    "transaction_date is not null": "transaction_date IS NOT NULL",
    # Financial integrity: a daily total can be zero (all reversals) but never negative
    # at the summary level; negative values indicate a calculation error.
    "total_amount is non-negative": "total_amount >= 0",
    # Count integrity: every row in the summary must represent at least one transaction.
    "transaction_count is positive": "transaction_count > 0",
    # Completeness guard: no orphaned rows with null account associations.
    "no null account ids in aggregation": "account_id IS NOT NULL",
}


@dlt.table(
    name="gold_daily_account_summary",
    comment=(
        "Daily account-level transaction summary for regulatory reporting and "
        "finance dashboards. Pipeline fails immediately on any data quality violation "
        "to prevent incorrect figures reaching downstream consumers."
    ),
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
        # Tag for data lineage and access control in Unity Catalog.
        "classification": "financial_reporting",
    },
)
@dlt.expect_all_or_fail(GOLD_EXPECTATIONS)
def gold_daily_account_summary():
    """
    Gold materialized view: daily account-level aggregation.

    Reads from the Silver validated table and produces one row per
    (account_id, transaction_date) pair containing:
      - total_amount:        Sum of all transaction amounts for the day.
      - transaction_count:   Number of transactions processed.
      - unique_currencies:   Count of distinct currencies transacted.
      - last_updated:        Pipeline run timestamp for audit purposes.

    Because this view underpins regulatory and financial reporting, the
    GOLD_EXPECTATIONS rules use @dlt.expect_all_or_fail — any violation
    causes an immediate pipeline failure and triggers alerting.

    Returns:
        A Spark DataFrame with one summary row per account per day.
    """
    return (
        dlt.read("silver_transactions")
        # Truncate to date granularity for the daily summary.
        .withColumn(
            "transaction_date",
            F.to_date(F.col("transaction_timestamp")),
        )
        .groupBy("account_id", "transaction_date")
        .agg(
            F.sum("amount").alias("total_amount"),
            F.count("transaction_id").alias("transaction_count"),
            F.countDistinct("currency").alias("unique_currencies"),
            F.collect_set("status").alias("statuses_observed"),
            F.current_timestamp().alias("last_updated"),
        )
    )
