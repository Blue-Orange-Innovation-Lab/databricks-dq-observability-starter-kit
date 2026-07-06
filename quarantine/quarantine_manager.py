# Databricks notebook source

# MAGIC %md
# MAGIC # Quarantine Management Notebook
# MAGIC
# MAGIC This notebook implements the **inverse-predicate quarantine pattern**: any row that
# MAGIC fails one or more data-quality rules is streamed into a `{source}_quarantine` Delta
# MAGIC table rather than being silently dropped or blocking the pipeline.
# MAGIC
# MAGIC Capabilities:
# MAGIC
# MAGIC - `create_quarantine_table()` — DDL for a quarantine side-table beside any source
# MAGIC - `quarantine_stream()` — Structured Streaming job that routes bad rows via inverted predicates
# MAGIC - `quarantine_summary()` — dashboard-ready aggregation view
# MAGIC - `reprocess_quarantined_records()` — mark corrected rows for replay
# MAGIC - DLT pipeline integration example

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Widget configuration

# COMMAND ----------

dbutils.widgets.text("catalog",        "main",          "Unity Catalog catalog")
dbutils.widgets.text("schema",         "data_quality",  "Schema / database")
dbutils.widgets.text("checkpoint_root", "/tmp/dq_checkpoints", "Root path for streaming checkpoints")

CATALOG          = dbutils.widgets.get("catalog")
SCHEMA           = dbutils.widgets.get("schema")
CHECKPOINT_ROOT  = dbutils.widgets.get("checkpoint_root")

print(f"Target  : {CATALOG}.{SCHEMA}")
print(f"Checkpoints: {CHECKPOINT_ROOT}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Imports & shared utilities

# COMMAND ----------

from datetime import datetime, timezone
from typing import Optional, Dict, List

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType, TimestampType, ArrayType, BooleanType, StructField
)

# ---------------------------------------------------------------------------
# Small internal helpers
# ---------------------------------------------------------------------------

def _now_utc() -> datetime:
    return datetime.now(timezone.utc)


def _fqn(table_name: str) -> str:
    """Return fully-qualified table name: catalog.schema.table."""
    # Allow callers to pass already-qualified names through unchanged.
    if table_name.count(".") >= 2:
        return table_name
    return f"{CATALOG}.{SCHEMA}.{table_name}"


def _quarantine_table_name(source_table: str) -> str:
    """
    Derive the quarantine table name from a source table name.
    Strips any catalog/schema prefix before appending _quarantine.
    """
    base = source_table.split(".")[-1]
    return f"{base}_quarantine"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `create_quarantine_table()` — DDL

# COMMAND ----------

def create_quarantine_table(source_table_name: str) -> str:
    """
    Create (if not already present) a Delta quarantine table that mirrors the
    schema of *source_table_name* and adds four quarantine metadata columns:

    | Column | Type | Description |
    |---|---|---|
    | _quarantine_reason | STRING | Human-readable explanation of why the row was quarantined |
    | _quarantine_timestamp | TIMESTAMP | UTC timestamp at which the row was quarantined |
    | _source_table | STRING | Fully-qualified name of the originating table |
    | _rule_violated | ARRAY<STRING> | Names of every rule the row violated |
    | _reprocess_flag | BOOLEAN | TRUE when the row has been marked for reprocessing |
    | _reprocess_at | TIMESTAMP | When the reprocess flag was set |

    Parameters
    ----------
    source_table_name : Fully-qualified (catalog.schema.table) or plain table name.
                        The source table must exist so its schema can be read.

    Returns
    -------
    str : Fully-qualified name of the created quarantine table.
    """
    src_fqn  = _fqn(source_table_name)
    qt_name  = _quarantine_table_name(source_table_name)
    qt_fqn   = _fqn(qt_name)

    # Read the source schema to build matching DDL columns
    src_schema = spark.table(src_fqn).schema

    # Build column definitions from source, skipping any pre-existing quarantine cols
    _quarantine_cols = {
        "_quarantine_reason",
        "_quarantine_timestamp",
        "_source_table",
        "_rule_violated",
        "_reprocess_flag",
        "_reprocess_at",
    }
    source_col_defs = ", ".join(
        f"`{f.name}` {f.dataType.simpleString()}"
        for f in src_schema
        if f.name not in _quarantine_cols
    )

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {qt_fqn} (
            {source_col_defs},
            _quarantine_reason     STRING        COMMENT 'Why this row was quarantined',
            _quarantine_timestamp  TIMESTAMP     COMMENT 'UTC timestamp of quarantine event',
            _source_table          STRING        COMMENT 'Originating source table (fully-qualified)',
            _rule_violated         ARRAY<STRING> COMMENT 'List of rule names this row violated',
            _reprocess_flag        BOOLEAN       COMMENT 'TRUE when marked for reprocessing after correction',
            _reprocess_at          TIMESTAMP     COMMENT 'When the reprocess flag was last set'
        )
        USING DELTA
        COMMENT 'Quarantine side-table for {src_fqn} — rows that failed one or more DQ rules'
        TBLPROPERTIES (
            'delta.enableChangeDataFeed' = 'true',
            'quarantine.source_table'    = '{src_fqn}'
        )
    """)

    print(f"Quarantine table ready: {qt_fqn}")
    return qt_fqn

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `quarantine_stream()` — route bad rows via inverted predicates
# MAGIC
# MAGIC For each expectation `E` in *expectations_dict* the quarantine predicate is
# MAGIC `NOT (E)` (or equivalently `NOT E IS TRUE`, which handles NULLs correctly).
# MAGIC A row is quarantined if it fails **any** rule — i.e. the combined filter is the
# MAGIC union (OR) of all inverted predicates.

# COMMAND ----------

def _invert_predicate(expression: str) -> str:
    """
    Wrap a SQL predicate in a NULL-safe NOT() so that NULLs also fail.

    Original : transaction_id IS NOT NULL
    Inverted : NOT (transaction_id IS NOT NULL) IS TRUE
              → TRUE when transaction_id IS NULL  (the bad case)

    Using `NOT (expr) IS TRUE` rather than plain `NOT (expr)` ensures that
    expressions returning NULL are treated as failures (NULL IS TRUE → FALSE,
    so NOT (NULL) IS TRUE → TRUE, meaning: yes, this is a violation).
    """
    return f"NOT ({expression}) IS TRUE"


def _build_violation_column(expectations_dict: Dict[str, str]) -> F.Column:
    """
    Return a Spark Column (ARRAY<STRING>) listing every rule name whose
    inverted predicate is TRUE for the given row.
    """
    when_clauses = [
        F.when(F.expr(_invert_predicate(expr)), F.lit(name))
        for name, expr in expectations_dict.items()
    ]
    # array_remove drops NULLs produced by unmatched WHEN branches
    return F.array_remove(F.array(*when_clauses), None).alias("_rule_violated")


def quarantine_stream(
    source_table: str,
    expectations_dict: Dict[str, str],
    quarantine_table: Optional[str] = None,
    trigger_interval: str = "30 seconds",
) -> None:
    """
    Start a Structured Streaming query that continuously reads *source_table*,
    identifies rows violating any rule in *expectations_dict*, and appends them
    to the quarantine table.

    Each quarantined row is annotated with:
    - ``_rule_violated``         : list of rule names that fired
    - ``_quarantine_reason``     : comma-joined rule names (human-readable)
    - ``_quarantine_timestamp``  : ingestion time
    - ``_source_table``          : originating table name
    - ``_reprocess_flag``        : FALSE (default, not yet reviewed)
    - ``_reprocess_at``          : NULL (not yet reprocessed)

    Parameters
    ----------
    source_table      : Fully-qualified Delta table to stream from.
    expectations_dict : Dict of {rule_name: sql_predicate} — the *passing*
                        predicates; this function inverts them automatically.
    quarantine_table  : Destination table name.  Defaults to
                        ``{source_base}_quarantine`` in the configured catalog/schema.
    trigger_interval  : Trigger.processingTime interval (default: "30 seconds").
                        Pass "once" for a one-shot batch run.

    Returns
    -------
    None  (the streaming query runs in the background; access via
           ``spark.streams.active``)
    """
    src_fqn = _fqn(source_table)

    # Ensure quarantine table exists
    qt_fqn = quarantine_table or create_quarantine_table(source_table)

    if not expectations_dict:
        raise ValueError("expectations_dict is empty — no rules to evaluate.")

    # Build the combined failure filter: row fails if ANY inverted predicate is TRUE
    failure_conditions = [
        F.expr(_invert_predicate(expr))
        for expr in expectations_dict.values()
    ]
    any_failure = failure_conditions[0]
    for cond in failure_conditions[1:]:
        any_failure = any_failure | cond

    violated_col   = _build_violation_column(expectations_dict)
    checkpoint_path = f"{CHECKPOINT_ROOT}/{qt_fqn.replace('.', '_')}"

    stream = (
        spark.readStream
             .format("delta")
             .table(src_fqn)
             .filter(any_failure)                             # only bad rows
             .withColumn("_rule_violated",         violated_col)
             .withColumn("_quarantine_reason",
                         F.concat_ws(", ", F.col("_rule_violated")))
             .withColumn("_quarantine_timestamp",  F.current_timestamp())
             .withColumn("_source_table",          F.lit(src_fqn))
             .withColumn("_reprocess_flag",        F.lit(False))
             .withColumn("_reprocess_at",          F.lit(None).cast(TimestampType()))
    )

    query = (
        stream.writeStream
              .format("delta")
              .outputMode("append")
              .option("checkpointLocation", checkpoint_path)
              .trigger(processingTime=trigger_interval)
              .toTable(qt_fqn)
    )

    print(f"Quarantine stream started: {src_fqn} → {qt_fqn}")
    print(f"  Checkpoint : {checkpoint_path}")
    print(f"  Query name : {query.name}")
    print(f"  Query id   : {query.id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. `quarantine_summary()` — dashboard-ready aggregations

# COMMAND ----------

def quarantine_summary(quarantine_table: str) -> Dict[str, DataFrame]:
    """
    Produce a set of aggregated DataFrames suitable for a monitoring dashboard
    or a `display()` call.

    Parameters
    ----------
    quarantine_table : Fully-qualified (or plain) name of the quarantine table.

    Returns
    -------
    dict with keys:
        "by_rule"   : count of violations grouped by rule name
        "by_date"   : daily quarantine volume
        "by_source" : count per source table (useful when one quarantine table
                      receives from multiple sources)
        "total"     : single-row DataFrame with an overall record count and
                      date range
        "top_offenders" : top-10 rules by violation count (descending)
    """
    qt_fqn = _fqn(quarantine_table)

    base = spark.table(qt_fqn)

    # Explode the _rule_violated array so each rule gets its own count row
    exploded = base.select(
        F.explode("_rule_violated").alias("rule_name"),
        "_quarantine_timestamp",
        "_source_table",
        "_reprocess_flag",
    )

    by_rule = (
        exploded
        .groupBy("rule_name")
        .agg(
            F.count("*").alias("violation_count"),
            F.min("_quarantine_timestamp").alias("first_seen"),
            F.max("_quarantine_timestamp").alias("last_seen"),
        )
        .orderBy(F.desc("violation_count"))
    )

    by_date = (
        base
        .groupBy(F.to_date("_quarantine_timestamp").alias("quarantine_date"))
        .agg(
            F.count("*").alias("quarantined_records"),
            F.countDistinct(F.explode_outer("_rule_violated")).alias("distinct_rules_fired"),
        )
        .orderBy("quarantine_date")
    )

    by_source = (
        base
        .groupBy("_source_table")
        .agg(
            F.count("*").alias("total_quarantined"),
            F.sum(F.col("_reprocess_flag").cast("int")).alias("pending_reprocess"),
        )
        .orderBy(F.desc("total_quarantined"))
    )

    total = base.agg(
        F.count("*").alias("total_records"),
        F.min("_quarantine_timestamp").alias("earliest_quarantine"),
        F.max("_quarantine_timestamp").alias("latest_quarantine"),
        F.sum(F.col("_reprocess_flag").cast("int")).alias("flagged_for_reprocess"),
    )

    top_offenders = by_rule.limit(10)

    return {
        "by_rule":       by_rule,
        "by_date":       by_date,
        "by_source":     by_source,
        "total":         total,
        "top_offenders": top_offenders,
    }


def display_quarantine_summary(quarantine_table: str) -> None:
    """
    Convenience wrapper that calls quarantine_summary() and displays all views.
    Intended for interactive notebook use.
    """
    summary = quarantine_summary(quarantine_table)

    print("=" * 60)
    print("TOTAL")
    print("=" * 60)
    display(summary["total"])

    print("=" * 60)
    print("TOP OFFENDING RULES")
    print("=" * 60)
    display(summary["top_offenders"])

    print("=" * 60)
    print("VIOLATIONS BY DATE")
    print("=" * 60)
    display(summary["by_date"])

    print("=" * 60)
    print("VIOLATIONS BY SOURCE TABLE")
    print("=" * 60)
    display(summary["by_source"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. `reprocess_quarantined_records()` — mark records for replay

# COMMAND ----------

def reprocess_quarantined_records(
    quarantine_table: str,
    corrected_filter: str,
    reason_note: str = "Manually reviewed and cleared for reprocessing",
) -> int:
    """
    Mark quarantined rows that now satisfy *corrected_filter* as ready for
    reprocessing by setting ``_reprocess_flag = TRUE``.

    Downstream reprocessing pipelines should read the quarantine table filtered
    on ``_reprocess_flag = TRUE``, apply any transforms, write to the target
    table, and then call ``clear_reprocess_flag()`` to reset the flag.

    Parameters
    ----------
    quarantine_table : Fully-qualified (or plain) quarantine table name.
    corrected_filter : A SQL WHERE-clause predicate identifying the rows that
                       have been corrected and are safe to replay.
                       Example: "_rule_violated = ARRAY('fin_bronze_amount_positive')
                                 AND amount > 0"
    reason_note      : Optional note appended to the quarantine reason for
                       audit purposes.

    Returns
    -------
    int : Number of rows flagged for reprocessing.
    """
    qt_fqn = _fqn(quarantine_table)
    now    = _now_utc().strftime("%Y-%m-%d %H:%M:%S")

    # Count matching rows before update so we can return a meaningful number
    count_before = spark.sql(f"""
        SELECT COUNT(*) AS n
        FROM   {qt_fqn}
        WHERE  _reprocess_flag = FALSE
          AND  ({corrected_filter})
    """).collect()[0]["n"]

    if count_before == 0:
        print("No rows matched the corrected_filter — nothing to flag.")
        return 0

    spark.sql(f"""
        UPDATE {qt_fqn}
        SET    _reprocess_flag = TRUE,
               _reprocess_at   = TIMESTAMP '{now}',
               _quarantine_reason = CONCAT(_quarantine_reason, ' | {reason_note}')
        WHERE  _reprocess_flag = FALSE
          AND  ({corrected_filter})
    """)

    print(f"Flagged {count_before} row(s) in {qt_fqn} for reprocessing.")
    return count_before


def clear_reprocess_flag(
    quarantine_table: str,
    processed_filter: str = "_reprocess_flag = TRUE",
) -> int:
    """
    Reset ``_reprocess_flag`` to FALSE after rows have been successfully
    reprocessed back into the main pipeline.

    Parameters
    ----------
    quarantine_table : Fully-qualified (or plain) quarantine table name.
    processed_filter : SQL WHERE clause identifying rows to clear.
                       Defaults to all rows with _reprocess_flag = TRUE.

    Returns
    -------
    int : Number of rows cleared.
    """
    qt_fqn      = _fqn(quarantine_table)
    now         = _now_utc().strftime("%Y-%m-%d %H:%M:%S")

    count = spark.sql(f"""
        SELECT COUNT(*) AS n FROM {qt_fqn} WHERE {processed_filter}
    """).collect()[0]["n"]

    spark.sql(f"""
        UPDATE {qt_fqn}
        SET    _reprocess_flag = FALSE,
               _reprocess_at   = TIMESTAMP '{now}'
        WHERE  {processed_filter}
    """)

    print(f"Cleared reprocess flag for {count} row(s) in {qt_fqn}.")
    return count

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. `get_reprocess_batch()` — read rows pending reprocessing

# COMMAND ----------

def get_reprocess_batch(quarantine_table: str) -> DataFrame:
    """
    Return a DataFrame of all quarantined rows that have been flagged for
    reprocessing (``_reprocess_flag = TRUE``).

    The returned DataFrame intentionally excludes the quarantine metadata
    columns so it can be written directly back to the source schema.

    Parameters
    ----------
    quarantine_table : Fully-qualified (or plain) quarantine table name.

    Returns
    -------
    pyspark.sql.DataFrame
    """
    qt_fqn = _fqn(quarantine_table)

    _meta_cols = {
        "_quarantine_reason",
        "_quarantine_timestamp",
        "_source_table",
        "_rule_violated",
        "_reprocess_flag",
        "_reprocess_at",
    }

    schema = spark.table(qt_fqn).schema
    payload_cols = [f.name for f in schema if f.name not in _meta_cols]

    return (
        spark.table(qt_fqn)
             .filter(F.col("_reprocess_flag") == True)
             .select(*payload_cols)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Example usage — standalone Structured Streaming
# MAGIC
# MAGIC The cells below demonstrate the full lifecycle outside a DLT context.
# MAGIC Uncomment and adapt as needed.

# COMMAND ----------

# ---------------------------------------------------------------------------
# Step 1: Create the quarantine table for an existing source table
# ---------------------------------------------------------------------------
# qt = create_quarantine_table("main.bronze.raw_transactions")
# print(f"Quarantine table: {qt}")

# COMMAND ----------

# ---------------------------------------------------------------------------
# Step 2: Define expectations (same format as @dlt.expect_all)
# ---------------------------------------------------------------------------
# expectations = {
#     "not_null_transaction_id": "transaction_id IS NOT NULL",
#     "amount_positive":         "amount > 0",
#     "currency_valid":          "currency IN ('USD', 'EUR', 'GBP')",
# }

# COMMAND ----------

# ---------------------------------------------------------------------------
# Step 3: Start the quarantine stream (runs continuously in the background)
# ---------------------------------------------------------------------------
# quarantine_stream(
#     source_table      = "main.bronze.raw_transactions",
#     expectations_dict = expectations,
#     trigger_interval  = "30 seconds",
# )

# COMMAND ----------

# ---------------------------------------------------------------------------
# Step 4: View a summary of quarantined records
# ---------------------------------------------------------------------------
# display_quarantine_summary("raw_transactions_quarantine")

# COMMAND ----------

# ---------------------------------------------------------------------------
# Step 5: Mark corrected records for reprocessing
# ---------------------------------------------------------------------------
# n = reprocess_quarantined_records(
#     quarantine_table = "raw_transactions_quarantine",
#     corrected_filter = "amount > 0 AND currency IN ('USD', 'EUR', 'GBP')",
#     reason_note      = "Data corrected by upstream fix deployed 2026-07-06",
# )
# print(f"{n} records queued for reprocessing")

# COMMAND ----------

# ---------------------------------------------------------------------------
# Step 6: Reprocess — write back to the target table and clear the flag
# ---------------------------------------------------------------------------
# batch = get_reprocess_batch("raw_transactions_quarantine")
# batch.write.format("delta").mode("append").saveAsTable("main.silver.transactions")
# clear_reprocess_flag("raw_transactions_quarantine")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Example usage — DLT pipeline context
# MAGIC
# MAGIC DLT pipelines cannot run Structured Streaming queries directly inside the
# MAGIC notebook, but the quarantine pattern integrates cleanly via a **companion
# MAGIC streaming table** defined alongside your main DLT tables.
# MAGIC
# MAGIC ```python
# MAGIC # ── DLT pipeline notebook ────────────────────────────────────────────────── #
# MAGIC import dlt
# MAGIC from pyspark.sql import functions as F
# MAGIC from quarantine.quarantine_manager import (
# MAGIC     _invert_predicate,
# MAGIC     _build_violation_column,
# MAGIC )
# MAGIC
# MAGIC EXPECTATIONS = {
# MAGIC     "not_null_transaction_id": "transaction_id IS NOT NULL",
# MAGIC     "amount_positive":         "amount > 0",
# MAGIC     "currency_valid":          "currency IN ('USD', 'EUR', 'GBP')",
# MAGIC }
# MAGIC
# MAGIC # ── 1. Main silver table: rows that PASS all rules ───────────────────────── #
# MAGIC @dlt.table(name="silver_transactions", comment="Validated financial transactions")
# MAGIC @dlt.expect_all_or_drop(EXPECTATIONS)
# MAGIC def silver_transactions():
# MAGIC     return dlt.read_stream("bronze_raw_transactions")
# MAGIC
# MAGIC
# MAGIC # ── 2. Quarantine table: rows that FAIL any rule ─────────────────────────── #
# MAGIC @dlt.table(
# MAGIC     name    = "silver_transactions_quarantine",
# MAGIC     comment = "Rows failing DQ rules — tagged with violated rule names",
# MAGIC )
# MAGIC def silver_transactions_quarantine():
# MAGIC     src = dlt.read_stream("bronze_raw_transactions")
# MAGIC
# MAGIC     # Build the combined failure filter
# MAGIC     failure_conditions = [
# MAGIC         F.expr(_invert_predicate(expr))
# MAGIC         for expr in EXPECTATIONS.values()
# MAGIC     ]
# MAGIC     any_failure = failure_conditions[0]
# MAGIC     for cond in failure_conditions[1:]:
# MAGIC         any_failure = any_failure | cond
# MAGIC
# MAGIC     violated_col = _build_violation_column(EXPECTATIONS)
# MAGIC
# MAGIC     return (
# MAGIC         src
# MAGIC         .filter(any_failure)
# MAGIC         .withColumn("_rule_violated",         violated_col)
# MAGIC         .withColumn("_quarantine_reason",
# MAGIC                     F.concat_ws(", ", F.col("_rule_violated")))
# MAGIC         .withColumn("_quarantine_timestamp",  F.current_timestamp())
# MAGIC         .withColumn("_source_table",
# MAGIC                     F.lit("bronze_raw_transactions"))
# MAGIC         .withColumn("_reprocess_flag",        F.lit(False))
# MAGIC         .withColumn("_reprocess_at",
# MAGIC                     F.lit(None).cast("timestamp"))
# MAGIC     )
# MAGIC ```
# MAGIC
# MAGIC ### Key design notes
# MAGIC
# MAGIC 1. **Symmetric predicates** — the main table uses `@dlt.expect_all_or_drop`
# MAGIC    with the *positive* predicates; the quarantine table uses the *inverted*
# MAGIC    predicates.  Together they form a lossless partition of the stream.
# MAGIC
# MAGIC 2. **No double-reads** — both tables read from the same bronze source; DLT
# MAGIC    handles fan-out internally using its incremental processing engine.
# MAGIC
# MAGIC 3. **Rule updates** — change `EXPECTATIONS` (or load from `rule_repository`)
# MAGIC    and trigger a DLT pipeline refresh to re-evaluate all rules.
# MAGIC
# MAGIC 4. **Reprocessing** — after correcting upstream data, call
# MAGIC    `reprocess_quarantined_records()` from this notebook to flag rows, then
# MAGIC    replay them through a separate backfill pipeline.
