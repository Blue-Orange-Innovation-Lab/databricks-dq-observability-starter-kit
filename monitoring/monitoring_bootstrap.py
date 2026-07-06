# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Lakehouse Monitoring Bootstrap
# MAGIC
# MAGIC ## Overview
# MAGIC
# MAGIC **Databricks Lakehouse Monitoring** (formerly Delta Live Tables Quality Monitoring) provides automated
# MAGIC data quality and model performance monitoring directly on Delta tables in Unity Catalog. It continuously
# MAGIC profiles your data and computes statistical metrics — such as row counts, null rates, distribution
# MAGIC summaries, and drift signals — storing results in auto-managed metric tables you can query with SQL or
# MAGIC visualise in dashboards.
# MAGIC
# MAGIC ### Why Data Quality Monitoring Matters
# MAGIC
# MAGIC | Risk | Consequence | Monitoring Signal |
# MAGIC |------|-------------|-------------------|
# MAGIC | Silent schema drift | Downstream pipelines silently break | Schema change alert |
# MAGIC | Volume anomalies | Missing or duplicated ingestion runs | Row-count deviation |
# MAGIC | Distribution shift | Stale ML features, biased outputs | Wasserstein / KS drift score |
# MAGIC | Null rate regression | Report errors, model degradation | Null-rate custom metric |
# MAGIC | Prediction drift | Model accuracy decay in production | InferenceLog profile drift |
# MAGIC
# MAGIC ### Three Analysis Profile Types
# MAGIC
# MAGIC | Profile | Best For | Key Signals |
# MAGIC |---------|----------|-------------|
# MAGIC | **TimeSeries** | Event / fact tables with a timestamp column | Volume trends, distribution drift over time windows |
# MAGIC | **Snapshot** | Reference / dimension / lookup tables | Full-table completeness and schema change detection |
# MAGIC | **InferenceLog** | ML model input-output tables | Feature and prediction drift; links to LLMOps Starter Kit |
# MAGIC
# MAGIC ### Metric Tables
# MAGIC
# MAGIC For each monitored table Databricks creates two companion tables in the same schema:
# MAGIC
# MAGIC * `<table_name>_profile_metrics` — per-window statistical summaries (min, max, mean, stddev, null rate, distinct count, percentiles, …)
# MAGIC * `<table_name>_drift_metrics`   — pairwise drift scores (KS statistic, Wasserstein distance, population stability index, …)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC **Related Accelerators**
# MAGIC * Accelerator #1 — LLMOps Starter Kit (InferenceLog for LLM input/output tables)
# MAGIC * Accelerator #2 — This notebook (DQ Observability Starter Kit)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 — Prerequisites & Widget Configuration
# MAGIC
# MAGIC Set the widgets below, then run **Run All** to bootstrap monitors for every table in the
# MAGIC target schema, or call the helper functions individually from other cells.

# COMMAND ----------

dbutils.widgets.removeAll()

dbutils.widgets.text(
    "catalog",
    "main",
    "Target Catalog",
)
dbutils.widgets.text(
    "schema",
    "default",
    "Target Schema",
)
dbutils.widgets.dropdown(
    "monitoring_mode",
    "auto",
    ["auto", "manual"],
    "Monitoring Mode (auto=scan all tables / manual=call functions directly)",
)
dbutils.widgets.text(
    "output_schema",
    "",
    "Output Schema for metric tables (leave blank = same as target schema)",
)
dbutils.widgets.text(
    "baseline_days",
    "30",
    "TimeSeries baseline window (days from first event)",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 — Imports & SDK Initialisation

# COMMAND ----------

import re
import logging
from datetime import datetime, timedelta
from typing import Optional

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import (
    MonitorInferenceLog,
    MonitorInferenceLogProblemType,
    MonitorSnapshot,
    MonitorTimeSeries,
    MonitorCronSchedule,
    MonitorCustomMetric,
    MonitorCustomMetricType,
    MonitorDataClassificationConfig,
)
from pyspark.sql import functions as F, types as T

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("lakehouse_monitoring")

w = WorkspaceClient()

# Read widget values
CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
MONITORING_MODE = dbutils.widgets.get("monitoring_mode").strip()
OUTPUT_SCHEMA_RAW = dbutils.widgets.get("output_schema").strip()
BASELINE_DAYS = int(dbutils.widgets.get("baseline_days").strip() or "30")

OUTPUT_SCHEMA = OUTPUT_SCHEMA_RAW if OUTPUT_SCHEMA_RAW else SCHEMA

print(f"Catalog        : {CATALOG}")
print(f"Schema         : {SCHEMA}")
print(f"Monitoring mode: {MONITORING_MODE}")
print(f"Output schema  : {OUTPUT_SCHEMA}")
print(f"Baseline days  : {BASELINE_DAYS}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 — Core Helper Functions

# COMMAND ----------


def _full_name(catalog: str, schema: str, table: str) -> str:
    """Return the three-part Unity Catalog table name."""
    return f"{catalog}.{schema}.{table}"


def _output_table_prefix(catalog: str, output_schema: str, table: str) -> str:
    """Return the Unity Catalog prefix used for auto-generated metric tables.

    Databricks appends ``_profile_metrics`` / ``_drift_metrics`` to this prefix.
    """
    return f"{catalog}.{output_schema}.{table}"


def _infer_timestamp_column(df) -> Optional[str]:
    """Heuristically identify the most likely timestamp column in a DataFrame schema.

    Checks, in order of preference:
    1. Columns whose type is ``TimestampType`` or ``DateType``
    2. Column names that contain common temporal keywords (``timestamp``, ``date``, ``time``,
       ``created``, ``updated``, ``event_time``, ``ts``)

    Args:
        df: A Spark DataFrame whose schema will be inspected.

    Returns:
        The name of the best candidate column, or ``None`` if none is found.
    """
    TEMPORAL_KEYWORDS = ("timestamp", "date", "time", "created", "updated", "event_time", "_ts", "_at")

    # First pass: prefer typed timestamp/date columns
    for field in df.schema.fields:
        if isinstance(field.dataType, (T.TimestampType, T.DateType)):
            return field.name

    # Second pass: name-based heuristic
    for field in df.schema.fields:
        lower = field.name.lower()
        if any(kw in lower for kw in TEMPORAL_KEYWORDS):
            return field.name

    return None


def _has_prediction_columns(df) -> bool:
    """Return True if the DataFrame looks like an ML inference table.

    Detection heuristic: schema contains at least one column whose name
    matches common prediction / label / score / probability patterns.

    Args:
        df: A Spark DataFrame whose schema will be inspected.

    Returns:
        True when prediction-like columns are present.
    """
    INFERENCE_KEYWORDS = (
        "prediction", "predict", "label", "score", "probability",
        "proba", "output", "response", "inference",
    )
    for field in df.schema.fields:
        lower = field.name.lower()
        if any(kw in lower for kw in INFERENCE_KEYWORDS):
            return True
    return False


def _resolve_granularities(granularities: Optional[list[str]]) -> list[str]:
    """Return the resolved list of granularity strings, falling back to sensible defaults.

    Args:
        granularities: Caller-supplied list such as ``["1 day", "1 week"]``, or ``None``.

    Returns:
        A list of granularity strings understood by the Lakehouse Monitoring API.
    """
    return granularities if granularities else ["1 day", "1 week"]


# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 — Monitor Creation Functions

# COMMAND ----------


def create_monitor(
    table_name: str,
    profile_type: str,
    timestamp_col: Optional[str] = None,
    granularities: Optional[list[str]] = None,
    baseline_table: Optional[str] = None,
    model_id_col: Optional[str] = None,
    prediction_col: Optional[str] = None,
    label_col: Optional[str] = None,
    problem_type: str = "regression",
    output_schema_name: Optional[str] = None,
    slicing_exprs: Optional[list[str]] = None,
    schedule_cron: Optional[str] = None,
    skip_if_exists: bool = True,
) -> dict:
    """Create or update a Lakehouse Monitor on a Unity Catalog table.

    This function wraps the Databricks SDK ``quality_monitors`` API and supports
    all three analysis profile types: **TimeSeries**, **Snapshot**, and **InferenceLog**.

    Args:
        table_name:
            Fully-qualified table name in the form ``catalog.schema.table``.
        profile_type:
            One of ``"timeseries"``, ``"snapshot"``, or ``"inference_log"`` (case-insensitive).
        timestamp_col:
            Required for ``timeseries`` and ``inference_log`` profiles. Name of the column that
            contains the event/inference timestamp.
        granularities:
            Time-window granularities for the TimeSeries profile, e.g. ``["1 day", "1 week"]``.
            Defaults to ``["1 day", "1 week"]`` when not specified.
        baseline_table:
            Optional fully-qualified name of a baseline Delta table. When provided, drift metrics
            are computed relative to this baseline rather than the prior window.
        model_id_col:
            For ``inference_log`` profiles: column that identifies the model version / run ID.
        prediction_col:
            For ``inference_log`` profiles: column containing model predictions.
        label_col:
            For ``inference_log`` profiles: optional column containing ground-truth labels. When
            present, quality metrics such as accuracy or RMSE are computed.
        problem_type:
            For ``inference_log`` profiles: ``"regression"`` (default) or ``"classification"``.
        output_schema_name:
            Unity Catalog schema (``catalog.schema``) where metric tables will be written. Defaults
            to the schema of ``table_name``.
        slicing_exprs:
            Optional list of SQL expressions used to slice metrics, e.g.
            ``["region = 'us-east-1'", "user_tier"]``.
        schedule_cron:
            Optional quartz-cron expression controlling refresh cadence, e.g.
            ``"0 0 8 * * ?"`` (daily at 08:00). When omitted the monitor refreshes on each
            pipeline run.
        skip_if_exists:
            When ``True`` (default) the function returns immediately if the monitor already exists,
            preserving any manual configuration changes. Set to ``False`` to force an update.

    Returns:
        A dict with keys ``table_name``, ``profile_type``, ``status``, and ``monitor`` (the SDK
        response object, serialised to a dict).

    Raises:
        ValueError: If ``profile_type`` is unrecognised or required parameters are missing.
        Exception: Propagates SDK / REST errors after logging them.

    Examples:
        Create a TimeSeries monitor::

            create_monitor(
                table_name="main.sales.orders",
                profile_type="timeseries",
                timestamp_col="order_timestamp",
                granularities=["1 day", "1 week"],
            )

        Create an InferenceLog monitor::

            create_monitor(
                table_name="main.ml.predictions",
                profile_type="inference_log",
                timestamp_col="scored_at",
                model_id_col="model_version",
                prediction_col="prediction",
                label_col="actual",
                problem_type="regression",
            )
    """
    profile_type = profile_type.lower().replace("-", "_")
    VALID_PROFILES = {"timeseries", "snapshot", "inference_log"}
    if profile_type not in VALID_PROFILES:
        raise ValueError(f"profile_type must be one of {VALID_PROFILES}, got: {profile_type!r}")

    if profile_type in ("timeseries", "inference_log") and not timestamp_col:
        raise ValueError(f"timestamp_col is required for profile_type={profile_type!r}")

    if profile_type == "inference_log" and not prediction_col:
        raise ValueError("prediction_col is required for profile_type='inference_log'")

    logger.info("Creating %s monitor on %s …", profile_type, table_name)

    # Determine output schema
    parts = table_name.split(".")
    if len(parts) != 3:
        raise ValueError(
            f"table_name must be fully qualified (catalog.schema.table), got: {table_name!r}"
        )
    default_output = f"{parts[0]}.{parts[1]}"
    resolved_output_schema = output_schema_name or default_output

    # Check whether monitor already exists
    if skip_if_exists:
        try:
            existing = w.quality_monitors.get(table_name=table_name)
            logger.info("Monitor already exists on %s — skipping (skip_if_exists=True).", table_name)
            return {
                "table_name": table_name,
                "profile_type": profile_type,
                "status": "already_exists",
                "monitor": existing.as_dict(),
            }
        except Exception:
            pass  # Monitor does not exist yet — proceed to creation

    # Build the profile object
    if profile_type == "timeseries":
        profile = MonitorTimeSeries(
            timestamp_col=timestamp_col,
            granularities=_resolve_granularities(granularities),
        )
        kwargs = dict(time_series=profile)

    elif profile_type == "snapshot":
        profile = MonitorSnapshot()
        kwargs = dict(snapshot=profile)

    else:  # inference_log
        pt = (
            MonitorInferenceLogProblemType.PROBLEM_TYPE_CLASSIFICATION
            if problem_type.lower() == "classification"
            else MonitorInferenceLogProblemType.PROBLEM_TYPE_REGRESSION
        )
        profile = MonitorInferenceLog(
            timestamp_col=timestamp_col,
            model_id_col=model_id_col or "model_id",
            prediction_col=prediction_col,
            label_col=label_col,
            problem_type=pt,
            granularities=_resolve_granularities(granularities),
        )
        kwargs = dict(inference_log=profile)

    # Optional shared parameters
    if baseline_table:
        kwargs["baseline_table_name"] = baseline_table
    if slicing_exprs:
        kwargs["slicing_exprs"] = slicing_exprs
    if schedule_cron:
        kwargs["schedule"] = MonitorCronSchedule(quartz_cron_expression=schedule_cron)

    kwargs["output_schema_name"] = resolved_output_schema

    try:
        monitor = w.quality_monitors.create(table_name=table_name, **kwargs)
        logger.info("Monitor created successfully on %s.", table_name)
        return {
            "table_name": table_name,
            "profile_type": profile_type,
            "status": "created",
            "monitor": monitor.as_dict(),
        }
    except Exception as exc:
        logger.error("Failed to create monitor on %s: %s", table_name, exc)
        raise


# COMMAND ----------


def bootstrap_catalog(
    catalog: str,
    schema: str,
    auto_detect: bool = True,
    output_schema: Optional[str] = None,
    baseline_days: int = BASELINE_DAYS,
    dry_run: bool = False,
) -> list[dict]:
    """Scan every table in a Unity Catalog schema and auto-create appropriate monitors.

    Detection rules (evaluated in order):

    1. **InferenceLog** — table contains prediction/label/score-like columns.
    2. **TimeSeries**  — table contains a timestamp or date-type column.
    3. **Snapshot**    — all other tables.

    When ``auto_detect=False`` all tables receive a **Snapshot** monitor, regardless of
    their column types.

    For TimeSeries monitors a baseline table is optionally derived from the first
    ``baseline_days`` days of data and written to the output schema.

    Args:
        catalog:
            Unity Catalog name (e.g. ``"main"``).
        schema:
            Schema (database) name to scan (e.g. ``"sales"``).
        auto_detect:
            When ``True`` (default) the function inspects each table's schema and
            selects the most appropriate profile type. When ``False`` every table
            receives a Snapshot monitor.
        output_schema:
            Destination schema for metric tables. Defaults to ``schema``.
        baseline_days:
            Number of days from the earliest event used to create a TimeSeries baseline
            snapshot table.
        dry_run:
            When ``True`` the function logs what it *would* do but does not call the API.

    Returns:
        A list of result dicts, one per table, as returned by :func:`create_monitor`.

    Examples:
        Bootstrap all tables in the ``sales`` schema::

            results = bootstrap_catalog("main", "sales")
            for r in results:
                print(r["table_name"], r["profile_type"], r["status"])
    """
    resolved_output = output_schema or schema
    results = []

    tables = spark.sql(f"SHOW TABLES IN {catalog}.{schema}").collect()
    logger.info("Found %d table(s) in %s.%s", len(tables), catalog, schema)

    for row in tables:
        table = row["tableName"]
        full_table = _full_name(catalog, schema, table)

        try:
            df = spark.table(full_table)
        except Exception as exc:
            logger.warning("Could not read %s (%s) — skipping.", full_table, exc)
            results.append({"table_name": full_table, "status": "skipped", "reason": str(exc)})
            continue

        # Determine profile type
        if auto_detect and _has_prediction_columns(df):
            profile_type = "inference_log"
            ts_col = _infer_timestamp_column(df)
            pred_col = next(
                (
                    f.name
                    for f in df.schema.fields
                    if any(
                        kw in f.name.lower()
                        for kw in ("prediction", "predict", "output", "score")
                    )
                ),
                None,
            )
            label_col = next(
                (
                    f.name
                    for f in df.schema.fields
                    if any(kw in f.name.lower() for kw in ("label", "actual", "ground_truth"))
                ),
                None,
            )
            kwargs = dict(
                timestamp_col=ts_col,
                prediction_col=pred_col,
                label_col=label_col,
                output_schema_name=f"{catalog}.{resolved_output}",
            )

        elif auto_detect and _infer_timestamp_column(df):
            profile_type = "timeseries"
            ts_col = _infer_timestamp_column(df)

            # Build baseline from first N days of data
            baseline_table = None
            try:
                min_ts = df.agg(F.min(ts_col)).collect()[0][0]
                if min_ts:
                    cutoff = min_ts + timedelta(days=baseline_days)
                    baseline_df = df.filter(F.col(ts_col) <= F.lit(cutoff))
                    baseline_table_name = f"{catalog}.{resolved_output}.{table}_baseline"
                    if not dry_run:
                        baseline_df.write.format("delta").mode("overwrite").option(
                            "overwriteSchema", "true"
                        ).saveAsTable(baseline_table_name)
                        logger.info("Baseline table written: %s", baseline_table_name)
                    baseline_table = baseline_table_name
            except Exception as exc:
                logger.warning("Could not create baseline for %s: %s", full_table, exc)

            kwargs = dict(
                timestamp_col=ts_col,
                granularities=["1 day", "1 week"],
                baseline_table=baseline_table,
                output_schema_name=f"{catalog}.{resolved_output}",
            )

        else:
            profile_type = "snapshot"
            kwargs = dict(output_schema_name=f"{catalog}.{resolved_output}")

        logger.info(
            "[%s] %s → %s profile",
            "DRY RUN" if dry_run else "LIVE",
            full_table,
            profile_type,
        )

        if dry_run:
            results.append(
                {
                    "table_name": full_table,
                    "profile_type": profile_type,
                    "status": "dry_run",
                    "kwargs": kwargs,
                }
            )
            continue

        try:
            result = create_monitor(
                table_name=full_table,
                profile_type=profile_type,
                **kwargs,
            )
            results.append(result)
        except Exception as exc:
            logger.error("Failed for %s: %s", full_table, exc)
            results.append(
                {
                    "table_name": full_table,
                    "profile_type": profile_type,
                    "status": "error",
                    "error": str(exc),
                }
            )

    return results


# COMMAND ----------


def create_custom_metric(
    table_name: str,
    metric_name: str,
    sql_expression: str,
    column_name: Optional[str] = None,
    metric_type: str = "aggregate",
) -> dict:
    """Register a custom SQL metric on an existing Lakehouse Monitor.

    Custom metrics extend the built-in statistical profile with arbitrary SQL aggregations
    computed over each monitoring window. They appear alongside built-in metrics in the
    ``_profile_metrics`` companion table.

    Args:
        table_name:
            Fully-qualified name of the monitored table (``catalog.schema.table``).
        metric_name:
            Unique name for the metric (snake_case recommended, e.g. ``"null_rate_regression"``).
        sql_expression:
            SQL expression evaluated within the monitoring window. Use ``:table`` as an alias
            for the source table within the expression. Examples:

            * ``"SUM(revenue) / LAG(SUM(revenue), 1) OVER (ORDER BY window_start) - 1"``
            * ``"COUNT_IF(amount IS NULL) / COUNT(*)"``
        column_name:
            When the metric targets a specific column, provide its name here. Leave ``None``
            for table-level aggregate metrics.
        metric_type:
            One of ``"aggregate"`` (default) or ``"derived"``.
            - ``"aggregate"`` — computed inside each monitoring window using a SQL aggregate.
            - ``"derived"``  — computed from other already-calculated metrics (post-aggregation).

    Returns:
        A dict with ``table_name``, ``metric_name``, and the updated SDK monitor object.

    Raises:
        ValueError: If ``metric_type`` is unrecognised.
        Exception: Propagates SDK errors after logging them.

    Examples:
        Register a null-rate metric on the ``amount`` column::

            create_custom_metric(
                table_name="main.sales.orders",
                metric_name="null_rate_amount",
                sql_expression="COUNT_IF(:column IS NULL) / COUNT(*)",
                column_name="amount",
            )
    """
    metric_type = metric_type.lower()
    if metric_type not in ("aggregate", "derived"):
        raise ValueError("metric_type must be 'aggregate' or 'derived'")

    sdk_type = (
        MonitorCustomMetricType.CUSTOM_METRIC_TYPE_AGGREGATE
        if metric_type == "aggregate"
        else MonitorCustomMetricType.CUSTOM_METRIC_TYPE_DERIVED
    )

    custom_metric = MonitorCustomMetric(
        name=metric_name,
        definition=sql_expression,
        input_columns=[column_name] if column_name else [":table"],
        type=sdk_type,
    )

    logger.info("Registering custom metric '%s' on %s …", metric_name, table_name)
    try:
        # Fetch existing monitor config and append the new metric
        existing = w.quality_monitors.get(table_name=table_name)
        existing_metrics = existing.custom_metrics or []
        # Avoid duplicates by name
        updated_metrics = [m for m in existing_metrics if m.name != metric_name] + [custom_metric]

        updated = w.quality_monitors.update(
            table_name=table_name,
            custom_metrics=updated_metrics,
        )
        logger.info("Custom metric '%s' registered successfully.", metric_name)
        return {
            "table_name": table_name,
            "metric_name": metric_name,
            "status": "registered",
            "monitor": updated.as_dict(),
        }
    except Exception as exc:
        logger.error("Failed to register custom metric '%s' on %s: %s", metric_name, table_name, exc)
        raise


# COMMAND ----------


def get_monitor_status(
    catalog: str,
    schema: str,
    output_schema: Optional[str] = None,
) -> "pyspark.sql.DataFrame":
    """Return a Spark DataFrame summarising the health of all monitors in a schema.

    The summary includes monitor status, profile type, last refresh time, and quick-access
    paths to the generated metric tables.

    Args:
        catalog:
            Unity Catalog name.
        schema:
            Schema name to inspect.
        output_schema:
            Schema where metric tables were written. Defaults to ``schema``.

    Returns:
        A Spark DataFrame with columns:

        * ``table_name``        — fully-qualified monitored table
        * ``profile_type``      — TimeSeries / Snapshot / InferenceLog
        * ``monitor_status``    — SDK status string (e.g. ``MONITOR_STATUS_ACTIVE``)
        * ``last_refresh_time`` — UTC timestamp of the most recent profile run
        * ``profile_metrics_table`` — path to the ``_profile_metrics`` companion table
        * ``drift_metrics_table``   — path to the ``_drift_metrics`` companion table

    Examples:
        Display monitor health as a styled table::

            status_df = get_monitor_status("main", "sales")
            display(status_df)
    """
    resolved_output = output_schema or schema
    tables = spark.sql(f"SHOW TABLES IN {catalog}.{schema}").collect()

    rows = []
    for row in tables:
        table = row["tableName"]
        full_table = _full_name(catalog, schema, table)

        # Skip auto-generated metric tables
        if table.endswith("_profile_metrics") or table.endswith("_drift_metrics"):
            continue

        try:
            mon = w.quality_monitors.get(table_name=full_table)
            # Determine profile label
            if mon.time_series:
                ptype = "TimeSeries"
            elif mon.inference_log:
                ptype = "InferenceLog"
            else:
                ptype = "Snapshot"

            rows.append(
                (
                    full_table,
                    ptype,
                    str(mon.status) if mon.status else "UNKNOWN",
                    str(mon.last_analyzed_time) if hasattr(mon, "last_analyzed_time") else None,
                    f"{catalog}.{resolved_output}.{table}_profile_metrics",
                    f"{catalog}.{resolved_output}.{table}_drift_metrics",
                )
            )
        except Exception:
            rows.append(
                (
                    full_table,
                    "NOT_MONITORED",
                    "NO_MONITOR",
                    None,
                    None,
                    None,
                )
            )

    schema_struct = T.StructType(
        [
            T.StructField("table_name", T.StringType()),
            T.StructField("profile_type", T.StringType()),
            T.StructField("monitor_status", T.StringType()),
            T.StructField("last_refresh_time", T.StringType()),
            T.StructField("profile_metrics_table", T.StringType()),
            T.StructField("drift_metrics_table", T.StringType()),
        ]
    )
    return spark.createDataFrame(rows, schema=schema_struct)


# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 — TimeSeries Monitor Example

# COMMAND ----------

# MAGIC %md
# MAGIC ### TimeSeries Profile
# MAGIC
# MAGIC Use this profile for **event / fact tables** that contain a reliable timestamp column — such as
# MAGIC order tables, clickstream events, or sensor readings.
# MAGIC
# MAGIC **What it monitors:**
# MAGIC * Row-count trends per time window (daily / weekly)
# MAGIC * Per-column distribution summaries (min, max, mean, stddev, percentiles)
# MAGIC * Population Stability Index (PSI) and Kolmogorov-Smirnov drift against a baseline window
# MAGIC
# MAGIC **Default granularities:** `1 day`, `1 week`
# MAGIC
# MAGIC **Baseline strategy:** The first N days of data are snapshotted into a baseline table so drift is
# MAGIC measured against a stable historical reference, not just the prior window.

# COMMAND ----------

# Example — create a TimeSeries monitor on an orders table
ORDERS_TABLE = f"{CATALOG}.{SCHEMA}.orders"

timeseries_result = create_monitor(
    table_name=ORDERS_TABLE,
    profile_type="timeseries",
    timestamp_col="order_timestamp",       # Column containing the event timestamp
    granularities=["1 day", "1 week"],     # Monitor at daily and weekly granularity
    baseline_table=None,                   # Set to a Delta table path to compare against a fixed baseline
    output_schema_name=f"{CATALOG}.{OUTPUT_SCHEMA}",
    slicing_exprs=["region", "product_category"],  # Optional: per-slice metrics
    skip_if_exists=True,
)

print(timeseries_result["status"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 — Snapshot Monitor Example

# COMMAND ----------

# MAGIC %md
# MAGIC ### Snapshot Profile
# MAGIC
# MAGIC Use this profile for **reference / dimension / lookup tables** that change infrequently and do not
# MAGIC have a meaningful time dimension — such as product catalogues, customer segments, or feature store
# MAGIC tables.
# MAGIC
# MAGIC **What it monitors:**
# MAGIC * Full-table row count and schema completeness at each refresh
# MAGIC * Column-level null rates and distinct value counts
# MAGIC * Schema change detection (added, removed, or type-changed columns)
# MAGIC
# MAGIC Snapshot monitors are the safest default for any table whose update cadence is unknown.

# COMMAND ----------

# Example — create a Snapshot monitor on a product catalogue
PRODUCTS_TABLE = f"{CATALOG}.{SCHEMA}.products"

snapshot_result = create_monitor(
    table_name=PRODUCTS_TABLE,
    profile_type="snapshot",
    output_schema_name=f"{CATALOG}.{OUTPUT_SCHEMA}",
    skip_if_exists=True,
)

print(snapshot_result["status"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 — InferenceLog Monitor Example

# COMMAND ----------

# MAGIC %md
# MAGIC ### InferenceLog Profile
# MAGIC
# MAGIC Use this profile for **ML model input-output tables** — tables that record features sent to a
# MAGIC model and the predictions (and optionally ground-truth labels) it returned.
# MAGIC
# MAGIC **What it monitors:**
# MAGIC * Feature distribution drift (per input column, per time window)
# MAGIC * Prediction distribution drift
# MAGIC * Model quality metrics when ground-truth labels are available (accuracy, RMSE, F1, …)
# MAGIC * Per model-version breakdown via the `model_id_col`
# MAGIC
# MAGIC **LLMOps integration:** When monitoring LLM input/output tables, pair this notebook with
# MAGIC **Accelerator #1 — LLMOps Starter Kit** which pre-processes chat completions into a structured
# MAGIC InferenceLog schema and enriches predictions with LLM-as-a-judge quality scores.

# COMMAND ----------

# Example — create an InferenceLog monitor on an ML predictions table
PREDICTIONS_TABLE = f"{CATALOG}.{SCHEMA}.model_predictions"

inference_result = create_monitor(
    table_name=PREDICTIONS_TABLE,
    profile_type="inference_log",
    timestamp_col="scored_at",              # When the inference was made
    model_id_col="model_version",           # Tracks drift per model version
    prediction_col="prediction",            # Model output column
    label_col="actual_value",               # Ground-truth column (optional but recommended)
    problem_type="regression",              # "regression" or "classification"
    granularities=["1 day", "1 week"],
    output_schema_name=f"{CATALOG}.{OUTPUT_SCHEMA}",
    skip_if_exists=True,
)

print(inference_result["status"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 — Custom Metrics

# COMMAND ----------

# MAGIC %md
# MAGIC ### Custom Metric Examples
# MAGIC
# MAGIC Custom metrics let you embed domain-specific data-quality rules directly into the monitoring
# MAGIC framework. They are evaluated inside each monitoring window and stored alongside the built-in
# MAGIC statistics in the `_profile_metrics` table.
# MAGIC
# MAGIC | Metric | Type | Purpose |
# MAGIC |--------|------|---------|
# MAGIC | `revenue_dod_pct_change` | derived | Revenue day-over-day percent change — detects sudden revenue spikes or drops |
# MAGIC | `null_rate_amount` | aggregate | Null rate on the `amount` column — regression detection for ETL issues |
# MAGIC | `row_count_anomaly` | derived | Flags windows where row count deviates >20 % from the rolling mean |

# COMMAND ----------

# ── Custom Metric 1: Revenue day-over-day percent change ──────────────────────
# Derived metric: computed from per-window aggregates after they are calculated.
# The expression references built-in `sum` aggregate via the window functions available
# in the derived metric context.

revenue_dod_result = create_custom_metric(
    table_name=ORDERS_TABLE,
    metric_name="revenue_dod_pct_change",
    sql_expression="""
        (SUM(revenue) - LAG(SUM(revenue), 1) OVER (ORDER BY window_start))
        / NULLIF(LAG(SUM(revenue), 1) OVER (ORDER BY window_start), 0)
    """,
    column_name="revenue",
    metric_type="derived",
)
print(revenue_dod_result["status"])

# COMMAND ----------

# ── Custom Metric 2: Null rate regression detection ───────────────────────────
# Aggregate metric: fraction of rows where `amount` is NULL.
# A sudden increase indicates an upstream ETL failure.

null_rate_result = create_custom_metric(
    table_name=ORDERS_TABLE,
    metric_name="null_rate_amount",
    sql_expression="COUNT_IF(amount IS NULL) / COUNT(*)",
    column_name="amount",
    metric_type="aggregate",
)
print(null_rate_result["status"])

# COMMAND ----------

# ── Custom Metric 3: Row count anomaly (>20 % deviation) ──────────────────────
# Derived metric: compares the current window row count against a rolling average.
# Returns 1 when the deviation exceeds 20 %, 0 otherwise.

row_count_anomaly_result = create_custom_metric(
    table_name=ORDERS_TABLE,
    metric_name="row_count_anomaly_flag",
    sql_expression="""
        CASE
            WHEN ABS(COUNT(*) - AVG(COUNT(*)) OVER ())
                 / NULLIF(AVG(COUNT(*)) OVER (), 0) > 0.20
            THEN 1
            ELSE 0
        END
    """,
    column_name=None,   # Table-level metric
    metric_type="derived",
)
print(row_count_anomaly_result["status"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8 — Reading Metric Tables

# COMMAND ----------

# MAGIC %md
# MAGIC ### Querying `_profile_metrics` and `_drift_metrics`
# MAGIC
# MAGIC Every monitored table gets two auto-managed companion tables:
# MAGIC
# MAGIC | Table | Contents | Key Columns |
# MAGIC |-------|----------|-------------|
# MAGIC | `<table>_profile_metrics` | Per-window per-column statistics | `window_start`, `window_end`, `column_name`, `metric_name`, `metric_value` |
# MAGIC | `<table>_drift_metrics`   | Per-window drift scores vs baseline | `window_start`, `window_end`, `column_name`, `drift_type`, `drift_value`, `threshold` |
# MAGIC
# MAGIC #### Typical analysis patterns
# MAGIC
# MAGIC ```sql
# MAGIC -- Row count trend
# MAGIC SELECT window_start, metric_value AS row_count
# MAGIC FROM main.sales.orders_profile_metrics
# MAGIC WHERE metric_name = 'count' AND column_name = ':table'
# MAGIC ORDER BY window_start;
# MAGIC
# MAGIC -- Columns with KS drift score above 0.1 in the past 7 days
# MAGIC SELECT column_name, MAX(drift_value) AS max_ks
# MAGIC FROM main.sales.orders_drift_metrics
# MAGIC WHERE drift_type = 'KS_TEST'
# MAGIC   AND window_start >= current_date() - INTERVAL 7 DAYS
# MAGIC GROUP BY column_name
# MAGIC HAVING max_ks > 0.1
# MAGIC ORDER BY max_ks DESC;
# MAGIC
# MAGIC -- Null rate over time for the amount column
# MAGIC SELECT window_start, metric_value AS null_rate
# MAGIC FROM main.sales.orders_profile_metrics
# MAGIC WHERE metric_name = 'null_rate' AND column_name = 'amount'
# MAGIC ORDER BY window_start;
# MAGIC ```

# COMMAND ----------

# Read profile metrics for the orders table programmatically
PROFILE_METRICS_TABLE = f"{CATALOG}.{OUTPUT_SCHEMA}.orders_profile_metrics"
DRIFT_METRICS_TABLE   = f"{CATALOG}.{OUTPUT_SCHEMA}.orders_drift_metrics"

try:
    profile_df = spark.table(PROFILE_METRICS_TABLE)
    print(f"Profile metrics schema ({PROFILE_METRICS_TABLE}):")
    profile_df.printSchema()

    print("\nSample — row count per window:")
    (
        profile_df
        .filter(
            (F.col("metric_name") == "count") & (F.col("column_name") == ":table")
        )
        .select("window_start", "window_end", "metric_value")
        .orderBy("window_start", ascending=False)
        .limit(10)
        .display()
    )
except Exception as exc:
    print(f"Metric table not yet available ({PROFILE_METRICS_TABLE}): {exc}")

# COMMAND ----------

try:
    drift_df = spark.table(DRIFT_METRICS_TABLE)
    print(f"Drift metrics schema ({DRIFT_METRICS_TABLE}):")
    drift_df.printSchema()

    print("\nSample — top drifting columns (last 7 days):")
    (
        drift_df
        .filter(F.col("window_start") >= F.date_sub(F.current_date(), 7))
        .groupBy("column_name", "drift_type")
        .agg(F.max("drift_value").alias("max_drift"))
        .orderBy("max_drift", ascending=False)
        .limit(20)
        .display()
    )
except Exception as exc:
    print(f"Drift metrics table not yet available ({DRIFT_METRICS_TABLE}): {exc}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9 — Bootstrap All Tables (Auto Mode)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Bootstrap All Tables
# MAGIC
# MAGIC When `monitoring_mode` is set to **`auto`** in the widget, the cell below scans every table
# MAGIC in the target schema and creates the most appropriate monitor automatically.
# MAGIC
# MAGIC Set `dry_run=True` first to preview what would be created without making any API calls.

# COMMAND ----------

if MONITORING_MODE == "auto":
    print(f"Auto-bootstrapping monitors for {CATALOG}.{SCHEMA} …\n")

    # Dry run first — preview decisions
    dry_run_results = bootstrap_catalog(
        catalog=CATALOG,
        schema=SCHEMA,
        auto_detect=True,
        output_schema=OUTPUT_SCHEMA,
        baseline_days=BASELINE_DAYS,
        dry_run=True,
    )

    print("=== Dry-run preview ===")
    for r in dry_run_results:
        print(f"  {r['table_name']:60s} → {r.get('profile_type', 'N/A'):12s}  [{r['status']}]")

    print(f"\n{len(dry_run_results)} table(s) identified. Set dry_run=False below to apply.")

    # Uncomment to apply after reviewing the dry-run output:
    # live_results = bootstrap_catalog(
    #     catalog=CATALOG,
    #     schema=SCHEMA,
    #     auto_detect=True,
    #     output_schema=OUTPUT_SCHEMA,
    #     baseline_days=BASELINE_DAYS,
    #     dry_run=False,
    # )
    # for r in live_results:
    #     print(f"  {r['table_name']:60s} → {r.get('profile_type', 'N/A'):12s}  [{r['status']}]")

else:
    print("Monitoring mode is 'manual' — call create_monitor() or bootstrap_catalog() directly.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10 — Monitor Health Dashboard

# COMMAND ----------

# MAGIC %md
# MAGIC ### Monitor Health Summary
# MAGIC
# MAGIC Use `get_monitor_status()` to get a live overview of every table in the schema and the
# MAGIC health of its associated monitor. Run this cell at any time to check status.

# COMMAND ----------

status_df = get_monitor_status(
    catalog=CATALOG,
    schema=SCHEMA,
    output_schema=OUTPUT_SCHEMA,
)

display(status_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11 — Trigger a Manual Refresh

# COMMAND ----------

# MAGIC %md
# MAGIC Monitors refresh automatically on schedule, but you can also trigger an immediate refresh
# MAGIC (e.g. after a large backfill) using the SDK.

# COMMAND ----------


def refresh_monitor(table_name: str) -> None:
    """Trigger an immediate, on-demand refresh of a Lakehouse Monitor.

    Useful after large backfills or schema migrations where you want updated metrics
    without waiting for the next scheduled run.

    Args:
        table_name: Fully-qualified name of the monitored table (``catalog.schema.table``).
    """
    logger.info("Triggering manual refresh for %s …", table_name)
    w.quality_monitors.run_refresh(table_name=table_name)
    logger.info("Refresh triggered. Check the monitor UI for run status.")


# Example usage (uncomment to run):
# refresh_monitor(f"{CATALOG}.{SCHEMA}.orders")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 12 — Teardown (Optional)

# COMMAND ----------

# MAGIC %md
# MAGIC > **Warning:** The cell below permanently deletes monitors. It is disabled by default.
# MAGIC > Uncomment only when you intentionally want to remove monitors (e.g. during integration tests
# MAGIC > or schema migration).

# COMMAND ----------


def delete_monitor(table_name: str) -> None:
    """Permanently delete the Lakehouse Monitor associated with a table.

    This does **not** delete the metric tables themselves — those remain as Delta tables in
    the output schema and can be dropped separately if needed.

    Args:
        table_name: Fully-qualified name of the monitored table (``catalog.schema.table``).
    """
    logger.warning("Deleting monitor for %s …", table_name)
    w.quality_monitors.delete(table_name=table_name)
    logger.info("Monitor deleted: %s", table_name)


# Example (uncomment only when intentional):
# delete_monitor(f"{CATALOG}.{SCHEMA}.orders")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Summary
# MAGIC
# MAGIC | Step | Function | Description |
# MAGIC |------|----------|-------------|
# MAGIC | Bootstrap all tables | `bootstrap_catalog()` | Auto-detects profile type and creates monitors |
# MAGIC | Create a single monitor | `create_monitor()` | Fine-grained control over profile and options |
# MAGIC | Add a custom metric | `create_custom_metric()` | Attach domain-specific SQL metrics |
# MAGIC | Check health | `get_monitor_status()` | Summary DataFrame of all monitors |
# MAGIC | Force refresh | `refresh_monitor()` | Trigger an on-demand profile run |
# MAGIC | Remove monitor | `delete_monitor()` | Clean up during migrations |
# MAGIC
# MAGIC **Next steps:**
# MAGIC * Connect the `_drift_metrics` tables to a Databricks SQL Dashboard for live alerting
# MAGIC * Set a `schedule_cron` on critical tables to align with your pipeline SLA
# MAGIC * Pair with **Accelerator #1 — LLMOps Starter Kit** for end-to-end LLM observability
