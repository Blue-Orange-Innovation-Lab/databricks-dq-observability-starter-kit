# Databricks notebook source

# MAGIC %md
# MAGIC # Generic / Universal DLT Expectations — Data Quality & Observability Starter Kit
# MAGIC
# MAGIC **This is the recommended starting template for any new domain.**
# MAGIC
# MAGIC It is intentionally domain-agnostic: column names, table names, and rule values are
# MAGIC all clearly marked with `# CUSTOMIZE` comments so you can search for those markers
# MAGIC and replace them with your own schema in minutes.
# MAGIC
# MAGIC ## How to adapt this template
# MAGIC
# MAGIC 1. **Search for `# CUSTOMIZE`** — every location that requires your input is tagged.
# MAGIC 2. Replace the placeholder column names (e.g. `record_id`, `category`) with your
# MAGIC    real column names.
# MAGIC 3. Replace the placeholder value lists and thresholds with your business rules.
# MAGIC 4. Rename the DLT table functions and `@dlt.table(name=...)` strings to match your
# MAGIC    domain (e.g. `bronze_orders`, `silver_orders`, `gold_order_summary`).
# MAGIC 5. Optionally replace the hard-coded expectation dictionaries with a call to
# MAGIC    `load_expectations_from_table()` to drive rules from the centralized Delta
# MAGIC    rule repository (see the *Rule Repository* section below).
# MAGIC
# MAGIC ## Medallion layer strategy
# MAGIC
# MAGIC | Layer  | DLT Decorator              | On Violation                    | When to use                                      |
# MAGIC |--------|----------------------------|---------------------------------|--------------------------------------------------|
# MAGIC | Bronze | `@dlt.expect_all`          | **WARN** — retain every record  | Raw ingestion; preserve source fidelity          |
# MAGIC | Silver | `@dlt.expect_all_or_drop`  | **DROP** — discard bad records  | Business rule validation; protect consumers      |
# MAGIC | Gold   | `@dlt.expect_all_or_fail`  | **FAIL** — abort the pipeline   | Aggregations / reporting; zero-tolerance         |
# MAGIC
# MAGIC ## File structure
# MAGIC
# MAGIC ```
# MAGIC expectations/
# MAGIC   generic/
# MAGIC     dlt_expectations_generic.py   <- you are here (universal template)
# MAGIC   financial/
# MAGIC     dlt_expectations_financial.py <- domain-specific example
# MAGIC   healthcare/
# MAGIC     dlt_expectations_healthcare.py
# MAGIC   ecommerce/
# MAGIC     dlt_expectations_ecommerce.py
# MAGIC   iot/
# MAGIC     dlt_expectations_iot.py
# MAGIC rule_repository/                  <- centralized rules Delta table (see helper below)
# MAGIC monitoring/                       <- observability dashboards and alerting
# MAGIC quarantine/                       <- quarantine table pattern for rejected records
# MAGIC ```
# MAGIC
# MAGIC ## References
# MAGIC
# MAGIC - [Delta Live Tables expectations docs](https://docs.databricks.com/en/delta-live-tables/expectations.html)
# MAGIC - [DLT Python API reference](https://docs.databricks.com/en/delta-live-tables/python-ref.html)
# MAGIC - [Unity Catalog best practices](https://docs.databricks.com/en/data-governance/unity-catalog/best-practices.html)

# COMMAND ----------

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    LongType,
    TimestampType,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration
# MAGIC
# MAGIC Widgets parameterise the catalog, schema, and source path so this pipeline can be
# MAGIC promoted across environments (dev → staging → prod) by changing pipeline configuration
# MAGIC JSON — no code changes required.
# MAGIC
# MAGIC ### Passing values in a DLT pipeline
# MAGIC
# MAGIC In the DLT pipeline definition UI or JSON, add entries under `configuration`:
# MAGIC
# MAGIC ```json
# MAGIC {
# MAGIC   "configuration": {
# MAGIC     "catalog":     "prod_catalog",
# MAGIC     "schema":      "my_domain",
# MAGIC     "source_path": "/Volumes/prod_catalog/my_domain/raw/events"
# MAGIC   }
# MAGIC }
# MAGIC ```
# MAGIC
# MAGIC Widget defaults below are used when running the notebook interactively (not via DLT).

# COMMAND ----------

# ---------------------------------------------------------------------------
# CUSTOMIZE: Change the default widget values to match your environment.
#   - catalog:     Your Unity Catalog catalog name.
#   - schema:      Target schema / database where DLT will write managed tables.
#   - source_path: Cloud storage path or Volume path to raw source files.
# ---------------------------------------------------------------------------

dbutils.widgets.text(
    "catalog",
    "main",                              # CUSTOMIZE: your catalog name
    "Unity Catalog catalog name",
)
dbutils.widgets.text(
    "schema",
    "my_domain_dq",                      # CUSTOMIZE: your target schema
    "Target schema / database name",
)
dbutils.widgets.text(
    "source_path",
    "/Volumes/main/my_domain_dq/raw",    # CUSTOMIZE: path to your raw source data
    "Cloud storage / Volume path for raw source files",
)
dbutils.widgets.text(
    "source_format",
    "json",                              # CUSTOMIZE: json | csv | parquet | avro | delta
    "Raw file format consumed by Auto Loader",
)
dbutils.widgets.text(
    "primary_key_column",
    "record_id",                         # CUSTOMIZE: your primary key column name
    "Primary key column used for non-null and dedup checks",
)
dbutils.widgets.text(
    "rules_table",
    "main.dq_repository.dq_rules",      # CUSTOMIZE: fully-qualified rules Delta table
    "Centralized DQ rules table (catalog.schema.table)",
)

CATALOG            = dbutils.widgets.get("catalog")
SCHEMA             = dbutils.widgets.get("schema")
SOURCE_PATH        = dbutils.widgets.get("source_path")
SOURCE_FORMAT      = dbutils.widgets.get("source_format")
PRIMARY_KEY_COLUMN = dbutils.widgets.get("primary_key_column")
RULES_TABLE        = dbutils.widgets.get("rules_table")

# Convenience prefix — not required by DLT but useful for logging and cross-pipeline reads.
TABLE_PREFIX = f"{CATALOG}.{SCHEMA}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Source Schema (Optional but Recommended)
# MAGIC
# MAGIC Providing an explicit schema at the Bronze layer has two benefits:
# MAGIC
# MAGIC 1. **Predictability** — columns always exist even when the source omits them, which
# MAGIC    prevents `AnalysisException` errors in downstream tables.
# MAGIC 2. **Observability** — unexpected type changes in the source surface as cast failures
# MAGIC    that land in your quality metrics rather than silently corrupting values.
# MAGIC
# MAGIC **CUSTOMIZE:** Replace the fields below with your own column names and types.
# MAGIC You can remove this block entirely and use `cloudFiles.inferColumnTypes = true`
# MAGIC if you prefer schema inference during the prototyping phase.

# COMMAND ----------

# CUSTOMIZE: Replace with your own source schema.
# All fields are intentionally nullable at Bronze — type enforcement happens at Silver.
# Keep StringType for identifiers to capture exactly what the source sent.
RAW_SOURCE_SCHEMA = StructType(
    [
        # --- Identity fields --------------------------------------------------------
        StructField("record_id",       StringType(),    nullable=True),   # CUSTOMIZE
        StructField("entity_id",       StringType(),    nullable=True),   # CUSTOMIZE
        # --- Measurement / value fields ---------------------------------------------
        StructField("metric_value",    DoubleType(),    nullable=True),   # CUSTOMIZE
        StructField("quantity",        LongType(),      nullable=True),   # CUSTOMIZE
        # --- Classification fields --------------------------------------------------
        StructField("category",        StringType(),    nullable=True),   # CUSTOMIZE
        StructField("status",          StringType(),    nullable=True),   # CUSTOMIZE
        StructField("region",          StringType(),    nullable=True),   # CUSTOMIZE
        # --- Temporal fields --------------------------------------------------------
        StructField("event_timestamp", StringType(),    nullable=True),   # CUSTOMIZE (parsed at Silver)
        StructField("event_date",      StringType(),    nullable=True),   # CUSTOMIZE
        # --- Free-form / optional fields --------------------------------------------
        StructField("description",     StringType(),    nullable=True),   # CUSTOMIZE
        StructField("external_ref",    StringType(),    nullable=True),   # CUSTOMIZE
    ]
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rule Repository Helper
# MAGIC
# MAGIC The centralized rule repository is a Delta table that stores DQ expectations as rows.
# MAGIC Driving rules from a table (rather than hard-coding them in notebooks) gives you:
# MAGIC
# MAGIC - **A single source of truth** — business analysts can update rules without touching
# MAGIC   pipeline code.
# MAGIC - **Auditability** — the table is versioned by Delta, so you can time-travel to see
# MAGIC   what rules were active on any given day.
# MAGIC - **Reuse** — the same rule row can be referenced by multiple domain pipelines.
# MAGIC
# MAGIC ### Expected rule table schema
# MAGIC
# MAGIC | Column          | Type    | Description                                               |
# MAGIC |-----------------|---------|-----------------------------------------------------------|
# MAGIC | `rule_name`     | STRING  | Human-readable name; becomes the expectation key          |
# MAGIC | `rule_expr`     | STRING  | Spark SQL boolean expression evaluated per row            |
# MAGIC | `layer`         | STRING  | `bronze`, `silver`, or `gold`                             |
# MAGIC | `domain`        | STRING  | Domain tag, e.g. `generic`, `financial`, `iot`            |
# MAGIC | `is_active`     | BOOLEAN | `true` = include in pipeline; `false` = skip              |
# MAGIC | `severity`      | STRING  | `warn`, `drop`, or `fail` (informational, mirrors layer)  |
# MAGIC
# MAGIC ### Example rows
# MAGIC
# MAGIC ```
# MAGIC rule_name                    | rule_expr                      | layer  | domain  | is_active
# MAGIC ------------------------------|--------------------------------|--------|---------|----------
# MAGIC record_id is not null        | record_id IS NOT NULL          | bronze | generic | true
# MAGIC metric_value is positive     | metric_value > 0               | silver | generic | true
# MAGIC status is valid              | status IN ('OPEN','CLOSED')    | silver | generic | true
# MAGIC ```
# MAGIC
# MAGIC See `rule_repository/` in this starter kit for the table creation notebook and
# MAGIC sample seed data.

# COMMAND ----------


def load_expectations_from_table(
    rules_table: str,
    layer: str,
    domain: str = "generic",
) -> dict:
    """Load DLT expectation rules from the centralized Delta rule-repository table.

    This function queries the shared rule table and converts active rows into the
    ``{rule_name: sql_expression}`` dictionary format consumed by ``@dlt.expect_all``,
    ``@dlt.expect_all_or_drop``, and ``@dlt.expect_all_or_fail``.

    Using this helper decouples business rules from pipeline code: analysts edit
    rows in the rule table; engineers re-run (or trigger) the DLT pipeline to pick
    up the changes without any notebook edits.

    Args:
        rules_table: Fully-qualified Delta table name in the form
            ``catalog.schema.table``, e.g. ``main.dq_repository.dq_rules``.
            The table must contain at minimum the columns ``rule_name``,
            ``rule_expr``, ``layer``, ``domain``, and ``is_active``.
        layer: Medallion layer to filter on. One of ``"bronze"``, ``"silver"``,
            or ``"gold"``. Rows where ``layer != layer`` are excluded.
        domain: Domain tag to filter on, e.g. ``"generic"``, ``"financial"``,
            ``"iot"``. Use ``"generic"`` for cross-domain rules, or your own
            domain identifier for domain-specific rules.

            Pass ``domain="*"`` (or omit the domain column from the filter) if
            you want to load ALL active rules for the layer regardless of domain.

    Returns:
        A ``dict[str, str]`` mapping ``rule_name -> rule_expr``.  Returns an
        empty dict (``{}``) if the table is unavailable or no matching rows are
        found.  An empty dict passed to ``@dlt.expect_all`` is a no-op, so the
        pipeline will not fail if the rules table is temporarily inaccessible.

    Raises:
        Does **not** raise — all exceptions are caught and logged to stdout so
        that a missing or misconfigured rules table degrades gracefully rather
        than aborting the DLT pipeline definition phase.

    Example usage in a DLT table function::

        BRONZE_EXPECTATIONS = load_expectations_from_table(
            rules_table=RULES_TABLE,
            layer="bronze",
            domain="my_domain",
        )

        @dlt.table(name="bronze_events")
        @dlt.expect_all(BRONZE_EXPECTATIONS)
        def bronze_events():
            return spark.readStream.format("cloudFiles") ...

    Notes:
        - This function is called at **pipeline definition time** (when Databricks
          evaluates the notebook to discover DLT tables), not at execution time.
          Changes to the rule table only take effect on the next pipeline run.
        - For very large rule tables, add a partition on ``layer`` and ``domain``
          to keep the query efficient.
        - The ``is_active`` flag lets you soft-delete or temporarily disable rules
          without removing rows — useful for incident response and A/B testing.

    CUSTOMIZE: If your rule table uses different column names, update the
    ``select`` and ``where`` clauses below.
    """
    try:
        rules_df = (
            spark.read.table(rules_table)                       # CUSTOMIZE: adjust column names if different
            .where(
                (F.col("is_active") == True)
                & (F.col("layer") == layer)
                & (
                    (F.col("domain") == domain)
                    | (F.col("domain") == "generic")            # always include cross-domain rules
                )
            )
            .select("rule_name", "rule_expr")
        )

        expectations: dict = {
            row["rule_name"]: row["rule_expr"]
            for row in rules_df.collect()
        }

        if expectations:
            print(
                f"[load_expectations_from_table] Loaded {len(expectations)} "
                f"'{layer}' rules for domain '{domain}' from {rules_table}."
            )
        else:
            print(
                f"[load_expectations_from_table] No active '{layer}' rules found "
                f"for domain '{domain}' in {rules_table}. "
                "Returning empty dict — expectations will be a no-op."
            )

        return expectations

    except Exception as exc:  # noqa: BLE001
        # Degrade gracefully: log the error but do not abort pipeline definition.
        # Replace with your preferred alerting mechanism (e.g. send a Slack/Teams
        # notification, write to an audit log table) for production pipelines.
        print(
            f"[load_expectations_from_table] WARNING: Could not read rules from "
            f"'{rules_table}': {exc}. Falling back to empty expectations dict."
        )
        return {}


# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Layer — Raw Ingestion with WARN Expectations
# MAGIC
# MAGIC ### Purpose
# MAGIC
# MAGIC The Bronze table ingests raw source events with **no records ever dropped**.
# MAGIC Expectation violations are written to the DLT event log as warnings so data
# MAGIC teams can monitor quality trends without blocking ingestion.
# MAGIC
# MAGIC ### What belongs here
# MAGIC
# MAGIC - **Completeness checks** on primary keys and required identity columns.
# MAGIC - **Format / type checks** that detect whether values can be parsed (e.g. is the
# MAGIC   timestamp field a valid ISO-8601 string?).
# MAGIC - **Schema checks** that catch upstream schema drift early.
# MAGIC
# MAGIC ### What does NOT belong here
# MAGIC
# MAGIC - Business rules (those belong at Silver).
# MAGIC - Aggregation constraints (those belong at Gold).
# MAGIC
# MAGIC ### CUSTOMIZE checklist
# MAGIC
# MAGIC 1. Replace `record_id` with your actual primary key column name.
# MAGIC 2. Add/remove columns in `BRONZE_EXPECTATIONS` to match your schema.
# MAGIC 3. Rename `bronze_raw_events` (table name and function name) to fit your domain.
# MAGIC 4. Adjust the `cloudFiles.format` and schema hint options to match your source.
# MAGIC 5. (Optional) Replace the hard-coded dict with `load_expectations_from_table()`.

# COMMAND ----------

# Bronze-layer expectation dictionary.
# Format: { "human-readable rule name": "Spark SQL boolean expression" }
#
# @dlt.expect_all(BRONZE_EXPECTATIONS) — WARN mode.
# ALL records are retained even when they violate an expectation.
# Violations are counted and visible in the DLT quality metrics UI.
#
# CUSTOMIZE: Replace column names and add/remove rules to match your schema.
# A good Bronze set covers: primary key non-null, mandatory field non-null,
# and basic format/type sanity checks.
BRONZE_EXPECTATIONS = {
    # ------------------------------------------------------------------ Completeness
    # CUSTOMIZE: Replace "record_id" with your actual primary key column.
    "record_id is not null":       f"{PRIMARY_KEY_COLUMN} IS NOT NULL",

    # CUSTOMIZE: Replace "entity_id" with the foreign-key or owner identifier.
    "entity_id is not null":       "entity_id IS NOT NULL",

    # CUSTOMIZE: Replace "event_timestamp" with your event time column.
    "event_timestamp is not null": "event_timestamp IS NOT NULL",

    # ------------------------------------------------------------------ Format / type
    # Verify the timestamp string can be parsed — catches upstream format drift.
    # CUSTOMIZE: Adjust the column name and format string to match your source.
    "event_timestamp is parseable": (
        "TO_TIMESTAMP(event_timestamp, 'yyyy-MM-dd\\'T\\'HH:mm:ssXXX') IS NOT NULL"
        # Alternative formats (uncomment the one that matches your source):
        # "CAST(event_timestamp AS TIMESTAMP) IS NOT NULL"
        # "TO_TIMESTAMP(event_timestamp, 'yyyy-MM-dd HH:mm:ss') IS NOT NULL"
    ),

    # CUSTOMIZE: Replace "event_date" with your date column if present.
    "event_date is parseable": "TO_DATE(event_date) IS NOT NULL",

    # CUSTOMIZE: Replace "metric_value" with a numeric column that must be a number.
    # Remove this rule if your Bronze source does not include numeric fields.
    "metric_value is a number": "metric_value IS NULL OR metric_value = metric_value",
    # Note: NaN check — metric_value = metric_value is FALSE only for NaN in Spark SQL.
}

# OPTIONAL: Drive Bronze expectations from the centralized rule table instead.
# Uncomment the two lines below and remove the hard-coded dict above.
#
# BRONZE_EXPECTATIONS = load_expectations_from_table(
#     rules_table=RULES_TABLE, layer="bronze", domain="generic"   # CUSTOMIZE: set your domain
# )


@dlt.table(
    name="bronze_raw_events",                                     # CUSTOMIZE: rename to your domain, e.g. "bronze_orders"
    comment=(
        "Raw source events ingested via Auto Loader. "
        "All records are retained regardless of quality violations. "
        "Violations are surfaced as warnings in the DLT event log for quality trending. "
        "CUSTOMIZE: Update this comment to describe your specific source and domain."
    ),
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true",
        # CUSTOMIZE: Add Unity Catalog tags relevant to your domain.
        # "domain": "my_domain",
        # "owner":  "my-team@company.com",
    },
)
@dlt.expect_all(BRONZE_EXPECTATIONS)
def bronze_raw_events():                                          # CUSTOMIZE: rename to match your table name, e.g. def bronze_orders()
    """Streaming Bronze table: raw ingestion from cloud storage via Auto Loader.

    Reads all files from ``SOURCE_PATH`` using Auto Loader (``cloudFiles``).  The
    explicit ``RAW_SOURCE_SCHEMA`` is applied to prevent inference overhead and make
    schema drift observable.  Two audit columns are appended for lineage:

    - ``_ingest_timestamp``: wall-clock time when the record entered the lakehouse.
    - ``_source_file``:      path of the source file that contained the record.

    Customization guide:
        - Replace ``"json"`` with your actual format: ``"csv"``, ``"parquet"``,
          ``"avro"``, or ``"delta"``.
        - For CSV files add ``.option("header", "true")`` and
          ``.option("delimiter", ",")`` as needed.
        - Replace ``RAW_SOURCE_SCHEMA`` with your schema or set
          ``cloudFiles.inferColumnTypes = true`` during prototyping.
        - For batch (non-streaming) sources, replace ``spark.readStream`` with
          ``spark.read`` and remove the ``.withWatermark()`` call in Silver.
        - Add ``.option("cloudFiles.schemaEvolutionMode", "addNewColumns")`` if
          you want Auto Loader to handle schema evolution automatically.

    Returns:
        A Spark streaming DataFrame with raw source records plus audit columns.
    """
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", SOURCE_FORMAT)              # CUSTOMIZE: set your format as a widget default or hard-code
        .option("cloudFiles.schemaLocation", f"{SOURCE_PATH}/_schema_bronze")
        # CUSTOMIZE: uncomment and adjust for CSV sources:
        # .option("header", "true")
        # .option("delimiter", ",")
        # CUSTOMIZE: uncomment for schema evolution:
        # .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .schema(RAW_SOURCE_SCHEMA)                               # CUSTOMIZE: swap for your schema variable
        .load(SOURCE_PATH)
        # Audit columns — keep these; they are invaluable for debugging lineage.
        .withColumn("_ingest_timestamp", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Layer — Validated & Enriched with DROP Expectations
# MAGIC
# MAGIC ### Purpose
# MAGIC
# MAGIC The Silver table reads from Bronze and applies **business rule validation**.
# MAGIC Records that fail any expectation are **silently dropped** (not quarantined by
# MAGIC default — see `quarantine/` in this starter kit for the quarantine pattern).
# MAGIC Downstream consumers receive only records that conform to the data contract.
# MAGIC
# MAGIC ### What belongs here
# MAGIC
# MAGIC - **Range / bound checks**: numeric values within allowed ranges.
# MAGIC - **Enum / lookup validation**: categorical values belong to an approved set.
# MAGIC - **Temporal validity**: dates not in the future, not implausibly old, etc.
# MAGIC - **Regex / format constraints**: codes, identifiers, or strings matching a pattern.
# MAGIC - **Cross-field consistency**: if field A is set, field B must also be set.
# MAGIC - **Referential integrity** (soft): foreign keys match known values in a lookup table.
# MAGIC
# MAGIC ### CUSTOMIZE checklist
# MAGIC
# MAGIC 1. Replace every `# CUSTOMIZE` rule expression with your actual business rules.
# MAGIC 2. Remove rule categories that are not applicable to your domain.
# MAGIC 3. Rename `silver_validated_events` and the function to match your domain.
# MAGIC 4. Adjust the watermark duration to the maximum late-arrival window for your source.
# MAGIC 5. (Optional) Replace the hard-coded dict with `load_expectations_from_table()`.

# COMMAND ----------

# Silver-layer expectation dictionary.
# @dlt.expect_all_or_drop(SILVER_EXPECTATIONS) — DROP mode.
# Records that fail ANY rule are removed from the output and counted as dropped
# in the DLT quality metrics dashboard.
#
# CUSTOMIZE: This section demonstrates five common rule categories.
# Replace, add, or remove rules to match your domain's data contract.
SILVER_EXPECTATIONS = {

    # ================================================================= Range / bound checks
    # Numeric fields must fall within a physically plausible or contractually agreed range.
    # CUSTOMIZE: Replace "metric_value" and the bounds (0, 1_000_000) with your column/limits.
    "metric_value is positive":            "metric_value > 0",
    "metric_value within expected range":  "metric_value <= 1000000",   # CUSTOMIZE: set your upper bound
    # CUSTOMIZE: Replace "quantity" and the bounds with your column/limits.
    "quantity is non-negative":            "quantity >= 0",
    "quantity does not exceed max":        "quantity <= 99999",          # CUSTOMIZE: set your maximum

    # ================================================================= Enum / categorical validation
    # Categorical columns must contain only values from an approved set.
    # CUSTOMIZE: Replace "status" and the value list with your column and valid values.
    "status is a valid value": (
        "status IN ('PENDING', 'ACTIVE', 'COMPLETE', 'CANCELLED', 'ERROR')"
        # CUSTOMIZE: Replace with your domain's valid statuses.
    ),
    # CUSTOMIZE: Replace "category" and the list with your valid categories.
    "category is recognised": (
        "category IN ('TYPE_A', 'TYPE_B', 'TYPE_C')"
        # CUSTOMIZE: Add all valid category values for your domain.
    ),
    # CUSTOMIZE: Replace "region" and the list with your valid region codes.
    "region is a known region": (
        "region IN ('US', 'EU', 'APAC', 'LATAM', 'MEA')"
        # CUSTOMIZE: Remove this rule if region is not applicable to your domain.
    ),

    # ================================================================= Temporal / date validity
    # CUSTOMIZE: Replace "event_timestamp" with your parsed timestamp column.
    # Reject records claiming to be from the future (allow 5-minute clock skew).
    "event is not in the future": (
        "event_timestamp <= CURRENT_TIMESTAMP() + INTERVAL 5 MINUTES"
    ),
    # Reject records that predate a reasonable epoch for your system.
    # CUSTOMIZE: Set an appropriate "system launch" date for your domain.
    "event is not before system launch": (
        "event_timestamp >= TIMESTAMP '2020-01-01 00:00:00'"
        # CUSTOMIZE: Replace with your system's go-live date.
    ),

    # ================================================================= Regex / format patterns
    # String fields that must conform to a pattern (identifier formats, codes, etc.).
    # CUSTOMIZE: Replace "external_ref" and the pattern with your column and regex.
    "external_ref matches expected format": (
        "external_ref IS NULL OR external_ref RLIKE '^[A-Z]{2}[0-9]{6}$'"
        # CUSTOMIZE: Replace the regex with your identifier pattern.
        # Examples:
        #   UUID:        '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
        #   Email:       '^[^@]+@[^@]+\\.[^@]+$'
        #   US phone:    '^\\+1[2-9][0-9]{9}$'
        #   ISO date:    '^[0-9]{4}-[0-1][0-9]-[0-3][0-9]$'
    ),

    # ================================================================= Cross-field consistency
    # When one field is set, a related field must also be set (or satisfy a condition).
    # CUSTOMIZE: Replace column names and conditions with your cross-field rules.
    "complete records have entity_id": (
        "status != 'COMPLETE' OR entity_id IS NOT NULL"
        # CUSTOMIZE: Adjust the conditional logic to your domain's contract.
        # Example: "order is shipped only if address is present"
        #   "status != 'SHIPPED' OR shipping_address IS NOT NULL"
    ),
}

# OPTIONAL: Drive Silver expectations from the centralized rule table instead.
# Uncomment the two lines below and remove the hard-coded dict above.
#
# SILVER_EXPECTATIONS = load_expectations_from_table(
#     rules_table=RULES_TABLE, layer="silver", domain="generic"   # CUSTOMIZE: set your domain
# )


@dlt.table(
    name="silver_validated_events",                               # CUSTOMIZE: rename to your domain, e.g. "silver_orders"
    comment=(
        "Validated and type-cast events. Records failing business rule expectations "
        "are dropped and counted in DLT quality metrics. Safe for consumption by "
        "downstream analytical and ML workloads. "
        "CUSTOMIZE: Update this comment to describe your domain's data contract."
    ),
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true",
        "pipelines.reset.allowed": "true",
        # CUSTOMIZE: Add Unity Catalog tags for your domain.
        # "domain": "my_domain",
        # "pii": "false",
    },
)
@dlt.expect_all_or_drop(SILVER_EXPECTATIONS)
def silver_validated_events():                                    # CUSTOMIZE: rename, e.g. def silver_orders()
    """Streaming Silver table: type casting, normalization, and business rule validation.

    Reads from the Bronze streaming table and applies:

    1. **Type casting** — parse string timestamps/dates into proper Spark types.
    2. **Normalization** — trim whitespace, upper-case categoricals for consistency.
    3. **Business rule validation** — ``SILVER_EXPECTATIONS`` drops non-conforming rows.
    4. **Deduplication** — ``dropDuplicates`` on the primary key within the watermark.

    Customization guide:
        - Replace ``"record_id"`` with your actual primary key column.
        - Replace ``"event_timestamp"`` with your event-time column.
        - Replace ``"bronze_raw_events"`` with the Bronze table name you defined above.
        - Replace ``"status"`` and ``"category"`` normalisation lines with your own
          categorical columns (or remove them if not applicable).
        - Adjust the watermark duration (``"1 hour"``) to the maximum expected
          late-arrival window for your event source.
        - Add ``F.col(...)`` transformations for any domain-specific enrichments
          (e.g. currency normalisation, unit conversion, masking PII).

    Returns:
        A Spark streaming DataFrame containing only valid, deduplicated records
        with properly typed columns.
    """
    return (
        dlt.read_stream("bronze_raw_events")                     # CUSTOMIZE: change to your Bronze table name
        # --- Type casting -----------------------------------------------------------
        # CUSTOMIZE: Replace "event_timestamp" with your timestamp column.
        .withColumn(
            "event_timestamp",
            F.to_timestamp(F.col("event_timestamp")),
        )
        # CUSTOMIZE: Replace "event_date" with your date column, or remove if absent.
        .withColumn(
            "event_date",
            F.to_date(F.col("event_date")),
        )
        # --- Normalization ----------------------------------------------------------
        # CUSTOMIZE: Add/remove normalization steps for your categorical columns.
        .withColumn("status",   F.trim(F.upper(F.col("status"))))
        .withColumn("category", F.trim(F.upper(F.col("category"))))
        .withColumn("region",   F.trim(F.upper(F.col("region"))))
        # --- Watermark & deduplication ---------------------------------------------
        # CUSTOMIZE: Change "event_timestamp" to your event-time column.
        # CUSTOMIZE: Change "1 hour" to your maximum late-arrival tolerance.
        .withWatermark("event_timestamp", "1 hour")
        # CUSTOMIZE: Change "record_id" to your primary key column.
        .dropDuplicates([PRIMARY_KEY_COLUMN])
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Layer — Aggregated Summary with FAIL Expectations
# MAGIC
# MAGIC ### Purpose
# MAGIC
# MAGIC The Gold materialized view produces a **business-level aggregation** consumed by
# MAGIC dashboards, reports, and downstream ML feature stores.  At this layer any expectation
# MAGIC violation indicates a **pipeline or data contract breach**: the pipeline fails
# MAGIC immediately rather than silently producing incorrect aggregations.
# MAGIC
# MAGIC ### What belongs here
# MAGIC
# MAGIC - **Aggregation key completeness**: group-by keys must never be null after aggregation.
# MAGIC - **Aggregate value bounds**: sums/counts that should never be negative or zero.
# MAGIC - **Row count guards**: the output must have at least N rows (detect upstream data loss).
# MAGIC - **Freshness checks**: the most recent event must not be older than a threshold.
# MAGIC
# MAGIC ### CUSTOMIZE checklist
# MAGIC
# MAGIC 1. Replace the `groupBy` columns with your actual aggregation dimensions.
# MAGIC 2. Replace the `agg(...)` columns with the metrics meaningful to your domain.
# MAGIC 3. Replace every `# CUSTOMIZE` in `GOLD_EXPECTATIONS` with your thresholds.
# MAGIC 4. Rename `gold_domain_summary` and the function to match your domain.
# MAGIC 5. (Optional) Replace the hard-coded dict with `load_expectations_from_table()`.

# COMMAND ----------

# Gold-layer expectation dictionary.
# @dlt.expect_all_or_fail(GOLD_EXPECTATIONS) — FAIL mode.
# A SINGLE violation in ANY output row causes the entire pipeline update to fail.
# Use this layer only for data that must be correct before reaching consumers.
#
# CUSTOMIZE: Replace the rule expressions and thresholds for your aggregation.
GOLD_EXPECTATIONS = {

    # ================================================================= Aggregation key completeness
    # Null group-by keys after aggregation indicate a broken join or upstream data loss.
    # CUSTOMIZE: Replace "entity_id" and "event_date" with your groupBy columns.
    "entity_id is not null in summary": "entity_id IS NOT NULL",
    "event_date is not null in summary": "event_date IS NOT NULL",

    # ================================================================= Aggregate value bounds
    # CUSTOMIZE: Replace "total_metric_value" and the threshold with your metric/minimum.
    # Note: total can be zero in valid edge cases (all records cancelled); adjust accordingly.
    "total_metric_value is non-negative": "total_metric_value >= 0",

    # CUSTOMIZE: Replace "event_count" with your row count column.
    # Every group in the summary must have represented at least one source event.
    "event_count is positive": "event_count > 0",

    # CUSTOMIZE: Replace "avg_metric_value" and the bounds with your metric/range.
    # A plausibility check: domain knowledge tells you the average should be in [0, 10000].
    "avg_metric_value is plausible": (
        "avg_metric_value >= 0 AND avg_metric_value <= 10000"
        # CUSTOMIZE: Set bounds that are meaningful for your domain's typical values.
    ),

    # ================================================================= Completeness / data-loss guard
    # Detect if a category that is always present in production is missing from this run.
    # CUSTOMIZE: Replace "category" and "TYPE_A" with a value that must always appear.
    # Remove this rule if you cannot guarantee which categories will be present each run.
    # "mandatory category is present in output": "category IS NOT NULL",
}

# OPTIONAL: Drive Gold expectations from the centralized rule table instead.
# Uncomment the two lines below and remove the hard-coded dict above.
#
# GOLD_EXPECTATIONS = load_expectations_from_table(
#     rules_table=RULES_TABLE, layer="gold", domain="generic"     # CUSTOMIZE: set your domain
# )


@dlt.table(
    name="gold_domain_summary",                                   # CUSTOMIZE: rename, e.g. "gold_daily_order_summary"
    comment=(
        "Daily entity-level summary aggregation. Pipeline fails immediately on any "
        "data quality violation to prevent incorrect figures reaching downstream "
        "consumers (dashboards, reports, ML features). "
        "CUSTOMIZE: Update this comment to describe your specific aggregation and consumers."
    ),
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
        # CUSTOMIZE: Add classification tags for Unity Catalog governance.
        # "classification": "reporting",
        # "downstream_consumers": "dashboard,ml_feature_store",
    },
)
@dlt.expect_all_or_fail(GOLD_EXPECTATIONS)
def gold_domain_summary():                                        # CUSTOMIZE: rename, e.g. def gold_daily_order_summary()
    """Gold materialized view: daily entity-level aggregation.

    Reads from the Silver validated table and produces one summary row per
    ``(entity_id, event_date)`` pair.  Because this view feeds dashboards and
    reports, ``GOLD_EXPECTATIONS`` uses ``@dlt.expect_all_or_fail`` — any
    violation causes an immediate pipeline failure and triggers alerting.

    Output columns (CUSTOMIZE to match your aggregation):

    - ``entity_id``:          Aggregation key — the owner/entity identifier.
    - ``event_date``:         Aggregation key — calendar date of events.
    - ``event_count``:        Number of source events in the group.
    - ``total_metric_value``: Sum of ``metric_value`` for the group.
    - ``avg_metric_value``:   Mean of ``metric_value`` for the group.
    - ``distinct_categories``:Count of unique ``category`` values observed.
    - ``statuses_seen``:      Collected set of ``status`` values for audit.
    - ``last_updated``:       Pipeline run timestamp for freshness tracking.

    Customization guide:
        - Replace ``"silver_validated_events"`` with your Silver table name.
        - Replace ``"entity_id"`` with your aggregation key column(s).
        - Add, remove, or rename ``.agg(...)`` columns to match your KPIs.
        - For hourly or monthly granularity, change ``F.to_date`` to
          ``F.date_trunc('hour', ...)`` or ``F.date_trunc('month', ...)``.
        - Add ``.where(...)`` filters before ``.groupBy()`` if you need to
          exclude certain statuses or categories from the Gold summary.

    Returns:
        A Spark DataFrame with one summary row per entity per day.
    """
    return (
        dlt.read("silver_validated_events")                       # CUSTOMIZE: change to your Silver table name
        # CUSTOMIZE: Adjust the date truncation granularity if needed.
        .withColumn(
            "event_date",
            F.to_date(F.col("event_timestamp")),                  # CUSTOMIZE: use your event-time column
        )
        # CUSTOMIZE: Replace groupBy columns with your aggregation dimensions.
        .groupBy("entity_id", "event_date")
        .agg(
            # CUSTOMIZE: Replace/add metric columns as appropriate for your domain.
            F.count(PRIMARY_KEY_COLUMN).alias("event_count"),
            F.sum("metric_value").alias("total_metric_value"),
            F.avg("metric_value").alias("avg_metric_value"),
            F.max("metric_value").alias("max_metric_value"),
            F.min("metric_value").alias("min_metric_value"),
            F.countDistinct("category").alias("distinct_categories"),
            F.collect_set("status").alias("statuses_seen"),
            F.current_timestamp().alias("last_updated"),
        )
    )
