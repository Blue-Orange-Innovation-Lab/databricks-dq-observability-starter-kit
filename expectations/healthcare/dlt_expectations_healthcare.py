# Databricks notebook source

# MAGIC %md
# MAGIC # Healthcare DLT Expectations — Data Quality & Observability Starter Kit
# MAGIC
# MAGIC This notebook implements Delta Live Tables (DLT) expectations for healthcare and clinical
# MAGIC data pipelines across the Bronze / Silver / Gold medallion architecture.
# MAGIC
# MAGIC ## Layer Strategy
# MAGIC
# MAGIC | Layer  | DLT Decorator              | Behavior                          | Rationale |
# MAGIC |--------|----------------------------|-----------------------------------|-----------|
# MAGIC | Bronze | `@dlt.expect` / `expect_all`             | **WARN** — retain all records     | Raw ingestion; preserve source fidelity for audit |
# MAGIC | Silver | `@dlt.expect_or_drop` / `expect_all_or_drop` | **DROP** — remove invalid records | Apply business rules; protect downstream consumers |
# MAGIC | Gold   | `@dlt.expect_or_fail` / `expect_all_or_fail` | **FAIL** — halt pipeline on violation | Regulatory reporting; zero-tolerance for bad data |
# MAGIC
# MAGIC ## Compliance Context
# MAGIC
# MAGIC - **HIPAA** (45 CFR Parts 160 & 164): Requires data integrity controls for Protected Health Information (PHI).
# MAGIC   Every expectation that touches patient identifiers (`patient_id`, `encounter_id`) directly supports
# MAGIC   the HIPAA Security Rule's technical safeguard requirements.
# MAGIC - **CMS Quality Reporting** (e.g., HEDIS, MIPS): Encounter completeness, valid ICD-10 codes, and
# MAGIC   provider identifiers are mandatory fields for CMS program submissions. Gold-layer FAIL expectations
# MAGIC   prevent submission of non-conformant records.
# MAGIC - **ICD-10-CM**: The International Classification of Diseases, 10th Revision, Clinical Modification
# MAGIC   code format is validated at the Silver layer before codes propagate to quality metrics.
# MAGIC
# MAGIC ## Usage
# MAGIC
# MAGIC 1. Attach this notebook to a DLT pipeline definition.
# MAGIC 2. Set the `catalog` and `schema` pipeline parameters (or widget defaults).
# MAGIC 3. Configure the source path / table in the Bronze widget.

# COMMAND ----------

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DateType, DoubleType, IntegerType, TimestampType,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Widget Configuration
# MAGIC
# MAGIC Widgets allow the same notebook to be reused across environments (dev / staging / prod)
# MAGIC without code changes. Override these in the DLT pipeline JSON under `configuration`.

# COMMAND ----------

dbutils.widgets.text("catalog",        "healthcare_catalog",  "Unity Catalog name")
dbutils.widgets.text("schema",         "clinical",            "Target schema / database")
dbutils.widgets.text("source_path",    "/Volumes/healthcare_catalog/clinical/raw/encounters",
                     "Cloud storage path for raw encounter files")
dbutils.widgets.text("source_format",  "json",               "Raw file format (json, csv, parquet)")

CATALOG       = dbutils.widgets.get("catalog")
SCHEMA        = dbutils.widgets.get("schema")
SOURCE_PATH   = dbutils.widgets.get("source_path")
SOURCE_FORMAT = dbutils.widgets.get("source_format")

# Fully-qualified target prefix used in table definitions below
TARGET_PREFIX = f"{CATALOG}.{SCHEMA}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Schema Definitions
# MAGIC
# MAGIC Explicit schemas are a best practice for healthcare pipelines — they prevent silent type
# MAGIC coercions that can corrupt PHI fields and make schema-on-read failures observable.

# COMMAND ----------

# Raw encounter / claims schema as received from source systems (EHR exports, clearinghouse feeds).
# Fields intentionally typed as StringType at ingest to capture exactly what the source sent;
# type casting and validation occur at the Silver layer.
RAW_ENCOUNTER_SCHEMA = StructType([
    StructField("patient_id",      StringType(),    nullable=True),
    StructField("encounter_id",    StringType(),    nullable=True),
    StructField("provider_id",     StringType(),    nullable=True),
    StructField("facility_id",     StringType(),    nullable=True),
    StructField("encounter_date",  StringType(),    nullable=True),   # cast to date at Silver
    StructField("encounter_type",  StringType(),    nullable=True),
    StructField("diagnosis_code",  StringType(),    nullable=True),   # ICD-10-CM validated at Silver
    StructField("procedure_code",  StringType(),    nullable=True),
    StructField("charge_amount",   StringType(),    nullable=True),   # cast to double at Silver
    StructField("patient_age",     StringType(),    nullable=True),   # cast to int at Silver
    StructField("payer_id",        StringType(),    nullable=True),
    StructField("claim_status",    StringType(),    nullable=True),
    StructField("_ingest_ts",      TimestampType(), nullable=True),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Bronze Layer — Raw Encounter Ingestion
# MAGIC
# MAGIC ### Quality Philosophy
# MAGIC
# MAGIC The Bronze layer is the system of record for raw source data. We **never drop records** here
# MAGIC because:
# MAGIC - Dropped records cannot be recovered for HIPAA audit trails.
# MAGIC - Source defects (missing fields, malformed values) must be observable for root-cause analysis.
# MAGIC - CMS dispute resolution often requires access to the original submitted record.
# MAGIC
# MAGIC `@dlt.expect_all` issues a **WARNING** and tags violating records in the DLT event log,
# MAGIC but all rows pass through to the Bronze table intact.

# COMMAND ----------

# Bronze expectation dictionary — WARN on any violation, retain all records.
# Each key becomes a named constraint visible in the DLT UI and event log.
BRONZE_ENCOUNTER_EXPECTATIONS = {
    # --- PHI identifier completeness (HIPAA §164.312 integrity controls) ---
    "patient_id is not null":
        "patient_id IS NOT NULL",

    "encounter_id is not null":
        "encounter_id IS NOT NULL",

    "provider_id is not null":
        "provider_id IS NOT NULL",

    # --- Clinical date completeness ---
    "encounter_date is not null":
        "encounter_date IS NOT NULL",

    # --- Diagnostic coding completeness ---
    "diagnosis_code is not null":
        "diagnosis_code IS NOT NULL",

    # --- Minimal structural validity: at least one of charge or procedure present ---
    "record has charge or procedure":
        "(charge_amount IS NOT NULL OR procedure_code IS NOT NULL)",

    # --- Payer information present (required for claims processing) ---
    "payer_id is not null":
        "payer_id IS NOT NULL",
}


@dlt.table(
    name=f"bronze_patient_encounters",
    comment=(
        "Bronze: raw patient encounter and claims records streamed from source EHR / clearinghouse. "
        "All records retained regardless of quality; violations surfaced as WARN in DLT event log. "
        "Schema is string-typed to preserve source fidelity (HIPAA audit requirement)."
    ),
    table_properties={
        "quality":                    "bronze",
        "pipelines.autoOptimize.zOrderCols": "patient_id,encounter_date",
        "delta.enableChangeDataFeed": "true",
    },
    schema=RAW_ENCOUNTER_SCHEMA,
)
@dlt.expect_all(BRONZE_ENCOUNTER_EXPECTATIONS)
def bronze_patient_encounters():
    """
    Streaming ingest of raw patient encounter / claims data.

    Healthcare-specific considerations:
    - Source systems (Epic, Cerner, Athena, etc.) frequently emit partial records during
      real-time ADT (Admit/Discharge/Transfer) feeds. Partial records must be retained
      and later reconciled — NOT dropped at ingest.
    - The `_ingest_ts` column enables point-in-time recovery, which is required for
      HIPAA breach notification investigations (45 CFR §164.400).
    - Auto Loader (`cloudFiles`) provides exactly-once semantics and a schema evolution
      audit trail via the schema location checkpoint.
    """
    return (
        spark.readStream
             .format("cloudFiles")
             .option("cloudFiles.format", SOURCE_FORMAT)
             .option("cloudFiles.schemaLocation",
                     f"{SOURCE_PATH}/_schema_checkpoint")
             .option("cloudFiles.inferColumnTypes", "false")   # explicit schema only
             .schema(RAW_ENCOUNTER_SCHEMA)
             .load(SOURCE_PATH)
             .withColumn("_ingest_ts", F.current_timestamp())
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Silver Layer — Validated & Cleansed Encounters
# MAGIC
# MAGIC ### Quality Philosophy
# MAGIC
# MAGIC The Silver layer enforces business rules that protect downstream consumers. Records that
# MAGIC violate these rules are **dropped** (not passed through), because:
# MAGIC - Invalid ICD-10 codes cannot be submitted to CMS and would fail claims adjudication.
# MAGIC - Future-dated encounters indicate system clock errors or fraudulent entries.
# MAGIC - Negative charge amounts corrupt revenue-cycle and fraud-detection models.
# MAGIC
# MAGIC Dropped records are captured in the DLT event log with full constraint metadata,
# MAGIC satisfying the HIPAA requirement for an audit trail of data transformations.
# MAGIC
# MAGIC `@dlt.expect_all_or_drop` applies ALL constraints atomically — a record is only retained
# MAGIC if every expectation passes.

# COMMAND ----------

# ICD-10-CM format: one letter, two digits, optional decimal followed by 1-4 alphanumerics.
# Examples of valid codes: A00, B19.9, Z23, J06.9, M54.5, C34.12
# This regex covers the top-level category and etiology components per CMS ICD-10-CM guidelines.
ICD10_PATTERN = r"^[A-Z][0-9]{2}(\.[0-9A-Z]{1,4})?$"

# Allowed encounter types per the HL7 FHIR EncounterClass value set (mapped to internal values).
VALID_ENCOUNTER_TYPES = "('INPATIENT', 'OUTPATIENT', 'EMERGENCY', 'TELEHEALTH')"

# Silver expectation dictionary — DROP records that fail any rule.
SILVER_ENCOUNTER_EXPECTATIONS = {
    # --- ICD-10-CM code format validation (CMS claim submission requirement) ---
    "diagnosis_code matches ICD-10 format":
        f"diagnosis_code RLIKE '{ICD10_PATTERN}'",

    # --- Temporal integrity: encounters cannot occur in the future ---
    "encounter_date not in future":
        "CAST(encounter_date AS DATE) <= CAST(CURRENT_DATE() AS DATE)",

    # --- Encounter date parseable as a valid date ---
    "encounter_date is valid date":
        "TRY_CAST(encounter_date AS DATE) IS NOT NULL",

    # --- Encounter type from controlled vocabulary ---
    "encounter_type is valid":
        f"encounter_type IN {VALID_ENCOUNTER_TYPES}",

    # --- Financial integrity: charges cannot be negative ---
    "charge_amount is non-negative":
        "CAST(charge_amount AS DOUBLE) >= 0.0",

    # --- Clinical plausibility: patient age within human lifespan ---
    "patient_age in valid range":
        "CAST(patient_age AS INT) BETWEEN 0 AND 150",

    # --- Provider identifier must be present for quality attribution ---
    "provider_id is not null":
        "provider_id IS NOT NULL",

    # --- Encounter identifier must be present for deduplication ---
    "encounter_id is not null":
        "encounter_id IS NOT NULL",

    # --- Patient identifier must be present for longitudinal linkage ---
    "patient_id is not null":
        "patient_id IS NOT NULL",

    # --- Claim status from known set (avoids silent null propagation in revenue metrics) ---
    "claim_status is known value":
        "claim_status IN ('SUBMITTED', 'ACCEPTED', 'REJECTED', 'PENDING', 'PAID', 'DENIED')",
}


@dlt.table(
    name="silver_patient_encounters",
    comment=(
        "Silver: validated, type-cast, and deduplicated patient encounters. "
        "Records with invalid ICD-10 codes, future dates, invalid encounter types, "
        "negative charges, or implausible ages are dropped. "
        "Supports downstream CMS quality reporting and revenue-cycle analytics."
    ),
    table_properties={
        "quality":                    "silver",
        "pipelines.autoOptimize.zOrderCols": "provider_id,encounter_date",
        "delta.enableChangeDataFeed": "true",
    },
)
@dlt.expect_all_or_drop(SILVER_ENCOUNTER_EXPECTATIONS)
def silver_patient_encounters():
    """
    Cleansed and validated patient encounters derived from the Bronze table.

    Transformations applied:
    - Type casting: encounter_date -> DATE, charge_amount -> DOUBLE, patient_age -> INT.
    - Deduplication: latest record per encounter_id is retained (handles EHR re-submissions).
    - Derived columns added for downstream aggregation convenience.

    Healthcare-specific considerations:
    - ICD-10 validation prevents invalid codes from reaching CMS HEDIS / MIPS submissions,
      which would trigger rejection penalties.
    - Deduplication by encounter_id is required because many EHR systems emit multiple
      versions of the same encounter as amendments are processed (HL7 v2 ADT A08 messages).
    - The TELEHEALTH encounter type was added post-COVID; legacy pipelines may not include it —
      review the VALID_ENCOUNTER_TYPES constant when integrating pre-2020 historical data.
    - charge_amount = 0 is intentionally allowed (e.g., charity care, bundled payments).
    """
    # Read from Bronze with Change Data Feed for efficient incremental processing.
    bronze = dlt.read_stream("bronze_patient_encounters")

    # Type-cast string columns to their semantic types.
    typed = (
        bronze
        .withColumn("encounter_date",  F.to_date("encounter_date"))
        .withColumn("charge_amount",   F.col("charge_amount").cast(DoubleType()))
        .withColumn("patient_age",     F.col("patient_age").cast(IntegerType()))
        # Normalise diagnosis code: uppercase and strip whitespace before validation.
        .withColumn("diagnosis_code",  F.upper(F.trim(F.col("diagnosis_code"))))
        .withColumn("encounter_type",  F.upper(F.trim(F.col("encounter_type"))))
        # Derived convenience column: fiscal year quarter for period reporting.
        .withColumn("encounter_year_month",
                    F.date_format(F.to_date("encounter_date"), "yyyy-MM"))
    )

    # Deduplicate by encounter_id — keep the most recently ingested version.
    # This handles EHR amendment scenarios without requiring SCD logic at Silver.
    deduped = (
        typed
        .withColumn(
            "_row_num",
            F.row_number().over(
                __import__("pyspark.sql.window", fromlist=["Window"])
                .Window
                .partitionBy("encounter_id")
                .orderBy(F.col("_ingest_ts").desc())
            ),
        )
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )

    return deduped

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Gold Layer — Provider Quality Metrics (Materialized View)
# MAGIC
# MAGIC ### Quality Philosophy
# MAGIC
# MAGIC Gold-layer tables feed **regulatory reports** (CMS MIPS/HEDIS submissions, state health
# MAGIC department dashboards). A single bad aggregate row could trigger a CMS penalty or cause
# MAGIC a compliance audit. Therefore we use `@dlt.expect_all_or_fail` to **halt the pipeline**
# MAGIC on any violation, alerting the on-call team before bad data reaches consumers.
# MAGIC
# MAGIC Zero-tolerance rules enforced here:
# MAGIC - Every provider metric row must have a non-null provider and reporting period.
# MAGIC - Encounter counts must be strictly positive (a provider with 0 encounters should not
# MAGIC   appear in the output — this indicates a join or filter defect upstream).
# MAGIC - Average charge must be non-negative (a negative average signals corrupted Silver data
# MAGIC   that bypassed expectations, possibly due to a schema evolution mismatch).
# MAGIC - Completeness ratio must be in [0, 1] — a value outside this range is a calculation bug.

# COMMAND ----------

# Gold expectation dictionary — FAIL pipeline on any violation.
GOLD_PROVIDER_METRICS_EXPECTATIONS = {
    # --- Aggregation key completeness (NULL keys corrupt GROUP BY results) ---
    "provider_id is not null":
        "provider_id IS NOT NULL",

    "encounter_year_month is not null":
        "encounter_year_month IS NOT NULL",

    # --- Encounter count sanity ---
    "total_encounters is positive":
        "total_encounters > 0",

    "inpatient_encounters is non-negative":
        "inpatient_encounters >= 0",

    "outpatient_encounters is non-negative":
        "outpatient_encounters >= 0",

    "emergency_encounters is non-negative":
        "emergency_encounters >= 0",

    "telehealth_encounters is non-negative":
        "telehealth_encounters >= 0",

    # --- Sub-type counts must not exceed total ---
    "encounter_type counts do not exceed total":
        "(inpatient_encounters + outpatient_encounters + emergency_encounters + telehealth_encounters)"
        " <= total_encounters",

    # --- Financial metric sanity ---
    "avg_charge_amount is non-negative":
        "avg_charge_amount >= 0.0",

    "total_charge_amount is non-negative":
        "total_charge_amount >= 0.0",

    # --- Completeness ratio bounded in [0, 1] ---
    "diagnosis_completeness_ratio is valid":
        "diagnosis_completeness_ratio BETWEEN 0.0 AND 1.0",

    # --- Distinct patient count must be positive ---
    "distinct_patient_count is positive":
        "distinct_patient_count > 0",
}


@dlt.table(
    name="gold_provider_quality_metrics",
    comment=(
        "Gold: monthly provider-level quality and utilisation metrics aggregated from Silver encounters. "
        "Used for CMS MIPS / HEDIS quality program reporting and provider performance dashboards. "
        "Pipeline halts on any expectation violation — regulatory zero-tolerance policy."
    ),
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.zOrderCols": "provider_id,encounter_year_month",
    },
)
@dlt.expect_all_or_fail(GOLD_PROVIDER_METRICS_EXPECTATIONS)
def gold_provider_quality_metrics():
    """
    Materialized view of monthly provider quality metrics for regulatory reporting.

    Aggregation logic:
    - Groups by provider_id + encounter_year_month (YYYY-MM).
    - Counts total and per-type encounters.
    - Computes average and total charge amounts.
    - Computes diagnosis_completeness_ratio: fraction of encounters with a non-null,
      non-empty diagnosis code — a direct CMS data quality measure.
    - Counts distinct patients served (panel size proxy).

    Healthcare-specific considerations:
    - MIPS (Merit-based Incentive Payment System) scoring requires provider-level encounter
      counts stratified by setting (inpatient/outpatient/emergency/telehealth) — these
      are surfaced as separate columns for direct consumption by the reporting layer.
    - diagnosis_completeness_ratio < 0.95 may trigger a CMS data quality flag; this metric
      is intentionally exposed so operational dashboards can surface it proactively.
    - This table should be partitioned by encounter_year_month in production to support
      efficient point-in-time regulatory snapshots and historical corrections.
    - Telehealth was added as a distinct encounter type in 2020 (CMS COVID-19 waivers);
      historical data loaded before that period may show telehealth_encounters = 0.
    """
    silver = dlt.read("silver_patient_encounters")

    return (
        silver
        .groupBy("provider_id", "encounter_year_month")
        .agg(
            # --- Volume metrics ---
            F.count("*").alias("total_encounters"),
            F.countDistinct("patient_id").alias("distinct_patient_count"),

            # --- Encounter-type breakdown (required for MIPS category weighting) ---
            F.count(
                F.when(F.col("encounter_type") == "INPATIENT",   F.lit(1))
            ).alias("inpatient_encounters"),
            F.count(
                F.when(F.col("encounter_type") == "OUTPATIENT",  F.lit(1))
            ).alias("outpatient_encounters"),
            F.count(
                F.when(F.col("encounter_type") == "EMERGENCY",   F.lit(1))
            ).alias("emergency_encounters"),
            F.count(
                F.when(F.col("encounter_type") == "TELEHEALTH",  F.lit(1))
            ).alias("telehealth_encounters"),

            # --- Financial aggregates ---
            F.avg("charge_amount").alias("avg_charge_amount"),
            F.sum("charge_amount").alias("total_charge_amount"),

            # --- CMS data quality: diagnosis code completeness ratio ---
            (
                F.count(
                    F.when(
                        F.col("diagnosis_code").isNotNull()
                        & (F.length(F.trim(F.col("diagnosis_code"))) > 0),
                        F.lit(1),
                    )
                ) / F.count("*")
            ).alias("diagnosis_completeness_ratio"),

            # --- Accepted / paid claims ratio (revenue integrity signal) ---
            (
                F.count(
                    F.when(F.col("claim_status").isin("ACCEPTED", "PAID"), F.lit(1))
                ) / F.count("*")
            ).alias("claims_acceptance_ratio"),
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Observability Notes
# MAGIC
# MAGIC ### Monitoring Recommended Alerts
# MAGIC
# MAGIC | Metric | Threshold | Action |
# MAGIC |--------|-----------|--------|
# MAGIC | Bronze WARN rate (`diagnosis_code is not null`) | > 2 % of daily volume | Page on-call; check EHR feed |
# MAGIC | Silver DROP rate (any expectation) | > 0.5 % of daily volume | Investigate source system for ICD-10 catalog update |
# MAGIC | Gold FAIL | Any occurrence | Page on-call immediately; halt downstream CMS submission job |
# MAGIC | `diagnosis_completeness_ratio` | < 0.95 | Notify CMS quality team |
# MAGIC
# MAGIC ### Event Log Queries
# MAGIC
# MAGIC DLT writes expectation results to the event log table. Query it with:
# MAGIC
# MAGIC ```sql
# MAGIC SELECT
# MAGIC     timestamp,
# MAGIC     details:flow_progress:data_quality:dropped_records  AS dropped,
# MAGIC     details:flow_progress:data_quality:expectations     AS expectations
# MAGIC FROM delta.`<pipeline-storage-path>/system/events`
# MAGIC WHERE event_type = 'flow_progress'
# MAGIC ORDER BY timestamp DESC;
# MAGIC ```
# MAGIC
# MAGIC ### Unity Catalog Lineage
# MAGIC
# MAGIC Because all three tables are registered in Unity Catalog (`{CATALOG}.{SCHEMA}`),
# MAGIC column-level lineage is automatically tracked — a key requirement for HIPAA data
# MAGIC stewardship documentation.
