# Databricks notebook source

# MAGIC %md
# MAGIC # Centralized Rule Repository — Setup & Loader
# MAGIC
# MAGIC This notebook creates and manages a centralized Delta table of data-quality rules
# MAGIC stored in Unity Catalog. It provides:
# MAGIC
# MAGIC - DDL to create and evolve the `dq_rules` table
# MAGIC - `add_rule()` for CRUD operations
# MAGIC - `load_rules(domain, layer)` that returns a dict ready for `@dlt.expect_all`
# MAGIC - A seed dataset of 15–20 example rules across domains and layers
# MAGIC - A usage example showing how to wire `load_rules()` into a DLT pipeline

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Widget configuration
# MAGIC
# MAGIC Set `catalog` and `schema` before running. Defaults target a `data_quality`
# MAGIC schema that is safe to create in any development catalog.

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "Unity Catalog catalog")
dbutils.widgets.text("schema",  "data_quality", "Schema / database")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA  = dbutils.widgets.get("schema")

print(f"Target: {CATALOG}.{SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Create catalog & schema (idempotent)

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"CREATE SCHEMA  IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"USE {CATALOG}.{SCHEMA}")

print(f"Using {CATALOG}.{SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Create the `dq_rules` Delta table
# MAGIC
# MAGIC Column glossary:
# MAGIC
# MAGIC | Column | Type | Notes |
# MAGIC |---|---|---|
# MAGIC | rule_id | STRING | UUID v4 primary key |
# MAGIC | rule_name | STRING | Human-readable, must be unique per domain+layer |
# MAGIC | domain | STRING | financial, healthcare, ecommerce, iot, generic |
# MAGIC | layer | STRING | bronze, silver, gold |
# MAGIC | expectation_expression | STRING | SQL predicate evaluated per row (should return TRUE for valid rows) |
# MAGIC | enforcement_mode | STRING | warn, drop, fail |
# MAGIC | description | STRING | Free-text documentation |
# MAGIC | is_active | BOOLEAN | Toggle without deleting |
# MAGIC | created_at | TIMESTAMP | Set on insert |
# MAGIC | updated_at | TIMESTAMP | Updated on every write |
# MAGIC | created_by | STRING | Databricks user or service principal |
# MAGIC | tags | ARRAY<STRING> | Optional labels (e.g. ["pii", "regulatory"]) |

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.dq_rules (
    rule_id               STRING        NOT NULL   COMMENT 'UUID v4 — unique rule identifier',
    rule_name             STRING        NOT NULL   COMMENT 'Short machine-friendly name, unique per domain+layer',
    domain                STRING        NOT NULL   COMMENT 'Business domain: financial | healthcare | ecommerce | iot | generic',
    layer                 STRING        NOT NULL   COMMENT 'Medallion layer: bronze | silver | gold',
    expectation_expression STRING       NOT NULL   COMMENT 'SQL predicate: TRUE means the row passes',
    enforcement_mode      STRING        NOT NULL   COMMENT 'What to do on failure: warn | drop | fail',
    description           STRING                   COMMENT 'Human-readable explanation of the rule',
    is_active             BOOLEAN       NOT NULL   COMMENT 'FALSE soft-deletes the rule without removing the row',
    created_at            TIMESTAMP     NOT NULL   COMMENT 'Row creation timestamp (UTC)',
    updated_at            TIMESTAMP     NOT NULL   COMMENT 'Last modification timestamp (UTC)',
    created_by            STRING                   COMMENT 'Databricks user or service principal that created the row',
    tags                  ARRAY<STRING>            COMMENT 'Arbitrary labels, e.g. ["pii", "regulatory", "critical"]',
    CONSTRAINT dq_rules_pk PRIMARY KEY (rule_id)
)
USING DELTA
COMMENT 'Centralized repository of reusable data-quality expectation rules'
TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true',
    'delta.minReaderVersion'     = '1',
    'delta.minWriterVersion'     = '2'
)
""")

print(f"Table {CATALOG}.{SCHEMA}.dq_rules ready.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Helper utilities

# COMMAND ----------

import uuid
from datetime import datetime, timezone
from typing import Optional
from pyspark.sql import Row

# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _now_utc() -> str:
    """Return current UTC timestamp as an ISO-8601 string acceptable by Spark."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _current_user() -> str:
    """Best-effort retrieval of the currently executing Databricks identity."""
    try:
        return (
            spark.sql("SELECT current_user()").collect()[0][0]
            or "unknown"
        )
    except Exception:
        return "unknown"


def _validate_domain(domain: str) -> None:
    allowed = {"financial", "healthcare", "ecommerce", "iot", "generic"}
    if domain not in allowed:
        raise ValueError(f"domain must be one of {allowed}, got '{domain}'")


def _validate_layer(layer: str) -> None:
    allowed = {"bronze", "silver", "gold"}
    if layer not in allowed:
        raise ValueError(f"layer must be one of {allowed}, got '{layer}'")


def _validate_enforcement(mode: str) -> None:
    allowed = {"warn", "drop", "fail"}
    if mode not in allowed:
        raise ValueError(f"enforcement_mode must be one of {allowed}, got '{mode}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3a. `add_rule()` — insert or upsert a rule

# COMMAND ----------

def add_rule(
    rule_name: str,
    domain: str,
    layer: str,
    expectation_expression: str,
    enforcement_mode: str = "warn",
    description: str = "",
    is_active: bool = True,
    tags: Optional[list] = None,
    rule_id: Optional[str] = None,
) -> str:
    """
    Insert a new rule (or overwrite an existing one by rule_id) into dq_rules.

    Parameters
    ----------
    rule_name              : Short, machine-friendly name. Should be unique per
                             domain + layer combination.
    domain                 : Business domain (financial|healthcare|ecommerce|iot|generic).
    layer                  : Medallion layer (bronze|silver|gold).
    expectation_expression : SQL predicate that evaluates to TRUE for valid rows.
    enforcement_mode       : warn|drop|fail (default: warn).
    description            : Human-readable documentation string.
    is_active              : Whether the rule is currently enabled (default: True).
    tags                   : Optional list of string labels.
    rule_id                : Supply to overwrite an existing rule; otherwise a
                             new UUID is generated.

    Returns
    -------
    str : The rule_id of the created/updated rule.
    """
    _validate_domain(domain)
    _validate_layer(layer)
    _validate_enforcement(enforcement_mode)

    rid   = rule_id or str(uuid.uuid4())
    now   = _now_utc()
    user  = _current_user()
    tags_ = tags or []

    row = Row(
        rule_id=rid,
        rule_name=rule_name,
        domain=domain,
        layer=layer,
        expectation_expression=expectation_expression,
        enforcement_mode=enforcement_mode,
        description=description,
        is_active=is_active,
        created_at=now,
        updated_at=now,
        created_by=user,
        tags=tags_,
    )

    df = spark.createDataFrame([row])

    # MERGE so add_rule is idempotent when called with the same rule_id
    df.createOrReplaceTempView("_rule_upsert_tmp")
    spark.sql(f"""
        MERGE INTO {CATALOG}.{SCHEMA}.dq_rules AS target
        USING _rule_upsert_tmp                 AS source
        ON target.rule_id = source.rule_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

    print(f"Rule '{rule_name}' saved with id={rid}")
    return rid

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3b. `deactivate_rule()` — soft-delete

# COMMAND ----------

def deactivate_rule(rule_id: str) -> None:
    """
    Soft-delete a rule by setting is_active = FALSE.
    The row is preserved for audit purposes.
    """
    spark.sql(f"""
        UPDATE {CATALOG}.{SCHEMA}.dq_rules
        SET    is_active  = FALSE,
               updated_at = '{_now_utc()}'
        WHERE  rule_id    = '{rule_id}'
    """)
    print(f"Rule {rule_id} deactivated.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3c. `load_rules()` — the primary DLT integration function

# COMMAND ----------

def load_rules(domain: str, layer: str) -> dict:
    """
    Query dq_rules and return a dict ready for use with ``@dlt.expect_all``,
    ``@dlt.expect_all_or_warn``, or ``@dlt.expect_all_or_drop``.

    Only active rules (is_active = TRUE) for the requested domain+layer are
    returned.  An optional ``enforcement_mode`` field is embedded so the caller
    can route rules to the correct decorator.

    Parameters
    ----------
    domain : Business domain to load rules for (financial|healthcare|ecommerce|iot|generic).
    layer  : Medallion layer to load rules for (bronze|silver|gold).

    Returns
    -------
    dict
        A nested dict keyed by enforcement_mode, e.g.:
        {
            "warn": {"rule_name": "expectation_expression", ...},
            "drop": {"rule_name": "expectation_expression", ...},
            "fail": {"rule_name": "expectation_expression", ...},
        }
        Each inner dict is suitable for direct use in @dlt.expect_all_or_<mode>.

    Examples
    --------
    >>> rules = load_rules("financial", "bronze")
    >>> rules["warn"]
    {'not_null_transaction_id': 'transaction_id IS NOT NULL', ...}
    """
    _validate_domain(domain)
    _validate_layer(layer)

    rows = spark.sql(f"""
        SELECT rule_name, expectation_expression, enforcement_mode
        FROM   {CATALOG}.{SCHEMA}.dq_rules
        WHERE  domain    = '{domain}'
          AND  layer     = '{layer}'
          AND  is_active = TRUE
        ORDER BY rule_name
    """).collect()

    result: dict = {"warn": {}, "drop": {}, "fail": {}}
    for r in rows:
        mode = r["enforcement_mode"]
        if mode in result:
            result[mode][r["rule_name"]] = r["expectation_expression"]

    total = sum(len(v) for v in result.values())
    print(f"Loaded {total} active rules for domain='{domain}', layer='{layer}'")
    return result


def load_rules_flat(domain: str, layer: str) -> dict:
    """
    Convenience wrapper that collapses all enforcement modes into a single
    flat dict.  Useful when you want a single @dlt.expect_all call and are
    happy to handle failures uniformly.

    Returns
    -------
    dict  {rule_name: expectation_expression}
    """
    nested = load_rules(domain, layer)
    flat = {}
    for mode_rules in nested.values():
        flat.update(mode_rules)
    return flat

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Seed data — 18 example rules across domains and layers

# COMMAND ----------

SEED_RULES = [
    # -----------------------------------------------------------------------
    # FINANCIAL — BRONZE (raw ingest checks)
    # -----------------------------------------------------------------------
    {
        "rule_name": "fin_bronze_transaction_id_not_null",
        "domain": "financial",
        "layer": "bronze",
        "expectation_expression": "transaction_id IS NOT NULL",
        "enforcement_mode": "fail",
        "description": "Every financial transaction must carry a non-null transaction_id at ingest.",
        "tags": ["critical", "regulatory"],
    },
    {
        "rule_name": "fin_bronze_amount_positive",
        "domain": "financial",
        "layer": "bronze",
        "expectation_expression": "amount > 0",
        "enforcement_mode": "drop",
        "description": "Raw transaction amounts must be strictly positive.",
        "tags": ["financial-integrity"],
    },
    {
        "rule_name": "fin_bronze_currency_valid",
        "domain": "financial",
        "layer": "bronze",
        "expectation_expression": "currency IN ('USD', 'EUR', 'GBP', 'JPY', 'CAD', 'AUD', 'CHF')",
        "enforcement_mode": "warn",
        "description": "Currency code must be one of the supported ISO-4217 codes.",
        "tags": ["reference-data"],
    },
    # -----------------------------------------------------------------------
    # FINANCIAL — SILVER (conformed / enriched)
    # -----------------------------------------------------------------------
    {
        "rule_name": "fin_silver_account_id_not_null",
        "domain": "financial",
        "layer": "silver",
        "expectation_expression": "account_id IS NOT NULL AND LENGTH(TRIM(account_id)) > 0",
        "enforcement_mode": "fail",
        "description": "Enriched records must have a resolved account_id before reaching silver.",
        "tags": ["critical", "pii"],
    },
    {
        "rule_name": "fin_silver_transaction_date_range",
        "domain": "financial",
        "layer": "silver",
        "expectation_expression": "transaction_date BETWEEN '2000-01-01' AND current_date()",
        "enforcement_mode": "drop",
        "description": "Transaction dates must fall within a plausible range.",
        "tags": ["temporal"],
    },
    # -----------------------------------------------------------------------
    # HEALTHCARE — BRONZE
    # -----------------------------------------------------------------------
    {
        "rule_name": "hc_bronze_patient_id_not_null",
        "domain": "healthcare",
        "layer": "bronze",
        "expectation_expression": "patient_id IS NOT NULL",
        "enforcement_mode": "fail",
        "description": "HIPAA requires every record to be traceable to a patient identifier.",
        "tags": ["hipaa", "pii", "critical"],
    },
    {
        "rule_name": "hc_bronze_dob_format",
        "domain": "healthcare",
        "layer": "bronze",
        "expectation_expression": "date_of_birth IS NULL OR (date_of_birth >= '1900-01-01' AND date_of_birth <= current_date())",
        "enforcement_mode": "warn",
        "description": "Date of birth must be a plausible calendar date when present.",
        "tags": ["hipaa", "temporal"],
    },
    {
        "rule_name": "hc_bronze_diagnosis_code_not_empty",
        "domain": "healthcare",
        "layer": "bronze",
        "expectation_expression": "diagnosis_code IS NOT NULL AND LENGTH(TRIM(diagnosis_code)) >= 3",
        "enforcement_mode": "warn",
        "description": "ICD-10 codes are at least 3 characters; blank codes are suspect.",
        "tags": ["clinical"],
    },
    # -----------------------------------------------------------------------
    # ECOMMERCE — BRONZE
    # -----------------------------------------------------------------------
    {
        "rule_name": "ec_bronze_order_id_not_null",
        "domain": "ecommerce",
        "layer": "bronze",
        "expectation_expression": "order_id IS NOT NULL",
        "enforcement_mode": "fail",
        "description": "Every order event must have an order_id.",
        "tags": ["critical"],
    },
    {
        "rule_name": "ec_bronze_price_non_negative",
        "domain": "ecommerce",
        "layer": "bronze",
        "expectation_expression": "unit_price >= 0",
        "enforcement_mode": "drop",
        "description": "Unit prices must be zero or positive (free items are valid).",
        "tags": ["financial-integrity"],
    },
    {
        "rule_name": "ec_bronze_quantity_positive",
        "domain": "ecommerce",
        "layer": "bronze",
        "expectation_expression": "quantity > 0 AND quantity <= 10000",
        "enforcement_mode": "warn",
        "description": "Order quantities must be positive and below a suspicious upper bound.",
        "tags": ["sanity-check"],
    },
    # -----------------------------------------------------------------------
    # ECOMMERCE — SILVER
    # -----------------------------------------------------------------------
    {
        "rule_name": "ec_silver_customer_id_not_null",
        "domain": "ecommerce",
        "layer": "silver",
        "expectation_expression": "customer_id IS NOT NULL",
        "enforcement_mode": "fail",
        "description": "Silver order records must be linked to a known customer.",
        "tags": ["critical", "referential-integrity"],
    },
    {
        "rule_name": "ec_silver_order_status_valid",
        "domain": "ecommerce",
        "layer": "silver",
        "expectation_expression": "order_status IN ('pending', 'confirmed', 'shipped', 'delivered', 'cancelled', 'refunded')",
        "enforcement_mode": "warn",
        "description": "Order status must be one of the canonical lifecycle values.",
        "tags": ["reference-data"],
    },
    # -----------------------------------------------------------------------
    # IOT — BRONZE
    # -----------------------------------------------------------------------
    {
        "rule_name": "iot_bronze_device_id_not_null",
        "domain": "iot",
        "layer": "bronze",
        "expectation_expression": "device_id IS NOT NULL AND LENGTH(device_id) > 0",
        "enforcement_mode": "fail",
        "description": "IoT events must carry a device identifier.",
        "tags": ["critical"],
    },
    {
        "rule_name": "iot_bronze_timestamp_recent",
        "domain": "iot",
        "layer": "bronze",
        "expectation_expression": "event_timestamp >= (current_timestamp() - INTERVAL 30 DAYS)",
        "enforcement_mode": "warn",
        "description": "Flag IoT events older than 30 days — likely clock drift or replay.",
        "tags": ["temporal", "data-freshness"],
    },
    {
        "rule_name": "iot_bronze_sensor_value_range",
        "domain": "iot",
        "layer": "bronze",
        "expectation_expression": "sensor_value BETWEEN -9999.0 AND 9999.0",
        "enforcement_mode": "drop",
        "description": "Sensor readings outside ±9999 are hardware error artefacts.",
        "tags": ["sensor-range"],
    },
    # -----------------------------------------------------------------------
    # GENERIC — SILVER (cross-domain utility rules)
    # -----------------------------------------------------------------------
    {
        "rule_name": "generic_silver_no_future_created_at",
        "domain": "generic",
        "layer": "silver",
        "expectation_expression": "created_at <= current_timestamp()",
        "enforcement_mode": "warn",
        "description": "created_at timestamps should never be in the future.",
        "tags": ["temporal", "sanity-check"],
    },
    {
        "rule_name": "generic_silver_email_format",
        "domain": "generic",
        "layer": "silver",
        "expectation_expression": "email IS NULL OR email RLIKE '^[A-Za-z0-9._%+\\\\-]+@[A-Za-z0-9.\\\\-]+\\\\.[A-Za-z]{2,}$'",
        "enforcement_mode": "warn",
        "description": "Email addresses must match a minimal RFC-5322 pattern when present.",
        "tags": ["pii", "format-check"],
    },
]


def seed_rules(overwrite: bool = False) -> None:
    """
    Insert the SEED_RULES list into dq_rules.

    Parameters
    ----------
    overwrite : If True, upsert every seed rule even if it already exists
                (matched by rule_name+domain+layer).  If False (default),
                skip rules that already exist.
    """
    existing = {
        (r["rule_name"], r["domain"], r["layer"])
        for r in spark.sql(f"SELECT rule_name, domain, layer FROM {CATALOG}.{SCHEMA}.dq_rules").collect()
    }

    inserted = 0
    skipped  = 0
    for rule in SEED_RULES:
        key = (rule["rule_name"], rule["domain"], rule["layer"])
        if key in existing and not overwrite:
            skipped += 1
            continue
        add_rule(**rule)
        inserted += 1

    print(f"Seed complete: {inserted} inserted, {skipped} skipped (already existed).")


# Run seed on first setup; subsequent calls are safe (no-op for existing rules)
seed_rules(overwrite=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Verify seeded rules

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT domain, layer, enforcement_mode, COUNT(*) AS rule_count
        FROM   {CATALOG}.{SCHEMA}.dq_rules
        WHERE  is_active = TRUE
        GROUP  BY domain, layer, enforcement_mode
        ORDER  BY domain, layer, enforcement_mode
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Using `load_rules()` in a DLT pipeline
# MAGIC
# MAGIC Copy the pattern below into your DLT notebook.  The rule repository is
# MAGIC queried **once at pipeline definition time** so there is no per-batch
# MAGIC overhead.
# MAGIC
# MAGIC ```python
# MAGIC # DLT pipeline notebook (NOT this setup notebook)
# MAGIC import dlt
# MAGIC from rule_repository.rule_repository_setup import load_rules
# MAGIC
# MAGIC # ------------------------------------------------------------------ #
# MAGIC # 1. Load rules for the target domain / layer                        #
# MAGIC # ------------------------------------------------------------------ #
# MAGIC DOMAIN = "financial"
# MAGIC LAYER  = "silver"
# MAGIC
# MAGIC rules = load_rules(DOMAIN, LAYER)
# MAGIC # rules == {
# MAGIC #   "warn": {"fin_silver_transaction_date_range": "transaction_date BETWEEN ..."},
# MAGIC #   "drop": {},
# MAGIC #   "fail": {"fin_silver_account_id_not_null": "account_id IS NOT NULL ..."},
# MAGIC # }
# MAGIC
# MAGIC # ------------------------------------------------------------------ #
# MAGIC # 2. Apply rules to a streaming table                                #
# MAGIC # ------------------------------------------------------------------ #
# MAGIC @dlt.table(
# MAGIC     name    = "fin_silver_transactions",
# MAGIC     comment = "Conformed financial transactions with DQ enforced from the rule repository",
# MAGIC )
# MAGIC @dlt.expect_all_or_fail(rules["fail"])   # hard failures — pipeline stops
# MAGIC @dlt.expect_all_or_drop(rules["drop"])   # bad rows are silently dropped
# MAGIC @dlt.expect_all(rules["warn"])           # violations logged, rows retained
# MAGIC def fin_silver_transactions():
# MAGIC     return (
# MAGIC         dlt.read_stream("fin_bronze_transactions")
# MAGIC           .select(
# MAGIC               "transaction_id",
# MAGIC               "account_id",
# MAGIC               "amount",
# MAGIC               "currency",
# MAGIC               "transaction_date",
# MAGIC           )
# MAGIC     )
# MAGIC ```
# MAGIC
# MAGIC ### Flat-dict variant (single enforcement mode)
# MAGIC
# MAGIC If you prefer a single decorator:
# MAGIC
# MAGIC ```python
# MAGIC from rule_repository.rule_repository_setup import load_rules_flat
# MAGIC
# MAGIC @dlt.table(name="fin_silver_transactions")
# MAGIC @dlt.expect_all_or_warn(load_rules_flat("financial", "silver"))
# MAGIC def fin_silver_transactions():
# MAGIC     return dlt.read_stream("fin_bronze_transactions")
# MAGIC ```
# MAGIC
# MAGIC ### Refreshing rules without redeploying the pipeline
# MAGIC
# MAGIC Because `load_rules()` queries Unity Catalog at pipeline start-up, you can
# MAGIC update rules in the repository and then trigger a **full refresh** (or simply
# MAGIC restart the pipeline) to pick up the changes — no code deployment required.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Quick CRUD examples

# COMMAND ----------

# Example: add a new rule at runtime
new_id = add_rule(
    rule_name              = "fin_gold_net_amount_check",
    domain                 = "financial",
    layer                  = "gold",
    expectation_expression = "net_amount IS NOT NULL AND net_amount >= 0",
    enforcement_mode       = "fail",
    description            = "Gold-layer net amounts must be non-null and non-negative after all adjustments.",
    tags                   = ["critical", "regulatory"],
)
print(f"New rule id: {new_id}")

# COMMAND ----------

# Example: deactivate a rule that is no longer needed
# deactivate_rule(new_id)

# COMMAND ----------

# Inspect all rules for a given domain/layer
rules_dict = load_rules("financial", "bronze")
print("warn rules:", rules_dict["warn"])
print("drop rules:", rules_dict["drop"])
print("fail rules:", rules_dict["fail"])
