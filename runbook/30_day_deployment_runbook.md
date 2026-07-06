# 30-Day Deployment Runbook: Databricks Data Quality & Observability Starter Kit

**Version:** 1.0  
**Last Updated:** 2026-07-06  
**Audience:** Solution Architects and Solutions Engineers deploying the DQ Observability Starter Kit at a client site  
**Estimated Effort:** 1 SE/SA, ~4 hrs/day active work across 30 calendar days  

---

## Table of Contents

1. [Overview](#overview)
2. [Phase 0: Discovery & Pipeline Audit (Days 1–5)](#phase-0-discovery--pipeline-audit-days-15)
3. [Phase 1: DLT Expectations Deployment (Days 6–15)](#phase-1-dlt-expectations-deployment-days-615)
4. [Phase 2: Lakehouse Monitoring + Alerting (Days 16–25)](#phase-2-lakehouse-monitoring--alerting-days-1625)
5. [Phase 3: Dashboard + Handoff (Days 26–30)](#phase-3-dashboard--handoff-days-2630)
6. [Appendix A: Phase Checklists](#appendix-a-phase-checklists)
7. [Appendix B: Troubleshooting Guide](#appendix-b-troubleshooting-guide)
8. [Appendix C: Escalation Contacts & Support Channels](#appendix-c-escalation-contacts--support-channels)
9. [Appendix D: Cross-Sell Opportunities](#appendix-d-cross-sell-opportunities)

---

## Overview

### Purpose

This runbook is the end-to-end deployment guide for the **Databricks Data Quality & Observability Starter Kit**. It gives SAs and SEs a structured, day-by-day playbook for going from zero to a fully instrumented, monitored, and operationalized data quality program at a client site in 30 calendar days.

The starter kit ships four capability layers:

| Layer | Notebooks / Artifacts | What it delivers |
|---|---|---|
| Rule Repository | `rule_repository/rule_repository_setup.py` | Centralized Delta table of versioned DQ rules; `load_rules()` for DLT integration |
| DLT Expectations | `expectations/{domain}/dlt_expectations_*.py` | Domain-specific expectation templates for Bronze/Silver/Gold |
| Quarantine Management | `quarantine/quarantine_manager.py` | Inverse-predicate streaming quarantine, reprocess workflow |
| Lakehouse Monitoring | `monitoring/monitoring_bootstrap.py` | Auto-profiling, drift detection, custom metrics via SDK |

The playbook follows four sequential phases: **Discovery → DLT → Monitoring → Handoff**.

---

### Audience

This document is written for **Databricks SEs and SAs** acting as deployment lead at a client engagement. You are expected to:

- Be comfortable writing Python and SQL in Databricks notebooks
- Understand DLT pipeline concepts (streaming tables, expectations, pipeline updates)
- Have experience with Unity Catalog (catalogs, schemas, grants)
- Be able to facilitate stakeholder workshops and translate business requirements into technical specifications

This is not a document for end clients directly, though sections of it (particularly the training session outline and handoff documentation) are designed to be shared.

---

### Prerequisites

Before Day 1, confirm the following are in place. If any item is blocked, escalate to the client's Databricks account team before the engagement begins.

#### Infrastructure

- [ ] **Unity Catalog enabled** on the target workspace. All tables must be registered in UC — the monitoring SDK does not support Hive metastore tables.
- [ ] **DLT (Delta Live Tables) or Lakeflow Pipelines** licensed and enabled. Confirm via `Settings > Workspace admin > Feature enablement`.
- [ ] **Databricks SDK** (`databricks-sdk`) available in the cluster environment, version `>=0.20.0`. The monitoring bootstrap uses `WorkspaceClient`.
- [ ] **Workspace admin access** for the deploying SA/SE. Required to create catalogs, schemas, and monitors.
- [ ] At least one **existing Bronze/Silver/Gold table** to use for validation in Phase 1.
- [ ] A **development catalog** (e.g., `dev`) distinct from the production catalog. You will test all expectations in dev before promoting.

#### Databricks Cluster

- DBR 14.3 LTS or later (required for Unity Catalog `quality_monitors` API).
- At least one **Shared or Single User** cluster with the `databricks-sdk` library installed.
- For DLT: ensure the pipeline cluster policy allows `@dlt.expect_all_or_fail` — some locked-down policies restrict this.

#### Access & Permissions

- The deploying identity (or a service principal used by DLT pipelines) needs:
  - `USE CATALOG`, `CREATE SCHEMA`, `CREATE TABLE` on the target catalog
  - `SELECT` on all Bronze/Silver/Gold tables being monitored
  - `CAN MANAGE` on DLT pipelines being modified
- Notification channel credentials (Slack webhook URL, PagerDuty routing key, or SMTP relay) confirmed and tested.

#### Starter Kit Repository

Clone the starter kit into a Databricks Repo or Workspace Files:

```bash
# From your local terminal (or Databricks terminal)
git clone https://github.com/your-org/databricks-dq-observability-starter-kit.git
```

In the Databricks workspace, navigate to **Workspace > Repos > Add Repo** and point it at the repository URL. This makes all notebooks available at paths like:

```
/Repos/{user}/databricks-dq-observability-starter-kit/rule_repository/rule_repository_setup
/Repos/{user}/databricks-dq-observability-starter-kit/monitoring/monitoring_bootstrap
/Repos/{user}/databricks-dq-observability-starter-kit/quarantine/quarantine_manager
```

---

## Phase 0: Discovery & Pipeline Audit (Days 1–5)

**Goal:** Understand the client's data landscape well enough to configure the starter kit correctly. Bad discovery leads to rules that fire constantly (useless) or never (invisible). Invest the time here.

**Outcome gate:** Stakeholder sign-off on the initial rule set and pipeline inventory before any code is deployed.

---

### Day 1–2: Stakeholder Interviews

#### Who to interview

Schedule 45-minute sessions with each of the following (not all roles will exist at every client):

| Stakeholder | What to extract |
|---|---|
| **Data Owner / Data Steward** | Authoritative definition of "valid" for each domain entity; regulatory obligations |
| **Data Engineer** | Pipeline topology, failure patterns, known upstream quality issues |
| **Analytics Engineer / BI Developer** | How data is consumed downstream; what breaks dashboards |
| **Compliance / Risk Officer** | Regulatory requirements (HIPAA, PCI-DSS, GDPR, SOX) that must be enforced at the data layer |
| **On-Call / Operations** | Existing alerting setup; incident history; who gets paged at 2am |

#### Interview questions

Use these as a starting framework. Take notes in the discovery template (see Deliverables below).

**Data quality pain points:**
- "What is the most recent significant data quality incident you experienced? What was the business impact?"
- "Which tables, if they had bad data, would cause the most damage?"
- "Do you have any existing data quality checks? Where do they live? Are they enforced or advisory?"
- "What percentage of your pipeline failures are caused by bad input data vs. code bugs?"

**Regulatory and compliance:**
- "Are any tables subject to HIPAA, PCI-DSS, GDPR, or SOX?"
- "Are there fields that must never be null due to regulatory reasons (patient IDs, transaction IDs)?"
- "Do you have a data retention policy that affects what we can store in quarantine tables?"

**Operational context:**
- "What notification tools do you use? (Slack, PagerDuty, email)"
- "What is your SLA for Gold table freshness? How is it currently measured?"
- "Who is responsible for investigating and resolving data quality alerts?"

#### Discovery notes template

Create a document (Confluence, Notion, or a shared Google Doc) with the following structure. Fill it in across Days 1–2.

```
## Client DQ Discovery Notes
### Date: ____   Engagement: ____   SA/SE: ____

### 1. Business Domains
List each business domain and key tables:
- Domain: [financial / healthcare / ecommerce / iot / generic / other]
  - Primary Bronze tables: ____
  - Primary Silver tables: ____
  - Primary Gold tables: ____

### 2. Top DQ Incidents (last 6 months)
| Date | Affected Table | Root Cause | Business Impact | Duration |
|---|---|---|---|---|

### 3. Regulatory Requirements
| Requirement | Affected Tables | Mandatory Fields | Enforcement Level |
|---|---|---|---|

### 4. Existing Quality Checks
| Check Name | Location | Type | Enforced? |
|---|---|---|---|

### 5. Notification Preferences
- Primary channel: ____
- On-call escalation: ____
- SLA breach threshold: ____

### 6. Open Questions
- [ ] ____
```

---

### Day 2–3: Pipeline Inventory

Walk the client's pipelines systematically. The goal is a complete map of every DLT or Spark pipeline that touches data you will monitor.

#### Pipeline inventory approach

1. **List all DLT pipelines:**

```sql
-- Run in a SQL warehouse or notebook connected to the Unity Catalog workspace
-- Lists all DLT pipelines visible to your identity
SELECT pipeline_id, name, state, creator_user_name, last_modified
FROM system.lakeflow.pipelines
ORDER BY last_modified DESC;
```

2. **For each pipeline, identify its tables by layer:**

```sql
-- Find all tables in a given catalog/schema, grouped by apparent layer
SELECT
  table_catalog,
  table_schema,
  table_name,
  table_type,
  created,
  last_altered,
  CASE
    WHEN LOWER(table_schema) LIKE '%bronze%' OR LOWER(table_name) LIKE '%bronze%' OR LOWER(table_name) LIKE '%raw%' THEN 'bronze'
    WHEN LOWER(table_schema) LIKE '%silver%' OR LOWER(table_name) LIKE '%silver%' THEN 'silver'
    WHEN LOWER(table_schema) LIKE '%gold%'   OR LOWER(table_name) LIKE '%gold%'   THEN 'gold'
    ELSE 'unknown'
  END AS inferred_layer
FROM information_schema.tables
WHERE table_catalog = '<client_catalog>'
  AND table_type = 'MANAGED'
ORDER BY inferred_layer, table_schema, table_name;
```

3. **Profile table sizes and freshness:**

```sql
-- Quick freshness check: when was each table last written?
SELECT
  table_catalog,
  table_schema,
  table_name,
  CAST(last_altered AS DATE) AS last_written_date,
  DATEDIFF(current_date(), CAST(last_altered AS DATE)) AS days_since_update
FROM information_schema.tables
WHERE table_catalog = '<client_catalog>'
ORDER BY days_since_update DESC;
```

4. **Check for existing quality metrics:**

```sql
-- Detect tables that already have Lakehouse Monitoring metric tables
SELECT table_name
FROM information_schema.tables
WHERE table_catalog = '<client_catalog>'
  AND (table_name LIKE '%_profile_metrics' OR table_name LIKE '%_drift_metrics')
ORDER BY table_name;
```

#### Pipeline inventory output

Produce a spreadsheet or table with the following columns. This becomes the master tracking document for Phase 1 and 2:

| Pipeline Name | Table Name (FQN) | Layer | Domain | Row Count | Avg Daily Volume | Last Updated | DLT Managed? | Existing Checks? | Priority |
|---|---|---|---|---|---|---|---|---|---|
| orders_pipeline | main.bronze.raw_orders | bronze | ecommerce | 50M | 200K | 2026-07-05 | Yes | None | High |
| ... | | | | | | | | | |

**Priority scoring:**
- **High:** Table feeds a customer-facing product, regulatory requirement, or is cited in a known DQ incident
- **Medium:** Table feeds internal BI dashboards or ML models
- **Low:** Archival or rarely-queried tables

---

### Day 3–4: Current Quality Assessment

Quantify how bad the current state is. This creates a baseline that you will reference at the end of Phase 2 to demonstrate value.

#### Null rate baseline

Run this for each high-priority table identified in the inventory:

```sql
-- Template: replace <catalog.schema.table> and add relevant columns
-- Run once per high-priority table

WITH column_nulls AS (
  SELECT
    'column_a' AS col_name, COUNT_IF(column_a IS NULL) AS null_count, COUNT(*) AS total
  FROM <catalog.schema.table>
  UNION ALL
  SELECT 'column_b', COUNT_IF(column_b IS NULL), COUNT(*)
  FROM <catalog.schema.table>
  -- add more columns
)
SELECT
  col_name,
  null_count,
  total,
  ROUND(100.0 * null_count / NULLIF(total, 0), 2) AS null_pct
FROM column_nulls
ORDER BY null_pct DESC;
```

#### Duplicate key detection

```sql
-- Detect duplicate primary keys in a Bronze table
SELECT
  <primary_key_column>,
  COUNT(*) AS occurrence_count
FROM <catalog.schema.table>
GROUP BY <primary_key_column>
HAVING COUNT(*) > 1
ORDER BY occurrence_count DESC
LIMIT 100;
```

#### Distribution outliers

```sql
-- Quick statistical profile for numeric columns
SELECT
  MIN(amount)    AS min_amount,
  MAX(amount)    AS max_amount,
  AVG(amount)    AS avg_amount,
  STDDEV(amount) AS stddev_amount,
  PERCENTILE(amount, 0.01) AS p1,
  PERCENTILE(amount, 0.25) AS p25,
  PERCENTILE(amount, 0.75) AS p75,
  PERCENTILE(amount, 0.99) AS p99,
  COUNT_IF(amount <= 0) AS non_positive_count,
  COUNT(*) AS total_rows
FROM <catalog.schema.bronze_transactions>;
```

#### Document current-state findings

For each high-priority table, record:

```
Table: main.bronze.raw_orders
Assessment Date: ____

Null Rates:
- order_id: 0.0% (acceptable)
- customer_id: 2.3% (HIGH — should be 0%)
- unit_price: 0.1% (acceptable)

Duplicate Keys:
- 1,247 duplicate order_ids found in last 30 days

Value Range Issues:
- unit_price: 43 records with negative values
- quantity: 12 records with quantity > 100,000 (suspect)

Known Incidents (from stakeholder interviews):
- 2026-05-12: NULL customer_ids caused reporting pipeline to produce wrong totals
  Business impact: executive dashboard wrong for 6 hours
```

This document becomes the **Before** snapshot. You will compare it to monitor output in Phase 2.

---

### Day 4–5: Rule Definition Workshop

Bring domain experts together for a focused 2–3 hour working session to translate quality requirements into executable expectations.

#### Workshop agenda (2.5 hours)

```
0:00 – 0:15  Intro: what DLT expectations are and how enforcement modes work
0:15 – 0:45  Walk through discovery findings: null rates, duplicates, incidents
0:45 – 1:30  Rule definition by domain+layer (work through Bronze → Silver → Gold)
1:30 – 2:00  Enforcement mode consensus (warn vs. drop vs. fail — see guide below)
2:00 – 2:30  Sign-off and backlog prioritization
```

#### Enforcement mode decision guide

Present this framework to stakeholders to get enforcement mode consensus:

| Enforcement Mode | DLT Decorator | Row Behavior | When to use |
|---|---|---|---|
| `fail` | `@dlt.expect_all_or_fail` | Entire pipeline batch fails | Primary key null; catastrophic data corruption; regulatory zero-tolerance fields |
| `drop` | `@dlt.expect_all_or_drop` | Violating rows are silently dropped | Clearly invalid records that should never reach Silver/Gold (negative prices, out-of-range sensors) |
| `warn` | `@dlt.expect_all` | Violating rows pass through; violation counted in metrics | Suspicious but not definitively wrong (unexpected enum value, future date); needs human review |

**Practical rule of thumb for the workshop:**
> Start conservative: default to `warn` for any rule you are not 100% certain about. You can always tighten enforcement after observing real violation rates for 2 weeks. It is much harder to recover from a `fail`-mode rule that trips incorrectly and halts production.

#### Rule definition worksheet

Use a table like this during the workshop. Fill in one row per rule:

| # | Rule Name | Domain | Layer | SQL Predicate (passes = TRUE) | Enforcement | Rationale | Stakeholder Sign-off |
|---|---|---|---|---|---|---|---|
| 1 | `fin_bronze_tx_id_not_null` | financial | bronze | `transaction_id IS NOT NULL` | fail | Regulatory; every tx must be traceable | [Name] |
| 2 | `fin_bronze_amount_positive` | financial | bronze | `amount > 0` | drop | Zero/negative transactions are malformed | [Name] |
| ... | | | | | | | |

Aim for **10–20 rules per domain** across Bronze/Silver/Gold as a starting point. You will expand the rule set after observing real violation rates.

---

### Phase 0 Deliverables

By end of Day 5, the following must exist and be signed off:

1. **Pipeline Inventory Document** — complete table of all pipelines and tables, prioritized, with layer, domain, and current DQ status.
2. **Current-State Quality Report** — null rates, duplicate counts, and distribution issues for high-priority tables. This is the baseline against which you will measure improvement.
3. **Initial Rule Set** — the rule definition worksheet completed for all high-priority tables, with enforcement modes agreed and stakeholder names attached.
4. **Stakeholder Sign-off Email** — a brief email confirming the above are approved and Phase 1 can begin. Keep this for the engagement record.

---

## Phase 1: DLT Expectations Deployment (Days 6–15)

**Goal:** Deploy the rule repository, load the agreed expectations, create quarantine tables, and promote to production DLT pipelines with zero manual rule management overhead.

**Outcome gate:** Expectations live in production DLT pipelines; quarantine tables actively receiving rows; zero unexpected pipeline failures from new rules.

---

### Day 6–7: Deploy the Centralized Rule Repository

The rule repository is a single Delta table (`dq_rules`) in Unity Catalog that stores all expectations. DLT pipelines call `load_rules(domain, layer)` at pipeline startup to fetch their current rule set — no code change needed to update rules.

#### Step 1: Configure and run the setup notebook

Open `rule_repository/rule_repository_setup` in your Databricks workspace (via Repos or Workspace Files).

Set the widgets at the top:

| Widget | Recommended Value | Notes |
|---|---|---|
| `catalog` | `<client_catalog>` | Use a dev catalog for initial deployment |
| `schema` | `data_quality` | This schema will hold the `dq_rules` table |

Run cells in order through **Section 2** (DDL creation). This creates:

```
<catalog>.data_quality.dq_rules
```

Verify the table was created:

```sql
DESCRIBE TABLE EXTENDED <catalog>.data_quality.dq_rules;
```

Expected output includes `delta.enableChangeDataFeed = true` in the table properties. CDF is required for change tracking.

#### Step 2: Verify the seed rules loaded

The notebook automatically runs `seed_rules(overwrite=False)` which inserts 18 example rules across 5 domains. Verify:

```sql
SELECT domain, layer, enforcement_mode, COUNT(*) AS rule_count
FROM <catalog>.data_quality.dq_rules
WHERE is_active = TRUE
GROUP BY domain, layer, enforcement_mode
ORDER BY domain, layer, enforcement_mode;
```

Expected: rows for `financial/bronze/fail`, `financial/silver/fail`, `healthcare/bronze/fail`, `ecommerce/bronze/fail`, `ecommerce/silver/fail`, `iot/bronze/fail`, `generic/silver/warn`.

#### Step 3: Add client-specific rules

Using the rule definition worksheet from Day 4–5, add each agreed rule using `add_rule()`. Run these cells in the notebook or in a separate initialization notebook:

```python
# Example: adding rules discovered in the workshop
# Run these in the rule_repository_setup notebook (Section 7) or a dedicated init notebook

add_rule(
    rule_name              = "fin_bronze_account_id_not_null",
    domain                 = "financial",
    layer                  = "bronze",
    expectation_expression = "account_id IS NOT NULL AND LENGTH(TRIM(account_id)) > 0",
    enforcement_mode       = "fail",
    description            = "Every transaction must have a resolvable account_id at ingest.",
    tags                   = ["critical", "regulatory", "pii"],
)

add_rule(
    rule_name              = "ec_bronze_order_ts_not_null",
    domain                 = "ecommerce",
    layer                  = "bronze",
    expectation_expression = "order_timestamp IS NOT NULL",
    enforcement_mode       = "fail",
    description            = "Order events must carry a non-null timestamp for time-series monitoring.",
    tags                   = ["critical", "temporal"],
)

add_rule(
    rule_name              = "ec_silver_total_amount_non_negative",
    domain                 = "ecommerce",
    layer                  = "silver",
    expectation_expression = "total_amount >= 0",
    enforcement_mode       = "drop",
    description            = "Order totals must be non-negative after all discounts applied.",
    tags                   = ["financial-integrity"],
)
```

**Tip:** Add all agreed rules before moving to Day 8. Rules can be added later, but the initial set should represent the full workshop output.

#### Step 4: Validate the `load_rules()` function

Test that the function returns what you expect before wiring it into DLT:

```python
# In any notebook attached to a cluster

rules = load_rules("financial", "bronze")
print("FAIL rules:", rules["fail"])
print("DROP rules:", rules["drop"])
print("WARN rules:", rules["warn"])

# Should see your workshop rules populated here
assert len(rules["fail"]) > 0, "No fail-mode rules found — check domain/layer values"
```

---

### Day 8–10: Configure Domain-Specific Expectations in DLT Pipelines

The starter kit ships ready-to-use expectation templates for five domains. Use these as the basis for the client's pipeline notebooks.

#### Available domain templates

| File | Domain | Layers Covered |
|---|---|---|
| `expectations/ecommerce/dlt_expectations_ecommerce.py` | ecommerce | bronze, silver |
| `expectations/financial/dlt_expectations_financial.py` | financial | bronze, silver |
| `expectations/healthcare/dlt_expectations_healthcare.py` | healthcare | bronze |
| `expectations/iot/dlt_expectations_iot.py` | iot | bronze |
| `expectations/generic/dlt_expectations_generic.py` | generic | silver |

#### Pattern 1: Load rules dynamically from the repository (recommended)

This pattern requires no code change when rules are updated — just trigger a pipeline refresh.

```python
# In your client's DLT pipeline notebook
import dlt
from pyspark.sql import functions as F

# Import load_rules from the repository notebook
# Adjust the path to match your Repos path
%run /Repos/{your_user}/databricks-dq-observability-starter-kit/rule_repository/rule_repository_setup

DOMAIN = "financial"   # change to match client domain
LAYER  = "silver"

rules = load_rules(DOMAIN, LAYER)

@dlt.table(
    name    = "fin_silver_transactions",
    comment = "Conformed transactions — DQ enforced from centralized rule repository",
)
@dlt.expect_all_or_fail(rules["fail"])
@dlt.expect_all_or_drop(rules["drop"])
@dlt.expect_all(rules["warn"])
def fin_silver_transactions():
    return (
        dlt.read_stream("fin_bronze_raw_transactions")
        .select(
            "transaction_id", "account_id", "amount",
            "currency", "transaction_date",
        )
    )
```

#### Pattern 2: Inline hardcoded expectations (simpler, less flexible)

Use this if the client's DLT pipelines are isolated from the repository or if rule management overhead is acceptable:

```python
import dlt

FAIL_RULES = {
    "fin_silver_account_id_not_null": "account_id IS NOT NULL AND LENGTH(TRIM(account_id)) > 0",
    "fin_silver_transaction_id_not_null": "transaction_id IS NOT NULL",
}

DROP_RULES = {
    "fin_silver_transaction_date_range": "transaction_date BETWEEN '2000-01-01' AND current_date()",
}

WARN_RULES = {
    "fin_silver_currency_valid": "currency IN ('USD', 'EUR', 'GBP', 'JPY', 'CAD', 'AUD', 'CHF')",
}

@dlt.table(name="fin_silver_transactions")
@dlt.expect_all_or_fail(FAIL_RULES)
@dlt.expect_all_or_drop(DROP_RULES)
@dlt.expect_all(WARN_RULES)
def fin_silver_transactions():
    return dlt.read_stream("fin_bronze_raw_transactions")
```

#### Wiring expectations to each layer

For each DLT pipeline in scope, apply expectations at all three layers:

**Bronze:** Focus on structural integrity — not-null primary keys, valid enum values, range checks. Use `fail` for critical identifiers, `drop` for clearly malformed records, `warn` for suspicious values.

**Silver:** Focus on referential integrity and business logic — foreign key checks (where possible), derived field validity, temporal constraints. Apply stricter enforcement than Bronze since Silver feeds Gold.

**Gold:** Focus on aggregate and SLA checks. These are typically fewer in number but have higher `fail`-mode rules because Gold feeds dashboards and external systems.

#### Day 8–10 output

By end of Day 10, every DLT pipeline in the high-priority tier should have:
- Expectations defined for Bronze layer tables
- Expectations defined for Silver layer tables
- Rules sourced from the `dq_rules` repository (not hardcoded) wherever feasible
- Pipeline tested in dev/staging (see Days 13–14)

---

### Day 11–12: Deploy Quarantine Tables

The quarantine pattern routes rows that fail `drop`-mode expectations into a side-table instead of discarding them silently. This enables investigation and replay of bad data after upstream corrections.

#### Step 1: Run the quarantine manager notebook

Open `quarantine/quarantine_manager` and set the widgets:

| Widget | Value |
|---|---|
| `catalog` | `<client_catalog>` |
| `schema` | `data_quality` (or the schema containing the source tables) |
| `checkpoint_root` | `/mnt/dq_checkpoints` (or an appropriate DBFS/cloud storage path) |

#### Step 2: Create quarantine tables for each high-priority source

Run `create_quarantine_table()` for each Bronze or Silver table that has `drop`-mode expectations:

```python
# In the quarantine_manager notebook or a separate initialization notebook

# Create quarantine tables for high-priority sources
tables_to_quarantine = [
    "main.bronze.raw_transactions",
    "main.bronze.raw_orders",
    "main.silver.transactions",
]

for table in tables_to_quarantine:
    qt = create_quarantine_table(table)
    print(f"Created: {qt}")
```

Each quarantine table mirrors the source schema plus six metadata columns:

| Metadata Column | Type | Description |
|---|---|---|
| `_quarantine_reason` | STRING | Comma-joined rule names that fired |
| `_quarantine_timestamp` | TIMESTAMP | UTC time of quarantine event |
| `_source_table` | STRING | Originating table (FQN) |
| `_rule_violated` | ARRAY\<STRING\> | All rule names that violated |
| `_reprocess_flag` | BOOLEAN | TRUE when marked for replay |
| `_reprocess_at` | TIMESTAMP | When the reprocess flag was set |

#### Step 3: Add DLT quarantine table to each pipeline

Add the companion quarantine streaming table alongside each main DLT table. This is the preferred DLT-native pattern from the quarantine manager (Section 8 of the notebook):

```python
# DLT pipeline notebook — quarantine companion table
import dlt
from pyspark.sql import functions as F
from quarantine.quarantine_manager import _invert_predicate, _build_violation_column

EXPECTATIONS = {
    "not_null_transaction_id": "transaction_id IS NOT NULL",
    "amount_positive":         "amount > 0",
    "currency_valid":          "currency IN ('USD', 'EUR', 'GBP')",
}

# 1. Main silver table: rows that PASS all rules
@dlt.table(name="silver_transactions")
@dlt.expect_all_or_drop(EXPECTATIONS)
def silver_transactions():
    return dlt.read_stream("bronze_raw_transactions")

# 2. Quarantine table: rows that FAIL any rule
@dlt.table(
    name    = "silver_transactions_quarantine",
    comment = "DQ-failed rows — tagged with violated rule names",
)
def silver_transactions_quarantine():
    src = dlt.read_stream("bronze_raw_transactions")

    failure_conditions = [F.expr(_invert_predicate(e)) for e in EXPECTATIONS.values()]
    any_failure = failure_conditions[0]
    for c in failure_conditions[1:]:
        any_failure = any_failure | c

    violated_col = _build_violation_column(EXPECTATIONS)

    return (
        src
        .filter(any_failure)
        .withColumn("_rule_violated",        violated_col)
        .withColumn("_quarantine_reason",    F.concat_ws(", ", F.col("_rule_violated")))
        .withColumn("_quarantine_timestamp", F.current_timestamp())
        .withColumn("_source_table",         F.lit("bronze_raw_transactions"))
        .withColumn("_reprocess_flag",       F.lit(False))
        .withColumn("_reprocess_at",         F.lit(None).cast("timestamp"))
    )
```

**Key design point:** The main table and quarantine table use symmetric predicates — `EXPECTATIONS` (positive) and `_invert_predicate(EXPECTATIONS)` (negative). Together they form a lossless partition: every incoming row goes to exactly one table.

#### Step 4: Validate quarantine tables

After a pipeline run, confirm quarantine tables are receiving data:

```sql
-- Check quarantine table is populated
SELECT
  _quarantine_reason,
  COUNT(*) AS quarantined_rows,
  MIN(_quarantine_timestamp) AS first_seen,
  MAX(_quarantine_timestamp) AS last_seen
FROM <catalog>.data_quality.raw_transactions_quarantine
GROUP BY _quarantine_reason
ORDER BY quarantined_rows DESC;
```

If the quarantine table is empty after a pipeline run that processed records, verify:
1. The `_invert_predicate` import path matches your Repos layout
2. The `EXPECTATIONS` dict in the quarantine table function is identical to the one in the main table function
3. The source table actually has bad rows (test by inserting a known-bad row)

---

### Day 13–14: Validate Expectations in Dev/Staging

Do not promote to production until you have validated in dev/staging. This step prevents the most common deployment failure mode: expectations that are subtly wrong and either never fire (silent quality holes) or fire constantly on valid data (alarm fatigue).

#### Validation approach

**1. Synthetic test data — known-good rows:**

```python
# Insert rows that should pass all rules and verify they appear in Silver, not Quarantine
from pyspark.sql import Row
from datetime import date

good_rows = spark.createDataFrame([
    Row(transaction_id="TXN-001", account_id="ACC-ABC", amount=100.00,
        currency="USD", transaction_date=date(2026, 7, 1)),
    Row(transaction_id="TXN-002", account_id="ACC-DEF", amount=50.00,
        currency="EUR", transaction_date=date(2026, 7, 2)),
])
good_rows.write.mode("append").saveAsTable("<catalog>.bronze.raw_transactions")
```

Trigger pipeline run. Verify both rows appear in Silver and neither appears in Quarantine.

**2. Synthetic test data — known-bad rows:**

```python
# Insert rows that should fail each rule category
bad_rows = spark.createDataFrame([
    Row(transaction_id=None,      account_id="ACC-ABC", amount=100.00,  currency="USD",  transaction_date=date(2026,7,1)),  # fails: fail-mode null TXN ID
    Row(transaction_id="TXN-003", account_id="ACC-DEF", amount=-50.00, currency="USD",  transaction_date=date(2026,7,2)),  # fails: drop-mode negative amount
    Row(transaction_id="TXN-004", account_id="ACC-GHI", amount=200.00, currency="XYZ",  transaction_date=date(2026,7,3)),  # fails: warn-mode invalid currency
])
bad_rows.write.mode("append").saveAsTable("<catalog>.bronze.raw_transactions")
```

Expected behavior after pipeline run:
- `TXN_ID=NULL` → pipeline should fail (fail-mode) OR be routed to quarantine, depending on your DLT setup
- `amount=-50` → row should appear in quarantine, not Silver (drop-mode)
- `currency=XYZ` → row should appear in Silver with a warning metric recorded (warn-mode)

**3. Check DLT expectation metrics:**

After each test run, check the built-in expectation metrics in the DLT UI:
- Navigate to the pipeline in the Databricks UI
- Click on the table node
- Under "Data Quality", verify pass/fail/drop counts match expectations

```sql
-- Query DLT event log for expectation results (available after at least one run)
SELECT
  timestamp,
  details:flow_progress.data_quality.dropped_records AS dropped,
  details:flow_progress.data_quality.expectations     AS expectations_json
FROM delta.`<pipeline_storage_location>/system/events`
WHERE event_type = 'flow_progress'
  AND details:flow_progress.status = 'COMPLETED'
ORDER BY timestamp DESC
LIMIT 20;
```

#### Common validation failures and fixes

| Symptom | Likely Cause | Fix |
|---|---|---|
| All rows end up in quarantine | Inverted predicate applied to wrong column name | Check column names match exactly between EXPECTATIONS dict and source table schema |
| No rows in quarantine despite bad data | DLT `@dlt.expect_all_or_drop` drops rows before the quarantine table sees them | Use the companion streaming table pattern — both tables read from the Bronze source |
| `fail`-mode rule trips on valid data | Predicate is too strict (e.g., valid NULL case exists) | Change to `warn` until confirmed, then tighten |
| `load_rules()` returns empty dict | Schema mismatch on `domain` or `layer` value | Check exact string values — case-sensitive |

---

### Day 15: Promote to Production DLT Pipelines

Once dev/staging validation passes, promote to production.

#### Promotion checklist

Before promoting, confirm:

- [ ] All synthetic good/bad data tests passed as expected
- [ ] Quarantine tables populated with expected rows
- [ ] No `fail`-mode rules tripped on valid data during testing
- [ ] `load_rules()` returns the complete agreed rule set for each domain/layer
- [ ] Quarantine table schema matches the source table schema (check via `DESCRIBE TABLE`)
- [ ] Stakeholder sign-off email sent (or Slack confirmation received)

#### Production pipeline update

1. Add the `%run` import for the rule repository to the production DLT pipeline notebook
2. Replace any hardcoded expectation dicts with `load_rules()` calls
3. Add quarantine companion table definitions to the pipeline
4. Trigger a **full pipeline refresh** (not incremental update) so that:
   - The rule set is reloaded from Unity Catalog
   - Quarantine tables process all historical data or start from the current watermark

```python
# In production DLT pipeline notebook — final pattern
import dlt
%run /Repos/{user}/databricks-dq-observability-starter-kit/rule_repository/rule_repository_setup

DOMAIN = "financial"
rules  = load_rules(DOMAIN, "silver")

@dlt.table(name="fin_silver_transactions_prod")
@dlt.expect_all_or_fail(rules["fail"])
@dlt.expect_all_or_drop(rules["drop"])
@dlt.expect_all(rules["warn"])
def fin_silver_transactions_prod():
    return dlt.read_stream("fin_bronze_transactions_prod")
```

5. Monitor the first production run in the DLT UI. Watch for unexpected `fail`-mode trips.
6. After a clean run, notify stakeholders that Phase 1 is complete.

---

### Phase 1 Deliverables

1. **`dq_rules` table** populated with all agreed rules in the client's production Unity Catalog.
2. **DLT pipeline notebooks** updated with `load_rules()` integration for all high-priority pipelines.
3. **Quarantine tables** created and actively receiving rows for all `drop`-mode rules.
4. **Validation test results** documented (synthetic good/bad data run outcomes).
5. **Production pipeline first-run report** — screenshot or exported DLT event log showing clean run.

---

## Phase 2: Lakehouse Monitoring + Alerting (Days 16–25)

**Goal:** Deploy Lakehouse Monitoring on all Silver and Gold tables, configure custom domain-specific metrics, set up 6 pre-built DBSQL alerts, and wire notification channels.

**Outcome gate:** Monitors active, all 6 alerts configured and validated with synthetic data, notification channels confirmed end-to-end.

---

### Day 16–17: Run Monitoring Bootstrap on Silver/Gold Tables

#### Step 1: Open the monitoring bootstrap notebook

Open `monitoring/monitoring_bootstrap` and configure the widgets:

| Widget | Value | Notes |
|---|---|---|
| `catalog` | `<client_catalog>` | Target catalog |
| `schema` | `silver` (or the Silver schema name) | Start with Silver |
| `monitoring_mode` | `auto` | Auto-detects profile type per table |
| `output_schema` | `dq_monitoring` | Schema where metric tables will be written |
| `baseline_days` | `30` | Use first 30 days of data as baseline for drift comparison |

#### Step 2: Run a dry-run first

Always run dry-run mode before creating monitors. This previews the profile type that will be auto-assigned:

```python
# In the monitoring bootstrap notebook — Section 9

dry_run_results = bootstrap_catalog(
    catalog     = CATALOG,
    schema      = SCHEMA,
    auto_detect = True,
    output_schema = OUTPUT_SCHEMA,
    baseline_days = BASELINE_DAYS,
    dry_run     = True,            # preview only — no API calls
)

print("=== Dry-run preview ===")
for r in dry_run_results:
    print(f"  {r['table_name']:60s} → {r.get('profile_type','N/A'):12s}  [{r['status']}]")
```

Review the output. Check:
- Fact/event tables (orders, events, transactions) get `TimeSeries` profile — they should have timestamp columns
- Reference/dimension tables (products, customers, categories) get `Snapshot` profile
- ML prediction tables get `InferenceLog` profile

If any table gets the wrong profile type (e.g., a fact table gets `Snapshot` because the timestamp column has an unusual name), override it with a direct `create_monitor()` call:

```python
# Override: manually create a TimeSeries monitor for a table with non-standard timestamp column
create_monitor(
    table_name    = "main.silver.order_events",
    profile_type  = "timeseries",
    timestamp_col = "event_ts",          # non-standard name that auto-detect missed
    granularities = ["1 day", "1 week"],
    output_schema_name = f"{CATALOG}.{OUTPUT_SCHEMA}",
)
```

#### Step 3: Apply the bootstrap

After reviewing the dry-run output, apply it live:

```python
# Section 9, uncomment the live run block
live_results = bootstrap_catalog(
    catalog       = CATALOG,
    schema        = SCHEMA,
    auto_detect   = True,
    output_schema = OUTPUT_SCHEMA,
    baseline_days = BASELINE_DAYS,
    dry_run       = False,
)

for r in live_results:
    print(f"  {r['table_name']:60s} → {r.get('profile_type','N/A'):12s}  [{r['status']}]")
```

Expect statuses of `created` (new monitor) or `already_exists` (idempotent re-run). Any `error` statuses need investigation (see Appendix B).

#### Step 4: Repeat for Gold schema

Run the same process with `schema = "gold"`. Gold tables typically receive `TimeSeries` (if time-keyed) or `Snapshot` profiles. Gold monitoring is especially important for SLA alerts in Days 20–21.

#### Step 5: Verify metric tables were created

```sql
-- Confirm profile_metrics and drift_metrics companion tables exist
SELECT table_name
FROM information_schema.tables
WHERE table_catalog = '<client_catalog>'
  AND table_schema  = 'dq_monitoring'
  AND (table_name LIKE '%_profile_metrics' OR table_name LIKE '%_drift_metrics')
ORDER BY table_name;
```

Also use the `get_monitor_status()` function:

```python
status_df = get_monitor_status(
    catalog       = CATALOG,
    schema        = SCHEMA,
    output_schema = OUTPUT_SCHEMA,
)
display(status_df)
```

Look for `monitor_status = MONITOR_STATUS_ACTIVE` for all tables.

---

### Day 18–19: Configure Custom Metrics (Domain-Specific KPIs)

The built-in metrics (null rate, distinct count, min/max, etc.) cover general data quality. Custom metrics let you embed domain-specific KPIs directly into the monitoring framework.

#### Custom metric registration using `create_custom_metric()`

The monitoring bootstrap notebook provides `create_custom_metric()` in Section 7. The function appends a metric to an existing monitor and deduplicates by name (safe to re-run).

#### Recommended custom metrics by domain

**Ecommerce:**

```python
# Revenue day-over-day percent change — detects revenue spikes or drops
create_custom_metric(
    table_name     = f"{CATALOG}.silver.orders",
    metric_name    = "revenue_dod_pct_change",
    sql_expression = """
        (SUM(total_amount) - LAG(SUM(total_amount), 1) OVER (ORDER BY window_start))
        / NULLIF(LAG(SUM(total_amount), 1) OVER (ORDER BY window_start), 0)
    """,
    column_name    = "total_amount",
    metric_type    = "derived",
)

# Refund rate per day
create_custom_metric(
    table_name     = f"{CATALOG}.silver.orders",
    metric_name    = "refund_rate",
    sql_expression = "COUNT_IF(order_status = 'refunded') / NULLIF(COUNT(*), 0)",
    column_name    = None,
    metric_type    = "aggregate",
)
```

**Financial:**

```python
# Null rate on amount — regression detection for ETL failures
create_custom_metric(
    table_name     = f"{CATALOG}.silver.transactions",
    metric_name    = "null_rate_amount",
    sql_expression = "COUNT_IF(amount IS NULL) / NULLIF(COUNT(*), 0)",
    column_name    = "amount",
    metric_type    = "aggregate",
)

# Large transaction detection (potential fraud signal)
create_custom_metric(
    table_name     = f"{CATALOG}.silver.transactions",
    metric_name    = "large_transaction_rate",
    sql_expression = "COUNT_IF(amount > 50000) / NULLIF(COUNT(*), 0)",
    column_name    = "amount",
    metric_type    = "aggregate",
)
```

**Healthcare:**

```python
# Missing diagnosis code rate (HIPAA concern)
create_custom_metric(
    table_name     = f"{CATALOG}.silver.patient_encounters",
    metric_name    = "missing_diagnosis_rate",
    sql_expression = "COUNT_IF(diagnosis_code IS NULL OR LENGTH(TRIM(diagnosis_code)) < 3) / NULLIF(COUNT(*), 0)",
    column_name    = "diagnosis_code",
    metric_type    = "aggregate",
)
```

**IoT:**

```python
# Out-of-range sensor reading rate
create_custom_metric(
    table_name     = f"{CATALOG}.silver.sensor_readings",
    metric_name    = "out_of_range_sensor_rate",
    sql_expression = "COUNT_IF(sensor_value NOT BETWEEN -9999.0 AND 9999.0) / NULLIF(COUNT(*), 0)",
    column_name    = "sensor_value",
    metric_type    = "aggregate",
)

# Device reporting gap (devices not seen in > 1 hour)
create_custom_metric(
    table_name     = f"{CATALOG}.silver.sensor_readings",
    metric_name    = "distinct_active_devices",
    sql_expression = "COUNT(DISTINCT device_id)",
    column_name    = None,
    metric_type    = "aggregate",
)
```

#### Verify custom metrics appear in profile_metrics

After the next monitor refresh (or triggered via `refresh_monitor()`), query:

```sql
SELECT DISTINCT metric_name
FROM <catalog>.dq_monitoring.<table>_profile_metrics
WHERE metric_name NOT IN ('count', 'null_count', 'null_percent', 'mean', 'stddev', 'min', 'max')
ORDER BY metric_name;
```

Your custom metric names should appear in the list.

---

### Day 20–21: Set Up the DBSQL Alert Pack (6 Pre-Built Alerts)

Create these six alerts in Databricks SQL. Navigate to **SQL > Alerts > New Alert** for each, or use the REST API / Terraform (recommended for repeatable deployments).

For each alert:
1. Create a DBSQL query that returns the metric of interest
2. Set an alert threshold
3. Attach a notification channel (configured in Days 22–23)

---

#### Alert 1: Gold Table Freshness SLA Breach

**Purpose:** Pages on-call when a Gold table has not been updated within its SLA window (default: 4 hours).

```sql
-- Alert query: gold_freshness_sla_breach
-- Returns tables that have not been updated within their SLA window

SELECT
  table_name,
  DATEDIFF(HOUR, MAX(last_altered), current_timestamp()) AS hours_since_update,
  4 AS sla_hours,
  CASE
    WHEN DATEDIFF(HOUR, MAX(last_altered), current_timestamp()) > 4 THEN 'BREACH'
    ELSE 'OK'
  END AS sla_status
FROM information_schema.tables
WHERE table_catalog = '<client_catalog>'
  AND table_schema  = 'gold'
  AND table_type    = 'MANAGED'
GROUP BY table_name
HAVING sla_status = 'BREACH'
ORDER BY hours_since_update DESC;
```

**Alert condition:** `count > 0` (any row returned = breach)  
**Schedule:** Every 30 minutes  
**Severity:** Critical

---

#### Alert 2: Silver Quarantine Rate Spike

**Purpose:** Triggers when the fraction of rows being quarantined from a Silver table exceeds a threshold in a 1-hour window.

```sql
-- Alert query: silver_quarantine_rate_spike
-- Compares quarantine volume in the last hour vs the 7-day rolling average

WITH recent_quarantine AS (
  SELECT
    _source_table,
    COUNT(*) AS quarantined_last_1h
  FROM <catalog>.data_quality.silver_transactions_quarantine
  WHERE _quarantine_timestamp >= current_timestamp() - INTERVAL 1 HOUR
  GROUP BY _source_table
),
baseline AS (
  SELECT
    _source_table,
    COUNT(*) / 168.0 AS avg_quarantine_per_hour   -- 7 days * 24 hours
  FROM <catalog>.data_quality.silver_transactions_quarantine
  WHERE _quarantine_timestamp >= current_timestamp() - INTERVAL 7 DAYS
  GROUP BY _source_table
)
SELECT
  r._source_table,
  r.quarantined_last_1h,
  ROUND(b.avg_quarantine_per_hour, 1)                                  AS avg_hourly_7d,
  ROUND(r.quarantined_last_1h / NULLIF(b.avg_quarantine_per_hour, 0), 2) AS spike_multiplier
FROM recent_quarantine r
JOIN baseline b USING (_source_table)
WHERE r.quarantined_last_1h / NULLIF(b.avg_quarantine_per_hour, 0) > 3.0
ORDER BY spike_multiplier DESC;
```

**Alert condition:** `count > 0` (any table spiking > 3x baseline)  
**Schedule:** Every 15 minutes  
**Severity:** High

---

#### Alert 3: Bronze Volume Anomaly

**Purpose:** Detects when a Bronze table receives significantly more or fewer rows than usual, indicating a upstream ingestion problem.

```sql
-- Alert query: bronze_volume_anomaly
-- Uses profile_metrics to compare today's row count against the 14-day rolling average

WITH daily_counts AS (
  SELECT
    SPLIT(table_name, '_profile_metrics')[0] AS source_table,
    window_start,
    CAST(metric_value AS DOUBLE) AS row_count
  FROM <catalog>.dq_monitoring.<bronze_table>_profile_metrics
  WHERE metric_name  = 'count'
    AND column_name  = ':table'
    AND window_start >= current_date() - INTERVAL 15 DAYS
),
stats AS (
  SELECT
    source_table,
    AVG(row_count) AS avg_14d,
    STDDEV(row_count) AS stddev_14d,
    MAX(CASE WHEN window_start = current_date() - INTERVAL 1 DAY THEN row_count END) AS yesterday_count
  FROM daily_counts
  GROUP BY source_table
)
SELECT
  source_table,
  ROUND(yesterday_count, 0)  AS yesterday_rows,
  ROUND(avg_14d, 0)          AS avg_14d_rows,
  ROUND(stddev_14d, 0)       AS stddev_14d,
  ROUND((yesterday_count - avg_14d) / NULLIF(stddev_14d, 0), 2) AS z_score
FROM stats
WHERE ABS((yesterday_count - avg_14d) / NULLIF(stddev_14d, 0)) > 2.5
ORDER BY ABS(z_score) DESC;
```

**Alert condition:** `count > 0`  
**Schedule:** Daily at 06:00  
**Severity:** Medium

---

#### Alert 4: Distribution Drift (Z-score > 3σ)

**Purpose:** Detects when a numeric column's distribution drifts significantly from baseline — an early warning for upstream schema changes or data corruption.

```sql
-- Alert query: distribution_drift_zscore
-- Surfaces columns with Z-score > 3 in the drift_metrics table

SELECT
  table_name,
  column_name,
  drift_type,
  ROUND(CAST(drift_value AS DOUBLE), 4) AS drift_score,
  window_start
FROM <catalog>.dq_monitoring.<silver_table>_drift_metrics
WHERE window_start >= current_date() - INTERVAL 2 DAYS
  AND drift_type IN ('KS_TEST', 'POPULATION_STABILITY_INDEX', 'WASSERSTEIN_DISTANCE')
  AND CAST(drift_value AS DOUBLE) > 0.2    -- 0.2 KS statistic ≈ 3σ in many distributions
ORDER BY CAST(drift_value AS DOUBLE) DESC
LIMIT 50;
```

**Alert condition:** `count > 0`  
**Schedule:** Daily at 07:00 (after overnight pipeline runs complete)  
**Severity:** High

> **Note on thresholds:** The `0.2` KS threshold is a starting point. Adjust based on the client's data volatility after 2 weeks of baseline observation. IoT sensor data will have naturally higher drift than slowly-changing dimension tables.

---

#### Alert 5: Null Rate Regression

**Purpose:** Detects when a column's null rate increases significantly compared to the previous window — a common symptom of upstream ETL failures.

```sql
-- Alert query: null_rate_regression
-- Detects columns where null_rate increased by > 5 percentage points

WITH null_rates AS (
  SELECT
    table_name,
    column_name,
    window_start,
    CAST(metric_value AS DOUBLE) AS null_rate,
    LAG(CAST(metric_value AS DOUBLE)) OVER (
      PARTITION BY table_name, column_name
      ORDER BY window_start
    ) AS prev_null_rate
  FROM <catalog>.dq_monitoring.<table>_profile_metrics
  WHERE metric_name = 'null_percent'
    AND window_start >= current_date() - INTERVAL 3 DAYS
)
SELECT
  table_name,
  column_name,
  ROUND(null_rate * 100, 2)       AS current_null_pct,
  ROUND(prev_null_rate * 100, 2)  AS prev_null_pct,
  ROUND((null_rate - prev_null_rate) * 100, 2) AS increase_pct_points
FROM null_rates
WHERE (null_rate - prev_null_rate) > 0.05     -- > 5 percentage point increase
  AND window_start = current_date() - INTERVAL 1 DAY
ORDER BY increase_pct_points DESC;
```

**Alert condition:** `count > 0`  
**Schedule:** Daily at 07:30  
**Severity:** High

---

#### Alert 6: Row Count Drop > 20%

**Purpose:** Detects when a table's daily row count drops by more than 20% compared to the prior day — indicating a pipeline failure, upstream feed outage, or over-aggressive `drop`-mode expectations.

```sql
-- Alert query: row_count_drop_20pct
-- Detects a >20% day-over-day row count drop

WITH daily_rows AS (
  SELECT
    table_name,
    window_start,
    CAST(metric_value AS DOUBLE) AS row_count,
    LAG(CAST(metric_value AS DOUBLE)) OVER (
      PARTITION BY table_name ORDER BY window_start
    ) AS prev_row_count
  FROM <catalog>.dq_monitoring.<table>_profile_metrics
  WHERE metric_name = 'count'
    AND column_name = ':table'
    AND window_start >= current_date() - INTERVAL 3 DAYS
    AND granularity  = '1 day'
)
SELECT
  table_name,
  ROUND(row_count, 0)                                             AS today_rows,
  ROUND(prev_row_count, 0)                                        AS yesterday_rows,
  ROUND((row_count - prev_row_count) / NULLIF(prev_row_count, 0) * 100, 1) AS pct_change
FROM daily_rows
WHERE (row_count - prev_row_count) / NULLIF(prev_row_count, 0) < -0.20
  AND window_start = current_date() - INTERVAL 1 DAY
ORDER BY pct_change ASC;
```

**Alert condition:** `count > 0`  
**Schedule:** Daily at 06:30 (after overnight batch pipelines)  
**Severity:** High

---

#### Alert deployment notes

When deploying each alert via the DBSQL UI:

1. Replace `<catalog>`, `<schema>`, and `<table>` placeholders with the actual fully-qualified names from the client's environment.
2. Run the query manually first and verify it returns rows only when the condition is genuinely met (use the synthetic test data from Day 24–25 to validate).
3. Set **Refresh** schedule to avoid querying too frequently — profile metrics tables only update on the monitor's schedule, so querying every 5 minutes for a daily metric is wasteful.
4. Name alerts consistently: use the naming convention `dq_alert_{domain}_{alert_type}` (e.g., `dq_alert_financial_row_count_drop`).

---

### Day 22–23: Configure Notification Channels

Each alert needs at least one notification channel. Configure all channels before running end-to-end validation.

#### Slack integration

1. In your Slack workspace, create a dedicated channel: `#data-quality-alerts` (or ask the client to create it)
2. Create an incoming webhook: **Slack App Directory > Incoming Webhooks > Add to Slack**
3. In the Databricks UI: **Settings > Alerts > Notification Destinations > New Destination > Slack**
4. Paste the webhook URL and test

```
Webhook URL: <your-slack-webhook-url>
Channel: #data-quality-alerts
Name: DQ Alerts - Production
```

#### PagerDuty integration

1. In PagerDuty, create a new **Service** for data quality alerts with an **Events API v2** integration
2. Copy the **Integration Key** (routing key)
3. In Databricks: **Settings > Alerts > Notification Destinations > PagerDuty**
4. Paste the integration key and configure severity mapping:
   - Critical alerts → `critical`
   - High alerts → `error`
   - Medium alerts → `warning`

#### Email integration

For clients without Slack/PagerDuty, or for escalation lists:

1. In Databricks: **Settings > Alerts > Notification Destinations > Email**
2. Enter the DL (distribution list) or individual addresses
3. Confirm the SMTP relay is not blocked at the client's network perimeter

#### Assign notification channels to alerts

For each of the 6 alerts configured in Days 20–21:
1. Open the alert in the DBSQL UI
2. Under **Notifications**, add the appropriate channel(s)
3. Set **Notification frequency**: "Just once" for most alerts (avoids repeated paging for the same active issue); "Each time alert is triggered" for SLA breach alerts where repeated reminders are appropriate

| Alert | Recommended Channels | Frequency |
|---|---|---|
| Gold freshness SLA breach | PagerDuty + Slack | Each time |
| Silver quarantine rate spike | Slack | Once until resolved |
| Bronze volume anomaly | Slack + email | Once until resolved |
| Distribution drift (Z-score > 3σ) | Slack | Once until resolved |
| Null rate regression | Slack | Once until resolved |
| Row count drop > 20% | Slack + PagerDuty | Each time |

---

### Day 24–25: End-to-End Alerting Validation with Synthetic Test Data

Do not hand off to the client until every alert has fired at least once in a controlled test. This is the single most important validation step in Phase 2.

#### Test data injection procedure

For each alert, inject data that should trigger it, then verify the alert fires and reaches the notification channel.

**Test 1: Gold freshness SLA breach**

```python
# Simulate a stale Gold table by checking that the alert fires
# (No data injection needed — just verify the alert query against a table that has not been updated recently)

# Option: temporarily lower the SLA threshold in the alert query from 4 hours to 0.1 hours
# This makes it fire on any table regardless of actual freshness

# Alternative: note the last_altered time and verify the alert fires after the SLA window
spark.sql(f"""
  SELECT table_name, DATEDIFF(HOUR, MAX(last_altered), current_timestamp()) AS hours_stale
  FROM information_schema.tables
  WHERE table_catalog = '<client_catalog>' AND table_schema = 'gold'
  GROUP BY table_name
""").show()
```

**Test 2: Silver quarantine rate spike**

```python
# Insert a burst of bad rows into Bronze to trigger quarantine fill
import uuid

bad_batch = spark.createDataFrame([
    (str(uuid.uuid4()), None, -1.0, "INVALID", None)   # violates all rules
    for _ in range(500)
], ["transaction_id", "account_id", "amount", "currency", "transaction_date"])

bad_batch.write.mode("append").saveAsTable("<catalog>.bronze.raw_transactions_test")
```

Trigger the DLT pipeline, wait for it to complete, then manually run the quarantine rate spike alert query. Verify it returns a row with `spike_multiplier > 3`.

**Test 3: Row count drop > 20%**

```python
# Simulate a row count drop by checking what happens when the pipeline processes a significantly smaller batch
# The easiest test: query the alert SQL after inserting only a small amount of data on a day following a normal-size run

# Alternatively: temporarily lower the threshold in the alert query to 1% and verify it fires on any delta
```

**Test 4: Null rate regression**

```python
# Insert rows with nulls in a previously non-null column
null_batch = spark.createDataFrame([
    ("TXN-NR-001", None, 100.0, "USD"),   # null account_id
    ("TXN-NR-002", None, 200.0, "EUR"),   # null account_id
    ("TXN-NR-003", None, 150.0, "GBP"),   # null account_id
], ["transaction_id", "account_id", "amount", "currency"])
null_batch.write.mode("append").saveAsTable("<catalog>.bronze.raw_transactions_test")
```

Wait for the next monitor refresh (or trigger `refresh_monitor()`), then run the null rate regression alert query.

#### Validation sign-off matrix

Complete this table and retain it for the handoff package:

| Alert | Test Data Injected | Alert Query Fired? | Notification Received? | Channel | Tester | Date |
|---|---|---|---|---|---|---|
| Gold freshness SLA breach | N/A (threshold test) | [ ] | [ ] | | | |
| Silver quarantine rate spike | 500 bad rows | [ ] | [ ] | | | |
| Bronze volume anomaly | Low-volume run | [ ] | [ ] | | | |
| Distribution drift | Skewed value distribution | [ ] | [ ] | | | |
| Null rate regression | 3 null account_id rows | [ ] | [ ] | | | |
| Row count drop > 20% | Threshold adjusted | [ ] | [ ] | | | |

All six rows must be checked off before proceeding to Phase 3.

---

### Phase 2 Deliverables

1. **Lakehouse Monitors active** on all Silver and Gold tables (verified via `get_monitor_status()`).
2. **Custom metrics registered** for each in-scope domain (verified in `_profile_metrics` tables).
3. **6 DBSQL alerts configured** with final SQL queries saved and validated.
4. **Notification channels confirmed** — Slack, email, and/or PagerDuty all tested.
5. **Validation sign-off matrix** completed — all 6 alerts verified end-to-end.

---

## Phase 3: Dashboard + Handoff (Days 26–30)

**Goal:** Surface quality metrics in an accessible dashboard, train the client team, and complete a formal handoff so the engagement can close with confidence.

**Outcome gate:** Dashboard live and bookmark-shared with stakeholders; client team able to manage rules, triage quarantine, and respond to alerts independently; runbook handed off and acknowledged.

---

### Day 26–27: Set Up Quality KPI Dashboard Views

The monitoring metric tables are queryable via SQL — build a set of views that the AI/BI dashboard (Phase 2 of the engagement, if scoped) can consume directly.

#### View 1: Daily data quality scorecard

```sql
-- Create in the dq_monitoring schema
CREATE OR REPLACE VIEW <catalog>.dq_monitoring.v_daily_quality_scorecard AS
WITH profile AS (
  SELECT
    '<table>'                              AS table_name,
    window_start,
    MAX(CASE WHEN metric_name = 'count'        AND column_name = ':table' THEN CAST(metric_value AS DOUBLE) END) AS row_count,
    MAX(CASE WHEN metric_name = 'null_percent' AND column_name = 'amount'  THEN CAST(metric_value AS DOUBLE) END) AS null_rate_amount
  FROM <catalog>.dq_monitoring.<table>_profile_metrics
  WHERE granularity = '1 day'
  GROUP BY window_start
)
SELECT
  table_name,
  window_start                                        AS report_date,
  ROUND(row_count, 0)                                 AS daily_row_count,
  ROUND(null_rate_amount * 100, 3)                    AS null_rate_amount_pct,
  CASE
    WHEN null_rate_amount > 0.05 THEN 'RED'
    WHEN null_rate_amount > 0.01 THEN 'AMBER'
    ELSE 'GREEN'
  END                                                 AS null_rate_health
FROM profile
ORDER BY window_start DESC;
```

#### View 2: Top quarantine offenders (rolling 7 days)

```sql
CREATE OR REPLACE VIEW <catalog>.dq_monitoring.v_quarantine_top_offenders AS
SELECT
  _source_table,
  _rule_violated_flat AS rule_name,
  COUNT(*)                                                    AS violations_7d,
  MIN(_quarantine_timestamp)                                  AS first_seen,
  MAX(_quarantine_timestamp)                                  AS last_seen,
  SUM(CAST(_reprocess_flag AS INT))                          AS pending_reprocess
FROM (
  SELECT
    _source_table,
    EXPLODE(_rule_violated) AS _rule_violated_flat,
    _quarantine_timestamp,
    _reprocess_flag
  FROM <catalog>.data_quality.silver_transactions_quarantine
  WHERE _quarantine_timestamp >= current_timestamp() - INTERVAL 7 DAYS
)
GROUP BY _source_table, _rule_violated_flat
ORDER BY violations_7d DESC;
```

#### View 3: Monitor freshness and health

```sql
CREATE OR REPLACE VIEW <catalog>.dq_monitoring.v_monitor_health AS
SELECT
  table_name,
  profile_type,
  monitor_status,
  last_refresh_time,
  DATEDIFF(HOUR, CAST(last_refresh_time AS TIMESTAMP), current_timestamp()) AS hours_since_refresh,
  CASE
    WHEN monitor_status != 'MONITOR_STATUS_ACTIVE' THEN 'RED'
    WHEN DATEDIFF(HOUR, CAST(last_refresh_time AS TIMESTAMP), current_timestamp()) > 25 THEN 'AMBER'
    ELSE 'GREEN'
  END AS health_indicator
FROM (
  -- Subquery: populate from get_monitor_status() output written to a Delta table
  -- Suggested: schedule a job to run get_monitor_status() daily and MERGE into a snapshot table
  SELECT * FROM <catalog>.dq_monitoring.monitor_status_snapshot
);
```

> **Implementation note for v_monitor_health:** Create a scheduled Databricks job that runs `get_monitor_status()` from the monitoring bootstrap notebook and writes results to `<catalog>.dq_monitoring.monitor_status_snapshot`. The view then queries this snapshot. This avoids runtime SDK calls from DBSQL queries.

```python
# Scheduled job: capture monitor status snapshot
# Schedule: daily at 05:00

status_df = get_monitor_status(catalog=CATALOG, schema=SCHEMA, output_schema=OUTPUT_SCHEMA)
(
    status_df
    .withColumn("snapshot_date", F.current_date())
    .write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.dq_monitoring.monitor_status_snapshot")
)
print("Monitor status snapshot updated.")
```

#### View 4: Rule repository audit trail

```sql
CREATE OR REPLACE VIEW <catalog>.dq_monitoring.v_rule_audit AS
SELECT
  rule_id,
  rule_name,
  domain,
  layer,
  enforcement_mode,
  is_active,
  created_at,
  updated_at,
  created_by,
  tags,
  expectation_expression
FROM <catalog>.data_quality.dq_rules
ORDER BY domain, layer, enforcement_mode, rule_name;
```

#### AI/BI Dashboard setup (prep for full dashboard phase)

If an AI/BI Dashboard is in scope (Phase 2 of the engagement), bookmark the above views and share them with the client's BI developer. The recommended dashboard tiles are:

| Tile | Source View | Chart Type |
|---|---|---|
| Daily row count trend (30d) | `v_daily_quality_scorecard` | Line chart |
| Null rate trend by table | `v_daily_quality_scorecard` | Multi-series line |
| Top 10 quarantine rules (7d) | `v_quarantine_top_offenders` | Bar chart |
| Monitor health status | `v_monitor_health` | Status table with RAG indicators |
| Rule repository summary | `v_rule_audit` | Pivot table by domain/layer/mode |
| Active alerts | DBSQL alerts API | Alert status widget |

---

### Day 28: Team Training (2-Hour Session)

Deliver a hands-on training session with the client's data engineering and operations team. This is not a product demo — it is an operational handover. The goal is for attendees to leave able to independently manage the system.

#### Attendees

- Data engineers who own the DLT pipelines
- On-call engineers who will receive alerts
- Data stewards / data owners who will manage rules
- (Optional) BI developers who will own the dashboard

#### Session agenda (2 hours)

**Block 1: Architecture overview (20 min)**

- Walk through the four components: rule repository, DLT expectations, quarantine, monitoring
- Show the data flow diagram: Bronze → Silver (expectations) → Gold; failed rows → quarantine; monitors → metric tables → alerts
- Explain the maintenance model: rules live in `dq_rules`, not in code

**Block 2: Rule management walkthrough (30 min)**

Live demo (or workshop if small group):

```python
# Attendees follow along in their own notebooks

# 1. View all active rules for your domain
rules = load_rules("financial", "silver")
print("Current rules:", rules)

# 2. Add a new rule
new_rule_id = add_rule(
    rule_name              = "fin_silver_settlement_date_valid",
    domain                 = "financial",
    layer                  = "silver",
    expectation_expression = "settlement_date >= transaction_date",
    enforcement_mode       = "warn",
    description            = "Settlement date must be on or after transaction date.",
    tags                   = ["temporal"],
)
print(f"New rule: {new_rule_id}")

# 3. Deactivate a rule without deleting it
# deactivate_rule(new_rule_id)   # commented out — for demo only

# 4. After changing rules, trigger pipeline refresh to pick up changes
# (Show in the DLT UI: Pipelines > [pipeline] > Start > Full Refresh)
```

**Block 3: Quarantine investigation workflow (30 min)**

Walk through the end-to-end remediation workflow using the quarantine manager notebook:

```python
# Step 1: Review current quarantine summary
display_quarantine_summary("silver_transactions_quarantine")

# Step 2: Identify the top offending rule
# (attendees look at the by_rule output)

# Step 3: Understand what the rule is checking
spark.sql("""
  SELECT rule_name, expectation_expression, description
  FROM <catalog>.data_quality.dq_rules
  WHERE rule_name = '<top_offending_rule>'
""").show(truncate=False)

# Step 4: Inspect the actual bad rows
spark.sql("""
  SELECT *
  FROM <catalog>.data_quality.silver_transactions_quarantine
  WHERE ARRAY_CONTAINS(_rule_violated, '<top_offending_rule>')
  LIMIT 20
""").show()

# Step 5: After upstream fix, flag for reprocessing
n = reprocess_quarantined_records(
    quarantine_table = "silver_transactions_quarantine",
    corrected_filter = "amount > 0",   # rows that are now valid
    reason_note      = "Upstream fix deployed 2026-07-28",
)
print(f"{n} rows flagged for reprocessing")

# Step 6: After replay pipeline completes, clear the flag
# clear_reprocess_flag("silver_transactions_quarantine")
```

**Block 4: Alert triage procedure (20 min)**

Walk through what to do when each alert fires. Distribute the alert triage runbook section (see Appendix B).

**Block 5: Q&A and hands-on lab (20 min)**

Give attendees a simple lab exercise:
1. Add one new rule for their domain
2. Trigger the pipeline and confirm the rule loaded
3. Query the quarantine table and interpret the results

---

### Day 29: Documentation Handoff

Package and hand off the following documents. All should be in the client's documentation system (Confluence, Notion, SharePoint) before the Day 30 sign-off call.

#### Document 1: Ongoing rule management SOP

```markdown
# Data Quality Rule Management SOP

## When to add a new rule
- A new data quality incident is discovered that could have been caught with a simple predicate
- A stakeholder identifies a new regulatory requirement
- A new pipeline or data source is onboarded

## How to add a rule
1. Open `rule_repository/rule_repository_setup` notebook
2. Run `add_rule()` with: rule_name, domain, layer, expectation_expression, enforcement_mode, description, tags
3. Trigger a Full Refresh on the affected DLT pipeline(s) to pick up the new rule
4. Monitor the pipeline for unexpected failures in the first run

## Enforcement mode selection
- Use `warn` for new rules until you have 2 weeks of violation data
- Upgrade to `drop` only if you are confident bad rows should never reach Silver
- Use `fail` only for truly catastrophic rules (null primary keys, regulatory violations)

## When to deactivate a rule
- The rule is no longer relevant to the business (domain model change)
- The rule has a persistent false-positive rate > 5%
- Call `deactivate_rule(rule_id)` — rows are preserved for audit

## Rule lifecycle best practices
- Review all WARN-mode rules quarterly — candidates to upgrade to DROP or FAIL
- Review all FAIL-mode rules quarterly — any false positives?
- Tag rules with `["regulatory"]` so they are auditable for compliance reviews
```

#### Document 2: Quarantine remediation playbook

```markdown
# Quarantine Remediation Playbook

## Daily check (5 minutes)
Open `quarantine/quarantine_manager` notebook.
Run: `display_quarantine_summary("<source>_quarantine")`
Review:
- Any rules with a sudden spike in violations?
- Any rules you have not seen before?

## Investigating a violation spike
1. Identify the offending rule name from `by_rule` summary
2. Look up the rule: `SELECT * FROM <catalog>.data_quality.dq_rules WHERE rule_name = '<name>'`
3. Inspect sample bad rows: `SELECT * FROM <quarantine_table> WHERE ARRAY_CONTAINS(_rule_violated, '<name>') LIMIT 50`
4. Determine root cause: upstream data change? ETL bug? New data source?

## Remediation workflow
- If the data is wrong upstream: fix the source, then use `reprocess_quarantined_records()`
- If the rule is wrong (false positive): update or deactivate the rule, then replay
- If the data is intentionally different (business model change): update the rule to accommodate new values

## Escalation
If a quarantine spike is caused by a production pipeline failure, escalate per the standard incident response process.
```

#### Document 3: Alert triage quick reference

```markdown
# DQ Alert Triage Quick Reference

## Alert: Gold Table Freshness SLA Breach
Meaning: A Gold table has not been updated within the SLA window.
First check: Is the upstream DLT pipeline running? Check pipeline status in the DLT UI.
If pipeline is running: Check for `fail`-mode expectation trips — a bad row may have halted the pipeline.
If pipeline is not running: Check the pipeline schedule; check cluster availability.

## Alert: Silver Quarantine Rate Spike
Meaning: More rows than usual are failing expectations on a Silver table.
First check: Which rule is firing? Run `display_quarantine_summary()`.
Common causes: Upstream schema change, new feed sending data in unexpected format, ETL bug.
Action: Investigate rule + bad rows, fix upstream or adjust rule.

## Alert: Bronze Volume Anomaly
Meaning: Bronze received significantly more or fewer rows than usual.
First check: Is the ingestion source healthy? Check connector / CDC logs.
Common causes: Source system incident, ingestion job failure, daylight saving time edge case.

## Alert: Distribution Drift (Z-score > 3σ)
Meaning: A numeric column's distribution has changed significantly from baseline.
First check: Which column? What changed about the data?
Common causes: Business rule change, upstream ETL change, new data source mixed in.
Action: Confirm with data owner whether change is expected. If expected, update baseline.

## Alert: Null Rate Regression
Meaning: A column that was mostly non-null is now producing nulls.
First check: Is it a NULL from a JOIN that failed (FK lookup returned no match)?
Common causes: Lookup table out of date, upstream feed missing required fields.

## Alert: Row Count Drop > 20%
Meaning: Today's pipeline processed far fewer rows than usual.
First check: Did the upstream pipeline run? Check Bronze table row counts.
Common causes: Source system outage, ingestion pipeline failure, over-aggressive `drop`-mode rule.
```

---

### Day 30: Deployment Sign-Off and Retrospective

#### Sign-off call agenda (60 minutes)

**0:00 – 0:10: Deployment summary**
- Walk through each phase deliverable: rule repository, DLT expectations, quarantine tables, monitors, alerts, dashboard, training
- Show the before-vs-after comparison: null rates and incident count from Day 3–4 vs. current

**0:10 – 0:30: Live system demonstration**
- Show `dq_rules` table with all agreed rules active
- Show quarantine table with real violation data
- Show monitor health dashboard — all monitors `ACTIVE`, last refresh recent
- Trigger one alert manually to demonstrate the notification channel is live

**0:30 – 0:45: Retrospective**

Collect feedback using these questions:
- What went well?
- What took longer than expected?
- What would you add to the starter kit for the next engagement?
- What are the top 3 items the client team is still uncertain about?

**0:45 – 1:00: Next steps and close**

Document and assign owners for any open items. Typical post-engagement next steps:
- Expand rule set to remaining medium/low priority tables (client-owned)
- Build the AI/BI Dashboard on top of the KPI views (potential extension scope)
- Integrate with LLMOps Starter Kit if client has ML models (see Appendix D)
- Quarterly rule review cadence (client-owned, SOP provided)

#### Sign-off email template

```
Subject: DQ Observability Starter Kit — Deployment Sign-Off [Client Name]

Hi [Stakeholder],

This email confirms that the 30-day deployment of the Databricks Data Quality & Observability Starter Kit is complete.

Delivered:
- Centralized rule repository: [N] rules active across [N] domains and [N] pipeline layers
- DLT expectations: deployed to [N] production pipelines
- Quarantine tables: active for [N] tables
- Lakehouse Monitors: [N] monitors active across Silver and Gold schemas
- Alerts: 6 pre-built DBSQL alerts configured and validated
- Training: [N] attendees trained on [Date]
- Documentation: rule management SOP, quarantine remediation playbook, alert triage guide

Handoff documentation: [Link to Confluence / Notion / SharePoint]

Please reply confirming your acceptance of this delivery.

Thank you,
[SA/SE Name]
[Databricks]
```

---

### Phase 3 Deliverables

1. **Four KPI dashboard views** created in `<catalog>.dq_monitoring` schema.
2. **AI/BI dashboard** prepped or live (depending on scope).
3. **Training session delivered** — attendee list and lab completion confirmed.
4. **Three handoff documents** delivered to client documentation system.
5. **Signed-off email** received from client stakeholder.
6. **Retrospective notes** captured for internal knowledge base.

---

## Appendix A: Phase Checklists

### Phase 0 Checklist (Days 1–5)

- [ ] Workspace admin access confirmed for deploying SA/SE
- [ ] Unity Catalog enabled — all target tables visible
- [ ] DLT/Lakeflow pipelines confirmed licensed and enabled
- [ ] Databricks SDK v0.20+ available on cluster
- [ ] Starter kit cloned to Databricks Repos
- [ ] Stakeholder interviews completed (Data Owner, Data Eng, Compliance, Ops)
- [ ] Discovery notes document created and shared
- [ ] Pipeline inventory spreadsheet completed — all tables listed with layer/domain/priority
- [ ] Current-state quality report produced — null rates, duplicates, incidents documented
- [ ] Rule definition workshop held — meeting notes saved
- [ ] Rule definition worksheet completed — all rules with enforcement modes and stakeholder sign-off
- [ ] Stakeholder sign-off email sent and acknowledged

### Phase 1 Checklist (Days 6–15)

- [ ] `dq_rules` table created in `<catalog>.data_quality` schema
- [ ] Seed rules loaded — 18 example rules verified in table
- [ ] All workshop rules loaded via `add_rule()` — count matches worksheet
- [ ] `load_rules()` returns correct rules for each domain/layer
- [ ] Domain expectation templates reviewed and adapted for client schema
- [ ] DLT pipeline notebooks updated with `load_rules()` integration (or inline expectations)
- [ ] Quarantine tables created for all `drop`-mode rule sources
- [ ] Companion quarantine streaming tables added to DLT pipelines
- [ ] Dev/staging validation: good data flows to Silver ✓
- [ ] Dev/staging validation: bad data routed to quarantine ✓
- [ ] Dev/staging validation: `fail`-mode rule trips correctly ✓
- [ ] DLT event log reviewed — no unexpected errors
- [ ] Production promotion checklist completed
- [ ] First production pipeline run clean — no unexpected failures
- [ ] Stakeholder notified Phase 1 complete

### Phase 2 Checklist (Days 16–25)

- [ ] Monitoring bootstrap dry-run reviewed and approved
- [ ] Monitors created for all Silver tables — status `ACTIVE`
- [ ] Monitors created for all Gold tables — status `ACTIVE`
- [ ] Profile type overrides applied where auto-detect was incorrect
- [ ] `_profile_metrics` and `_drift_metrics` tables visible in Unity Catalog Explorer
- [ ] Custom metrics registered for each in-scope domain
- [ ] Custom metrics visible in `_profile_metrics` tables after refresh
- [ ] Alert 1 (Gold freshness SLA breach) — SQL validated, alert saved, channel attached
- [ ] Alert 2 (Silver quarantine rate spike) — SQL validated, alert saved, channel attached
- [ ] Alert 3 (Bronze volume anomaly) — SQL validated, alert saved, channel attached
- [ ] Alert 4 (Distribution drift Z-score > 3σ) — SQL validated, alert saved, channel attached
- [ ] Alert 5 (Null rate regression) — SQL validated, alert saved, channel attached
- [ ] Alert 6 (Row count drop > 20%) — SQL validated, alert saved, channel attached
- [ ] Slack notification channel created and tested
- [ ] PagerDuty notification channel created and tested (if applicable)
- [ ] Email notification channel created and tested
- [ ] Alerts assigned to appropriate notification channels
- [ ] End-to-end validation: all 6 alerts fired with synthetic data
- [ ] End-to-end validation: notifications received in correct channels
- [ ] Validation sign-off matrix completed

### Phase 3 Checklist (Days 26–30)

- [ ] View: `v_daily_quality_scorecard` created and queryable
- [ ] View: `v_quarantine_top_offenders` created and queryable
- [ ] View: `v_monitor_health` created (with snapshot job scheduled)
- [ ] View: `v_rule_audit` created and queryable
- [ ] AI/BI dashboard tiles defined (or dashboard live)
- [ ] Training session scheduled and invitations sent
- [ ] Training session delivered — attendee list captured
- [ ] Lab exercises completed by attendees
- [ ] Rule management SOP delivered to client documentation system
- [ ] Quarantine remediation playbook delivered
- [ ] Alert triage quick reference delivered
- [ ] Sign-off call held — retrospective notes captured
- [ ] Sign-off email received from client stakeholder
- [ ] Open items documented and owners assigned
- [ ] Retrospective notes filed in internal knowledge base

---

## Appendix B: Troubleshooting Guide

### DLT Expectation Issues

---

**Problem:** `load_rules()` returns an empty dict for a valid domain/layer combination.

**Diagnosis:**
```python
# Check what is actually in the table for the target domain/layer
spark.sql(f"""
  SELECT rule_name, domain, layer, is_active
  FROM <catalog>.data_quality.dq_rules
  WHERE domain = '<your_domain>'
    AND layer  = '<your_layer>'
""").show()
```

**Common causes and fixes:**
- Rules are present but `is_active = FALSE` → call `add_rule()` again with `is_active=True`
- Domain or layer value has wrong case (e.g., `"Financial"` instead of `"financial"`) → the validator requires lowercase
- Notebook is pointing at the wrong catalog/schema — check the `CATALOG` and `SCHEMA` variables at the top of the setup notebook

---

**Problem:** DLT pipeline fails immediately with `AnalysisException: Cannot resolve column name` in an expectation.

**Diagnosis:** The SQL predicate references a column that does not exist in the DataFrame at the point where the expectation is evaluated.

**Fix:**
```python
# Inspect the schema of the source streaming table
spark.table("<catalog>.bronze.raw_transactions").printSchema()

# Compare against the expectation_expression in dq_rules
spark.sql("""
  SELECT rule_name, expectation_expression
  FROM <catalog>.data_quality.dq_rules
  WHERE domain = 'financial' AND layer = 'silver' AND is_active = TRUE
""").show(truncate=False)
```

Update the `expectation_expression` to use the correct column name. Use `deactivate_rule()` on the bad rule and `add_rule()` for the corrected version.

---

**Problem:** Quarantine table is empty after a pipeline run that should have produced bad rows.

**Check 1:** Verify the DLT pipeline actually ran and processed data:
```sql
SELECT *
FROM delta.`<pipeline_storage_path>/system/events`
WHERE event_type = 'flow_progress'
ORDER BY timestamp DESC
LIMIT 5;
```

**Check 2:** Verify the quarantine table is defined as a streaming table in the pipeline, not a materialized view.

**Check 3:** Verify the `_invert_predicate` import path is correct:
```python
# The import must resolve correctly inside the DLT notebook
from quarantine.quarantine_manager import _invert_predicate, _build_violation_column
# If this fails with ImportError, the Repos path is wrong
```

**Check 4:** Test the inverted predicate directly:
```python
from quarantine.quarantine_manager import _invert_predicate

expr = "amount > 0"
inverted = _invert_predicate(expr)
print(inverted)
# Expected: "NOT (amount > 0) IS TRUE"

# Test against known-bad data
test_df = spark.createDataFrame([(-50.0,), (0.0,), (100.0,)], ["amount"])
test_df.filter(inverted).show()
# Expected: rows -50.0 and 0.0 (they fail the positive check)
```

---

**Problem:** `fail`-mode rule trips on valid data, halting the pipeline.

**Immediate fix:** Temporarily deactivate the rule to unblock the pipeline:
```python
# Find the rule_id
rows = spark.sql(f"""
  SELECT rule_id, rule_name, expectation_expression
  FROM <catalog>.data_quality.dq_rules
  WHERE rule_name = '<offending_rule_name>'
""").collect()
rule_id = rows[0]["rule_id"]

# Deactivate (soft-delete — row is preserved)
deactivate_rule(rule_id)
print(f"Rule {rule_id} deactivated. Restart the pipeline.")
```

Then investigate whether the predicate is wrong or the data has a legitimate edge case you didn't account for. Re-add the rule with a corrected expression or with `enforcement_mode="warn"` until confirmed.

---

**Problem:** DLT pipeline update does not pick up new rules added to `dq_rules`.

**Cause:** `load_rules()` is called at pipeline definition time (when the Python code runs), not per-batch. Rules are cached for the lifetime of the pipeline run.

**Fix:** Trigger a **Full Refresh** (not an Update) on the pipeline. This re-executes the Python code, which re-calls `load_rules()` and picks up the latest rules.

In the DLT UI: **Pipelines > [pipeline] > Start > Full Refresh**

---

### Lakehouse Monitoring Gotchas

---

**Problem:** `bootstrap_catalog()` returns `status: error` for one or more tables with `PERMISSION_DENIED`.

**Cause:** The workspace user or service principal running the notebook does not have `MANAGE` permission on the monitored table.

**Fix:**
```sql
-- Grant required permissions to the deploying identity
GRANT MANAGE ON TABLE <catalog>.<schema>.<table> TO `<user-or-sp>@<domain.com>`;

-- Or grant at the schema level for bulk onboarding
GRANT MANAGE ON SCHEMA <catalog>.<schema> TO `<user-or-sp>@<domain.com>`;
```

---

**Problem:** Monitor shows `monitor_status = MONITOR_STATUS_FAILED` in `get_monitor_status()`.

**Diagnosis:**
```python
# Get detailed status from the SDK
mon = w.quality_monitors.get(table_name="<catalog>.<schema>.<table>")
print(mon.status)
print(mon.failure_reason if hasattr(mon, 'failure_reason') else "No failure reason available")
```

**Common causes:**
- Table was deleted or renamed after the monitor was created → delete and recreate the monitor
- Baseline table path no longer valid → update the monitor with a new baseline or remove it
- Monitoring service quota exceeded → check workspace quota limits for number of monitors

**Fix for deleted/renamed table:**
```python
from monitoring.monitoring_bootstrap import delete_monitor, create_monitor

delete_monitor("<catalog>.<schema>.<old_table>")
create_monitor(
    table_name    = "<catalog>.<schema>.<new_table>",
    profile_type  = "timeseries",
    timestamp_col = "event_timestamp",
    output_schema_name = f"{CATALOG}.{OUTPUT_SCHEMA}",
)
```

---

**Problem:** `_profile_metrics` table exists but is empty after monitor creation.

**Cause:** Monitors do not backfill historical data immediately. The first refresh runs on schedule (or manually triggered).

**Fix:** Trigger a manual refresh:
```python
from monitoring.monitoring_bootstrap import refresh_monitor

refresh_monitor("<catalog>.<schema>.<table>")
# Wait 5–10 minutes, then check the metric table again
```

Verify the refresh completed:
```python
mon = w.quality_monitors.get(table_name="<catalog>.<schema>.<table>")
print(f"Last analyzed: {mon.last_analyzed_time}")
```

---

**Problem:** Custom metric does not appear in `_profile_metrics` after registration.

**Check 1:** Confirm the metric was registered:
```python
mon = w.quality_monitors.get(table_name="<catalog>.<schema>.<table>")
for m in (mon.custom_metrics or []):
    print(m.name, m.definition)
```

**Check 2:** Trigger a refresh and wait for it to complete before querying the metric table.

**Check 3:** Check for SQL syntax errors in the metric definition by testing the expression directly:
```sql
-- Test the custom metric expression against the source table
SELECT COUNT_IF(amount IS NULL) / NULLIF(COUNT(*), 0) AS null_rate_amount
FROM <catalog>.<schema>.<table>
WHERE window_start >= current_date() - INTERVAL 1 DAY;
-- If this errors, fix the expression before re-registering
```

---

**Problem:** DBSQL alert fires constantly even when the condition is not met.

**Cause:** Alert queries that return zero rows when the condition is not met — but DBSQL interprets `Empty result` as the alert being in an "UNKNOWN" state, not as "OK". Configure alerts to return a count column that the threshold can evaluate.

**Pattern:**
```sql
-- BAD: returns rows only when condition is met (ambiguous when empty)
SELECT table_name FROM ... WHERE sla_status = 'BREACH'

-- GOOD: always returns a row with a count; threshold is count > 0
SELECT COUNT(*) AS breach_count FROM ... WHERE sla_status = 'BREACH'
```

---

**Problem:** `create_monitor()` call raises `400 Bad Request: timestamp_col ... is not a TIMESTAMP or DATE type`.

**Cause:** The column you specified as `timestamp_col` is stored as `STRING` rather than `TIMESTAMP` in the Delta table.

**Fix:**
```sql
-- Option 1: Cast the column in a derived table or view
CREATE OR REPLACE VIEW <catalog>.<schema>.<table>_ts_view AS
SELECT *, TO_TIMESTAMP(event_date, 'yyyy-MM-dd') AS event_timestamp_ts
FROM <catalog>.<schema>.<table>;

-- Then monitor the view instead of the base table
```

Or cast the column permanently:
```sql
ALTER TABLE <catalog>.<schema>.<table>
ALTER COLUMN event_date TYPE TIMESTAMP
USING CAST(event_date AS TIMESTAMP);
```

---

## Appendix C: Escalation Contacts & Support Channels

### Internal Databricks Support

| Issue Type | Contact / Channel |
|---|---|
| Workspace admin / Unity Catalog permissions | Your Databricks Account Executive or Solutions Architect lead |
| DLT pipeline product bugs | `#dlt-eng` internal Slack (for Databricks employees) |
| Lakehouse Monitoring product bugs | Open a support ticket at [support.databricks.com](https://support.databricks.com); include workspace ID, table name, and `w.quality_monitors.get()` output |
| SDK issues (`databricks-sdk`) | GitHub: [github.com/databricks/databricks-sdk-py](https://github.com/databricks/databricks-sdk-py) — search issues before opening |
| Starter kit bugs / feature requests | [Internal repo / Slack channel — fill in per engagement] |

### Databricks Documentation References

| Topic | URL |
|---|---|
| DLT Expectations | https://docs.databricks.com/en/delta-live-tables/expectations.html |
| Lakehouse Monitoring | https://docs.databricks.com/en/lakehouse-monitoring/index.html |
| Unity Catalog | https://docs.databricks.com/en/data-governance/unity-catalog/index.html |
| Databricks SDK (Python) | https://databricks-sdk-py.readthedocs.io/ |
| DBSQL Alerts | https://docs.databricks.com/en/sql/user/alerts/index.html |
| DLT Event Log | https://docs.databricks.com/en/delta-live-tables/observability.html |

### Client Escalation Path

Fill in during Discovery (Day 1–2) and retain for the duration of the engagement:

| Role | Name | Contact | Escalation Trigger |
|---|---|---|---|
| Client Data Owner | | | Rule disputes, enforcement mode decisions |
| Client IT/Infra | | | Cluster, network, storage issues |
| Client Security | | | PII/data classification questions, quarantine retention |
| Client On-Call Lead | | | Production incidents triggered by DQ alerts |
| Databricks Account Executive | | | Licensing, premium support, scope escalations |

---

## Appendix D: Cross-Sell Opportunities

### LLMOps Starter Kit — InferenceLog Monitoring

**Trigger:** Client has Databricks-hosted ML models or LLM deployments logging predictions to Delta tables.

The monitoring bootstrap notebook (`monitoring/monitoring_bootstrap.py`) already supports `InferenceLog` profile monitors. These extend data quality monitoring to ML model inputs, outputs, and ground-truth labels — detecting feature drift, prediction drift, and accuracy degradation.

**Bridge conversation:**

> "We have Lakehouse Monitoring running on your operational data. The same infrastructure can monitor your model prediction tables — detecting when your features drift or when model accuracy degrades. The LLMOps Starter Kit pre-processes your LLM completions into a structured InferenceLog schema and adds LLM-as-a-judge quality scoring on top of the statistical drift signals we set up today."

**What to show:**
```python
# The InferenceLog monitor is already supported in monitoring_bootstrap.py
create_monitor(
    table_name    = "<catalog>.ml.llm_completions",
    profile_type  = "inference_log",
    timestamp_col = "scored_at",
    model_id_col  = "model_version",
    prediction_col = "response",
    label_col     = "human_feedback_score",  # if available
    problem_type  = "regression",
    output_schema_name = f"{CATALOG}.dq_monitoring",
)
```

**LLMOps Starter Kit:** [Internal link — fill in per engagement]

---

### FinOps Starter Kit — Cost Governance

**Trigger:** Client mentions surprise DBU bills, difficulty attributing compute costs to teams or pipelines, or lack of visibility into query cost by workload.

**Bridge conversation:**

> "We set up data quality observability so you can see the health of your data. The FinOps Starter Kit applies the same observability approach to your Databricks costs — attributing DBUs to specific pipelines, users, and SQL warehouses, and alerting you when a pipeline's cost per row processed starts drifting upward. It integrates with the `system.billing` and `system.compute` tables in Unity Catalog that are already available in your workspace."

**What to cross-reference:** The `system.lakeflow.pipelines` table used in Phase 0's pipeline inventory is already part of the Unity Catalog system schema that the FinOps Starter Kit uses for cost attribution. The governance model (monitoring, alerting, dashboards) maps directly to what the client has just learned.

**FinOps Starter Kit:** [Internal link — fill in per engagement]

---

### Data Classification & PII Management

**Trigger:** Client has HIPAA, GDPR, PCI-DSS, or CCPA obligations and asked about PII handling during the stakeholder interviews.

**Bridge conversation:**

> "When we loaded the rule repository, we tagged several rules with `['pii', 'regulatory']`. Unity Catalog's native data classification features can automatically scan and tag your tables for PII columns — and we can connect those tags to DQ rules that enforce appropriate handling (masking, access restriction, audit logging). This turns the governance metadata you just built into an enforceable compliance layer."

**Key Unity Catalog features to highlight:**
- Column-level masking policies (`CREATE MASKING POLICY`)
- Row-level security (`CREATE ROW FILTER`)
- Automated PII scanning (Databricks AI-powered column tagging)
- Audit logs in `system.access.audit`

---

*End of 30-Day Deployment Runbook*

---

**Document Control**

| Version | Date | Author | Changes |
|---|---|---|---|
| 1.0 | 2026-07-06 | Databricks SA/SE | Initial release |

*This document is intended for internal SA/SE use. Redact escalation contacts and internal links before sharing with clients.*
