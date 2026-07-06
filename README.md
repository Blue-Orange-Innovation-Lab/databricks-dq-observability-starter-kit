# Data Quality & Observability Starter Kit

**A production-ready data quality layer for Databricks using 100% native tooling.**

Deploy DLT expectations, Lakehouse Monitoring, quarantine management, and automated alerting across your Bronze/Silver/Gold medallion architecture in 30 days — no third-party SaaS required.

Built by [Blue Orange Digital](https://blueorangedigital.com) as a [Databricks Brickbuilder Accelerator](https://www.databricks.com/partners/consulting-and-si/partner-solutions).

---

## What's Included

| Component | Description | Location |
|---|---|---|
| **DLT Expectation Template Library** | Pre-built expectation sets for 5 data domains with Bronze (WARN) → Silver (DROP) → Gold (FAIL) enforcement | `expectations/` |
| **Centralized Rule Repository** | Delta table for organization-wide quality rules + dynamic loader for DLT pipelines | `rule_repository/` |
| **Quarantine Management** | Inverse-predicate streaming to capture bad records + remediation workflow | `quarantine/` |
| **Lakehouse Monitoring Bootstrap** | One-command setup for TimeSeries/Snapshot/InferenceLog monitors across your catalog | `monitoring/` |
| **30-Day Deployment Runbook** | Phased playbook: Discovery → DLT → Monitoring → Handoff | `runbook/` |

## Domain Templates

The expectation library includes ready-to-use templates for:

- **Financial Services** — Transaction validation, currency checks, regulatory compliance
- **Healthcare** — ICD-10 validation, HIPAA-aware encounter processing, CMS quality metrics
- **E-Commerce** — Order validation, payment method checks, fulfillment tracking
- **IoT / Sensor Data** — Physical range validation, stale data detection, signal quality
- **Generic** — Domain-agnostic template with `# CUSTOMIZE` markers for any use case

## Architecture

Three enforcement modes escalate by medallion layer:

```
Bronze (WARN)          Silver (DROP)           Gold (FAIL)
─────────────          ─────────────           ──────────
@dlt.expect            @dlt.expect_or_drop     @dlt.expect_or_fail
Retain all records     Drop bad records        Halt pipeline
Log violations         Route to quarantine     Zero-tolerance
Schema validation      Business rule checks    Aggregate completeness
```

```
Source Systems → Bronze (WARN) → Silver (DROP/QUARANTINE) → Gold (FAIL) → BI / AI Agents
                     │                  │                        │
                     ▼                  ▼                        ▼
              DLT Event Log    Quarantine Table         Lakehouse Monitoring
                     │                  │                        │
                     └──────────────────┴────────────────────────┘
                                        │
                                   DBSQL Alerts
                              (Slack / Email / PagerDuty)
```

## Prerequisites

- Databricks workspace with **Unity Catalog** enabled
- **DLT / Lakeflow Declarative Pipelines** license
- Workspace admin or catalog owner access
- Databricks SDK >= 0.20.0

## Quick Start

### 1. Clone into your Databricks workspace

```
Repos → Add Repo → https://github.com/Blue-Orange-Innovation-Lab/databricks-dq-observability-starter-kit
```

### 2. Set up the rule repository

Open `rule_repository/rule_repository_setup.py` and run all cells. This creates the `dq_rules` Delta table and seeds it with example rules.

### 3. Deploy expectations on your pipeline

Choose a domain template from `expectations/` (or start with `generic/`) and attach it to your DLT pipeline. Configure the catalog/schema widgets to match your environment.

### 4. Enable quarantine management

Run `quarantine/quarantine_manager.py` to create quarantine tables for your Silver layer tables. Bad records are automatically routed with violation metadata.

### 5. Bootstrap monitoring

Run `monitoring/monitoring_bootstrap.py` with `monitoring_mode = auto` to scan your catalog and create appropriate monitors on all Silver/Gold tables.

### 6. Follow the 30-day runbook

See `runbook/30_day_deployment_runbook.md` for the full deployment playbook including stakeholder workshops, alert configuration, and team training.

## Related Accelerators

| Accelerator | Connection |
|---|---|
| [Enterprise LLMOps Starter Kit](https://github.com/Blue-Orange-Innovation-Lab/enterprise-llmops-starter-kit) | AI agents consume Gold table data — this accelerator ensures trusted inputs. InferenceLog monitoring bridges both kits. |
| [Lakehouse FinOps Starter Kit](https://github.com/Blue-Orange-Innovation-Lab/lakehouse-finops-starter-kit) | Quality metric tables complement cost metric tables. Bundle as "Platform Operations Starter Kit" for comprehensive platform health. |

## Stack

- **DLT / Lakeflow Declarative Pipelines** — Pipeline expectations and enforcement
- **Lakehouse Monitoring** — Statistical drift detection and anomaly alerting
- **Unity Catalog** — Lineage tracking, quality tags, centralized governance
- **Databricks SQL** — Alert queries and dashboard views
- **Delta Lake** — Rule repository, quarantine tables, metric storage

No third-party SaaS dependencies. 100% native Databricks tooling.

## License

[MIT](LICENSE)
