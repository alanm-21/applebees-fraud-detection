# Applebee's POS Medallion Pipeline

An end-to-end **fraud-detection and sales-analytics data pipeline** for Applebee's point-of-sale (POS) data, built on **Databricks Lakeflow Declarative Pipelines** with a **medallion (bronze / silver / gold) architecture** and governed by **Unity Catalog**.

It turns millions of raw POS records (~28.5M item lines, ~2.1M checks) into trustworthy daily reporting and a **daily loss-prevention engine**: every night it reconciles payments, computes fraud signals (cash discounts/voids, self-approvals, approval concentration, walkout voids, solo-shift and late-night activity, tips) and ranks **which employees and locations to audit first** with an explainable 0-100 risk score.

> The output is a list of **leads for human review, never accusations**.

---

## Architecture

```mermaid
flowchart LR
    A["Raw POS files (JSON) in a Unity Catalog Volume"] --> B["Bronze: raw ingestion"]
    B --> C["Silver: cleaned, typed, deduplicated"]
    C --> D["Gold: reporting and fraud analytics"]
    C --> Q["Quarantine tables: rows that fail expectations"]
    D --> E["dq_summary: data quality metrics"]
```

| Setting | Value |
|---|---|
| Platform | Databricks Lakeflow Declarative Pipelines (Delta Live Tables) |
| Governance | Unity Catalog, catalog `applebees` |
| Compute | Serverless, Photon enabled |
| Mode | Triggered (batch-style), scheduled daily at 2:00 AM (America/Mexico_City) |
| Ingestion | Auto Loader (incremental) |
| Size | 35+ tables (17 gold) |

---

## Repository structure

```
.
├── README.md
├── resources/
│   ├── jobs/
│   │   └── daily_orchestration_job.yml          # Daily job: schedule and task
│   └── pipelines/
│       └── applebees_pos_medallion_pipeline.yml # Pipeline configuration
├── notebooks/
│   ├── phase1_eda.ipynb                         # Phase 1 exploratory analysis (fraud patterns, ERD)
│   └── fraud_audit_dashboard_and_alert.py       # Creates the Fraud Audit Center dashboard + daily alert
└── src/
    └── transformations/
        ├── bronze/01_bronze.py                  # Raw ingestion
        ├── silver/02_silver.py                  # Cleaning, typing, quarantine
        └── gold/
            ├── 03_gold.py                       # Business analytics, payment reconciliation, cash full-control
            ├── 04_dq.py                         # Data quality summary
            └── 05_risk.py                       # Fraud signals + 0-100 risk score + audit priority list
```

Orchestration lives in `resources/`, table logic lives in `src/transformations/`.

---

## Data layers

**Bronze (raw ingestion).** `bronze_checks` is a streaming table with one row per POS check, keeping the nested JSON structure (items, payments, discounts, tax, voids). It is ingested **incrementally with Auto Loader**: only new `dt=YYYY-MM-DD` files are processed. Small dimensions (employees ~157K, items ~17K, locations 185, revenue centers 23) are fully refreshed on every update.

**Silver (cleaned and organized).**

| Table | Description |
|---|---|
| `silver_checks` | One row per valid check, with parsed timestamps and computed totals (~2.1M rows) |
| `silver_check_items` | One row per item line (~28.5M rows), liquid clustered |
| `silver_item_discounts` / `silver_check_discounts` | Discounts with approver vs. manager context and a **self-approved** flag |
| Quarantine tables | Rows that fail expectations are parked here, never dropped |

**Gold (business answers).**

| Table | What it answers |
|---|---|
| `gold_daily_sales` / `gold_location_summary` | Daily and lifetime sales per location (core reporting) |
| `gold_payment_discrepancies` | Checks whose payments do not reconcile with the official formula (below) |
| `gold_cash_void_discount_checks` | Cash-paid checks with voids or discounts, with who discounted/voided/collected and a `full_control` flag |
| `gold_full_control_checks` | One row per (check, employee) where the same employee applied a discount or void AND collected the cash |
| `gold_discount_abuse` | Discount usage per employee, with self-approved isolation |
| `gold_void_activity` | Voids per employee: rate per 100 checks, high-risk categories (walkout / server error / no-show), cash voids, self-approved voids |
| `gold_void_after_payment_checks` | Checks paid in full and voided afterwards |
| `gold_approval_concentration` | Manager -> employee approval pairs; flags possible collusion |
| `gold_tip_outliers` / `gold_tip_anomalies` | Tip rate vs peers; tips taken on other servers' checks |
| `gold_timing_signals` | Share of discounts/voids late at night and during solo shifts |
| `gold_employee_risk` | (v1) number of z-score flags per employee |
| **`gold_employee_risk_score`** | **0-100 explainable risk score per employee x location** |
| **`gold_location_risk`** | **0-100 location risk score and rank** |
| **`gold_audit_priority`** | **Final audit list (Critical + High) with reasons, $ exposure and suggested review** |
| `dq_summary` | Row counts and data quality violations per rule |

### Payment reconciliation (official formula)

```
expected_total  = items_total - check_discount_total + tax_total + service_charge
                  (SoldPrice is already net of item-level discounts)
paid_net        = payments_total - |gratuity|   (Payments.Amount includes the tip;
                                                  Gratuity is stored as a negative number)
reconciled_diff = paid_net - expected_total      -> material if |diff| > $1.00
```

### Risk score methodology (`05_risk.py`)

- Every continuous signal is a **percentile vs peers at the same location**, computed on **rates per 100 checks handled** (so busy employees are not penalized).
- Weights (total 100): discounts/voids on cash checks they collected 17, cash voids 10, void after payment 5, discount $ 8, void $ 7, walkout/server-error/no-show voids 8, underpaid checks 10 (third-party/catering settlements excluded), late-night share 5, solo-shift share 5, tip rate 5, self-approvals 12, possible collusion pair 8 (binary).
- **Fairness:** employees with fewer than 50 checks handled are not scored; collusion requires a two-sided relationship (>= 50 approvals, >= 6x an even split, and >= 50% of the employee's approvals from that manager).
- **Explainability:** each score stores its top 3 reasons.
- **Tiers by global rank:** Critical top 1%, High next 4%, Moderate next 10%, Low the rest.

---

## Results and insights

### Pipeline run (latest validated run)

| Metric | Value |
|---|---|
| Status | Completed, 0 errors, 0 warnings |
| Tables produced | 27 |
| Duration | ~2.5 minutes |
| Checks / item lines processed | ~2.1M / ~28.5M |
| Rows quarantined in latest run | 3 checks |

### What the data revealed

- **Data quality is high.** Only 3 check rows were quarantined out of ~2.1M.
- **Payments reconcile.** With the official formula **99.08% of checks balance to the cent**. Our earlier metric (items vs payments, ignoring tax and tips) made ~92% of checks look mismatched; tips explained almost all of it. Of the remaining 0.91%: **$276K overpaid** (POS recording errors) and **$31.8K underpaid on 582 checks** (possible real loss).
- **No segregation of duties.** In **100% of 145,122 cash checks with a discount or void**, the same employee applied it and collected the cash ($1.69M discounts + $334K voids). A control weakness, not proof of theft, so employees are compared against peers.
- **Audit list.** 2,786 employees scored -> **140 leads (28 Critical, 112 High), $174K at risk**. Versus all other employees (per 100 checks): 2.1x discounts/voids on cash checks they collected, 2.2x void $, 6x self-approvals, 2x solo-shift activity.
- **Locations.** Top risk: Prescott, Corpus Christi, Joliet, Topeka, Brownsville TX. Self-approval is routine in Warsaw, Topeka and Prescott (~8 per 100 checks vs ~0 elsewhere).
- **Other signals.** 16 manager-employee approval pairs flagged; one employee applied 79% of discounts while working alone (confirms Phase 1); 21.7% of discounts/voids happen 10 PM - 4 AM.
- **Ruled out.** Voids after payment (6 checks) and tips on other servers' checks (0 cases) are not material in this dataset.

### Dashboard and alert

- **Applebee's Fraud Audit Center** (Databricks AI/BI dashboard): *Audit Priority*, *Fraud Signals*, *POS Errors vs Fraud*.
- **Daily SQL alert at 2:30 AM** (after the 2:00 AM job): emails when an audit-list employee discounts or voids on a cash check on the latest business day.

---

## How to review this repository

1. Read the code in layer order: `01_bronze.py` (its docstring explains the ingestion strategy), `02_silver.py`, `03_gold.py`, `04_dq.py`, `05_risk.py`.
2. Check the configuration in `resources/pipelines/` and `resources/jobs/`.
3. Optional, in Databricks: open the pipeline graph to see all tables and their lineage, and the *Fraud Audit Center* dashboard.

> The raw dataset is **not included** in this repository. It lives in a Unity Catalog Volume in the Databricks workspace.

## How to run it

**Prerequisites:** a Databricks workspace with Unity Catalog, serverless compute, and the raw POS files available in a Volume.

1. **Import the repo:** *Workspace → Create → Git folder*, and paste this repository's URL.
2. **Prepare the data:** make the raw files available at `/Volumes/applebees/data/dataset/` (checks as `dt=YYYY-MM-DD` JSON array files plus the employee, item, location and revenue center JSON files). The path is set by `SOURCE_VOLUME` in `01_bronze.py`.
3. **Create the pipeline:** *Jobs & Pipelines → Create → ETL pipeline*. Set the catalog to `applebees`, enable serverless, and add `src/transformations/**` as the source code path (see `resources/pipelines/applebees_pos_medallion_pipeline.yml`).
4. **Run it:** click *Run pipeline*. Use *Dry run* first to validate without processing data.
5. **Schedule it (optional):** create a Job with a pipeline task pointing at the pipeline (see `resources/jobs/daily_orchestration_job.yml`).

Do not use *Full refresh* for routine runs: `bronze_checks` is incremental and a full refresh reprocesses all history.

---