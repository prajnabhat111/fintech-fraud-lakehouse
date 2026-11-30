# FinTech Real-Time Fraud & Payment Reconciliation Lakehouse

[![Databricks](https://img.shields.io/badge/Databricks-Serverless_&_Unity_Catalog-FF3621?style=for-the-badge&logo=databricks&logoColor=white)](https://www.databricks.com/)
[![PySpark](https://img.shields.io/badge/PySpark-Auto_Loader_&_Delta_Lake-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![dbt](https://img.shields.io/badge/dbt_Core-Incremental_&_Snapshots-FF694B?style=for-the-badge&logo=dbt&logoColor=white)](https://www.getdbt.com/)
[![GitHub Actions](https://img.shields.io/badge/CI%2FCD-GitHub_Actions-2088FF?style=for-the-badge&logo=githubactions&logoColor=white)](https://github.com/features/actions)

An end-to-end **Medallion Lakehouse** built on **Databricks**, **PySpark**, **Delta Lake**, and **dbt Core** to ingest, reconcile, and detect fraudulent behavior across **6.3M+ financial transactions**. Designed with production data engineering standards—including schema enforcement, dead-letter quarantine routing, idempotent CDC upserts, SCD Type 2 balance auditing, Unity Catalog governance, and automated CI/CD gates.

---

## Architecture Overview

```mermaid
flowchart LR
    A[Raw Transaction Batches<br/>CSV in Unity Catalog Volume] -->|PySpark Auto Loader<br/>Explicit Schema + SHA-256 ID| B{Ingestion Quality Gate}
    B -->|Valid Records| C[(Bronze Layer<br/>transactions_raw)]
    B -->|Negative / Corrupt Rows| D[(Dead-Letter Quarantine<br/>transactions_quarantine)]
    C -->|Window Deduplication<br/>+ Delta MERGE| E[(Silver Layer<br/>transactions_clean)]
    E -->|dbt Incremental Model| F[(Gold Mart<br/>fct_fraud_alerts)]
    E -->|dbt Snapshot| G[(SCD Type 2 History<br/>snap_account_balances)]
    E -->|dbt Singular Test| H[Reconciliation Gate<br/>assert_zero_ledger_drift]
```

---

## Key Engineering Highlights

* **Dead-Letter Quarantine Routing (Zero Silent Failures):** Uses PySpark Structured Streaming (`cloudFiles` Auto Loader) with explicit schema enforcement and deterministic SHA-256 `tx_id` hashing. Malformed records or negative transaction amounts are automatically routed to `workspace.bronze.transactions_quarantine` without halting downstream pipelines.
* **Idempotent CDC Upserts & Financial Precision:** Deduplicates incoming Bronze batches using PySpark window functions (`ROW_NUMBER`) and applies Delta Lake `MERGE` upserts into `workspace.silver.transactions_clean`, guaranteeing repeatable job runs with zero duplicate transactions. Monetary columns are cast from `DOUBLE` to exact `DECIMAL(18,2)` to prevent floating-point rounding errors.
* **Incremental Fraud Velocity Modeling (dbt):** `fct_fraud_alerts` uses dbt incremental materialization and SQL window frames (`RANGE BETWEEN 3 PRECEDING AND CURRENT ROW`) to detect rapid sequential transfer bursts ("smurfing"), high-value account drains (`>= 200,000`), and full account-emptying events.
* **SCD Type 2 Balance Auditing:** Uses dbt Snapshots (`snap_account_balances`) to preserve historical account balance states with `dbt_valid_from` and `dbt_valid_to` timestamps for compliance and audit trails.
* **Automated Data Quality & CI/CD Gates:** Enforces custom dbt singular tests (`assert_zero_ledger_drift`) on every push via **GitHub Actions** and orchestrates end-to-end execution (`ingest_bronze` -> `merge_silver` -> `dbt_build`) via **Databricks Workflows**.

---

## Proof of Execution & Data Governance

### 1. Unity Catalog Gold Layer Data Lineage
End-to-end table and column lineage captured automatically in Databricks Unity Catalog—tracing data flow from raw PySpark Bronze ingestion through Silver Delta deduplication into the Gold `fct_fraud_alerts` mart:

![Unity Catalog Gold Lineage](docs/images/workspace_gold_lineage.png)

### 2. Multi-Stage Orchestration & Automated CI/CD
| Databricks Workflow DAG (`Bronze -> Silver -> dbt`) | GitHub Actions `dbt build` CI Pipeline |
| :---: | :---: |
| ![Databricks Workflow](docs/images/databricks_workflow.png) | ![GitHub Actions CI](docs/images/github_actions_ci.png) |

---

## Repository Structure

```text
fintech-fraud-lakehouse/
├── .github/workflows/
│   └── dbt_ci.yml                      # Automated dbt build & reconciliation tests on push/PR
├── databricks_notebooks/
│   ├── 01_bronze_ingestion.py          # PySpark Auto Loader + dead-letter quarantine routing
│   └── 02_silver_cdc_merge.py          # Window deduplication + idempotent Delta MERGE
├── dbt_fintech/
│   ├── dbt_project.yml                 # dbt project configuration
│   ├── profiles.yml                    # Environment-variable driven Databricks profile
│   ├── models/
│   │   ├── sources.yml                 # Unity Catalog Silver source declarations
│   │   └── fct_fraud_alerts.sql        # Incremental fraud velocity & rule-scoring mart
│   ├── snapshots/
│   │   └── snap_account_balances.sql   # SCD Type 2 account balance history
│   └── tests/
│       └── assert_zero_ledger_drift.sql # Singular test verifying Silver ledger integrity
├── docs/images/                        # Lineage, workflow, and CI/CD screenshots
└── README.md
```

---

## Dataset Source

This project uses the **PaySim Synthetic Financial Dataset for Fraud Detection** from Kaggle:
* **Dataset Link:** [Synthetic Financial Datasets For Fraud Detection (Kaggle)](https://www.kaggle.com/datasets/ealaxi/paysim1)
* **Scale & Content:** ~6.36 million mobile money transactions (`PS_20174392719_1491204439457_log.csv`) simulated across 744 hourly steps covering `CASH-IN`, `CASH-OUT`, `DEBIT`, `PAYMENT`, and `TRANSFER` operations.
* **Batch & Quarantine Simulation:** The dataset is split into sequential CSV batches and augmented with synthetic malformed/negative-amount rows to validate the dead-letter quarantine gate.

---

## How to Clone & Run This Project

### Prerequisites
* A **Databricks** workspace with Unity Catalog enabled (works on **Databricks Free Edition** Serverless Compute & Starter SQL Warehouse)
* **Python 3.10+** (with `uv` or `pip`) and **Git**
* A **Kaggle** account to download the raw PaySim CSV

### Step 1: Set Up Databricks Unity Catalog & Secrets
1. In Databricks **Catalog**, create the following schemas inside the `workspace` catalog:
   * `bronze`, `silver`, `gold`, and `snapshots`
2. Inside `workspace.bronze`, create two **Managed Volumes**:
   * `raw_landing` (`/Volumes/workspace/bronze/raw_landing/`)
   * `checkpoints` (`/Volumes/workspace/bronze/checkpoints/`)
3. Generate a **Personal Access Token** under **Settings -> Developer -> Access tokens**, and copy your **Server hostname** and **HTTP path** from **SQL Warehouses -> Serverless Starter Warehouse -> Connection details**.

### Step 2: Clone the Repository & Stage Data
```bash
git clone [https://github.com/prajnabhat111/fintech-fraud-lakehouse.git](https://github.com/prajnabhat111/fintech-fraud-lakehouse.git)
cd fintech-fraud-lakehouse
```
1. Download `PS_20174392719_1491204439457_log.csv` from [Kaggle](https://www.kaggle.com/datasets/ealaxi/paysim1) and split it into smaller batch files (`batch_01.csv`, `batch_02.csv`, etc.).
2. Upload `batch_01.csv` into `/Volumes/workspace/bronze/raw_landing/` via the Databricks Catalog UI.

### Step 3: Run the PySpark Ingestion & Silver Merge Notebooks
1. Import `databricks_notebooks/01_bronze_ingestion.py` and `databricks_notebooks/02_silver_cdc_merge.py` into your Databricks Workspace.
2. Attach both notebooks to **Serverless** compute and run `01_bronze_ingestion.py` followed by `02_silver_cdc_merge.py` to populate `workspace.bronze.transactions_raw` and `workspace.silver.transactions_clean`.

### Step 4: Run dbt Transformations & Tests Locally
Using `uv` (or standard `venv` + `pip`):
```bash
uv venv
uv pip install dbt-databricks
cd dbt_fintech
```

Set your Databricks credentials as environment variables:
```powershell
# PowerShell (Windows)
$env:DATABRICKS_HOST="your-workspace.cloud.databricks.com"
$env:DATABRICKS_HTTP_PATH="/sql/1.0/warehouses/your-warehouse-id"
$env:DATABRICKS_TOKEN="your-databricks-pat"
```
```bash
# Bash / Zsh (Mac/Linux)
export DATABRICKS_HOST="your-workspace.cloud.databricks.com"
export DATABRICKS_HTTP_PATH="/sql/1.0/warehouses/your-warehouse-id"
export DATABRICKS_TOKEN="your-databricks-pat"
```

Verify the connection and build all Gold models, snapshots, and tests:
```bash
uv run dbt debug --profiles-dir .
uv run dbt build --profiles-dir .
```

### Step 5: Enable GitHub Actions CI/CD (Optional)
Add `DATABRICKS_HOST`, `DATABRICKS_HTTP_PATH`, and `DATABRICKS_TOKEN` under your GitHub repository's **Settings -> Secrets and variables -> Actions**. Every push to `main` will automatically trigger `.github/workflows/dbt_ci.yml` to run `dbt build` and validate data quality tests.