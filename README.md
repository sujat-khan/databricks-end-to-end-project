# NeoBank — End-to-End Banking Data Engineering Pipeline on Databricks

A metadata-driven, medallion-architecture data pipeline that ingests banking data from SQL Server and Azure Blob Storage into Databricks, builds clean Silver and business-ready Gold layers in Unity Catalog, sends automated email notifications via the Gmail API, and serves insights on an AI/BI dashboard — all orchestrated with Lakeflow Jobs.

## Architecture

```
SQL Server (JDBC)  ──┐
                     ├─► 02_Source_to_Silver ──► banking.bronze ──► banking.silver ──► 03_Silver_to_Gold ──► banking.gold ──► 05_Dashboard (AI/BI)
Azure Blob (CSV)  ──┘         (Auto Loader +                      (MERGE / dedup,        (gold                  (NeoBank_Dashboard)
                               watermark-based                    business keys)           transformations)
                               incremental JDBC)

                                    ▲                                                    │
                                    │                                                    ▼
                        01_Setup_Metadata                                        04_Email_Notification
                     (banking catalog, schemas,                        (Gmail API status email per run,
                      metadata tables, volume)                        driven by pipeline_runs audit)

                     Orchestration: Neobank_Master_job ──► NeoBank_Source_to_Silver ──► NeoBank_Silver_to_gold
```

The pipeline is **metadata-driven**: no table is hard-coded in ingestion or transformation code. A registry of tables plus per-table parameters drives what gets loaded, how it is loaded (MERGE vs APPEND), which keys dedup on, and which watermark column tracks incremental loads. Adding a new table is a metadata insert, not a code change.

## Project Structure

```
databricks-end-to-end-project/
├── 00_Source_Files/
│   ├── 01_SQL_Server/        # Source data from SQL Server (ingested via JDBC)
│   └── 02_Blob/              # CSV files ingested from Blob Storage via Auto Loader
├── 01_Setup_Metadata/        # One-time setup: catalog, schemas, volume, seeded metadata tables
│   ├── 01_Setup_Metadata
│   └── 02_Check_Metadata
├── 02_Source_to_Silver/      # Metadata-driven ingestion: source → Bronze → Silver
│   ├── 00_Setup_Secret_Scope
│   ├── 01_Read_Tables_List
│   ├── 02_Read_Table_Parameters
│   ├── 03_Source_to_Bronze
│   └── 04_Bronze_to_Silver
├── 03_Silver_to_Gold/
│   ├── 01_Silver_to_Gold_Driver
│   └── gold_transformations/ # customer_360, branch_performance,
│                             # transaction_channel_summary, daily_bank_kpi,
│                             # risk_customer_summary
├── 04_Email_Notification/    # 01_Send_Email — Gmail API over HTTPS
└── 05_Dashboard/            # NeoBank_Dashboard (AI/BI Lakeview dashboard)
```

## Data Model

### Metadata layer (`banking.metadata`)

* **`tables`** — the table registry: source system, target layer, active flag, and load order for every table the pipeline manages.
* **`table_parameters`** — per-table load behaviour: load type (MERGE / APPEND), primary key, and watermark column.
* **`table_watermarks`** — last-loaded high-water mark per table, powering incremental JDBC loads.
* **`pipeline_runs`** — audit of every run and table: status, start/end, and record counts. Also feeds the email notification report.

### Silver layer (`banking.silver`)

| Table | Source | Ingestion pattern |
| --- | --- | --- |
| `customers` | SQL Server | Watermark-based incremental JDBC |
| `accounts` | SQL Server | Watermark-based incremental JDBC |
| `transactions` | SQL Server | Watermark-based incremental JDBC |
| `branches` | SQL Server | Watermark-based incremental JDBC |
| `credit_bureau_reports` | Azure Blob (CSV) | Auto Loader |
| `payment_gateway_logs` | Azure Blob (CSV) | Auto Loader |

### Gold layer (`banking.gold`)

* **`customer_360`** — consolidated per-customer view across accounts and transactions
* **`branch_performance`** — per-branch metrics
* **`transaction_channel_summary`** — transactions aggregated by channel
* **`daily_bank_kpi`** — day-level KPIs for the dashboard
* **`risk_customer_summary`** — customers flagged for risk based on credit bureau and transaction behaviour

## Orchestration

Three Lakeflow Jobs chain the pipeline end to end:

1. **`Neobank_Master_job`** — the entry point; triggers the ingestion job and drives the overall run.
2. **`NeoBank_Source_to_Silver`** — reads the table registry and runs ingestion as a For-each task over table metadata (concurrency 4), loading each table Bronze → Silver.
3. **`NeoBank_Silver_to_gold`** — runs the gold transformation driver.

A shared `run_id` is passed between jobs, so every table load is recorded in `pipeline_runs` and the email notification reports on that run's audit rows.

## Email Notification

Databricks compute blocks outbound SMTP, so `01_Send_Email` sends the pipeline status report through the **Gmail API over HTTPS** (OAuth 2.0), using the run's `pipeline_runs` audit rows to summarize per-table status and record counts.

## Dashboard

The `NeoBank_Dashboard` (AI/BI Lakeview) sits on the Gold layer, covering customer, branch, channel, and daily-KPI views.

## Setup & How to Run

### Prerequisites

* A Databricks workspace with **Unity Catalog** and permission to create catalogs/schemas/volumes in the metastore.
* Serverless or classic compute for the notebooks.
* A Databricks **secret scope `banking-scope`** containing:
  * `sqlserver-connection-json` — SQL Server connection details (host, port, database, credentials) used by the JDBC ingestion.
  * Gmail OAuth secrets — client ID/secret and refresh token for the email notification.
* Source access: SQL Server tables, and CSVs landing in the Blob path Auto Loader watches.

### Run order

1. **`01_Setup_Metadata`** — creates the `banking` catalog, its schemas (`metadata`, `source`, `bronze`, `silver`, `gold`), the volume `banking.source.volume`, and seeds the metadata tables.
2. **Secret scope setup** — create `banking-scope` and populate the secrets above (see `00_Setup_Secret_Scope`).
3. **`Neobank_Master_job`** — run the master job; it triggers Source-to-Silver and Silver-to-Gold in sequence and the email notification reports the outcome.

### Where results land

* Raw ingested data: `banking.bronze`
* Cleaned, deduplicated data: `banking.silver`
* Business-ready aggregates: `banking.gold` — consumed by the NeoBank dashboard.
* Run audit trail: `banking.metadata.pipeline_runs`

## Tech Stack

* Databricks — notebooks, Lakeflow Jobs (For-each orchestration), Auto Loader
* Unity Catalog — `banking` catalog, volumes, schemas, governance
* PySpark / Spark SQL — ingestion, MERGE-based upserts, watermark-based incremental loads
* Gmail API (OAuth 2.0 over HTTPS) — pipeline status emails
* Databricks AI/BI dashboards — NeoBank reporting layer
