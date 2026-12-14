# Retail Batch Data Pipeline — Senior Data Engineer Case Study

An end-to-end, locally runnable batch analytics pipeline built on **MinIO** (S3-compatible object storage), **PostgreSQL 16**, **Python 3.11+**, and **dbt**, using the [UCI Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii) dataset (~1.07M UK online retail transactions across two fiscal years: `Year 2009-2010` and `Year 2010-2011`).

The production scaling architecture and operational plan are documented in [`docs/design_note.md`](docs/design_note.md).

## Architecture Overview

1. **Ingest (`src/ingest.py`)** — Downloads `online_retail_II.zip` from UCI (cached locally in `.cache/`, excluded from Git), extracts the selected batch worksheet (`1` = `Year 2009-2010`, `2` = `Year 2010-2011`, or `all`) as raw UTF-8 CSV, and uploads deterministically to `s3://<bucket>/raw/online_retail/<load_date>/`. Uses SHA-256 object metadata (`x-amz-meta-sha256`) to skip unchanged uploads and overwrite deterministically on restatement.
2. **Load (`src/load.py`)** — Reads CSVs under `raw/online_retail/<load_date>/` from MinIO and bulk-loads them via PostgreSQL `COPY` into `raw.online_retail_transactions` (all source columns kept as `TEXT`) with lineage columns `_row_num`, `_source_file`, `_load_date`, and `_loaded_at`. Idempotency is enforced atomically per file via `raw.load_audit` (matching SHA-256 skips; changed SHA-256 deletes and reloads in one transaction).
3. **Transform & Test (`dbt_project/`)** —
   - **Staging (`stg_online_retail`)**: Cleans, types, flags anomalies, and deterministically deduplicates cross-sheet overlaps while preserving genuine repeated invoice lines.
   - **Marts (`dim_date`, `dim_customer`, `dim_product`, `fct_sales`)**: Star schema with `fct_sales` built incrementally (`delete+insert` on `sale_line_key`).
   - **Reporting (`rpt_monthly_revenue_by_country`, `rpt_top_products_by_month`, `rpt_customer_retention`)**: BI-ready tables with explicit grains, schema tests, and singular reconciliation tests.



## Prerequisites
This project runs locally using Docker, Python, PostgreSQL, MinIO, and dbt.

## Required Software
'''Software	Version	Purpose
Python	3.11+	Pipeline execution
Docker Desktop	Recent stable version	Container runtime
Docker Compose	V2	Container orchestration
PostgreSQL	16	Data warehouse
MinIO	Docker image configured in Compose	S3-compatible object storage
dbt	Installed through requirements.txt	Data transformation'''
## Install Docker Desktop
# For macOS:

brew install --cask docker-desktop
# Launch Docker Desktop:

open -a Docker
## Verify installation:

docker --version
docker compose version
docker info
## Docker Desktop must be running before executing the pipeline.

## Clone the Repository
git clone https://github.com/op9192/batch_pipeline.git



## Quickstart (Clean Machine with Docker + Python 3.11+)

```bash
# 1. Create a virtual environment and install pinned dependencies
python3 --version
python3 -m venv .venv
source .venv/bin/activate

# Install dependencies:
pip install -r requirements.txt

# Copy the environment template:
cp .env.example .env

#python3.11 -m venv .venv-1
#source .venv-1/bin/activate
#python -m pip install -r requirements.txt

#Start PostgreSQL and MinIO
'''The project uses Docker Compose to run PostgreSQL and MinIO.
 Start the containers:'''

docker compose --env-file .env up -d
#Verify:
docker compose --env-file .env ps

## Check container logs:

docker compose --env-file .env logs --tail=50
## Both PostgreSQL and MinIO should be running and healthy before executing the pipeline.

## Access MinIO
'''MinIO provides S3-compatible object storage for raw retail transaction files.
The MinIO API and Console ports are configured in docker-compose.yml.
Check the actual port mappings:'''

docker compose --env-file .env ps
#Open the MinIO Console using the configured host port.

Login credentials are configured through:

'''MINIO_ROOT_USER
MINIO_ROOT_PASSWORD
These values should be stored in the local .env file.'''





# 2. Run the full 4-step incremental & idempotency demo (starts Docker automatically)
python run_pipeline.py --demo
```

Or run a single load date and batch:

```bash
python run_pipeline.py --load-date 2026-11-06 --batch 1
python run_pipeline.py --load-date 2026-11-07 --batch 2
```

Run Python unit tests:

```bash
pytest -v tests/
```

Tear down containers and volumes when finished:

```bash
make clean
```

## Key Design Decisions

- **Dataset choice (UCI Online Retail II)**: Freely downloadable without API keys, >1M rows, naturally split across two annual worksheets (`Year 2009-2010` and `Year 2010-2011`) for realistic multi-batch incremental loads, and rich with authentic retail data quality problems.
- **Keep raw as `TEXT` + load via `COPY`**: Storing raw columns verbatim prevents silent type-casting failures during ingestion (e.g., `'13085.0'` floats in `Customer ID` or `'C'`-prefixed cancellations) and lets `COPY` load 500k+ rows in seconds.
- **Deterministic surrogate key with within-file occurrence numbering**: The dataset contains both genuine repeated lines on the same invoice and a known December 1–9, 2010 overlap across the two annual sheets. Computing `occurrence_num` partitioned by `_source_file` and hashing `(invoice_no, stock_code, quantity, unit_price, invoice_ts, customer_id, occurrence_num)` preserves genuine duplicate lines while automatically deduplicating the cross-sheet overlap.
- **Incremental `delete+insert` on `fct_sales`**: Filters `stg_online_retail` by `_loaded_at > max(_loaded_at)` and merges on `sale_line_key`. Re-running an already-loaded batch processes zero new rows; restating a file reloads its rows with a newer `_loaded_at` and replaces only the affected keys.
- **Retain cancellations in `fct_sales` with separate gross/cancellation/net columns**: Dropping cancellations inflates revenue. Keeping `'C%'` invoices with `gross_revenue`, `cancellation_revenue`, and `net_revenue` lets Finance reconcile gross vs. net figures directly.

## Data Quality Issues Found & How They Are Handled

| Issue in UCI Online Retail II | Decision | Where Handled |
| --- | --- | --- |
| **Cancelled invoices** (`Invoice` starting with `'C'`, negative `Quantity`) | **Retained** in `fct_sales` with `is_cancellation = true` and negative `cancellation_revenue` / `net_revenue` | `stg_online_retail`, `fct_sales` |
| **Bad-debt adjustments** (`Invoice` starting with `'A'`) | **Flagged** (`is_debt_adjustment`) in staging and **excluded** from merchandise `fct_sales` | `stg_online_retail`, `fct_sales` |
| **Non-merchandise codes** (`POST`, `DOT`, `M`, `D`, `BANK CHARGES`, `AMAZONFEE`, `CRUK`, `ADJUST`, `TEST*`, etc.) | **Flagged** (`is_non_product_code`) in staging and **excluded** from merchandise sales & product rankings | `stg_online_retail`, `fct_sales` |
| **Zero/negative price or mismatched quantity sign** (stock write-offs / damaged goods) | **Flagged** (`has_invalid_price_or_qty`) in staging and **excluded** from `fct_sales` | `stg_online_retail`, `fct_sales` |
| **Missing `Customer ID`** (~22% guest/unregistered orders) | **Retained** in revenue reports mapped to synthetic `'UNKNOWN'` member in `dim_customer` (preserving FK integrity); **excluded** from `rpt_customer_retention` | `dim_customer`, `fct_sales`, `rpt_customer_retention` |
| **Float-formatted `Customer ID`** (e.g., `13085.0` from Excel) | Stripped trailing `.0+` via regex in staging | `stg_online_retail` |
| **Cross-sheet overlap** (Dec 1–9, 2010 appears in both sheets) | Deduplicated deterministically on `sale_line_key` keeping earliest `_load_date` | `stg_online_retail` |
| **Multiple `Description` values per `StockCode`** | Resolved to most frequent non-null description (tie-broken by latest timestamp) in `dim_product` | `dim_product` |

## Incremental & Idempotency Evidence (Step 6)

> **Action required before submitting**: Run `python run_pipeline.py --demo` on your local machine with Docker running and paste the printed Markdown tables directly below to record verified row counts and sample report outputs from your environment.

### Row Counts Across Runs

*Run `python run_pipeline.py --demo` to populate this table with verified local counts:*

| Run | Load Date | Batch | `raw.online_retail_transactions` | `analytics.fct_sales` | `analytics.dim_customer` | `analytics.dim_product` |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| Run 1 (Batch 1: 2009-2010) | `2026-11-06` | `1` | *[paste from `--demo`]* | *[paste]* | *[paste]* | *[paste]* |
| Run 2 (Repeat Batch 1) | `2026-11-06` | `1` | *[unchanged]* | *[unchanged]* | *[unchanged]* | *[unchanged]* |
| Run 3 (Batch 2: 2010-2011) | `2026-11-07` | `2` | *[+Batch 2 rows]* | *[+new net rows]* | *[updated]* | *[updated]* |
| Run 4 (Repeat Batch 2) | `2026-11-07` | `2` | *[unchanged]* | *[unchanged]* | *[unchanged]* | *[unchanged]* |

## Sample Report Output

*Run `python run_pipeline.py --demo` to print and paste verified top-10 sample rows for `rpt_monthly_revenue_by_country`, `rpt_top_products_by_month`, and `rpt_customer_retention`.*

## Known Limitations & What I Would Do With More Time

- **Single-node PostgreSQL & Excel parsing**: Reading the 43.5 MB `.xlsx` via `openpyxl` takes ~30–45s per sheet; in production, sources would arrive as compressed CSV/Parquet partitioned by store and hour.
- **Dimension rebuilds**: `dim_customer`, `dim_product`, and the three reporting tables currently materialize as full tables; at larger scale, `dim_customer` and `dim_product` would become SCD Type 2 snapshots (`dbt snapshot`) and reporting tables would partition by month.
- **No orchestrator container**: `run_pipeline.py` keeps local setup lightweight; production orchestration is covered in [`docs/design_note.md`](docs/design_note.md).
