# Production Design Note: Multi-Store Retail Sales Pipeline

**Context:** 150 stores deliver hourly sales files (~3,600 files/day, ~5M lines/day). Stores may resend corrected files up to 3 days post-trading day (`T+3`). Upstream file layouts occasionally change unannounced. Finance and Commercial consume reports daily at **07:00**. Two mid-level engineers operate the platform day to day.

**Deep dives:** Sections **2 (Late & Corrected Data)** and **3 (Schema Changes)** are explored in depth below, as they represent the highest business-trust and operational-failure risks in this retail scenario.

## Target Production Architecture

```mermaid
flowchart LR
    S["150 Stores (Hourly Files)"] --> B["S3 / GCS Landing Bucket"]
    B --> V["Schema & Contract Validator (Lambda / Cloud Run)"]
    V -- "Valid" --> R["Raw Immutable Zone (Parquet, Partitioned)"]
    V -- "Breaking Schema" --> Q["Quarantine Bucket + Alert"]
    R --> W["Cloud Warehouse Raw Layer (BigQuery / Snowflake)"]
    W --> D["dbt Incremental Core (Staged -> SCD2 Dims -> Partitioned fct_sales)"]
    D --> M1["Restated Marts (Current Truth)"]
    D --> M2["Daily 07:00 Published Snapshots (As-Of Truth)"]
    M1 --> BI["BI / Commercial Dashboards"]
    M2 --> FIN["Finance Reporting & Variance Bridge"]
    O["Orchestrator (Airflow / Dagster)"] -. "Schedules, Retries, Backfills" .-> V
    O -. "Hourly Micro-batch & 06:00 Final Cut" .-> D
```

---

## 1. Orchestration

Use a managed orchestrator (**Dagster** or **Cloud Composer / Airflow**) with two decoupled cadences rather than one monolithic overnight job:

- **Hourly ingestion & staging:** Event-driven or hourly sensor ingests arrived store files into raw storage and stages them continuously throughout the day so compute and I/O stay smooth rather than spiking at 05:00.
- **Daily 06:00 publishing cut:** Runs the full mart, reconciliation tests, and Finance snapshot materialization with a 60-minute buffer before the 07:00 SLA.
- **Retries & backfills:** Transient network/warehouse errors retry 3 times with exponential backoff (2m, 5m, 15m). Because every partition is keyed by `(store_id, trading_date, file_version)` and models are idempotent, backfilling a week of history is a single parameterized orchestrator backfill over the 7 trading dates—never a manual SQL script.

## 2. Late and Corrected Data (Deep Dive)

Allowing stores to restate files for up to 3 days breaks naive append-only pipelines and destroys Finance trust if yesterday's published number silently shifts. The design separates **immutable ingestion**, **latest-truth modeling**, and **published-snapshot accounting**:

1. **Immutable raw + file versioning:** Never overwrite a previously arrived raw file in object storage. Store every delivery under `raw/sales/trading_date=YYYY-MM-DD/store_id=XXX/ingested_at=<ts>/` with a monotonically increasing `file_version` and SHA-256 checksum. Every row loaded into the warehouse retains `trading_date`, `store_id`, `file_version`, and `_ingested_at`.
2. **Rolling-window partition replacement in `fct_sales`:** Partition `fct_sales` by `trading_date` (clustered by `store_id`). On every incremental run, identify all `(store_id, trading_date)` pairs that received a new `file_version` since the last watermark—typically today plus any `T-1` to `T-3` restatements—and atomically replace only those `(store_id, trading_date)` slices using the latest valid `file_version` per store-day. Older partitions remain untouched.
3. **Dual reporting views for Finance vs. Commercial:**
   - **Commercial (`rpt_*_current`):** Always reflects the latest restated truth across `T-3` to `T`.
   - **Finance (`rpt_*_as_of_0700` + `rpt_daily_restatement_bridge`):** At 06:45 each morning, freeze a lightweight daily snapshot (`published_date`, `trading_date`, `store_id`, `net_revenue`). When a store restates `T-1` on day `T`, the pipeline automatically computes a **Restatement Variance Bridge** comparing `published_date = T` vs. `published_date = T-1` for the same `trading_date`, broken down by `store_id`, `file_version`, and delta GBP.
4. **Explaining movement to Finance:** Instead of ad-hoc SQL investigations, Finance gets a standard dashboard tile showing *"Yesterday's published figure: £X → Restated today: £Y (Δ £Z across 3 stores: Store 042 +£1,240 late POS sync, Store 118 -£310 voided invoice)"*. If Accounting requires strictly frozen prior-day books, Finance consumes the `as_of` snapshot plus a separate `posting_date` adjustment ledger; otherwise they consume restated numbers with full variance attribution.

**Trade-off & deferred scope:** Storing daily snapshots at `(published_date, trading_date, store_id)` grain adds negligible storage (~55k rows/year) while eliminating the #1 recurring Finance escalation. Line-item-level diffing between file versions is deferred unless audit specifically requests it, as store-day variance + raw file lineage is sufficient for 95% of queries.

## 3. Schema Changes (Deep Dive)

Because the source team changes layouts without warning, silent coercion or full-pipeline halts are both unacceptable (one corrupts numbers; the other blocks 149 healthy stores because 1 store changed format). Implement a **three-tier contract gate** at the object-storage boundary before warehouse loading:

1. **Additive changes (new unexpected column):** Tolerate and alert. Load required contract columns into the typed raw table and capture any unknown extra columns in a `extra_attributes` JSON/VARIANT column so no data is lost. Emit a non-paging warning to Slack (`#data-eng-warnings`) so an engineer can evaluate promoting the column in the next sprint.
2. **Breaking changes (missing required column, renamed required column, or unparseable critical type like `net_amount`):** Quarantine at the **file/store level**, not the whole batch. Route the offending file to `quarantine/sales/trading_date=.../store_id=.../` with a structured error payload (`missing_columns`, `detected_headers`, `file_uri`), continue processing the other 149 stores, and trigger an actionable alert.
3. **Controlled recovery:** Once the engineer confirms whether the change is a store bug (request resend) or an intentional rename (update the versioned schema contract YAML in Git + PR), re-running the orchestrator's `replay_quarantine` task re-ingests the quarantined files cleanly with zero manual edits.

**Trade-off & deferred scope:** File-level quarantine guarantees the 07:00 report is never 100% blank, while a completeness banner in the BI header explicitly shows *"149 / 150 stores reported; Store 087 quarantined pending schema fix"* so Finance never mistakes partial data for a complete total. Automated schema inference/evolution into mart tables is deliberately avoided—renames must go through a reviewed PR to protect downstream BI contracts.

## 4. Quality and Monitoring

Layer checks by blast radius and route alerts strictly by urgency:

- **Ingest gate (per file):** File readability, non-zero size, schema contract check, duplicate checksum detection.
- **Warehouse / dbt tests (per run):** Primary key uniqueness, referential integrity, `raw -> fct_sales -> rpt_*` penny-exact revenue reconciliation, and store-completeness check (expecting 150 active stores by 06:00).
- **Anomaly checks:** Store-level revenue/row-count z-score or 7-day rolling band (flagging sudden 0-row stores or 5x spikes).
- **Paging policy (who wakes up at night):** **Only** page on-call overnight (PagerDuty) if a failure threatens the **07:00 SLA**—specifically: (a) orchestrator/warehouse outage after 05:00, (b) >5% of stores missing or quarantined past 05:30, or (c) reconciliation test failure blocking the 06:00 publish. Single-store late files during the day, additive schema warnings, and soft anomaly alerts go to Slack during business hours.

## 5. Scale and Cost

At 5M rows/day (~1.8B rows/year), **single-node PostgreSQL** and **Python row-by-row CSV/Excel processing** break first: full-table scans on `fct_sales` and full rebuilds of dimensions/reports will blow past the 07:00 window, and Postgres vacuum/bloat under daily `delete+insert` restatements will degrade rapidly.

- **Changes for production:** Move raw storage to **S3/GCS** in **Parquet**, and move compute/storage to a columnar cloud warehouse (**BigQuery** or **Snowflake**). Partition `fct_sales` by `trading_date` (clustering by `store_id`, `stock_code`), enforce partition filters on all incremental models, and convert reporting tables to incremental partition-merge models.
- **Cost controls:** At ~5M rows/day (~300–500 MB/day compressed Parquet), well-partitioned BigQuery or Snowflake (X-Small/Small warehouse with 60s auto-suspend) runs well under **$500–$1,000/month**. Set warehouse resource monitors/byte-scanned quotas and 90-day lifecycle tiering to Glacier/Archive on raw landing buckets.

## 6. Ownership

To enable two mid-level engineers to operate and evolve the system independently:

- **Conventions & repo structure:** Single monorepo with clear separation (`ingest/`, `contracts/`, `dbt/`, `orchestration/`), SQLFluff + Ruff linting, and strict dbt layering (BI reads `rpt_*` only).
- **CI/CD:** Pull requests run unit tests, `dbt parse`, and a **Slim CI** build (`dbt build --select state:modified+ --defer`) against a masked dev/PR schema before merge; require 1 peer approval and no direct pushes to `main`.
- **Runbooks & observability:** Maintain short, linkable Markdown runbooks in `/docs/runbooks/` attached directly to every alert URL—covering (1) replaying quarantined files after a schema change, (2) running a 7-day backfill, (3) investigating a Finance reconciliation failure, and (4) handling a late store past 06:00. Leave advanced data-catalog tooling (e.g., DataHub/Atlan) for later; `dbt docs` hosted statically + clear Slack alerts cover 90% of day-to-day needs.
