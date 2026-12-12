"""Step 2: Load raw CSV files from MinIO into PostgreSQL raw schema idempotently."""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import io
import logging
from typing import Any

from src.config import PipelineConfig
from src.ingest import SOURCE_NAME, compute_sha256, create_s3_client, validate_load_date
from src.logging_utils import configure_logging

logger = logging.getLogger("retail_pipeline.load")

RAW_DDL = """
CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.load_audit (
    source_file TEXT PRIMARY KEY,
    file_sha256 TEXT NOT NULL,
    load_date   DATE NOT NULL,
    row_count   BIGINT NOT NULL,
    loaded_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw.online_retail_transactions (
    invoice      TEXT,
    stock_code   TEXT,
    description  TEXT,
    quantity     TEXT,
    invoice_date TEXT,
    price        TEXT,
    customer_id  TEXT,
    country      TEXT,
    _row_num     INTEGER NOT NULL,
    _source_file TEXT NOT NULL,
    _load_date   DATE NOT NULL,
    _loaded_at   TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_raw_online_retail_source_file
    ON raw.online_retail_transactions (_source_file);

CREATE INDEX IF NOT EXISTS idx_raw_online_retail_loaded_at
    ON raw.online_retail_transactions (_loaded_at);
"""

COPY_COLUMNS = (
    "invoice",
    "stock_code",
    "description",
    "quantity",
    "invoice_date",
    "price",
    "customer_id",
    "country",
    "_row_num",
    "_source_file",
    "_load_date",
    "_loaded_at",
)


def prepare_copy_buffer(
    raw_csv_bytes: bytes,
    source_file: str,
    load_date: str,
    loaded_at: dt.datetime,
) -> tuple[io.StringIO, int]:
    """Attach lineage metadata columns and 1-based row numbers to raw CSV for Postgres COPY."""
    text_stream = io.StringIO(raw_csv_bytes.decode("utf-8"))
    reader = csv.DictReader(text_stream)

    out_buf = io.StringIO()
    writer = csv.writer(out_buf, lineterminator="\n")
    writer.writerow(COPY_COLUMNS)

    loaded_at_iso = loaded_at.astimezone(dt.timezone.utc).isoformat()
    row_count = 0

    for row_num, row in enumerate(reader, start=1):
        writer.writerow(
            [
                row.get("Invoice", ""),
                row.get("StockCode", ""),
                row.get("Description", ""),
                row.get("Quantity", ""),
                row.get("InvoiceDate", ""),
                row.get("Price", ""),
                row.get("Customer ID", ""),
                row.get("Country", ""),
                row_num,
                source_file,
                load_date,
                loaded_at_iso,
            ]
        )
        row_count += 1

    out_buf.seek(0)
    return out_buf, row_count


def list_csv_keys(s3_client: Any, bucket: str, load_date: str) -> list[str]:
    """List all CSV object keys under raw/online_retail/<load_date>/."""
    canonical_date = validate_load_date(load_date)
    prefix = f"raw/{SOURCE_NAME}/{canonical_date}/"

    keys: list[str] = []
    continuation_token: str | None = None
    while True:
        kwargs: dict[str, Any] = {"Bucket": bucket, "Prefix": prefix}
        if continuation_token:
            kwargs["ContinuationToken"] = continuation_token
        resp = s3_client.list_objects_v2(**kwargs)
        for obj in resp.get("Contents", []):
            key = obj["Key"]
            if key.lower().endswith(".csv"):
                keys.append(key)
        if not resp.get("IsTruncated"):
            break
        continuation_token = resp.get("NextContinuationToken")

    return sorted(keys)


def load_single_file(
    conn: Any,
    source_file: str,
    load_date: str,
    raw_csv_bytes: bytes,
) -> dict[str, Any]:
    """Load one CSV payload into raw.online_retail_transactions atomically and idempotently."""
    file_sha256 = compute_sha256(raw_csv_bytes)
    loaded_at = dt.datetime.now(dt.timezone.utc)

    with conn.cursor() as cur:
        cur.execute(
            "SELECT file_sha256, row_count FROM raw.load_audit WHERE source_file = %s",
            (source_file,),
        )
        existing = cur.fetchone()

        if existing and existing[0] == file_sha256:
            logger.info(
                "File %s already loaded with matching sha256 (%s, %d rows); skipping.",
                source_file,
                file_sha256[:12],
                existing[1],
            )
            return {
                "source_file": source_file,
                "status": "skipped",
                "rows_loaded": 0,
                "sha256": file_sha256,
            }

        if existing:
            logger.info(
                "File %s changed checksum (%s -> %s); replacing prior rows atomically.",
                source_file,
                existing[0][:12],
                file_sha256[:12],
            )
            cur.execute(
                "DELETE FROM raw.online_retail_transactions WHERE _source_file = %s",
                (source_file,),
            )

        copy_buf, row_count = prepare_copy_buffer(
            raw_csv_bytes=raw_csv_bytes,
            source_file=source_file,
            load_date=load_date,
            loaded_at=loaded_at,
        )

        cols_sql = ", ".join(COPY_COLUMNS)
        copy_sql = (
            f"COPY raw.online_retail_transactions ({cols_sql}) "
            "FROM STDIN WITH (FORMAT CSV, HEADER TRUE)"
        )
        cur.copy_expert(copy_sql, copy_buf)

        cur.execute(
            """
            INSERT INTO raw.load_audit (source_file, file_sha256, load_date, row_count, loaded_at)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (source_file) DO UPDATE
            SET file_sha256 = EXCLUDED.file_sha256,
                load_date   = EXCLUDED.load_date,
                row_count   = EXCLUDED.row_count,
                loaded_at   = EXCLUDED.loaded_at
            """,
            (source_file, file_sha256, load_date, row_count, loaded_at),
        )

    conn.commit()
    logger.info("Loaded %d rows from %s into raw.online_retail_transactions", row_count, source_file)
    return {
        "source_file": source_file,
        "status": "loaded",
        "rows_loaded": row_count,
        "sha256": file_sha256,
    }


def create_pg_connection(config: PipelineConfig) -> Any:
    """Open a psycopg2 connection to PostgreSQL."""
    import psycopg2

    return psycopg2.connect(
        host=config.pg_host,
        port=config.pg_port,
        user=config.pg_user,
        password=config.pg_password,
        dbname=config.pg_db,
    )


def run_load(
    config: PipelineConfig,
    load_date: str,
    s3_client: Any | None = None,
    pg_conn: Any | None = None,
) -> list[dict[str, Any]]:
    """Read all CSVs for load_date from MinIO and load them into PostgreSQL raw schema."""
    canonical_date = validate_load_date(load_date)
    client = s3_client or create_s3_client(config)
    keys = list_csv_keys(client, config.minio_bucket, canonical_date)

    if not keys:
        raise FileNotFoundError(
            f"No CSV files found in s3://{config.minio_bucket}/raw/{SOURCE_NAME}/{canonical_date}/. "
            "Run ingest first for this load_date."
        )

    conn = pg_conn or create_pg_connection(config)
    should_close = pg_conn is None

    results: list[dict[str, Any]] = []
    try:
        with conn.cursor() as cur:
            cur.execute(RAW_DDL)
        conn.commit()

        for key in keys:
            source_file = f"s3://{config.minio_bucket}/{key}"
            obj = client.get_object(Bucket=config.minio_bucket, Key=key)
            raw_csv_bytes = obj["Body"].read()
            res = load_single_file(
                conn=conn,
                source_file=source_file,
                load_date=canonical_date,
                raw_csv_bytes=raw_csv_bytes,
            )
            results.append(res)
    except Exception:
        conn.rollback()
        raise
    finally:
        if should_close:
            conn.close()

    return results


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Load raw CSV files from MinIO into PostgreSQL.")
    parser.add_argument("--load-date", required=True, help="Load date partition (YYYY-MM-DD).")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    config = PipelineConfig.from_env()
    configure_logging(config.log_level)
    run_load(config=config, load_date=args.load_date)


if __name__ == "__main__":
    main()
