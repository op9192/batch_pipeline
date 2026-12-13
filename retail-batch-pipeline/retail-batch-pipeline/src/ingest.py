"""Step 1: Download UCI Online Retail II and upload raw CSV batches to MinIO."""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import io
import json
import logging
import zipfile
from pathlib import Path
from typing import Any

import truststore

truststore.inject_into_ssl()

import pandas as pd
import requests

from src.config import PipelineConfig
from src.logging_utils import configure_logging

logger = logging.getLogger("retail_pipeline.ingest")

SOURCE_NAME = "online_retail"
EXPECTED_COLUMNS = [
    "Invoice",
    "StockCode",
    "Description",
    "Quantity",
    "InvoiceDate",
    "Price",
    "Customer ID",
    "Country",
]

# Maps logical batch selectors to Excel worksheet names and deterministic file slugs
BATCH_TO_SHEETS: dict[str, list[tuple[str, str]]] = {
    "1": [("Year 2009-2010", "online_retail_2009_2010.csv")],
    "2": [("Year 2010-2011", "online_retail_2010_2011.csv")],
    "all": [
        ("Year 2009-2010", "online_retail_2009_2010.csv"),
        ("Year 2010-2011", "online_retail_2010_2011.csv"),
    ],
}


def validate_load_date(load_date: str) -> str:
    """Validate YYYY-MM-DD load date string and return canonical ISO date."""
    try:
        parsed = dt.date.fromisoformat(load_date)
    except ValueError as exc:
        raise ValueError(
            f"Invalid --load-date '{load_date}'. Expected YYYY-MM-DD."
        ) from exc
    return parsed.isoformat()


def build_object_key(load_date: str, filename: str, source: str = SOURCE_NAME) -> str:
    """Build deterministic S3 key partitioned by source and load_date."""
    canonical_date = validate_load_date(load_date)
    return f"raw/{source}/{canonical_date}/{filename}"


def compute_sha256(payload: bytes) -> str:
    """Return hex SHA-256 digest of a byte payload."""
    return hashlib.sha256(payload).hexdigest()


def validate_dataframe_columns(df: pd.DataFrame) -> None:
    """Verify required source columns exist before uploading to object storage."""
    missing = [col for col in EXPECTED_COLUMNS if col not in df.columns]
    if missing:
        raise ValueError(
            f"Source dataset is missing expected columns: {missing}. "
            f"Found columns: {list(df.columns)}"
        )


def dataframe_to_csv_bytes(df: pd.DataFrame) -> bytes:
    """Serialize DataFrame to UTF-8 CSV bytes preserving raw string values."""
    validate_dataframe_columns(df)
    ordered = df[EXPECTED_COLUMNS]
    buf = io.StringIO()
    ordered.to_csv(buf, index=False, lineterminator="\n")
    return buf.getvalue().encode("utf-8")


def download_dataset(
    dataset_url: str,
    cache_dir: Path,
    force_download: bool = False,
    timeout_seconds: int = 120,
) -> Path:
    """Download and extract online_retail_II.xlsx into cache_dir."""
    cache_dir.mkdir(parents=True, exist_ok=True)
    xlsx_path = cache_dir / "online_retail_II.xlsx"

    if xlsx_path.exists() and not force_download:
        logger.info("Using cached dataset at %s", xlsx_path)
        return xlsx_path

    logger.info("Downloading dataset from %s", dataset_url)
    response = requests.get(dataset_url, timeout=timeout_seconds, stream=True)
    response.raise_for_status()

    zip_bytes = io.BytesIO(response.content)
    with zipfile.ZipFile(zip_bytes) as archive:
        xlsx_members = [m for m in archive.namelist() if m.lower().endswith(".xlsx")]
        if not xlsx_members:
            raise RuntimeError(
                f"No .xlsx file found inside archive downloaded from {dataset_url}"
            )
        member = xlsx_members[0]
        logger.info("Extracting %s -> %s", member, xlsx_path)
        with archive.open(member) as src_fh, xlsx_path.open("wb") as dst_fh:
            dst_fh.write(src_fh.read())

    return xlsx_path


def create_s3_client(config: PipelineConfig) -> Any:
    """Instantiate a boto3 S3 client targeting local MinIO."""
    import boto3
    from botocore.client import Config as BotoConfig

    return boto3.client(
        "s3",
        endpoint_url=config.minio_endpoint,
        aws_access_key_id=config.minio_access_key,
        aws_secret_access_key=config.minio_secret_key,
        config=BotoConfig(signature_version="s3v4"),
        region_name="us-east-1",
    )


def ensure_bucket_exists(s3_client: Any, bucket: str) -> None:
    """Create the target S3 bucket if it does not already exist."""
    from botocore.exceptions import ClientError

    try:
        s3_client.head_bucket(Bucket=bucket)
    except ClientError as exc:
        error_code = str(exc.response.get("Error", {}).get("Code", ""))
        if error_code in {"404", "NoSuchBucket", "NotFound"}:
            logger.info("Creating bucket '%s'", bucket)
            s3_client.create_bucket(Bucket=bucket)
        else:
            raise


def upload_bytes_idempotent(
    s3_client: Any,
    bucket: str,
    key: str,
    payload: bytes,
    content_type: str = "text/csv",
) -> dict[str, Any]:
    """Upload payload to S3 key unless an identical SHA-256 object already exists."""
    from botocore.exceptions import ClientError

    sha256 = compute_sha256(payload)
    try:
        head = s3_client.head_object(Bucket=bucket, Key=key)
        existing_sha = head.get("Metadata", {}).get("sha256")
        if existing_sha == sha256:
            logger.info(
                "Object s3://%s/%s already exists with matching sha256 (%s); skipping upload.",
                bucket,
                key,
                sha256[:12],
            )
            return {"key": key, "sha256": sha256, "status": "skipped", "bytes": len(payload)}
        logger.info(
            "Object s3://%s/%s exists with different checksum; replacing deterministically.",
            bucket,
            key,
        )
    except ClientError as exc:
        error_code = str(exc.response.get("Error", {}).get("Code", ""))
        if error_code not in {"404", "NoSuchKey", "NotFound"}:
            raise

    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=payload,
        ContentType=content_type,
        Metadata={"sha256": sha256},
    )
    logger.info("Uploaded s3://%s/%s (%d bytes, sha256=%s)", bucket, key, len(payload), sha256[:12])
    return {"key": key, "sha256": sha256, "status": "uploaded", "bytes": len(payload)}


def run_ingest(
    config: PipelineConfig,
    load_date: str,
    batch: str = "1",
    force_download: bool = False,
    s3_client: Any | None = None,
) -> list[dict[str, Any]]:
    """Download the dataset, extract selected batch sheet(s), and upload CSVs to MinIO."""
    canonical_date = validate_load_date(load_date)
    if batch not in BATCH_TO_SHEETS:
        raise ValueError(f"Unsupported batch '{batch}'. Choose from: {list(BATCH_TO_SHEETS)}")

    xlsx_path = download_dataset(
        dataset_url=config.dataset_url,
        cache_dir=config.cache_dir,
        force_download=force_download,
    )

    client = s3_client or create_s3_client(config)
    ensure_bucket_exists(client, config.minio_bucket)

    results: list[dict[str, Any]] = []
    manifest_files: list[dict[str, Any]] = []

    for sheet_name, filename in BATCH_TO_SHEETS[batch]:
        logger.info("Reading worksheet '%s' from %s", sheet_name, xlsx_path)
        df = pd.read_excel(xlsx_path, sheet_name=sheet_name, dtype=str, engine="openpyxl")
        csv_bytes = dataframe_to_csv_bytes(df)
        key = build_object_key(canonical_date, filename)

        upload_result = upload_bytes_idempotent(
            s3_client=client,
            bucket=config.minio_bucket,
            key=key,
            payload=csv_bytes,
        )
        upload_result["sheet_name"] = sheet_name
        upload_result["row_count"] = len(df)
        results.append(upload_result)
        manifest_files.append(
            {
                "key": key,
                "sheet_name": sheet_name,
                "row_count": len(df),
                "sha256": upload_result["sha256"],
            }
        )

    manifest_key = build_object_key(canonical_date, "_manifest.json")
    manifest_payload = json.dumps(
        {
            "source": SOURCE_NAME,
            "load_date": canonical_date,
            "batch": batch,
            "dataset_url": config.dataset_url,
            "files": manifest_files,
        },
        indent=2,
    ).encode("utf-8")
    upload_bytes_idempotent(
        s3_client=client,
        bucket=config.minio_bucket,
        key=manifest_key,
        payload=manifest_payload,
        content_type="application/json",
    )

    return results


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest UCI Online Retail II batch into MinIO.")
    parser.add_argument("--load-date", required=True, help="Load date partition (YYYY-MM-DD).")
    parser.add_argument(
        "--batch",
        default="1",
        choices=list(BATCH_TO_SHEETS.keys()),
        help="Dataset slice to ingest: 1 (2009-2010), 2 (2010-2011), or all.",
    )
    parser.add_argument(
        "--force-download",
        action="store_true",
        help="Re-download the UCI zip even if cached locally.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    config = PipelineConfig.from_env()
    configure_logging(config.log_level)
    run_ingest(
        config=config,
        load_date=args.load_date,
        batch=args.batch,
        force_download=args.force_download,
    )


if __name__ == "__main__":
    main()
