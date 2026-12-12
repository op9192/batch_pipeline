"""Single entry point to run the full local retail batch pipeline end to end."""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

from src.config import PipelineConfig
from src.ingest import BATCH_TO_SHEETS, run_ingest
from src.load import run_load
from src.logging_utils import configure_logging
from src.verify import fetch_report_samples, fetch_table_counts

REPO_ROOT = Path(__file__).resolve().parent
DBT_DIR = REPO_ROOT / "dbt_project"


def ensure_env_file() -> Path:
    """Create .env from .env.example on a fresh checkout if .env does not exist."""
    env_path = REPO_ROOT / ".env"
    example_path = REPO_ROOT / ".env.example"
    if not env_path.exists() and example_path.exists():
        shutil.copy(example_path, env_path)
    return env_path


def start_infrastructure(env_path: Path) -> None:
    """Ensure MinIO and PostgreSQL containers are up and healthy."""
    cmd = ["docker", "compose", "--env-file", str(env_path), "up", "-d", "--wait"]
    subprocess.run(cmd, cwd=REPO_ROOT, check=True)


def run_dbt(command: list[str], config: PipelineConfig, full_refresh: bool = False) -> None:
    """Execute a dbt CLI command with environment variables populated."""
    env = os.environ.copy()
    env.update(
        {
            "POSTGRES_HOST": config.pg_host,
            "POSTGRES_PORT": str(config.pg_port),
            "POSTGRES_USER": config.pg_user,
            "POSTGRES_PASSWORD": config.pg_password,
            "POSTGRES_DB": config.pg_db,
            "DBT_SCHEMA": config.dbt_schema,
        }
    )
    full_cmd = ["dbt", *command, "--profiles-dir", str(DBT_DIR), "--project-dir", str(DBT_DIR)]
    if full_refresh and command[0] == "run":
        full_cmd.append("--full-refresh")
    subprocess.run(full_cmd, cwd=DBT_DIR, env=env, check=True)


def execute_single_run(
    config: PipelineConfig,
    load_date: str,
    batch: str,
    force_download: bool = False,
    full_refresh: bool = False,
) -> dict[str, int]:
    """Execute ingest -> load -> dbt run -> dbt test for one load_date + batch."""
    logger = configure_logging(config.log_level)
    t0 = time.monotonic()

    logger.info("=== STEP 1: Ingest to MinIO (load_date=%s, batch=%s) ===", load_date, batch)
    run_ingest(config=config, load_date=load_date, batch=batch, force_download=force_download)

    logger.info("=== STEP 2: Load MinIO -> PostgreSQL raw (load_date=%s) ===", load_date)
    run_load(config=config, load_date=load_date)

    logger.info("=== STEP 3 & 4: Run dbt models (staging -> marts -> reporting) ===")
    run_dbt(["run"], config=config, full_refresh=full_refresh)

    logger.info("=== STEP 5: Run dbt data quality tests ===")
    run_dbt(["test"], config=config)

    counts = fetch_table_counts(config)
    elapsed = time.monotonic() - t0
    logger.info("Pipeline completed in %.1fs | counts=%s", elapsed, counts)
    return counts


def run_incremental_demo(config: PipelineConfig) -> None:
    """Run two load dates + repeat idempotency checks and print Markdown evidence."""
    runs = [
        ("Run 1 (Batch 1: 2009-2010)", "2026-11-06", "1"),
        ("Run 2 (Repeat Batch 1 - idempotency)", "2026-11-06", "1"),
        ("Run 3 (Batch 2: 2010-2011 - incremental)", "2026-11-07", "2"),
        ("Run 4 (Repeat Batch 2 - idempotency)", "2026-11-07", "2"),
    ]
    history: list[tuple[str, str, str, dict[str, int]]] = []
    for label, load_date, batch in runs:
        counts = execute_single_run(config=config, load_date=load_date, batch=batch)
        history.append((label, load_date, batch, counts))

    schema = config.dbt_schema
    print("\n## Incremental & Idempotency Evidence\n")
    print(
        "| Run | Load Date | Batch | `raw.online_retail_transactions` | "
        f"`{schema}.fct_sales` | `{schema}.dim_customer` | `{schema}.dim_product` |"
    )
    print("| --- | --- | --- | ---: | ---: | ---: | ---: |")
    for label, load_date, batch, counts in history:
        print(
            f"| {label} | {load_date} | {batch} | "
            f"{counts['raw.online_retail_transactions']:,} | "
            f"{counts[f'{schema}.fct_sales']:,} | "
            f"{counts[f'{schema}.dim_customer']:,} | "
            f"{counts[f'{schema}.dim_product']:,} |"
        )

    print("\n## Sample Report Outputs\n")
    print(fetch_report_samples(config))


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the end-to-end local retail batch pipeline."
    )
    parser.add_argument(
        "--load-date",
        default="2026-11-06",
        help="Load date partition (YYYY-MM-DD). Ignored when --demo is set.",
    )
    parser.add_argument(
        "--batch",
        default="1",
        choices=list(BATCH_TO_SHEETS.keys()),
        help="Dataset slice: 1 (Year 2009-2010), 2 (Year 2010-2011), or all.",
    )
    parser.add_argument(
        "--demo",
        action="store_true",
        help="Run the 4-step incremental & idempotency demo and print report samples.",
    )
    parser.add_argument(
        "--skip-docker",
        action="store_true",
        help="Skip 'docker compose up -d --wait' (use if services are already running).",
    )
    parser.add_argument(
        "--force-download",
        action="store_true",
        help="Force re-download of the UCI zip archive.",
    )
    parser.add_argument(
        "--full-refresh",
        action="store_true",
        help="Pass --full-refresh to dbt run.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    env_path = ensure_env_file()
    if not args.skip_docker:
        start_infrastructure(env_path)

    config = PipelineConfig.from_env(env_path)
    if args.demo:
        run_incremental_demo(config)
    else:
        execute_single_run(
            config=config,
            load_date=args.load_date,
            batch=args.batch,
            force_download=args.force_download,
            full_refresh=args.full_refresh,
        )


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(130)
