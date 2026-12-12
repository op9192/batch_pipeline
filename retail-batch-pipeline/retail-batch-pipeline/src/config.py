"""Environment-driven configuration for the retail batch pipeline."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

try:
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover - allows running unit tests without python-dotenv
    def load_dotenv(*_args, **_kwargs) -> bool:
        return False


def _require_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise ValueError(
            f"Missing required environment variable '{name}'. "
            "Copy .env.example to .env and populate all required values."
        )
    return value


@dataclass(frozen=True)
class PipelineConfig:
    """Validated runtime settings loaded from environment variables."""

    minio_endpoint: str
    minio_access_key: str
    minio_secret_key: str
    minio_bucket: str

    pg_host: str
    pg_port: int
    pg_user: str
    pg_password: str
    pg_db: str

    dbt_schema: str
    dataset_url: str
    cache_dir: Path
    log_level: str

    @classmethod
    def from_env(cls, env_file: Path | None = None) -> PipelineConfig:
        """Load configuration from .env (if present) and process environment."""
        if env_file is not None and env_file.exists():
            load_dotenv(env_file)
        else:
            load_dotenv()

        return cls(
            minio_endpoint=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
            minio_access_key=_require_env("MINIO_ROOT_USER"),
            minio_secret_key=_require_env("MINIO_ROOT_PASSWORD"),
            minio_bucket=os.getenv("MINIO_BUCKET", "retail-data-lake"),
            pg_host=os.getenv("POSTGRES_HOST", "localhost"),
            pg_port=int(os.getenv("POSTGRES_PORT", "5432")),
            pg_user=_require_env("POSTGRES_USER"),
            pg_password=_require_env("POSTGRES_PASSWORD"),
            pg_db=_require_env("POSTGRES_DB"),
            dbt_schema=os.getenv("DBT_SCHEMA", "analytics"),
            dataset_url=os.getenv(
                "DATASET_URL",
                "https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip",
            ),
            cache_dir=Path(os.getenv("CACHE_DIR", ".cache")),
            log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
        )
