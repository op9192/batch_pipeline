"""Unit tests for Step 2 PostgreSQL COPY formatting and file-level idempotency."""

from __future__ import annotations

import csv
import datetime as dt
import io
import unittest
from typing import Any

from src.load import COPY_COLUMNS, load_single_file, prepare_copy_buffer

SAMPLE_CSV = (
    "Invoice,StockCode,Description,Quantity,InvoiceDate,Price,Customer ID,Country\n"
    "489434,85048,GLASS BALL LIGHTS,12,2009-12-01 07:45:00,6.95,13085.0,United Kingdom\n"
    "C489518,85048,GLASS BALL LIGHTS,-1,2009-12-01 11:35:00,7.95,15461.0,United Kingdom\n"
).encode("utf-8")

SAMPLE_CSV_UPDATED = (
    "Invoice,StockCode,Description,Quantity,InvoiceDate,Price,Customer ID,Country\n"
    "489434,85048,GLASS BALL LIGHTS,10,2009-12-01 07:45:00,6.95,13085.0,United Kingdom\n"
).encode("utf-8")


class FakeCursor:
    """In-memory stand-in for psycopg2 cursor to verify atomic idempotency logic."""

    def __init__(self, state: dict[str, Any]) -> None:
        self.state = state
        self._fetchone_result: Any = None

    def __enter__(self) -> FakeCursor:
        return self

    def __exit__(self, *_exc: Any) -> None:
        return None

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        normalized = " ".join(sql.split()).upper()
        if normalized.startswith("SELECT FILE_SHA256, ROW_COUNT FROM RAW.LOAD_AUDIT"):
            source_file = params[0]
            self._fetchone_result = self.state["audit"].get(source_file)
        elif normalized.startswith("DELETE FROM RAW.ONLINE_RETAIL_TRANSACTIONS"):
            source_file = params[0]
            self.state["rows"] = [r for r in self.state["rows"] if r["_source_file"] != source_file]
            self.state["delete_calls"] += 1
        elif normalized.startswith("INSERT INTO RAW.LOAD_AUDIT"):
            source_file, sha256, _load_date, row_count, _loaded_at = params
            self.state["audit"][source_file] = (sha256, row_count)

    def fetchone(self) -> Any:
        return self._fetchone_result

    def copy_expert(self, _sql: str, buf: io.StringIO) -> None:
        reader = csv.DictReader(buf)
        for row in reader:
            self.state["rows"].append(row)


class FakeConnection:
    def __init__(self) -> None:
        self.state: dict[str, Any] = {"audit": {}, "rows": [], "delete_calls": 0}
        self.commits = 0

    def cursor(self) -> FakeCursor:
        return FakeCursor(self.state)

    def commit(self) -> None:
        self.commits += 1


class TestLoadHelpers(unittest.TestCase):
    def test_prepare_copy_buffer_attaches_lineage_and_row_numbers(self) -> None:
        ts = dt.datetime(2026, 11, 6, 9, 0, 0, tzinfo=dt.timezone.utc)
        buf, count = prepare_copy_buffer(
            raw_csv_bytes=SAMPLE_CSV,
            source_file="s3://retail-data-lake/raw/online_retail/2026-11-06/file.csv",
            load_date="2026-11-06",
            loaded_at=ts,
        )
        self.assertEqual(count, 2)
        rows = list(csv.DictReader(buf))
        self.assertEqual(tuple(rows[0].keys()), COPY_COLUMNS)
        self.assertEqual(rows[0]["_row_num"], "1")
        self.assertEqual(rows[1]["_row_num"], "2")
        self.assertEqual(rows[0]["_load_date"], "2026-11-06")
        self.assertEqual(rows[0]["_loaded_at"], "2026-11-06T09:00:00+00:00")

    def test_load_single_file_is_idempotent_and_replaces_on_restatement(self) -> None:
        conn = FakeConnection()
        source = "s3://retail-data-lake/raw/online_retail/2026-11-06/batch1.csv"

        # First load inserts 2 rows
        first = load_single_file(conn, source, "2026-11-06", SAMPLE_CSV)
        self.assertEqual(first["status"], "loaded")
        self.assertEqual(first["rows_loaded"], 2)
        self.assertEqual(len(conn.state["rows"]), 2)

        # Second identical load skips without duplicating
        second = load_single_file(conn, source, "2026-11-06", SAMPLE_CSV)
        self.assertEqual(second["status"], "skipped")
        self.assertEqual(second["rows_loaded"], 0)
        self.assertEqual(len(conn.state["rows"]), 2)

        # Restated file with same key & new checksum replaces prior rows cleanly
        third = load_single_file(conn, source, "2026-11-06", SAMPLE_CSV_UPDATED)
        self.assertEqual(third["status"], "loaded")
        self.assertEqual(third["rows_loaded"], 1)
        self.assertEqual(conn.state["delete_calls"], 1)
        self.assertEqual(len(conn.state["rows"]), 1)
        self.assertEqual(conn.state["rows"][0]["quantity"], "10")


if __name__ == "__main__":
    unittest.main()
