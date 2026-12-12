"""Unit tests for Step 1 ingestion helpers and schema validation."""

from __future__ import annotations

import unittest

import pandas as pd

from src.ingest import (
    EXPECTED_COLUMNS,
    build_object_key,
    compute_sha256,
    dataframe_to_csv_bytes,
    validate_dataframe_columns,
    validate_load_date,
)


class TestIngestHelpers(unittest.TestCase):
    def test_validate_load_date_accepts_iso_date(self) -> None:
        self.assertEqual(validate_load_date("2026-11-06"), "2026-11-06")

    def test_validate_load_date_rejects_malformed_date(self) -> None:
        with self.assertRaises(ValueError):
            validate_load_date("06-11-2026")

    def test_build_object_key_partitions_by_source_and_date(self) -> None:
        key = build_object_key("2026-11-06", "online_retail_2009_2010.csv")
        self.assertEqual(key, "raw/online_retail/2026-11-06/online_retail_2009_2010.csv")

    def test_dataframe_to_csv_bytes_enforces_column_order_and_determinism(self) -> None:
        df = pd.DataFrame(
            [
                {
                    "Country": "United Kingdom",
                    "Invoice": "489434",
                    "StockCode": "85048",
                    "Description": "15CM CHRISTMAS GLASS BALL 20 LIGHTS",
                    "Quantity": "12",
                    "InvoiceDate": "2009-12-01 07:45:00",
                    "Price": "6.95",
                    "Customer ID": "13085.0",
                }
            ]
        )
        csv_a = dataframe_to_csv_bytes(df)
        csv_b = dataframe_to_csv_bytes(df)

        self.assertEqual(compute_sha256(csv_a), compute_sha256(csv_b))
        header = csv_a.decode("utf-8").splitlines()[0]
        self.assertEqual(header, ",".join(EXPECTED_COLUMNS))

    def test_validate_dataframe_columns_raises_on_missing_column(self) -> None:
        df = pd.DataFrame([{"Invoice": "489434", "StockCode": "85048"}])
        with self.assertRaises(ValueError) as ctx:
            validate_dataframe_columns(df)
        self.assertIn("missing expected columns", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
