"""Verification and Markdown evidence generator for row counts and report previews."""

from __future__ import annotations

from typing import Any

from src.config import PipelineConfig
from src.load import create_pg_connection


def fetch_table_counts(config: PipelineConfig) -> dict[str, int]:
    """Return row counts across raw, mart, and reporting tables."""
    schema = config.dbt_schema
    tables = [
        ("raw.online_retail_transactions", "raw.online_retail_transactions"),
        (f"{schema}.fct_sales", f"{schema}.fct_sales"),
        (f"{schema}.dim_customer", f"{schema}.dim_customer"),
        (f"{schema}.dim_product", f"{schema}.dim_product"),
        (f"{schema}.dim_date", f"{schema}.dim_date"),
        (f"{schema}.rpt_monthly_revenue_by_country", f"{schema}.rpt_monthly_revenue_by_country"),
        (f"{schema}.rpt_top_products_by_month", f"{schema}.rpt_top_products_by_month"),
        (f"{schema}.rpt_customer_retention", f"{schema}.rpt_customer_retention"),
    ]
    counts: dict[str, int] = {}
    conn = create_pg_connection(config)
    try:
        with conn.cursor() as cur:
            for label, fq_name in tables:
                cur.execute(f"SELECT COUNT(*) FROM {fq_name}")
                counts[label] = int(cur.fetchone()[0])
    finally:
        conn.close()
    return counts


def _format_markdown_table(headers: list[str], rows: list[tuple[Any, ...]]) -> str:
    header_line = "| " + " | ".join(headers) + " |"
    sep_line = "| " + " | ".join("---" for _ in headers) + " |"
    body_lines = [
        "| " + " | ".join("" if val is None else str(val) for val in row) + " |"
        for row in rows
    ]
    return "\n".join([header_line, sep_line, *body_lines])


def fetch_report_samples(config: PipelineConfig) -> str:
    """Query top sample rows from each reporting model and format as Markdown."""
    schema = config.dbt_schema
    queries = [
        (
            "rpt_monthly_revenue_by_country (Top 10 by net revenue)",
            f"""
            SELECT year_month, country, order_count, active_customers,
                   units_sold, gross_revenue, cancellation_revenue, net_revenue
            FROM {schema}.rpt_monthly_revenue_by_country
            ORDER BY net_revenue DESC
            LIMIT 10
            """,
        ),
        (
            "rpt_top_products_by_month (Most recent month, top 10)",
            f"""
            SELECT year_month, revenue_rank, stock_code, product_description,
                   units_sold, order_count, net_revenue, pct_of_month_revenue
            FROM {schema}.rpt_top_products_by_month
            WHERE year_month = (SELECT MAX(year_month) FROM {schema}.rpt_top_products_by_month)
            ORDER BY revenue_rank ASC
            LIMIT 10
            """,
        ),
        (
            "rpt_customer_retention (First 3 cohorts, months 0–3)",
            f"""
            SELECT cohort_month, months_since_first_order, cohort_size,
                   retained_customers, retention_rate_pct, cohort_net_revenue
            FROM {schema}.rpt_customer_retention
            WHERE cohort_month IN (
                SELECT DISTINCT cohort_month
                FROM {schema}.rpt_customer_retention
                ORDER BY cohort_month ASC
                LIMIT 3
            )
              AND months_since_first_order <= 3
            ORDER BY cohort_month ASC, months_since_first_order ASC
            """,
        ),
    ]

    sections: list[str] = []
    conn = create_pg_connection(config)
    try:
        with conn.cursor() as cur:
            for title, sql in queries:
                cur.execute(sql)
                headers = [desc[0] for desc in cur.description]
                rows = cur.fetchall()
                sections.append(f"### {title}\n\n{_format_markdown_table(headers, rows)}")
    finally:
        conn.close()

    return "\n\n".join(sections)
