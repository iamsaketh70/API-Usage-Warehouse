"""
Interactive query tool for the AI Inference Billing Data Warehouse.

Usage:
    python query.py                             # Show all available tables
    python query.py --table gold_daily_billing  # Preview a table
    python query.py --sql "SELECT ..."          # Run any SQL query
    python query.py --report revenue            # Run a named report
"""

import argparse
import sys
import os

sys.path.insert(0, os.path.dirname(__file__))

from src.utils.spark_session import get_config
from src.utils.db_session import get_connection

REPORTS = {
    "revenue": """
        SELECT model_name, provider,
               SUM(total_revenue_usd)  AS total_revenue_usd,
               SUM(total_requests)     AS total_requests,
               ROUND(AVG(avg_latency_ms),1) AS avg_latency_ms,
               ROUND(AVG(error_rate)*100, 2) AS error_rate_pct
        FROM gold_model_usage_report
        GROUP BY model_name, provider
        ORDER BY total_revenue_usd DESC
    """,
    "top_users": """
        SELECT email, company_name, subscription_tier,
               COUNT(DISTINCT invoice_month)       AS active_months,
               SUM(total_requests)                 AS lifetime_requests,
               ROUND(SUM(total_cost_usd), 2)      AS lifetime_spend_usd,
               ROUND(SUM(overage_usd), 2)         AS total_overage_usd
        FROM gold_monthly_invoice
        GROUP BY email, company_name, subscription_tier
        ORDER BY lifetime_spend_usd DESC
        LIMIT 15
    """,
    "tiers": """
        SELECT subscription_tier,
               COUNT(*) AS current_users,
               ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 1) AS pct
        FROM silver_user_subscription_scd2
        WHERE is_current
        GROUP BY subscription_tier
        ORDER BY current_users DESC
    """,
    "kpis": """
        SELECT kpi_date, daily_active_users, total_requests,
               total_revenue_usd, avg_latency_ms, error_rate_pct,
               revenue_7d_avg, dau_7d_avg
        FROM gold_platform_kpis
        ORDER BY kpi_date DESC
        LIMIT 30
    """,
    "migrations": """
        SELECT prev.subscription_tier AS from_tier,
               curr.subscription_tier AS to_tier,
               COUNT(*)               AS migrations
        FROM silver_user_subscription_scd2 curr
        JOIN silver_user_subscription_scd2 prev
            ON curr.user_id = prev.user_id
           AND prev.effective_to = curr.effective_from
        GROUP BY 1, 2
        ORDER BY migrations DESC
    """,
}


def main():
    parser = argparse.ArgumentParser(description="Query the AI Billing Data Warehouse")
    parser.add_argument("--table", help="Preview a specific table (first 20 rows)")
    parser.add_argument("--sql", help="Run a raw SQL query")
    parser.add_argument(
        "--report",
        choices=list(REPORTS.keys()),
        help=f"Run a named report: {', '.join(REPORTS)}",
    )
    parser.add_argument("--limit", type=int, default=20, help="Row limit (default 20)")
    args = parser.parse_args()

    config = get_config()
    con = get_connection(config, read_only=True)

    if args.sql:
        sql = args.sql
        title = "Custom Query"
    elif args.report:
        sql = REPORTS[args.report]
        title = f"Report: {args.report}"
    elif args.table:
        sql = f"SELECT * FROM {args.table} LIMIT {args.limit}"
        title = f"Table: {args.table}"
    else:
        # Show all available tables
        print("\nAvailable tables in the warehouse:\n")
        tables = con.execute("""
            SELECT table_name, estimated_size AS approx_rows
            FROM duckdb_tables()
            ORDER BY table_name
        """).fetchall()
        for t, rows in tables:
            layer = t.split("_")[0].upper()
            print(f"  [{layer:<6}]  {t:<40}  ~{rows:>10,} rows")
        print("\nUsage examples:")
        print("  python query.py --table gold_daily_billing")
        print("  python query.py --report revenue")
        print("  python query.py --report top_users")
        print("  python query.py --report tiers")
        print("  python query.py --report kpis")
        print("  python query.py --report migrations")
        print('  python query.py --sql "SELECT COUNT(*) FROM silver_request_events"')
        con.close()
        return

    print(f"\n{'─' * 60}")
    print(f"  {title}")
    print(f"{'─' * 60}")
    result = con.execute(sql).df()
    print(result.to_string(index=False))
    print(f"\n  {len(result)} rows returned")
    con.close()


if __name__ == "__main__":
    main()
