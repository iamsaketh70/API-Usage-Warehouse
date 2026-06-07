"""
Gold Layer – Aggregated Business Metrics (PySpark SQL + Delta Lake)

Uses Spark SQL (createOrReplaceTempView + spark.sql()) for all
aggregations — more memory-efficient than chained DataFrame API calls
and produces cleaner, readable query plans.

1. daily_billing        – per-user, per-model daily cost summary
2. monthly_invoice      – monthly bill with overage vs tier limit
3. model_usage_report   – model revenue, popularity, error rate by day
4. platform_kpis        – platform-wide daily health metrics
"""

from pyspark.sql import SparkSession, DataFrame


class GoldAggregate:

    def __init__(self, spark: SparkSession, config: dict):
        self.spark = spark
        self.silver_path = config["data_paths"]["silver"].replace("\\", "/")
        self.bronze_path = config["data_paths"]["bronze"].replace("\\", "/")
        self.gold_path   = config["data_paths"]["gold"].replace("\\", "/")
        self.tier_limits = {
            t["tier"]: t["monthly_limit_usd"]
            for t in config["subscription_tiers"]
        }

    def _register_views(self):
        """Register Silver + Bronze tables as SQL temp views."""
        self.spark.read.format("delta").load(
            f"{self.silver_path}/request_events"
        ).createOrReplaceTempView("silver_events")

        self.spark.read.format("delta").load(
            f"{self.silver_path}/user_subscription_scd2"
        ).createOrReplaceTempView("silver_scd2")

        self.spark.read.format("delta").load(
            f"{self.bronze_path}/models"
        ).createOrReplaceTempView("bronze_models")

        self.spark.read.format("delta").load(
            f"{self.bronze_path}/users"
        ).createOrReplaceTempView("bronze_users")

        # Inline tier limits as a VALUES table
        tier_rows = ", ".join(
            f"('{tier}', {limit})"
            for tier, limit in self.tier_limits.items()
        )
        self.spark.sql(f"""
            CREATE OR REPLACE TEMP VIEW tier_limits AS
            SELECT col1 AS tier, col2 AS monthly_limit_usd
            FROM VALUES {tier_rows}
        """)

    def _write(self, df: DataFrame, name: str, partition_by: list = None):
        writer = (
            df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
        )
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.save(f"{self.gold_path}/{name}")

    # ── 1. Daily Billing ──────────────────────────────────────────────

    def build_daily_billing(self) -> int:
        df = self.spark.sql("""
            SELECT
                e.request_date                              AS billing_date,
                e.user_id,
                COALESCE(s.subscription_tier, 'unknown')   AS subscription_tier,
                e.model_name,
                COUNT(*)                                    AS total_requests,
                SUM(CASE WHEN e.is_successful THEN 1 ELSE 0 END) AS successful_requests,
                SUM(CASE WHEN NOT e.is_successful THEN 1 ELSE 0 END) AS failed_requests,
                SUM(e.input_tokens)                         AS total_input_tokens,
                SUM(e.output_tokens)                        AS total_output_tokens,
                SUM(e.total_tokens)                         AS total_tokens,
                ROUND(SUM(e.total_cost_usd), 4)            AS total_cost_usd,
                ROUND(AVG(e.latency_ms), 2)                AS avg_latency_ms,
                PERCENTILE(e.latency_ms, 0.99)             AS p99_latency_ms
            FROM silver_events e
            LEFT JOIN (
                SELECT user_id, subscription_tier
                FROM silver_scd2
                WHERE is_current = TRUE
            ) s ON e.user_id = s.user_id
            GROUP BY e.request_date, e.user_id,
                     COALESCE(s.subscription_tier, 'unknown'), e.model_name
        """)
        self._write(df, "daily_billing", partition_by=["billing_date"])
        n = df.count()
        print(f"  [GOLD]   daily_billing          -> {n:>8,} rows")
        return n

    # ── 2. Monthly Invoice ────────────────────────────────────────────

    def build_monthly_invoice(self) -> int:
        df = self.spark.sql("""
            WITH monthly AS (
                SELECT
                    DATE_FORMAT(e.request_date, 'yyyy-MM') AS invoice_month,
                    e.user_id,
                    COUNT(*)                               AS total_requests,
                    SUM(e.total_tokens)                    AS total_tokens,
                    ROUND(SUM(e.total_cost_usd), 4)       AS total_cost_usd
                FROM silver_events e
                GROUP BY DATE_FORMAT(e.request_date, 'yyyy-MM'), e.user_id
            )
            SELECT
                m.invoice_month,
                m.user_id,
                u.email,
                u.company_name,
                s.subscription_tier,
                m.total_requests,
                m.total_tokens,
                m.total_cost_usd,
                COALESCE(tl.monthly_limit_usd, 0)          AS monthly_limit_usd,
                ROUND(
                    GREATEST(m.total_cost_usd - COALESCE(tl.monthly_limit_usd, 0), 0.0),
                4)                                          AS overage_usd
            FROM monthly m
            LEFT JOIN bronze_users u ON m.user_id = u.user_id
            LEFT JOIN (
                SELECT user_id, subscription_tier
                FROM silver_scd2 WHERE is_current = TRUE
            ) s ON m.user_id = s.user_id
            LEFT JOIN tier_limits tl ON s.subscription_tier = tl.tier
        """)
        self._write(df, "monthly_invoice")
        n = df.count()
        print(f"  [GOLD]   monthly_invoice        -> {n:>8,} rows")
        return n

    # ── 3. Model Usage Report ─────────────────────────────────────────

    def build_model_usage_report(self) -> int:
        df = self.spark.sql("""
            SELECT
                e.request_date                              AS report_date,
                e.model_name,
                m.provider,
                COUNT(DISTINCT e.user_id)                  AS unique_users,
                COUNT(*)                                    AS total_requests,
                SUM(e.total_tokens)                        AS total_tokens,
                ROUND(SUM(e.total_cost_usd), 4)           AS total_revenue_usd,
                ROUND(AVG(e.latency_ms), 2)               AS avg_latency_ms,
                ROUND(
                    SUM(CASE WHEN NOT e.is_successful THEN 1 ELSE 0 END)
                    * 1.0 / COUNT(*),
                4)                                         AS error_rate
            FROM silver_events e
            LEFT JOIN bronze_models m ON e.model_name = m.model_name
            GROUP BY e.request_date, e.model_name, m.provider
        """)
        self._write(df, "model_usage_report", partition_by=["report_date"])
        n = df.count()
        print(f"  [GOLD]   model_usage_report     -> {n:>8,} rows")
        return n

    # ── 4. Platform KPIs ──────────────────────────────────────────────

    def build_platform_kpis(self) -> int:
        df = self.spark.sql("""
            SELECT
                request_date                               AS kpi_date,
                COUNT(DISTINCT user_id)                    AS daily_active_users,
                COUNT(*)                                   AS total_requests,
                SUM(total_tokens)                          AS total_tokens_processed,
                ROUND(SUM(total_cost_usd), 2)             AS total_revenue_usd,
                ROUND(AVG(latency_ms), 2)                 AS avg_latency_ms,
                ROUND(
                    SUM(CASE WHEN NOT is_successful THEN 1 ELSE 0 END)
                    * 100.0 / COUNT(*), 2
                )                                          AS error_rate_pct,
                COUNT(DISTINCT model_name)                 AS models_used
            FROM silver_events
            GROUP BY request_date
            ORDER BY kpi_date
        """)
        self._write(df, "platform_kpis")
        n = df.count()
        print(f"  [GOLD]   platform_kpis          -> {n:>8,} rows")
        return n

    def aggregate_all(self) -> dict:
        print("\n" + "=" * 58)
        print("  GOLD LAYER  –  Aggregated Metrics -> Delta Lake")
        print("=" * 58)
        self._register_views()
        return {
            "daily_billing":      self.build_daily_billing(),
            "monthly_invoice":    self.build_monthly_invoice(),
            "model_usage_report": self.build_model_usage_report(),
            "platform_kpis":      self.build_platform_kpis(),
        }
