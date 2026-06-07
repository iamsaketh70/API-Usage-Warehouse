"""
Silver Layer – Cleaned, Enriched, Deduplicated (PySpark + Delta Lake)

1. Request Events
   - ROW_NUMBER() dedup: keep one row per request_id
   - Broadcast join with models table for per-request USD cost
   - Add request_date, request_hour, is_successful columns

2. User Subscription SCD Type 2
   - Union initial tier (from signup) + all tier changes
   - LEAD() window function to compute effective_to date
   - is_current = TRUE for the latest active row per user
"""

from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql.functions import (
    col, lit, when, coalesce,
    round as spark_round,
    current_timestamp, to_date, hour,
    row_number, lead, monotonically_increasing_id, broadcast,
)
from pyspark.sql.types import DateType


class SilverTransform:
    """Transforms Bronze Delta tables into clean Silver Delta tables."""

    def __init__(self, spark: SparkSession, config: dict):
        self.spark = spark
        self.bronze_path = config["data_paths"]["bronze"].replace("\\", "/")
        self.silver_path = config["data_paths"]["silver"].replace("\\", "/")

    def _read(self, table: str) -> DataFrame:
        return self.spark.read.format("delta").load(f"{self.bronze_path}/{table}")

    def _write(self, df: DataFrame, name: str, partition_by: list = None):
        writer = (
            df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
        )
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.save(f"{self.silver_path}/{name}")

    # ── 1. Request Events ─────────────────────────────────────────────

    def transform_request_events(self) -> int:
        logs   = self._read("request_logs")
        models = self._read("models")

        # Step 1 – Deduplication using ROW_NUMBER window function
        # The generator injected ~2% duplicate request_ids to test this.
        dedup_window = Window.partitionBy("request_id").orderBy(col("_ingested_at").desc())
        logs_clean = (
            logs
            .withColumn("_rn", row_number().over(dedup_window))
            .filter(col("_rn") == 1)
            .drop("_rn", "_source_file")
        )
        before = logs.count()
        after  = logs_clean.count()

        # Step 2 – Broadcast join: models table is tiny (8 rows), broadcast it
        # to avoid a shuffle on the large request_logs table
        enriched = logs_clean.join(
            broadcast(
                models.select("model_name", "input_cost_per_1k_tokens", "output_cost_per_1k_tokens")
            ),
            on="model_name",
            how="left",
        )

        # Step 3 – Calculate per-request USD cost + add time dimensions
        result = (
            enriched
            .withColumn("request_date",    to_date("request_timestamp"))
            .withColumn("request_hour",    hour("request_timestamp").cast("integer"))
            .withColumn("is_successful",   col("status_code") == 200)
            .withColumn("input_cost_usd",  spark_round(
                col("input_tokens")  / 1000.0 * coalesce(col("input_cost_per_1k_tokens"),  lit(0.0)), 6))
            .withColumn("output_cost_usd", spark_round(
                col("output_tokens") / 1000.0 * coalesce(col("output_cost_per_1k_tokens"), lit(0.0)), 6))
            .withColumn("total_cost_usd",  spark_round(
                col("input_cost_usd") + col("output_cost_usd"), 6))
            .withColumn("_processed_at",   current_timestamp())
            .drop("input_cost_per_1k_tokens", "output_cost_per_1k_tokens", "_ingested_at")
        )

        # Partition by request_date for fast date-range queries
        self._write(result, "request_events", partition_by=["request_date"])

        print(f"  [SILVER] request_events        -> {after:>8,} rows  "
              f"(removed {before - after:,} duplicates from {before:,})")
        return after

    # ── 2. SCD Type 2 – Subscription History ─────────────────────────

    def build_user_subscription_scd2(self) -> int:
        """
        Slowly Changing Dimension Type 2.

        Row structure:
          user_id | subscription_tier | effective_from | effective_to | is_current
          --------------------------------------------------------------------------
          u-001   | free              | 2024-01-15     | 2024-06-02   | False
          u-001   | developer         | 2024-06-02     | NULL         | True
        """
        users   = self._read("users")
        changes = self._read("subscription_changes")

        # Initial record: user's tier at signup date
        initial = users.select(
            col("user_id"),
            col("email"),
            col("company_name"),
            col("country"),
            col("subscription_tier"),
            col("is_active"),
            col("signup_date").cast(DateType()).alias("effective_from"),
        )

        # Change records: each tier change becomes a new row
        change_recs = (
            changes
            .join(
                users.select("user_id", "email", "company_name", "country", "is_active"),
                on="user_id", how="inner",
            )
            .select(
                col("user_id"),
                col("email"),
                col("company_name"),
                col("country"),
                col("new_tier").alias("subscription_tier"),
                col("is_active"),
                col("change_date").cast(DateType()).alias("effective_from"),
            )
        )

        all_records = initial.unionByName(change_recs)

        # LEAD() fills effective_to = start of the NEXT tier period for this user
        scd_window = Window.partitionBy("user_id").orderBy("effective_from")
        scd2 = (
            all_records
            .withColumn("effective_to", lead("effective_from").over(scd_window))
            .withColumn("is_current",   col("effective_to").isNull())
            .withColumn("surrogate_key", monotonically_increasing_id())
            .select(
                "surrogate_key", "user_id", "email", "company_name", "country",
                "subscription_tier", "is_active", "effective_from", "effective_to", "is_current",
            )
        )

        self._write(scd2, "user_subscription_scd2")
        total   = scd2.count()
        current = scd2.filter(col("is_current")).count()
        print(f"  [SILVER] user_subscription_scd2 -> {total:>7,} rows  "
              f"({current:,} current, {total - current:,} historical)")
        return total

    def transform_all(self) -> dict:
        print("\n" + "=" * 58)
        print("  SILVER LAYER  –  Dedup + Enrich + SCD2 -> Delta Lake")
        print("=" * 58)
        return {
            "request_events":         self.transform_request_events(),
            "user_subscription_scd2": self.build_user_subscription_scd2(),
        }
