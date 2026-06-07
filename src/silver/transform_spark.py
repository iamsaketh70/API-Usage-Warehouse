"""
Silver Layer – PySpark Version
==============================
Demonstrates how the Silver transformations are written in PySpark.

Key PySpark concepts demonstrated:
  - Window functions (ROW_NUMBER for dedup, LEAD for SCD2)
  - DataFrame joins (broadcast join for small dimension tables)
  - Column expressions: when(), coalesce(), round()
  - Reading and writing Delta Lake tables
  - SCD Type 2 construction using monotonically_increasing_id()

In production this runs on a Spark cluster (Databricks/EMR).
Locally we run the equivalent DuckDB version (src/silver/transform.py).
"""

from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    col, lit, when, coalesce, round as spark_round,
    current_timestamp, to_date, hour,
    row_number, lead, monotonically_increasing_id, broadcast,
)
from pyspark.sql.types import DateType


def get_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("AI_Billing_DW_Silver")
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .master("local[*]")
        .getOrCreate()
    )


# ── 1. Request Events ────────────────────────────────────────────────

def transform_request_events(spark: SparkSession,
                              bronze_path: str,
                              silver_path: str):
    """
    Step 1 – Deduplicate
    ---------------------
    ROW_NUMBER() over (PARTITION BY request_id ORDER BY _ingested_at DESC)
    keeps only the most recent copy of each request, removing duplicates.

    Step 2 – Cost Enrichment
    ------------------------
    Broadcast-join the small models table (8 rows) onto the large
    request logs table (500K+ rows) to calculate USD cost per request.

    Step 3 – Time Dimensions
    ------------------------
    Extract request_date and request_hour for partitioning and analysis.
    """
    logs   = spark.read.format("delta").load(f"{bronze_path}/request_logs")
    models = spark.read.format("delta").load(f"{bronze_path}/models")

    # ── Deduplication ────────────────────────────────────────────────
    dedup_window = Window.partitionBy("request_id").orderBy(col("_ingested_at").desc())
    logs_clean = (
        logs
        .withColumn("_rn", row_number().over(dedup_window))
        .filter(col("_rn") == 1)
        .drop("_rn")
    )

    before = logs.count()
    after  = logs_clean.count()
    print(f"[SPARK SILVER] Dedup: {before:,} → {after:,} (removed {before - after:,})")

    # ── Cost Calculation ─────────────────────────────────────────────
    enriched = logs_clean.join(
        broadcast(models.select(
            "model_name",
            "input_cost_per_1k_tokens",
            "output_cost_per_1k_tokens",
        )),
        on="model_name",
        how="left",
    )

    result = (
        enriched
        .withColumn("request_date",    to_date("request_timestamp"))
        .withColumn("request_hour",    hour("request_timestamp"))
        .withColumn("is_successful",   col("status_code") == 200)
        .withColumn("input_cost_usd",  spark_round(
            col("input_tokens") / 1000.0
            * coalesce(col("input_cost_per_1k_tokens"), lit(0.0)), 6))
        .withColumn("output_cost_usd", spark_round(
            col("output_tokens") / 1000.0
            * coalesce(col("output_cost_per_1k_tokens"), lit(0.0)), 6))
        .withColumn("total_cost_usd",  spark_round(
            col("input_cost_usd") + col("output_cost_usd"), 6))
        .withColumn("_processed_at",   current_timestamp())
        .drop("input_cost_per_1k_tokens", "output_cost_per_1k_tokens",
              "_source_file", "_ingested_at")
    )

    (
        result.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("request_date")          # fast date-range queries
        .save(f"{silver_path}/request_events")
    )
    print(f"[SPARK SILVER] request_events saved → {result.count():,} rows")


# ── 2. SCD Type 2 – User Subscription History ────────────────────────

def build_scd2(spark: SparkSession, bronze_path: str, silver_path: str):
    """
    Slowly Changing Dimension Type 2.

    Every user starts with their signup tier (effective_from = signup_date).
    Every subscription change creates a new row.
    LEAD() fills in effective_to = the start date of the next tier.
    The row with effective_to IS NULL is the current active tier.
    """
    users   = spark.read.format("delta").load(f"{bronze_path}/users")
    changes = spark.read.format("delta").load(f"{bronze_path}/subscription_changes")

    # Initial record per user
    initial = users.select(
        col("user_id"),
        col("email"),
        col("company_name"),
        col("country"),
        col("subscription_tier"),
        col("is_active"),
        col("signup_date").cast(DateType()).alias("effective_from"),
    )

    # Change records – each upgrade/downgrade becomes a new row
    change_recs = (
        changes
        .join(users.select("user_id", "email", "company_name", "country", "is_active"),
              on="user_id", how="inner")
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

    # LEAD() to set the end date of each record
    scd_window = Window.partitionBy("user_id").orderBy("effective_from")
    scd2 = (
        all_records
        .withColumn("effective_to", lead("effective_from").over(scd_window))
        .withColumn("is_current",   col("effective_to").isNull())
        .withColumn("surrogate_key", monotonically_increasing_id())
        .select("surrogate_key", "user_id", "email", "company_name", "country",
                "subscription_tier", "is_active", "effective_from",
                "effective_to", "is_current")
    )

    scd2.write.format("delta").mode("overwrite").save(f"{silver_path}/user_subscription_scd2")

    total   = scd2.count()
    current = scd2.filter(col("is_current")).count()
    print(f"[SPARK SILVER] SCD2 → {total:,} rows ({current:,} current)")


def run_silver_transform():
    """Entry point – run all Silver transforms via PySpark."""
    spark        = get_spark()
    bronze_path  = "data/bronze_delta"
    silver_path  = "data/silver_delta"

    transform_request_events(spark, bronze_path, silver_path)
    build_scd2(spark, bronze_path, silver_path)

    spark.stop()
    print("[SPARK SILVER] All Silver tables written to Delta Lake")


if __name__ == "__main__":
    run_silver_transform()
