"""
Bronze Layer – PySpark Version
==============================
This shows how the same Bronze ingestion logic is written in PySpark
with Delta Lake as the storage format.

In production this would run on Databricks or Amazon EMR.
Locally we use DuckDB (see src/bronze/ingest.py) because it needs no Java setup.

Key PySpark concepts demonstrated:
  - SparkSession with Delta Lake extensions
  - Schema enforcement with StructType
  - Reading CSV with explicit schema
  - Writing to Delta format with partitioning
  - Adding ingestion metadata columns
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import lit, current_timestamp
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType,
    TimestampType, BooleanType, DateType,
)


def get_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("AI_Billing_DW_Bronze")
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .master("local[*]")
        .getOrCreate()
    )


# ── Explicit schemas for every Bronze table ──────────────────────────
USERS_SCHEMA = StructType([
    StructField("user_id",            StringType(),    False),
    StructField("email",              StringType(),    False),
    StructField("company_name",       StringType(),    True),
    StructField("signup_date",        DateType(),      False),
    StructField("country",            StringType(),    True),
    StructField("subscription_tier",  StringType(),    False),
    StructField("is_active",          BooleanType(),   False),
    StructField("created_at",         TimestampType(), False),
])

REQUEST_LOGS_SCHEMA = StructType([
    StructField("request_id",         StringType(),    False),
    StructField("api_key_id",         StringType(),    False),
    StructField("user_id",            StringType(),    False),
    StructField("model_name",         StringType(),    False),
    StructField("request_timestamp",  TimestampType(), False),
    StructField("input_tokens",       IntegerType(),   False),
    StructField("output_tokens",      IntegerType(),   False),
    StructField("total_tokens",       IntegerType(),   False),
    StructField("latency_ms",         IntegerType(),   False),
    StructField("status_code",        IntegerType(),   False),
    StructField("error_message",      StringType(),    True),
    StructField("endpoint",           StringType(),    False),
    StructField("ip_address",         StringType(),    True),
    StructField("user_agent",         StringType(),    True),
])

MODELS_SCHEMA = StructType([
    StructField("model_name",                 StringType(),  False),
    StructField("provider",                   StringType(),  False),
    StructField("input_cost_per_1k_tokens",   DoubleType(),  False),
    StructField("output_cost_per_1k_tokens",  DoubleType(),  False),
    StructField("max_context_window",         IntegerType(), False),
])

SUBSCRIPTION_CHANGES_SCHEMA = StructType([
    StructField("change_id",     StringType(), False),
    StructField("user_id",       StringType(), False),
    StructField("old_tier",      StringType(), False),
    StructField("new_tier",      StringType(), False),
    StructField("change_date",   DateType(),   False),
    StructField("change_reason", StringType(), True),
])


def _add_metadata(df, source_file: str):
    """Attach ingestion timestamp and source file name to every row."""
    return (
        df
        .withColumn("_ingested_at",  current_timestamp())
        .withColumn("_source_file",  lit(source_file))
    )


def ingest_users(spark: SparkSession, raw_path: str, bronze_path: str):
    df = (
        spark.read
        .option("header", "true")
        .schema(USERS_SCHEMA)
        .csv(f"{raw_path}/users.csv")
    )
    df = _add_metadata(df, "users.csv")

    # Write to Delta Lake – overwrite mode for full reload
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(f"{bronze_path}/users")
    )
    print(f"[SPARK BRONZE] users → {df.count():,} rows")


def ingest_request_logs(spark: SparkSession, raw_path: str, bronze_path: str):
    df = (
        spark.read
        .option("header", "true")
        .schema(REQUEST_LOGS_SCHEMA)
        .csv(f"{raw_path}/request_logs.csv")
    )
    df = _add_metadata(df, "request_logs.csv")

    # Partition by status_code so error queries are fast
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("status_code")
        .save(f"{bronze_path}/request_logs")
    )
    print(f"[SPARK BRONZE] request_logs → {df.count():,} rows")


def ingest_models(spark: SparkSession, raw_path: str, bronze_path: str):
    df = (
        spark.read
        .option("header", "true")
        .schema(MODELS_SCHEMA)
        .csv(f"{raw_path}/models.csv")
    )
    df = _add_metadata(df, "models.csv")
    df.write.format("delta").mode("overwrite").save(f"{bronze_path}/models")
    print(f"[SPARK BRONZE] models → {df.count():,} rows")


def ingest_subscription_changes(spark: SparkSession, raw_path: str, bronze_path: str):
    df = (
        spark.read
        .option("header", "true")
        .schema(SUBSCRIPTION_CHANGES_SCHEMA)
        .csv(f"{raw_path}/subscription_changes.csv")
    )
    df = _add_metadata(df, "subscription_changes.csv")
    df.write.format("delta").mode("overwrite").save(f"{bronze_path}/subscription_changes")
    print(f"[SPARK BRONZE] subscription_changes → {df.count():,} rows")


def run_bronze_ingestion():
    """Entry point – run all Bronze ingestions via PySpark."""
    spark = get_spark()
    raw_path    = "data/raw"
    bronze_path = "data/bronze_delta"

    ingest_users(spark, raw_path, bronze_path)
    ingest_request_logs(spark, raw_path, bronze_path)
    ingest_models(spark, raw_path, bronze_path)
    ingest_subscription_changes(spark, raw_path, bronze_path)

    spark.stop()
    print("[SPARK BRONZE] All tables ingested to Delta Lake")


if __name__ == "__main__":
    run_bronze_ingestion()
