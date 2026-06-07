"""
Bronze Layer – Raw Data Ingestion (PySpark + Delta Lake)

Reads raw CSV files and writes them as Delta tables with:
  - Explicit schema enforcement (no type guessing)
  - Ingestion metadata: _ingested_at, _source_file
  - Partitioning on request_logs for fast queries
  - No business transformations – raw data kept as-is
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import lit, current_timestamp
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType,
    TimestampType, BooleanType, DateType,
)


# ── Explicit schemas ──────────────────────────────────────────────────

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

API_KEYS_SCHEMA = StructType([
    StructField("api_key_id",   StringType(),    False),
    StructField("user_id",      StringType(),    False),
    StructField("api_key_hash", StringType(),    False),
    StructField("key_name",     StringType(),    True),
    StructField("created_at",   TimestampType(), False),
    StructField("is_active",    BooleanType(),   False),
    StructField("last_used_at", TimestampType(), True),
])

MODELS_SCHEMA = StructType([
    StructField("model_name",                StringType(),  False),
    StructField("provider",                  StringType(),  False),
    StructField("input_cost_per_1k_tokens",  DoubleType(),  False),
    StructField("output_cost_per_1k_tokens", DoubleType(),  False),
    StructField("max_context_window",        IntegerType(), False),
])

SUBSCRIPTION_CHANGES_SCHEMA = StructType([
    StructField("change_id",     StringType(), False),
    StructField("user_id",       StringType(), False),
    StructField("old_tier",      StringType(), False),
    StructField("new_tier",      StringType(), False),
    StructField("change_date",   DateType(),   False),
    StructField("change_reason", StringType(), True),
])

REQUEST_LOGS_SCHEMA = StructType([
    StructField("request_id",        StringType(),    False),
    StructField("api_key_id",        StringType(),    False),
    StructField("user_id",           StringType(),    False),
    StructField("model_name",        StringType(),    False),
    StructField("request_timestamp", TimestampType(), False),
    StructField("input_tokens",      IntegerType(),   False),
    StructField("output_tokens",     IntegerType(),   False),
    StructField("total_tokens",      IntegerType(),   False),
    StructField("latency_ms",        IntegerType(),   False),
    StructField("status_code",       IntegerType(),   False),
    StructField("error_message",     StringType(),    True),
    StructField("endpoint",          StringType(),    False),
    StructField("ip_address",        StringType(),    True),
    StructField("user_agent",        StringType(),    True),
])


class BronzeIngestion:
    """Reads raw CSVs and writes to Delta Lake Bronze tables."""

    def __init__(self, spark: SparkSession, config: dict):
        self.spark = spark
        self.raw_path  = config["data_paths"]["raw"].replace("\\", "/")
        self.bronze_path = config["data_paths"]["bronze"].replace("\\", "/")

    def _read_csv(self, filename: str, schema: StructType) -> DataFrame:
        return (
            self.spark.read
            .option("header", "true")
            .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS")
            .schema(schema)
            .csv(f"{self.raw_path}/{filename}")
        )

    def _add_metadata(self, df: DataFrame, source: str) -> DataFrame:
        return (
            df
            .withColumn("_ingested_at", current_timestamp())
            .withColumn("_source_file", lit(source))
        )

    def _write_delta(self, df: DataFrame, name: str, partition_by: list = None):
        writer = (
            df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
        )
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.save(f"{self.bronze_path}/{name}")

    def ingest_users(self) -> int:
        df = self._add_metadata(self._read_csv("users.csv", USERS_SCHEMA), "users.csv")
        self._write_delta(df, "users")
        n = df.count()
        print(f"  [BRONZE] users                 -> {n:>8,} rows")
        return n

    def ingest_api_keys(self) -> int:
        df = self._add_metadata(self._read_csv("api_keys.csv", API_KEYS_SCHEMA), "api_keys.csv")
        self._write_delta(df, "api_keys")
        n = df.count()
        print(f"  [BRONZE] api_keys              -> {n:>8,} rows")
        return n

    def ingest_models(self) -> int:
        df = self._add_metadata(self._read_csv("models.csv", MODELS_SCHEMA), "models.csv")
        self._write_delta(df, "models")
        n = df.count()
        print(f"  [BRONZE] models                -> {n:>8,} rows")
        return n

    def ingest_subscription_changes(self) -> int:
        df = self._add_metadata(
            self._read_csv("subscription_changes.csv", SUBSCRIPTION_CHANGES_SCHEMA),
            "subscription_changes.csv",
        )
        self._write_delta(df, "subscription_changes")
        n = df.count()
        print(f"  [BRONZE] subscription_changes  -> {n:>8,} rows")
        return n

    def ingest_request_logs(self) -> int:
        df = self._add_metadata(
            self._read_csv("request_logs.csv", REQUEST_LOGS_SCHEMA),
            "request_logs.csv",
        )
        # Partition by status_code: fast querying of errors vs successes
        self._write_delta(df, "request_logs", partition_by=["status_code"])
        n = df.count()
        print(f"  [BRONZE] request_logs          -> {n:>8,} rows  (includes duplicates)")
        return n

    def ingest_all(self) -> dict:
        print("\n" + "=" * 58)
        print("  BRONZE LAYER  –  Raw CSV -> Delta Lake")
        print("=" * 58)
        return {
            "users":                self.ingest_users(),
            "api_keys":             self.ingest_api_keys(),
            "models":               self.ingest_models(),
            "subscription_changes": self.ingest_subscription_changes(),
            "request_logs":         self.ingest_request_logs(),
        }
