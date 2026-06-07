"""PySpark schemas for every layer of the data warehouse."""

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType,
    DoubleType,
    TimestampType,
    BooleanType,
    DateType,
)

# ──────────────────────────── RAW / BRONZE ────────────────────────────

RAW_USERS_SCHEMA = StructType(
    [
        StructField("user_id", StringType(), False),
        StructField("email", StringType(), False),
        StructField("company_name", StringType(), True),
        StructField("signup_date", DateType(), False),
        StructField("country", StringType(), True),
        StructField("subscription_tier", StringType(), False),
        StructField("is_active", BooleanType(), False),
        StructField("created_at", TimestampType(), False),
    ]
)

RAW_API_KEYS_SCHEMA = StructType(
    [
        StructField("api_key_id", StringType(), False),
        StructField("user_id", StringType(), False),
        StructField("api_key_hash", StringType(), False),
        StructField("key_name", StringType(), True),
        StructField("created_at", TimestampType(), False),
        StructField("is_active", BooleanType(), False),
        StructField("last_used_at", TimestampType(), True),
    ]
)

RAW_REQUEST_LOGS_SCHEMA = StructType(
    [
        StructField("request_id", StringType(), False),
        StructField("api_key_id", StringType(), False),
        StructField("user_id", StringType(), False),
        StructField("model_name", StringType(), False),
        StructField("request_timestamp", TimestampType(), False),
        StructField("input_tokens", IntegerType(), False),
        StructField("output_tokens", IntegerType(), False),
        StructField("total_tokens", IntegerType(), False),
        StructField("latency_ms", IntegerType(), False),
        StructField("status_code", IntegerType(), False),
        StructField("error_message", StringType(), True),
        StructField("endpoint", StringType(), False),
        StructField("ip_address", StringType(), True),
        StructField("user_agent", StringType(), True),
    ]
)

RAW_SUBSCRIPTION_CHANGES_SCHEMA = StructType(
    [
        StructField("change_id", StringType(), False),
        StructField("user_id", StringType(), False),
        StructField("old_tier", StringType(), False),
        StructField("new_tier", StringType(), False),
        StructField("change_date", DateType(), False),
        StructField("change_reason", StringType(), True),
    ]
)

RAW_MODELS_SCHEMA = StructType(
    [
        StructField("model_name", StringType(), False),
        StructField("provider", StringType(), False),
        StructField("input_cost_per_1k_tokens", DoubleType(), False),
        StructField("output_cost_per_1k_tokens", DoubleType(), False),
        StructField("max_context_window", IntegerType(), False),
    ]
)

# ──────────────────────────── SILVER ──────────────────────────────────

SILVER_REQUEST_EVENTS_SCHEMA = StructType(
    [
        StructField("request_id", StringType(), False),
        StructField("api_key_id", StringType(), False),
        StructField("user_id", StringType(), False),
        StructField("model_name", StringType(), False),
        StructField("request_timestamp", TimestampType(), False),
        StructField("request_date", DateType(), False),
        StructField("request_hour", IntegerType(), False),
        StructField("input_tokens", IntegerType(), False),
        StructField("output_tokens", IntegerType(), False),
        StructField("total_tokens", IntegerType(), False),
        StructField("latency_ms", IntegerType(), False),
        StructField("status_code", IntegerType(), False),
        StructField("is_successful", BooleanType(), False),
        StructField("endpoint", StringType(), False),
        StructField("input_cost_usd", DoubleType(), False),
        StructField("output_cost_usd", DoubleType(), False),
        StructField("total_cost_usd", DoubleType(), False),
        StructField("_ingested_at", TimestampType(), False),
    ]
)

SILVER_USER_SUBSCRIPTION_SCD2_SCHEMA = StructType(
    [
        StructField("surrogate_key", LongType(), False),
        StructField("user_id", StringType(), False),
        StructField("email", StringType(), False),
        StructField("company_name", StringType(), True),
        StructField("country", StringType(), True),
        StructField("subscription_tier", StringType(), False),
        StructField("is_active", BooleanType(), False),
        StructField("effective_from", DateType(), False),
        StructField("effective_to", DateType(), True),
        StructField("is_current", BooleanType(), False),
    ]
)

# ──────────────────────────── GOLD ────────────────────────────────────

GOLD_DAILY_BILLING_SCHEMA = StructType(
    [
        StructField("billing_date", DateType(), False),
        StructField("user_id", StringType(), False),
        StructField("subscription_tier", StringType(), False),
        StructField("model_name", StringType(), False),
        StructField("total_requests", LongType(), False),
        StructField("successful_requests", LongType(), False),
        StructField("failed_requests", LongType(), False),
        StructField("total_input_tokens", LongType(), False),
        StructField("total_output_tokens", LongType(), False),
        StructField("total_tokens", LongType(), False),
        StructField("total_cost_usd", DoubleType(), False),
        StructField("avg_latency_ms", DoubleType(), False),
        StructField("p99_latency_ms", IntegerType(), True),
    ]
)

GOLD_MONTHLY_INVOICE_SCHEMA = StructType(
    [
        StructField("invoice_month", StringType(), False),
        StructField("user_id", StringType(), False),
        StructField("email", StringType(), False),
        StructField("company_name", StringType(), True),
        StructField("subscription_tier", StringType(), False),
        StructField("total_requests", LongType(), False),
        StructField("total_tokens", LongType(), False),
        StructField("total_cost_usd", DoubleType(), False),
        StructField("monthly_limit_usd", DoubleType(), False),
        StructField("overage_usd", DoubleType(), False),
    ]
)

GOLD_MODEL_USAGE_SCHEMA = StructType(
    [
        StructField("report_date", DateType(), False),
        StructField("model_name", StringType(), False),
        StructField("provider", StringType(), False),
        StructField("unique_users", LongType(), False),
        StructField("total_requests", LongType(), False),
        StructField("total_tokens", LongType(), False),
        StructField("total_revenue_usd", DoubleType(), False),
        StructField("avg_latency_ms", DoubleType(), False),
        StructField("error_rate", DoubleType(), False),
    ]
)
