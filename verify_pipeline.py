"""Quick read-back verification of all Gold and Silver Delta tables."""
import sys
sys.path.insert(0, ".")

from src.utils.spark_session import create_spark_session, get_config
from pyspark.sql.functions import col, sum as spark_sum

config = get_config()
spark = create_spark_session(config)
spark.sparkContext.setLogLevel("ERROR")

print("\n=== PLATFORM KPIs (last 5 days) ===")
spark.read.format("delta").load("data/gold/platform_kpis") \
    .orderBy("kpi_date", ascending=False).limit(5) \
    .select("kpi_date", "daily_active_users", "total_requests",
            "total_revenue_usd", "error_rate_pct") \
    .show(truncate=False)

print("=== TOP 3 MODELS BY REVENUE ===")
spark.read.format("delta").load("data/gold/model_usage_report") \
    .groupBy("model_name", "provider") \
    .agg(spark_sum("total_revenue_usd").alias("revenue")) \
    .orderBy("revenue", ascending=False).limit(3) \
    .show(truncate=False)

print("=== SCD2: USER WITH SUBSCRIPTION CHANGE ===")
scd2 = spark.read.format("delta").load("data/silver/user_subscription_scd2")
changed_users = scd2.groupBy("user_id").count().filter("count > 1")
uid = changed_users.first()["user_id"]
scd2.filter(col("user_id") == uid).orderBy("effective_from") \
    .select("user_id", "subscription_tier", "effective_from", "effective_to", "is_current") \
    .show(truncate=False)

print("=== MONTHLY INVOICE SAMPLE ===")
spark.read.format("delta").load("data/gold/monthly_invoice") \
    .filter("overage_usd > 0") \
    .orderBy("overage_usd", ascending=False).limit(5) \
    .select("invoice_month", "email", "subscription_tier",
            "total_cost_usd", "monthly_limit_usd", "overage_usd") \
    .show(truncate=False)

spark.stop()
print("\nAll tables verified successfully.")
