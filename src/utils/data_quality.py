"""
Data Quality Validation (PySpark + Delta Lake)
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when


class DataQualityChecker:

    def __init__(self, spark: SparkSession, config: dict):
        self.spark  = spark
        self.config = config
        self.results = []
        self.bronze_path = config["data_paths"]["bronze"].replace("\\", "/")
        self.silver_path = config["data_paths"]["silver"].replace("\\", "/")
        self.gold_path   = config["data_paths"]["gold"].replace("\\", "/")

    def _read(self, layer: str, table: str):
        paths = {"bronze": self.bronze_path, "silver": self.silver_path, "gold": self.gold_path}
        return self.spark.read.format("delta").load(f"{paths[layer]}/{table}")

    def _check(self, name: str, passed: bool, detail: str = ""):
        status = "PASS" if passed else "FAIL"
        self.results.append({"check": name, "status": status, "detail": detail})
        icon = "+" if passed else "X"
        print(f"  [{icon}] {name}" + (f"  ({detail})" if detail else ""))

    def check_bronze(self):
        print("\n  -- Bronze Layer --")
        for table, pk in [("users","user_id"),("api_keys","api_key_id"),
                          ("models","model_name"),("subscription_changes","change_id"),
                          ("request_logs","request_id")]:
            n = self._read("bronze", table).count()
            self._check(f"{table} loaded", n > 0, f"{n:,} rows")

        dups = (
            self._read("bronze", "users")
            .groupBy("user_id").count()
            .filter(col("count") > 1).count()
        )
        self._check("bronze_users no duplicate IDs", dups == 0, f"{dups} duplicates")

    def check_silver(self):
        print("\n  -- Silver Layer --")
        raw   = self._read("bronze", "request_logs").count()
        clean = self._read("silver", "request_events").count()
        self._check("request_events deduplicated", clean < raw,
                    f"{raw:,} -> {clean:,} (removed {raw - clean:,})")

        dup_reqs = (
            self._read("silver", "request_events")
            .groupBy("request_id").count()
            .filter(col("count") > 1).count()
        )
        self._check("silver no duplicate request_ids", dup_reqs == 0, f"{dup_reqs} dups")

        neg = self._read("silver","request_events").filter(col("total_cost_usd") < 0).count()
        self._check("no negative costs", neg == 0, f"{neg} rows")

        multi = (
            self._read("silver", "user_subscription_scd2")
            .filter(col("is_current"))
            .groupBy("user_id").count()
            .filter(col("count") > 1).count()
        )
        self._check("SCD2 one current row per user", multi == 0, f"{multi} violations")

    def check_gold(self):
        print("\n  -- Gold Layer --")
        null_users = self._read("gold","daily_billing").filter(col("user_id").isNull()).count()
        self._check("daily_billing no null user_ids", null_users == 0)

        neg_costs = self._read("gold","daily_billing").filter(col("total_cost_usd") < 0).count()
        self._check("daily_billing no negative costs", neg_costs == 0)

        neg_over = self._read("gold","monthly_invoice").filter(col("overage_usd") < 0).count()
        self._check("monthly_invoice no negative overage", neg_over == 0)

        model_count = self._read("gold","model_usage_report").select("model_name").distinct().count()
        expected    = len(self.config["models"])
        self._check("model_usage_report covers all models", model_count == expected,
                    f"{model_count}/{expected} models")

        kpi_days = self._read("gold","platform_kpis").count()
        self._check("platform_kpis has data", kpi_days > 0, f"{kpi_days} days")

    def run_all(self) -> list:
        print("\n" + "=" * 58)
        print("  DATA QUALITY CHECKS")
        print("=" * 58)
        self.check_bronze()
        self.check_silver()
        self.check_gold()
        passed = sum(1 for r in self.results if r["status"] == "PASS")
        failed = sum(1 for r in self.results if r["status"] == "FAIL")
        print(f"\n  Result: {passed} passed, {failed} failed out of {len(self.results)} checks")
        return self.results
