"""
Pipeline Orchestrator – PySpark + Delta Lake
============================================
Runs the full Medallion Architecture pipeline end-to-end:
  Step 1 – Generate synthetic data  -> data/raw/*.csv
  Step 2 – Bronze ingestion          -> data/bronze/ (Delta Lake)
  Step 3 – Silver transformations    -> data/silver/ (Delta Lake)
  Step 4 – Gold aggregations         -> data/gold/   (Delta Lake)
  Step 5 – Data quality checks
"""

import time
from datetime import datetime

from src.utils.spark_session import create_spark_session, get_config
from src.generators.data_generator import AIInferenceDataGenerator
from src.bronze.ingest import BronzeIngestion
from src.silver.transform import SilverTransform
from src.gold.aggregate import GoldAggregate
from src.utils.data_quality import DataQualityChecker


class PipelineOrchestrator:

    def __init__(self, config: dict = None):
        self.config  = config or get_config()
        self.timings = {}

    def _timed(self, name: str, fn):
        start  = time.time()
        result = fn()
        self.timings[name] = round(time.time() - start, 2)
        return result

    def run(self, skip_generation: bool = False):
        total_start = time.time()
        print()
        print("=" * 58)
        print("  AI INFERENCE BILLING DATA WAREHOUSE")
        print(f"  Engine : PySpark 4.0 + Delta Lake")
        print(f"  Started: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print("=" * 58)

        # Step 1 – Generate raw CSV data
        if not skip_generation:
            self._timed(
                "Data Generation",
                lambda: AIInferenceDataGenerator(self.config).generate_all(),
            )

        # Step 2 – Start Spark
        print("\n[SPARK] Initialising Spark session with Delta Lake ...")
        spark = create_spark_session(self.config)
        spark.sparkContext.setLogLevel(
            self.config.get("spark", {}).get("log_level", "WARN")
        )
        print(f"[SPARK] Spark {spark.version} ready\n")

        # Steps 3-5 – ETL layers
        bronze = BronzeIngestion(spark, self.config)
        self._timed("Bronze Ingestion", bronze.ingest_all)

        silver = SilverTransform(spark, self.config)
        self._timed("Silver Transform", silver.transform_all)

        gold = GoldAggregate(spark, self.config)
        self._timed("Gold Aggregation", gold.aggregate_all)

        # Step 6 – Quality checks
        checker = DataQualityChecker(spark, self.config)
        self._timed("Data Quality", checker.run_all)

        total = round(time.time() - total_start, 2)
        self._print_summary(total)
        spark.stop()

    def _print_summary(self, total: float):
        print("\n" + "=" * 58)
        print("  PIPELINE TIMING SUMMARY")
        print("=" * 58)
        for name, secs in self.timings.items():
            bar = "#" * max(1, int(secs / total * 30))
            print(f"  {name:<25} {secs:>7.2f}s  {bar}")
        print("  " + "-" * 46)
        print(f"  {'Total':<25} {total:>7.2f}s")
        print("=" * 58)
        print("\n  Delta Lake tables written to:")
        print("    data/bronze/   -- raw typed data")
        print("    data/silver/   -- clean, enriched, SCD2")
        print("    data/gold/     -- business metrics")


def main():
    PipelineOrchestrator().run()


if __name__ == "__main__":
    main()
