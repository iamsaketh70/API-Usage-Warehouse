"""Integration tests for the full Medallion pipeline."""

import os
import shutil
import pytest
from pyspark.sql import SparkSession

from src.utils.spark_session import get_config, create_spark_session
from src.generators.data_generator import AIInferenceDataGenerator
from src.bronze.ingest import BronzeIngestion
from src.silver.transform import SilverTransform
from src.gold.aggregate import GoldAggregate
from src.utils.data_quality import DataQualityChecker


@pytest.fixture(scope="module")
def test_config():
    cfg = get_config()
    cfg["generator"]["num_users"] = 30
    cfg["generator"]["num_api_keys"] = 40
    cfg["generator"]["num_request_logs"] = 500
    cfg["generator"]["num_subscription_changes"] = 15
    cfg["data_paths"] = {
        "raw": "data/test_raw",
        "bronze": "data/test_bronze",
        "silver": "data/test_silver",
        "gold": "data/test_gold",
    }
    return cfg


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.appName("test_pipeline")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .master("local[2]")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="module", autouse=True)
def setup_and_teardown(test_config):
    gen = AIInferenceDataGenerator(test_config)
    gen.generate_all()
    yield
    for path_key in ["raw", "bronze", "silver", "gold"]:
        path = test_config["data_paths"][path_key]
        if os.path.exists(path):
            shutil.rmtree(path)


class TestBronzeLayer:
    def test_all_tables_created(self, spark, test_config):
        bronze = BronzeIngestion(spark, test_config)
        result = bronze.ingest_all()
        assert len(result) == 5
        for name, df in result.items():
            assert df.count() > 0, f"Bronze table {name} is empty"

    def test_metadata_columns_added(self, spark, test_config):
        bronze = BronzeIngestion(spark, test_config)
        users = bronze.ingest_users()
        assert "_ingested_at" in users.columns
        assert "_source_file" in users.columns


class TestSilverLayer:
    def test_deduplication(self, spark, test_config):
        bronze = BronzeIngestion(spark, test_config)
        bronze.ingest_all()
        silver = SilverTransform(spark, test_config)
        events = silver.transform_request_events()

        from pyspark.sql.functions import col
        dups = events.groupBy("request_id").count().filter(col("count") > 1).count()
        assert dups == 0, "Silver should have no duplicates"

    def test_cost_calculation(self, spark, test_config):
        silver = SilverTransform(spark, test_config)
        events = silver.transform_request_events()
        assert "total_cost_usd" in events.columns
        assert "input_cost_usd" in events.columns
        assert "output_cost_usd" in events.columns

    def test_scd2_has_current_records(self, spark, test_config):
        silver = SilverTransform(spark, test_config)
        scd2 = silver.build_user_subscription_scd2()
        from pyspark.sql.functions import col
        current = scd2.filter(col("is_current")).count()
        assert current > 0
        assert current == test_config["generator"]["num_users"]


class TestGoldLayer:
    def test_daily_billing_aggregation(self, spark, test_config):
        silver = SilverTransform(spark, test_config)
        silver.transform_all()
        gold = GoldAggregate(spark, test_config)
        daily = gold.build_daily_billing()
        assert daily.count() > 0
        assert "total_cost_usd" in daily.columns

    def test_monthly_invoice(self, spark, test_config):
        gold = GoldAggregate(spark, test_config)
        invoice = gold.build_monthly_invoice()
        assert invoice.count() > 0
        assert "overage_usd" in invoice.columns

    def test_model_usage_report(self, spark, test_config):
        gold = GoldAggregate(spark, test_config)
        report = gold.build_model_usage_report()
        assert report.count() > 0
        assert "error_rate" in report.columns

    def test_platform_kpis(self, spark, test_config):
        gold = GoldAggregate(spark, test_config)
        kpis = gold.build_platform_kpis()
        assert kpis.count() > 0


class TestDataQuality:
    def test_all_checks_pass(self, spark, test_config):
        silver = SilverTransform(spark, test_config)
        silver.transform_all()
        gold = GoldAggregate(spark, test_config)
        gold.aggregate_all()
        checker = DataQualityChecker(spark, test_config)
        results = checker.run_all()
        failures = [r for r in results if r["status"] == "FAIL"]
        assert len(failures) == 0, f"Quality checks failed: {failures}"
