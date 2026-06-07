"""Spark session factory with Delta Lake support."""

import os
import sys

# ── Java 17 required: PySpark 4.x does not support Java 25 ───────────
# Java 17 lives alongside Java 25; prepend Java 17 bin to PATH so that
# when py4j launches the JVM subprocess it picks up Java 17, not Java 25.
_JAVA17 = r"C:\Program Files\Java\jdk-17"
_JAVA17_BIN = os.path.join(_JAVA17, "bin")
os.environ["JAVA_HOME"] = _JAVA17
# Prepend Java 17 bin so it wins over the system Java 25 on PATH
os.environ["PATH"] = _JAVA17_BIN + os.pathsep + os.environ.get("PATH", "")

# Windows requires winutils.exe + hadoop.dll to run PySpark locally
_HADOOP_HOME = r"C:\hadoop"
os.environ["HADOOP_HOME"] = _HADOOP_HOME
# hadoop.dll must be on PATH so the JVM can load it as a native library
os.environ["PATH"] = os.path.join(_HADOOP_HOME, "bin") + os.pathsep + os.environ.get("PATH", "")

# Fix Windows "python3 not found" issue
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# Point SPARK_HOME to the pyspark package installed in this environment
import pyspark as _pyspark
os.environ["SPARK_HOME"] = os.path.dirname(_pyspark.__file__)

from pyspark.sql import SparkSession
import yaml


def get_config(config_path: str = None) -> dict:
    if config_path is None:
        config_path = os.path.join(
            os.path.dirname(os.path.dirname(os.path.dirname(__file__))),
            "config",
            "pipeline_config.yaml",
        )
    with open(config_path, "r") as f:
        return yaml.safe_load(f)


def create_spark_session(config: dict = None) -> SparkSession:
    if config is None:
        config = get_config()

    spark_conf = config.get("spark", {})

    # delta-spark 4.0.0 is compatible with PySpark 4.0.0
    delta_jar = "io.delta:delta-spark_2.13:4.0.0"

    return (
        SparkSession.builder
        .appName(spark_conf.get("app_name", "AI_Inference_DW"))
        .config("spark.jars.packages", delta_jar)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config(
            "spark.sql.warehouse.dir",
            spark_conf.get("warehouse_dir", "spark-warehouse"),
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.memory", "6g")
        .config("spark.driver.maxResultSize", "2g")
        .config("spark.sql.shuffle.partitions", "50")
        # Suppress verbose Ivy download logs
        .config("spark.jars.ivy", os.path.join(os.path.expanduser("~"), ".ivy2"))
        .master("local[*]")
        .getOrCreate()
    )
