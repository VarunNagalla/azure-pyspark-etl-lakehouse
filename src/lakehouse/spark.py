"""SparkSession factory for local runs and tests."""
from __future__ import annotations

from pyspark.sql import SparkSession


def get_spark(app_name: str = "lakehouse", table_format: str = "parquet") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        # Re-running a batch replaces only that batch's partitions (idempotent loads)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    )
    if table_format == "delta":
        # Requires `pip install delta-spark` (jars are fetched from Maven on first use).
        from delta import configure_spark_with_delta_pip

        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        builder = configure_spark_with_delta_pip(builder)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
