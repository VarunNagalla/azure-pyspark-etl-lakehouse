"""Table read/write helpers that behave the same for Parquet and Delta."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession


def write_table(df: DataFrame, path: str, fmt: str = "parquet", mode: str = "overwrite",
                partition_by: list[str] | None = None) -> None:
    w = df.write.format(fmt).mode(mode)
    if partition_by:
        w = w.partitionBy(*partition_by)
    if fmt == "delta" and partition_by and mode == "overwrite":
        # Delta equivalent of dynamic partition overwrite
        w = w.option("partitionOverwriteMode", "dynamic")
    w.save(path)


def read_table(spark: SparkSession, path: str, fmt: str = "parquet") -> DataFrame:
    return spark.read.format(fmt).load(path)


def table_exists(spark: SparkSession, path: str, fmt: str = "parquet") -> bool:
    try:
        spark.read.format(fmt).load(path).limit(0).collect()
        return True
    except Exception:  # noqa: BLE001 - AnalysisException when the path does not exist yet
        return False
