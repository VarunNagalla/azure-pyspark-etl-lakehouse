"""Bronze: land raw files as-is (all strings) plus ingestion metadata."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import LakeConfig
from .tables import write_table

SOURCES = {"members": "csv", "claims": "csv", "encounters": "json"}


def _landing_path(cfg: LakeConfig, source: str, batch_date: str) -> str:
    y, m, d = batch_date.split("-")
    return f"{cfg.landing.rstrip('/')}/{source}/{y}/{m}/{d}/"


def read_landing(spark: SparkSession, cfg: LakeConfig, source: str, batch_date: str) -> DataFrame:
    path = _landing_path(cfg, source, batch_date)
    if SOURCES[source] == "csv":
        # Everything stays a string in bronze; typing happens in silver.
        return spark.read.option("header", True).option("inferSchema", False).csv(path)
    return spark.read.json(path)


def ingest(spark: SparkSession, cfg: LakeConfig, batch_date: str) -> dict[str, int]:
    counts = {}
    for source in SOURCES:
        df = (read_landing(spark, cfg, source, batch_date)
              .withColumn("_source_file", F.input_file_name())
              .withColumn("_ingest_ts", F.current_timestamp())
              .withColumn("_batch_date", F.lit(batch_date)))
        write_table(df, cfg.path("bronze", source), cfg.table_format, "overwrite", ["_batch_date"])
        counts[source] = df.count()
    return counts
