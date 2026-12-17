"""Slowly Changing Dimension Type 2 for the member dimension.

Given the current dimension and today's snapshot, returns the full new dimension:
- unchanged rows are kept,
- changed rows are closed (effective_to = batch_date - 1 day, is_current = false)
  and a new current version is opened,
- brand-new keys get their first version.

Change detection uses a hash of the tracked attributes. Works on plain DataFrames
(Parquet); on Delta the same result can be written with MERGE (docs/scd2.md).
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

OPEN_END = "9999-12-31"


def _with_hash(df: DataFrame, tracked: list[str]) -> DataFrame:
    return df.withColumn("row_hash", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"),
                                                                  F.lit("<null>")) for c in tracked]), 256))


def apply_scd2(current: DataFrame | None, snapshot: DataFrame, key: str,
               tracked: list[str], batch_date: str) -> DataFrame:
    eff = F.to_date(F.lit(batch_date))
    snap = _with_hash(snapshot.dropDuplicates([key]), tracked)

    if current is None:
        return (snap.withColumn("effective_from", eff)
                    .withColumn("effective_to", F.to_date(F.lit(OPEN_END)))
                    .withColumn("is_current", F.lit(True)))

    history = current.filter(~F.col("is_current"))
    live = current.filter(F.col("is_current"))
    cols = live.columns

    s = snap.alias("s")
    lv = live.alias("l")
    joined = lv.join(s, F.col(f"l.{key}") == F.col(f"s.{key}"), "full_outer")

    unchanged = joined.filter(F.col(f"l.{key}").isNotNull() &
                              (F.col("s.row_hash").isNull() | (F.col("l.row_hash") == F.col("s.row_hash")))
                              ).select("l.*")
    changed = joined.filter(F.col(f"l.{key}").isNotNull() & F.col(f"s.{key}").isNotNull() &
                            (F.col("l.row_hash") != F.col("s.row_hash")))
    closed = (changed.select("l.*")
                     .withColumn("effective_to", F.date_sub(eff, 1))
                     .withColumn("is_current", F.lit(False)))
    opened = (changed.select("s.*")
                     .withColumn("effective_from", eff)
                     .withColumn("effective_to", F.to_date(F.lit(OPEN_END)))
                     .withColumn("is_current", F.lit(True)))
    new = (joined.filter(F.col(f"l.{key}").isNull()).select("s.*")
                 .withColumn("effective_from", eff)
                 .withColumn("effective_to", F.to_date(F.lit(OPEN_END)))
                 .withColumn("is_current", F.lit(True)))

    return (history.select(cols)
            .unionByName(unchanged.select(cols))
            .unionByName(closed.select(cols))
            .unionByName(opened.select(cols))
            .unionByName(new.select(cols)))
