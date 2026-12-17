"""Declarative data-quality rules.

Each row is checked against every rule; failures are collected in a `_dq_errors`
array. Rows with no errors continue to silver, the rest go to a quarantine table
with the reasons attached, and per-rule counts are returned as metrics.
"""
from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F


@dataclass(frozen=True)
class Rule:
    name: str
    passes: Column          # boolean expression that is True for a good row

    @staticmethod
    def not_null(col: str) -> Rule:
        return Rule(f"not_null:{col}", F.col(col).isNotNull() & (F.trim(F.col(col)) != ""))

    @staticmethod
    def non_negative(col: str) -> Rule:
        return Rule(f"non_negative:{col}", F.col(col) >= 0)

    @staticmethod
    def allowed_values(col: str, values: list[str]) -> Rule:
        return Rule(f"allowed_values:{col}", F.col(col).isin(values))

    @staticmethod
    def matches(col: str, regex: str) -> Rule:
        return Rule(f"pattern:{col}", F.col(col).rlike(regex))

    @staticmethod
    def le(col_a: str, col_b: str) -> Rule:
        return Rule(f"{col_a}<={col_b}", F.col(col_a) <= F.col(col_b))


def apply_rules(df: DataFrame, rules: list[Rule]) -> DataFrame:
    """Add `_dq_errors` (array<string>) listing every rule the row fails."""
    checks = [F.when(~F.coalesce(r.passes, F.lit(False)), F.lit(r.name)) for r in rules]
    return df.withColumn("_dq_errors", F.filter(F.array(*checks), lambda x: x.isNotNull()))


def flag_duplicates(df: DataFrame, keys: list[str], order_col: str) -> DataFrame:
    """Mark every copy after the first of a business key as a duplicate."""
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).asc())
    return (df.withColumn("_rn", F.row_number().over(w))
              .withColumn("_dq_errors", F.when(F.col("_rn") > 1,
                          F.array_union(F.col("_dq_errors"), F.array(F.lit("duplicate:" + "+".join(keys)))))
                          .otherwise(F.col("_dq_errors")))
              .drop("_rn"))


def flag_orphans(df: DataFrame, key: str, parent: DataFrame, parent_key: str) -> DataFrame:
    """Referential-integrity check: key must exist in the parent table."""
    p = parent.select(F.col(parent_key).alias("_pk")).distinct()
    return (df.join(p, df[key] == p["_pk"], "left")
              .withColumn("_dq_errors", F.when(F.col("_pk").isNull() & F.col(key).isNotNull(),
                          F.array_union(F.col("_dq_errors"), F.array(F.lit(f"orphan:{key}"))))
                          .otherwise(F.col("_dq_errors")))
              .drop("_pk"))


def split_valid(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    valid = df.filter(F.size("_dq_errors") == 0).drop("_dq_errors")
    quarantine = df.filter(F.size("_dq_errors") > 0)
    return valid, quarantine


def rule_metrics(df: DataFrame, table: str, batch_date: str) -> DataFrame:
    """One row per failed rule with its count, plus a total-row line."""
    total = df.count()
    failed = (df.select(F.explode("_dq_errors").alias("rule"))
                .groupBy("rule").count().withColumnRenamed("count", "failed_rows"))
    return (failed.withColumn("table_name", F.lit(table))
                  .withColumn("batch_date", F.lit(batch_date))
                  .withColumn("total_rows", F.lit(total))
                  .select("batch_date", "table_name", "rule", "failed_rows", "total_rows"))
