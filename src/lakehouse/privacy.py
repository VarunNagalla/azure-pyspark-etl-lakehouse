"""HIPAA-minded de-identification helpers (applied before data leaves bronze).

- Direct identifiers (name, phone) are dropped.
- member_id is replaced by a salted SHA-256 `member_key` (pseudonymization), so
  silver/gold can still be joined without exposing the source identifier.
- Quasi-identifiers are generalized: date of birth -> birth year, ZIP -> 3-digit ZIP.

These are engineering controls only; they are not a substitute for a formal
HIPAA de-identification determination (Safe Harbor / Expert Determination).
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

DIRECT_IDENTIFIERS = ["first_name", "last_name", "phone"]


def pseudonymize(col: str, salt: str) -> Column:
    return F.when(F.col(col).isNull() | (F.trim(F.col(col)) == ""), F.lit(None)).otherwise(
        F.sha2(F.concat(F.lit(salt), F.col(col)), 256))


def deidentify_members(df: DataFrame, salt: str) -> DataFrame:
    return (df.withColumn("member_key", pseudonymize("member_id", salt))
              .withColumn("birth_year", F.year(F.to_date("dob")))
              .withColumn("zip3", F.substring("zip", 1, 3))
              .drop(*DIRECT_IDENTIFIERS, "dob", "zip", "member_id"))


def assert_no_direct_identifiers(df: DataFrame) -> None:
    leaked = [c for c in DIRECT_IDENTIFIERS + ["member_id", "dob", "zip"] if c in df.columns]
    if leaked:
        raise ValueError(f"direct identifiers present in output: {leaked}")
