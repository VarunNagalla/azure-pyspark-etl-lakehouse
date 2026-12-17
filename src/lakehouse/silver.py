"""Silver: typed, de-identified, validated and de-duplicated data + SCD2 member dimension."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import privacy
from .config import LakeConfig
from .scd2 import apply_scd2
from .tables import read_table, table_exists, write_table
from .validation import Rule, apply_rules, flag_duplicates, flag_orphans, rule_metrics, split_valid

CLAIM_STATUSES = ["PAID", "DENIED", "PENDING"]
MEMBER_TRACKED = ["plan_name", "zip3", "gender", "birth_year"]


def _bronze(spark, cfg, table, batch_date) -> DataFrame:
    return read_table(spark, cfg.path("bronze", table), cfg.table_format).filter(
        F.col("_batch_date") == batch_date)


def build_dim_member(spark: SparkSession, cfg: LakeConfig, batch_date: str) -> DataFrame:
    snap = privacy.deidentify_members(_bronze(spark, cfg, "members", batch_date), cfg.hash_salt())
    snap = snap.select("member_key", "gender", "birth_year", "zip3", "plan_name")
    path = cfg.path("silver", "dim_member_scd2")
    current = read_table(spark, path, cfg.table_format).cache() if table_exists(spark, path, cfg.table_format) else None
    if current is not None:
        current.count()  # materialize before overwriting the same path
    dim = apply_scd2(current, snap, key="member_key", tracked=MEMBER_TRACKED, batch_date=batch_date)
    dim = dim.localCheckpoint()  # break lineage to the files about to be replaced
    write_table(dim, path, cfg.table_format, "overwrite")
    return dim


def build_claims(spark: SparkSession, cfg: LakeConfig, batch_date: str, dim_member: DataFrame):
    salt = cfg.hash_salt()
    raw = _bronze(spark, cfg, "claims", batch_date)
    typed = (raw
             .withColumn("member_key", privacy.pseudonymize("member_id", salt))
             .withColumn("claim_line", F.col("claim_line").cast("int"))
             .withColumn("service_date", F.to_date("service_date"))
             .withColumn("billed_amount", F.col("billed_amount").cast("decimal(12,2)"))
             .withColumn("allowed_amount", F.col("allowed_amount").cast("decimal(12,2)"))
             .withColumn("paid_amount", F.col("paid_amount").cast("decimal(12,2)"))
             .withColumn("claim_status", F.upper(F.trim("claim_status")))
             .drop("member_id"))

    rules = [
        Rule.not_null("claim_id"),
        Rule.not_null("member_key"),
        Rule.not_null("service_date"),
        Rule.matches("provider_npi", r"^\d{10}$"),
        Rule.non_negative("billed_amount"),
        Rule.non_negative("paid_amount"),
        Rule.le("allowed_amount", "billed_amount"),
        Rule.allowed_values("claim_status", CLAIM_STATUSES),
        Rule("service_date<=batch_date", F.col("service_date") <= F.to_date(F.lit(batch_date))),
    ]
    checked = apply_rules(typed, rules)
    checked = flag_duplicates(checked, ["claim_id", "claim_line"], "_ingest_ts")
    checked = flag_orphans(checked, "member_key", dim_member, "member_key")

    valid, quarantine = split_valid(checked)
    metrics = rule_metrics(checked, "claims", batch_date)
    write_table(valid, cfg.path("silver", "claims"), cfg.table_format, "overwrite", ["_batch_date"])
    write_table(quarantine, cfg.path("silver", "quarantine_claims"), cfg.table_format, "overwrite", ["_batch_date"])
    write_table(metrics, cfg.path("silver", "dq_metrics"), cfg.table_format, "overwrite", ["batch_date"])
    return valid, quarantine, metrics


def build_encounters(spark: SparkSession, cfg: LakeConfig, batch_date: str) -> DataFrame:
    """Flatten EHR-style nested JSON: one row per encounter and one per diagnosis."""
    salt = cfg.hash_salt()
    raw = _bronze(spark, cfg, "encounters", batch_date)
    enc = (raw.withColumn("member_key", privacy.pseudonymize("member_id", salt))
              .withColumn("encounter_ts", F.to_timestamp("encounter_ts"))
              .select("encounter_id", "member_key", "encounter_ts", "setting",
                      F.col("vitals.systolic").alias("systolic_bp"),
                      F.col("vitals.diastolic").alias("diastolic_bp"),
                      F.col("vitals.heart_rate").alias("heart_rate"),
                      "diagnoses", "_batch_date")
              .dropDuplicates(["encounter_id"]))
    dx = (enc.select("encounter_id", "_batch_date", F.explode("diagnoses").alias("dx"))
             .select("encounter_id", F.col("dx.code").alias("icd10_code"),
                     F.col("dx.rank").alias("dx_rank"), "_batch_date"))
    enc = enc.drop("diagnoses")
    write_table(enc, cfg.path("silver", "encounters"), cfg.table_format, "overwrite", ["_batch_date"])
    write_table(dx, cfg.path("silver", "encounter_diagnoses"), cfg.table_format, "overwrite", ["_batch_date"])
    return enc


def run(spark: SparkSession, cfg: LakeConfig, batch_date: str) -> dict:
    dim = build_dim_member(spark, cfg, batch_date)
    valid, quarantine, _ = build_claims(spark, cfg, batch_date, dim)
    enc = build_encounters(spark, cfg, batch_date)
    for df in (dim, valid, enc):
        privacy.assert_no_direct_identifiers(df)
    return {"dim_member_rows": dim.count(), "claims_valid": valid.count(),
            "claims_quarantined": quarantine.count(), "encounters": enc.count()}
