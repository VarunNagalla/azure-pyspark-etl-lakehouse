"""Gold: analytics-ready, de-identified tables for BI / Snowflake / Synapse."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import privacy
from .config import LakeConfig
from .tables import read_table, write_table


def fact_claim(spark: SparkSession, cfg: LakeConfig) -> DataFrame:
    """Claims joined to the member version that was valid on the service date (point-in-time)."""
    claims = read_table(spark, cfg.path("silver", "claims"), cfg.table_format)
    dim = read_table(spark, cfg.path("silver", "dim_member_scd2"), cfg.table_format)
    c, d = claims.alias("c"), dim.alias("d")
    joined = c.join(
        d,
        (F.col("c.member_key") == F.col("d.member_key"))
        & (F.col("c.service_date") >= F.col("d.effective_from"))
        & (F.col("c.service_date") <= F.col("d.effective_to")),
        "left",
    )
    # Service dates before the member's first version fall back to the earliest version.
    first_version = (dim.groupBy("member_key").agg(F.min("effective_from").alias("first_eff"))
                        .join(dim, ["member_key"]).filter(F.col("effective_from") == F.col("first_eff"))
                        .select("member_key", F.col("plan_name").alias("first_plan")))
    out = (joined.select("c.claim_id", "c.claim_line", "c.member_key", "c.provider_npi",
                         "c.service_date", "c.cpt_code", "c.icd10_code", "c.place_of_service",
                         "c.billed_amount", "c.allowed_amount", "c.paid_amount", "c.claim_status",
                         F.col("d.plan_name").alias("plan_at_service"), "c._batch_date")
                 .join(first_version, "member_key", "left")
                 .withColumn("plan_at_service", F.coalesce("plan_at_service", "first_plan"))
                 .drop("first_plan")
                 .withColumn("service_month", F.date_trunc("month", "service_date").cast("date")))
    privacy.assert_no_direct_identifiers(out)
    write_table(out, cfg.path("gold", "fact_claim"), cfg.table_format, "overwrite")
    return out


def agg_monthly_by_plan(fact: DataFrame, cfg: LakeConfig) -> DataFrame:
    out = (fact.groupBy("service_month", "plan_at_service")
               .agg(F.countDistinct("claim_id").alias("claims"),
                    F.countDistinct("member_key").alias("members_with_claims"),
                    F.sum("billed_amount").alias("billed_amount"),
                    F.sum("allowed_amount").alias("allowed_amount"),
                    F.sum("paid_amount").alias("paid_amount"),
                    F.avg(F.when(F.col("claim_status") == "DENIED", 1).otherwise(0)).alias("denial_rate")))
    write_table(out, cfg.path("gold", "agg_claims_monthly_by_plan"), cfg.table_format, "overwrite")
    return out


def agg_provider(fact: DataFrame, cfg: LakeConfig) -> DataFrame:
    out = (fact.groupBy("provider_npi")
               .agg(F.count("*").alias("claim_lines"),
                    F.sum("paid_amount").alias("paid_amount"),
                    F.avg(F.when(F.col("claim_status") == "DENIED", 1).otherwise(0)).alias("denial_rate")))
    write_table(out, cfg.path("gold", "agg_provider"), cfg.table_format, "overwrite")
    return out


def run(spark: SparkSession, cfg: LakeConfig) -> dict:
    fact = fact_claim(spark, cfg).cache()
    return {"fact_claim": fact.count(),
            "agg_claims_monthly_by_plan": agg_monthly_by_plan(fact, cfg).count(),
            "agg_provider": agg_provider(fact, cfg).count()}
