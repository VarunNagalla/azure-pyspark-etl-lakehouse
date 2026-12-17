"""Print a quick tour of the lake after a local run (counts, DQ metrics, SCD2 history)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from pyspark.sql import functions as F

from lakehouse.config import LakeConfig
from lakehouse.spark import get_spark
from lakehouse.tables import read_table

cfg = LakeConfig()
spark = get_spark("show-tables")


def t(layer, name):
    return read_table(spark, cfg.path(layer, name))


print("\n== Row counts")
for layer, name in [("bronze", "claims"), ("silver", "claims"), ("silver", "quarantine_claims"),
                    ("silver", "dim_member_scd2"), ("silver", "encounters"),
                    ("silver", "encounter_diagnoses"), ("gold", "fact_claim"),
                    ("gold", "agg_claims_monthly_by_plan"), ("gold", "agg_provider")]:
    print(f"{layer + '.' + name:<34}{t(layer, name).count():>8,}")

print("\n== Data-quality metrics (silver.dq_metrics)")
t("silver", "dq_metrics").orderBy("batch_date", "rule").show(truncate=False)

print("== SCD2 history for one member whose plan changed")
dim = t("silver", "dim_member_scd2")
changed = dim.groupBy("member_key").count().filter("count > 1").select("member_key").limit(1)
(dim.join(changed, "member_key")
    .select(F.substring("member_key", 1, 12).alias("member_key_prefix"), "plan_name", "zip3",
            "effective_from", "effective_to", "is_current")
    .orderBy("effective_from").show(truncate=False))

print("== gold.agg_claims_monthly_by_plan")
(t("gold", "agg_claims_monthly_by_plan").orderBy("service_month", "plan_at_service")
    .withColumn("denial_rate", F.round("denial_rate", 3)).show(20, truncate=False))
spark.stop()
