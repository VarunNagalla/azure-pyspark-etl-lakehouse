from datetime import date

from pyspark.sql import functions as F

from lakehouse import pipeline
from lakehouse.config import LakeConfig
from lakehouse.generator import generate
from lakehouse.tables import read_table


def test_end_to_end_two_batches(spark, tmp_path):
    generate(tmp_path / "landing", date(2025, 1, 1), days=2, members=80, claims_per_day=60)
    cfg = LakeConfig(str(tmp_path / "landing"), str(tmp_path / "lake"))
    pipeline.run(cfg, ["2025-01-01", "2025-01-02"], spark=spark)

    # 5 injected bad rows per batch are quarantined with the expected reasons
    q = read_table(spark, cfg.path("silver", "quarantine_claims"))
    assert q.count() == 10
    reasons = {e for r in q.select("_dq_errors").collect() for e in r._dq_errors}
    assert {"duplicate:claim_id+claim_line", "not_null:member_key", "non_negative:billed_amount",
            "allowed_values:claim_status", "orphan:member_key"} <= reasons

    # silver claims are unique and gold carries no direct identifiers
    s = read_table(spark, cfg.path("silver", "claims"))
    assert s.count() == s.select("claim_id", "claim_line").distinct().count() == 120
    fact = read_table(spark, cfg.path("gold", "fact_claim"))
    for col in ("member_id", "first_name", "last_name", "phone", "dob", "zip"):
        assert col not in fact.columns
    assert fact.filter(F.col("plan_at_service").isNull()).count() == 0

    # SCD2: exactly one current row per member
    dim = read_table(spark, cfg.path("silver", "dim_member_scd2"))
    assert dim.filter("is_current").count() == dim.select("member_key").distinct().count() == 80
    assert dim.count() > 80  # day 2 changes created history


def test_rerunning_latest_batch_is_idempotent(spark, tmp_path):
    generate(tmp_path / "landing", date(2025, 1, 1), days=2, members=50, claims_per_day=40)
    cfg = LakeConfig(str(tmp_path / "landing"), str(tmp_path / "lake"))
    first = pipeline.run(cfg, ["2025-01-01", "2025-01-02"], spark=spark)[-1]
    again = pipeline.run(cfg, ["2025-01-02"], spark=spark)[-1]
    assert first["silver"] == again["silver"]
    assert first["gold"] == again["gold"]
