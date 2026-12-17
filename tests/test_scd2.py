from datetime import date

from lakehouse.scd2 import apply_scd2

COLS = ["member_key", "plan_name", "zip3"]
TRACKED = ["plan_name", "zip3"]


def snap(spark, rows):
    return spark.createDataFrame(rows, COLS)


def as_set(df):
    return {(r.member_key, r.plan_name, str(r.effective_from), str(r.effective_to), r.is_current)
            for r in df.collect()}


def test_initial_load_opens_one_current_version(spark):
    dim = apply_scd2(None, snap(spark, [("a", "PPO", "606"), ("b", "HMO", "604")]), "member_key", TRACKED, "2025-01-01")
    assert dim.count() == 2
    assert all(r.is_current and r.effective_to == date(9999, 12, 31) for r in dim.collect())


def test_change_closes_old_and_opens_new(spark):
    d1 = apply_scd2(None, snap(spark, [("a", "PPO", "606"), ("b", "HMO", "604")]), "member_key", TRACKED, "2025-01-01")
    d2 = apply_scd2(d1, snap(spark, [("a", "HMO", "606"), ("b", "HMO", "604"), ("c", "PPO", "600")]),
                    "member_key", TRACKED, "2025-01-02")
    assert as_set(d2) == {
        ("a", "PPO", "2025-01-01", "2025-01-01", False),
        ("a", "HMO", "2025-01-02", "9999-12-31", True),
        ("b", "HMO", "2025-01-01", "9999-12-31", True),
        ("c", "PPO", "2025-01-02", "9999-12-31", True),
    }


def test_rerun_same_snapshot_is_idempotent(spark):
    s = snap(spark, [("a", "PPO", "606")])
    d1 = apply_scd2(None, s, "member_key", TRACKED, "2025-01-01")
    d2 = apply_scd2(d1, s, "member_key", TRACKED, "2025-01-01")
    assert as_set(d1) == as_set(d2)


def test_history_is_preserved_across_multiple_changes(spark):
    d = apply_scd2(None, snap(spark, [("a", "PPO", "606")]), "member_key", TRACKED, "2025-01-01")
    d = apply_scd2(d, snap(spark, [("a", "HMO", "606")]), "member_key", TRACKED, "2025-01-02")
    d = apply_scd2(d, snap(spark, [("a", "HMO", "604")]), "member_key", TRACKED, "2025-01-03")
    assert d.count() == 3
    assert d.filter("is_current").count() == 1
    assert d.filter("is_current").first().zip3 == "604"
