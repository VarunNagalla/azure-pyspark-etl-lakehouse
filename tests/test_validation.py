from lakehouse.validation import Rule, apply_rules, flag_duplicates, flag_orphans, rule_metrics, split_valid


def test_rules_split_valid_and_quarantine(spark):
    df = spark.createDataFrame(
        [("C1", "PAID", 10.0, 1), ("C2", "BOGUS", 10.0, 2), ("C3", "PAID", -1.0, 3), (None, "PAID", 5.0, 4)],
        ["claim_id", "claim_status", "billed_amount", "ts"])
    checked = apply_rules(df, [Rule.not_null("claim_id"), Rule.non_negative("billed_amount"),
                               Rule.allowed_values("claim_status", ["PAID", "DENIED"])])
    valid, quarantine = split_valid(checked)
    assert [r.claim_id for r in valid.collect()] == ["C1"]
    errors = {r.ts: r._dq_errors for r in quarantine.collect()}
    assert errors == {2: ["allowed_values:claim_status"], 3: ["non_negative:billed_amount"],
                      4: ["not_null:claim_id"]}


def test_duplicates_keep_first_copy(spark):
    df = spark.createDataFrame([("C1", 1), ("C1", 2), ("C2", 1)], ["claim_id", "ts"])
    checked = flag_duplicates(apply_rules(df, []), ["claim_id"], "ts")
    valid, quarantine = split_valid(checked)
    assert sorted((r.claim_id, r.ts) for r in valid.collect()) == [("C1", 1), ("C2", 1)]
    assert quarantine.first()._dq_errors == ["duplicate:claim_id"]


def test_orphans_and_metrics(spark):
    parent = spark.createDataFrame([("a",)], ["member_key"])
    df = spark.createDataFrame([("C1", "a"), ("C2", "zzz")], ["claim_id", "member_key"])
    checked = flag_orphans(apply_rules(df, []), "member_key", parent, "member_key")
    m = rule_metrics(checked, "claims", "2025-01-01").collect()
    assert [(r.rule, r.failed_rows, r.total_rows) for r in m] == [("orphan:member_key", 1, 2)]
