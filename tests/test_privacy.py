import pytest

from lakehouse.privacy import assert_no_direct_identifiers, deidentify_members


def members(spark):
    return spark.createDataFrame(
        [("M000001", "Alex", "Rivera", "1980-05-02", "F", "312-555-0101", "60614", "PPO Gold")],
        ["member_id", "first_name", "last_name", "dob", "gender", "phone", "zip", "plan_name"])


def test_direct_identifiers_removed_and_generalized(spark):
    out = deidentify_members(members(spark), "salt-a")
    assert set(out.columns) == {"member_key", "birth_year", "zip3", "gender", "plan_name"}
    row = out.first()
    assert row.birth_year == 1980 and row.zip3 == "606" and len(row.member_key) == 64
    assert_no_direct_identifiers(out)


def test_hash_is_deterministic_and_salt_dependent(spark):
    a1 = deidentify_members(members(spark), "salt-a").first().member_key
    a2 = deidentify_members(members(spark), "salt-a").first().member_key
    b = deidentify_members(members(spark), "salt-b").first().member_key
    assert a1 == a2 != b


def test_guard_raises_on_leak(spark):
    with pytest.raises(ValueError):
        assert_no_direct_identifiers(members(spark))
