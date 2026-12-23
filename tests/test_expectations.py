import pytest

from lakehouse.expectations import ExpectationFailed, Rule, apply_expectations


def frame(spark):
    return spark.createDataFrame([(1, 10), (2, -5), (3, None), (4, 200)], "id INT, amount INT")


def by_rule(result):
    return {c["rule"]: c for c in result.counts}


def test_expect_keeps_rows_and_records_the_warning(spark):
    res = apply_expectations(frame(spark), [Rule("positive", "amount > 0", "expect")])
    rows = {r["id"]: r["dq_warnings"] for r in res.passed.collect()}
    assert len(rows) == 4 and res.quarantined_rows == 0
    assert rows[2] == ["positive"] and rows[1] == []
    assert by_rule(res)["positive"]["failed"] == 2


def test_drop_sends_failing_rows_to_quarantine(spark):
    res = apply_expectations(frame(spark), [Rule("positive", "amount > 0", "drop")])
    assert sorted(r["id"] for r in res.passed.collect()) == [1, 4]
    q = {r["id"]: r["failed_rules"] for r in res.quarantined.collect()}
    assert q == {2: ["positive"], 3: ["positive"]}
    assert by_rule(res)["positive"]["dropped"] == 2


def test_null_result_counts_as_a_failure(spark):
    res = apply_expectations(frame(spark), [Rule("small", "amount < 100", "drop")])
    assert {r["id"] for r in res.quarantined.collect()} == {3, 4}


def test_fail_rule_stops_the_run(spark):
    with pytest.raises(ExpectationFailed) as e:
        apply_expectations(frame(spark), [Rule("present", "amount IS NOT NULL", "fail")])
    assert e.value.failures == {"present": 1}


def test_row_failing_2_drop_rules_is_quarantined_once(spark):
    rules = [Rule("positive", "amount > 0", "drop"), Rule("not_minus_5", "amount <> -5", "drop")]
    res = apply_expectations(frame(spark), rules)
    c = by_rule(res)
    assert c["positive"]["dropped"] == 2 and c["not_minus_5"]["dropped"] == 2
    assert res.quarantined_rows == 2
    q = {r["id"]: r["failed_rules"] for r in res.quarantined.collect()}
    assert q[2] == ["positive", "not_minus_5"]


def test_passed_plus_failed_equals_rows_for_every_rule(spark):
    rules = [Rule("a", "amount > 0", "expect"), Rule("b", "amount < 100", "drop")]
    res = apply_expectations(frame(spark), rules)
    assert all(c["passed"] + c["failed"] == c["rows"] == 4 for c in res.counts)


def test_bad_rule_definitions_are_rejected(spark):
    with pytest.raises(ValueError):
        Rule("x", "amount > 0", "warn")
    with pytest.raises(ValueError):
        apply_expectations(frame(spark), [Rule("x", "amount > 0"), Rule("x", "amount < 9")])
