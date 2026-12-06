from pyspark.sql import functions as F

from cloud_analytics.transforms.quality import Rule, apply_rules, flag_report, rule_report


def _events(spark):
    rows = [("e1", 1.0, "hours", 0.5), (None, 1.0, "hours", 0.5), ("e3", 2.0, None, 0.5),
            ("e4", None, None, -3.0), ("e5", 1.0, "hours", -0.005)]
    return spark.createDataFrame(rows, "event_id string, value double, unit string, cost double")


def _rules():
    return [
    Rule("event_id_not_null", F.col("event_id").isNotNull()),
    Rule("unit_not_null_when_value", F.col("value").isNull() | F.col("unit").isNotNull()),
    Rule("cost_min_threshold", F.col("cost") >= -0.01),
    Rule("small_negative_cost", F.col("cost") >= 0, "flag"),
    ]


def test_apply_rules_splits_valid_and_quarantine(spark):
    valid, quarantine = apply_rules(_events(spark), _rules())
    assert sorted(r.event_id for r in valid.collect()) == ["e1", "e5"]
    failed = {r.event_id: r.dq_failed_rules for r in quarantine.collect()}
    assert failed == {None: ["event_id_not_null"], "e3": ["unit_not_null_when_value"],
                      "e4": ["cost_min_threshold"]}


def test_flag_rules_do_not_block(spark):
    valid, _ = apply_rules(_events(spark), _rules())
    flags = {r.event_id: r.dq_small_negative_cost for r in valid.collect()}
    assert flags == {"e1": False, "e5": True}


def test_reports_count_failures(spark):
    df = _events(spark)
    valid, quarantine = apply_rules(df, _rules())
    report = {r["rule"]: r["failed"] for r in rule_report(quarantine, _rules(), df.count(), "t")}
    assert report == {"event_id_not_null": 1, "unit_not_null_when_value": 1, "cost_min_threshold": 1}
    assert flag_report(valid, _rules(), "t")[0]["failed"] == 1


def test_null_check_result_is_treated_as_failure(spark):
    df = spark.createDataFrame([("a", None)], "id string, cost double")
    valid, quarantine = apply_rules(df, [Rule("cost_min", F.col("cost") >= 0)])
    assert valid.count() == 0 and quarantine.count() == 1
