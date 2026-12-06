from datetime import date, timedelta

from cloud_analytics.transforms.anomaly import evaluate, score_daily_costs


def _series(spark, values, org="o1", service="compute"):
    start = date(2026, 9, 1)
    rows = [(org, service, start + timedelta(days=i), float(v)) for i, v in enumerate(values)]
    return spark.createDataFrame(rows, "org_id string, service string, usage_date date, daily_cost_usd double")


def test_spike_is_flagged_by_mad_and_normal_days_are_not(spark):
    values = [10, 11, 9, 10, 12, 10, 11, 9, 10, 11, 10, 9, 12, 10, 11, 80, 10, 11, 9, 10]
    out = {r.usage_date.day: r for r in score_daily_costs(_series(spark, values), min_history_days=7).collect()}
    assert out[16].is_anomaly and out[16].anomaly_score > 3.5
    assert sum(r.is_anomaly for r in out.values()) == 1


def test_short_history_is_never_flagged(spark):
    out = score_daily_costs(_series(spark, [1, 1, 1, 50]), min_history_days=7).collect()
    assert not any(r.is_anomaly for r in out)


def test_flat_series_with_zero_mad_stays_finite(spark):
    values = [5] * 15 + [40]
    out = {r.usage_date.day: r for r in score_daily_costs(_series(spark, values), min_history_days=7).collect()}
    assert out[16].is_anomaly
    assert out[1].robust_z is None  # no baseline yet
    assert out[2].robust_z == 0


def test_evaluate_precision_recall(spark):
    values = [10, 11, 9, 10, 12, 10, 11, 9, 10, 11, 10, 9, 12, 10, 11, 80, 10, 11, 9, 10]
    scored = score_daily_costs(_series(spark, values), min_history_days=7)
    truth = spark.createDataFrame([("o1", "compute", date(2026, 9, 16)), ("o1", "compute", date(2026, 9, 3))],
                                  "org_id string, service string, usage_date date")
    m = evaluate(scored, truth, "flag_mad")
    assert (m["tp"], m["fp"], m["fn"]) == (1, 0, 1)
    assert m["precision"] == 1.0 and m["recall"] == 0.5
