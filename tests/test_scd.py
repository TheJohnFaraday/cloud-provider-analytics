from datetime import date

from cloud_analytics.transforms.scd import OPEN_END, scd2_merge

SCHEMA = "org_id string, plan_tier string, industry string"


def _snap(spark, rows):
    return spark.createDataFrame(rows, SCHEMA)


def test_initial_load_opens_every_row(spark):
    dim = scd2_merge(None, _snap(spark, [("o1", "pro", "saas"), ("o2", "free", "retail")]), "org_id",
                     ["plan_tier", "industry"], date(2026, 9, 1))
    rows = dim.collect()
    assert all(r.is_current and r.valid_to == OPEN_END and r.valid_from == date(2026, 9, 1) for r in rows)


def test_same_snapshot_is_idempotent(spark):
    snap = _snap(spark, [("o1", "pro", "saas"), ("o2", "free", "retail")])
    first = scd2_merge(None, snap, "org_id", ["plan_tier", "industry"], date(2026, 9, 1)).cache()
    second = scd2_merge(first, snap, "org_id", ["plan_tier", "industry"], date(2026, 10, 1))
    assert sorted(map(tuple, first.collect())) == sorted(map(tuple, second.collect()))


def test_change_closes_old_version_and_opens_new(spark):
    first = scd2_merge(None, _snap(spark, [("o1", "pro", "saas"), ("o2", "free", "retail")]), "org_id",
                       ["plan_tier", "industry"], date(2026, 9, 1)).cache()
    second = scd2_merge(first, _snap(spark, [("o1", "enterprise", "saas"), ("o2", "free", "retail"),
                                             ("o3", "starter", "media")]),
                        "org_id", ["plan_tier", "industry"], date(2026, 10, 1)).collect()
    o1 = sorted([r for r in second if r.org_id == "o1"], key=lambda r: r.valid_from)
    assert [(r.plan_tier, r.is_current) for r in o1] == [("pro", False), ("enterprise", True)]
    assert o1[0].valid_to == date(2026, 9, 30)
    assert len([r for r in second if r.org_id == "o2"]) == 1
    assert [r.is_current for r in second if r.org_id == "o3"] == [True]


def test_missing_key_stays_open(spark):
    first = scd2_merge(None, _snap(spark, [("o1", "pro", "saas"), ("o2", "free", "retail")]), "org_id",
                       ["plan_tier", "industry"], date(2026, 9, 1)).cache()
    second = scd2_merge(first, _snap(spark, [("o1", "pro", "saas")]), "org_id", ["plan_tier", "industry"],
                        date(2026, 10, 1)).collect()
    assert [r.is_current for r in second if r.org_id == "o2"] == [True]
