from datetime import date, timedelta

from pyspark.sql import functions as F

from cloud_analytics.jobs.gold import (genai_tokens_by_org_date, org_daily_usage_by_service, revenue_by_org_month,
                                       tickets_by_severity_date, top_services_by_org)

USAGE_SCHEMA = ("org_id string, org_name string, plan_tier string, event_date date, service string, "
                "cost_usd double, requests double, cpu_hours double, storage_gb_hours double, "
                "genai_tokens long, carbon_kg double, is_late_recovered boolean, schema_version int")


def _usage(spark):
    d = date(2026, 11, 1)
    rows = [
        ("o1", "Org 1", "pro", d, "compute", 1.0, None, 2.0, None, None, None, False, 1),
        ("o1", "Org 1", "pro", d, "compute", 2.0, None, 3.0, None, None, 0.1, True, 2),
        ("o1", "Org 1", "pro", d, "genai", 4.0, 100.0, None, None, 2000, 0.2, False, 2),
        ("o1", "Org 1", "pro", d, "genai", 1.0, 50.0, None, None, None, None, False, 1),
        ("o2", "Org 2", "free", d, "storage", 0.5, None, None, 300.0, None, None, False, 1),
    ]
    return spark.createDataFrame(rows, USAGE_SCHEMA)


def test_daily_mart_grain_and_sums(spark):
    out = {(r.org_id, r.service): r for r in org_daily_usage_by_service(_usage(spark)).collect()}
    assert len(out) == 3
    c = out[("o1", "compute")]
    assert (c.events, c.daily_cost_usd, c.cpu_hours, c.late_recovered_events) == (2, 3.0, 5.0, 1)
    assert c.carbon_kg == 0.1 and c.schema_v2_share == 0.5
    assert out[("o2", "storage")].genai_tokens is None  # not measured != 0


def test_genai_mart_cost_per_token_only_when_measured(spark):
    r = genai_tokens_by_org_date(_usage(spark)).collect()[0]
    assert (r.genai_tokens, r.genai_cost_usd, r.events, r.events_with_tokens) == (2000, 5.0, 2, 1)
    assert r.cost_per_1k_tokens_usd == 2.5 and r.tokens_measured


def test_top_services_rolling_window_and_rank(spark):
    start = date(2026, 11, 1)
    rows = [("o1", s, start + timedelta(days=i), c) for i in range(20) for s, c in (("a", 1.0), ("b", 2.0))]
    rows.append(("o1", "a", start + timedelta(days=19), 100.0))
    daily = spark.createDataFrame(rows, "org_id string, service string, usage_date date, daily_cost_usd double")
    top = top_services_by_org(daily, 14)
    last = {r.service: r for r in top.filter(F.col("as_of_date") == start + timedelta(days=19)).collect()}
    assert last["a"].rank == 1 and last["a"].cost_window_usd == 114.0 and last["a"].days_with_usage == 14
    assert last["b"].rank == 2 and last["b"].cost_window_usd == 28.0
    first = top.filter(F.col("as_of_date") == start).collect()
    assert {r.service: r.cost_window_usd for r in first} == {"a": 1.0, "b": 2.0}
    assert top.select("org_id", "as_of_date", "rank").distinct().count() == top.count()


def test_revenue_in_usd_with_credits_and_taxes(spark):
    billing = spark.createDataFrame(
        [("o1", "2026-09", "EUR", 1.1, "invoice", 100.0, 110.0, 11.0, 22.0, 121.0, False)],
        "org_id string, billing_month string, currency string, fx_rate_to_usd double, fx_source string, "
        "subtotal double, subtotal_usd double, credits_usd double, taxes_usd double, total_usd double, "
        "taxes_imputed boolean")
    daily = spark.createDataFrame([("o1", "2026-09", 50.0)], "org_id string, usage_month string, daily_cost_usd double")
    r = revenue_by_org_month(billing, daily).collect()[0]
    assert (r.month, r.revenue_usd, r.credits_usd, r.taxes_usd, r.usage_cost_usd) == ("2026-09", 121.0, 11.0,
                                                                                        22.0, 50.0)


def test_ticket_breach_rate(spark):
    t = spark.createDataFrame(
        [("critical", date(2026, 11, 1), "closed", True, 2), ("critical", date(2026, 11, 1), "open", False, None),
         ("low", date(2026, 11, 1), "closed", False, 5)],
        "severity string, created_date date, status string, sla_breached boolean, csat int"
    ).withColumn("resolution_days", F.lit(1))
    out = {r.severity: r for r in tickets_by_severity_date(t).collect()}
    assert (out["critical"].tickets, out["critical"].sla_breach_rate, out["critical"].open_tickets) == (2, 0.5, 1)
    assert out["critical"].avg_csat == 2.0
