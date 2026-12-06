"""Silver -> Gold business marts (FinOps, Support, Product/GenAI).

Reference marts of the assignment keep their names and grain; extra marts are
query-shaped projections needed by Cassandra (ADR-016):
  org_daily_usage_by_service  (org_id, usage_date, service)      FinOps
  revenue_by_org_month        (org_id, month)                    FinOps
  revenue_by_month            (month)                            FinOps, platform total
  cost_anomaly_mart           (org_id, usage_date, service)      FinOps
  top_services_by_org_14d     (org_id, as_of_date, rank)         FinOps, query 2
  tickets_by_org_date         (org_id, date, severity)           Support
  tickets_by_severity_date    (severity, date)                   Support, query 3
  genai_tokens_by_org_date    (org_id, date)                     Product/GenAI
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from ..config import Settings
from ..io import replace_dataset
from ..logging_utils import get_logger, log_event
from ..metadata import RunContext
from ..transforms.anomaly import score_daily_costs

log = get_logger("gold")


def org_daily_usage_by_service(usage: DataFrame) -> DataFrame:
    return (usage.groupBy("org_id", F.col("event_date").alias("usage_date"), "service")
            .agg(F.first("org_name", ignorenulls=True).alias("org_name"),
                 F.first("plan_tier", ignorenulls=True).alias("plan_tier"),
                 F.count("*").alias("events"),
                 F.round(F.sum("cost_usd"), 6).alias("daily_cost_usd"),
                 F.round(F.sum("requests"), 2).alias("requests"),
                 F.round(F.sum("cpu_hours"), 4).alias("cpu_hours"),
                 F.round(F.sum("storage_gb_hours"), 4).alias("storage_gb_hours"),
                 F.sum("genai_tokens").alias("genai_tokens"),
                 F.round(F.sum("carbon_kg"), 6).alias("carbon_kg"),
                 F.sum(F.col("is_late_recovered").cast("int")).alias("late_recovered_events"),
                 F.round(F.avg((F.col("schema_version") == 2).cast("double")), 4).alias("schema_v2_share"))
            .withColumn("usage_month", F.date_format("usage_date", "yyyy-MM")))


def top_services_by_org(daily: DataFrame, window_days: int) -> DataFrame:
    """Rolling `window_days` cost per (org, service) for every as_of_date, ranked.
    Each daily row contributes to the as_of dates [usage_date, usage_date + window_days - 1]."""
    last = daily.agg(F.max("usage_date")).collect()[0][0]
    spread = (daily.select("org_id", "service", "usage_date", "daily_cost_usd")
              .withColumn("as_of_date", F.explode(F.sequence(
                  F.col("usage_date"),
                  F.least(F.date_add("usage_date", window_days - 1), F.lit(last).cast("date"))))))
    agg = (spread.groupBy("org_id", "as_of_date", "service")
           .agg(F.round(F.sum("daily_cost_usd"), 4).alias("cost_window_usd"),
                F.countDistinct("usage_date").alias("days_with_usage")))
    w = Window.partitionBy("org_id", "as_of_date").orderBy(F.desc("cost_window_usd"), "service")
    return (agg.withColumn("rank", F.row_number().over(w))
            .withColumn("window_days", F.lit(window_days))
            .withColumn("as_of_month", F.date_format("as_of_date", "yyyy-MM")))


def revenue_by_org_month(billing: DataFrame, daily: DataFrame) -> DataFrame:
    usage_month = (daily.groupBy("org_id", F.col("usage_month").alias("month"))
                   .agg(F.round(F.sum("daily_cost_usd"), 2).alias("usage_cost_usd")))
    return (billing.groupBy("org_id", F.col("billing_month").alias("month"))
            .agg(F.first("currency").alias("currency"),
                 F.round(F.avg("fx_rate_to_usd"), 8).alias("fx_rate_to_usd"),
                 F.first("fx_source").alias("fx_source"),
                 F.round(F.sum("subtotal"), 2).alias("subtotal_local"),
                 F.round(F.sum("subtotal_usd"), 2).alias("subtotal_usd"),
                 F.round(F.sum("credits_usd"), 2).alias("credits_usd"),
                 F.round(F.sum("taxes_usd"), 2).alias("taxes_usd"),
                 F.round(F.sum("total_usd"), 2).alias("revenue_usd"),
                 F.count("*").alias("invoices"),
                 F.max(F.col("taxes_imputed").cast("int")).cast("boolean").alias("taxes_imputed"))
            .join(usage_month, ["org_id", "month"], "left"))


def revenue_by_month(rev: DataFrame) -> DataFrame:
    return (rev.groupBy("month")
            .agg(F.round(F.sum("subtotal_usd"), 2).alias("subtotal_usd"),
                 F.round(F.sum("credits_usd"), 2).alias("credits_usd"),
                 F.round(F.sum("taxes_usd"), 2).alias("taxes_usd"),
                 F.round(F.sum("revenue_usd"), 2).alias("revenue_usd"),
                 F.countDistinct("org_id").alias("orgs"),
                 F.sum("invoices").alias("invoices")))


def _ticket_metrics():
    return [F.count("*").alias("tickets"),
            F.sum((F.col("status") == "open").cast("int")).alias("open_tickets"),
            F.sum(F.col("sla_breached").cast("int")).alias("sla_breached"),
            F.round(F.avg(F.col("sla_breached").cast("double")), 4).alias("sla_breach_rate"),
            F.round(F.avg("csat"), 3).alias("avg_csat"),
            F.count("csat").alias("csat_responses"),
            F.round(F.avg("resolution_days"), 2).alias("avg_resolution_days")]


def tickets_by_org_date(tickets: DataFrame) -> DataFrame:
    return tickets.groupBy("org_id", F.col("created_date").alias("date"), "severity").agg(*_ticket_metrics())


def tickets_by_severity_date(tickets: DataFrame) -> DataFrame:
    return tickets.groupBy("severity", F.col("created_date").alias("date")).agg(*_ticket_metrics())


def genai_tokens_by_org_date(usage: DataFrame) -> DataFrame:
    g = usage.filter(F.col("service") == "genai")
    return (g.groupBy("org_id", F.col("event_date").alias("date"))
            .agg(F.sum("genai_tokens").alias("genai_tokens"),
                 F.round(F.sum("requests"), 2).alias("genai_requests"),
                 F.round(F.sum("cost_usd"), 6).alias("genai_cost_usd"),
                 F.round(F.sum("carbon_kg"), 6).alias("carbon_kg"),
                 F.count("genai_tokens").alias("events_with_tokens"),
                 F.count("*").alias("events"))
            # cost per 1k tokens only when tokens were measured (schema v2)
            .withColumn("cost_per_1k_tokens_usd",
                        F.when(F.col("genai_tokens") > 0,
                               F.round(F.col("genai_cost_usd") / F.col("genai_tokens") * 1000, 6)))
            .withColumn("tokens_measured", F.col("events_with_tokens") > 0))


def run(spark: SparkSession, settings: Settings) -> dict:
    an = settings.section("anomaly")
    window_days = settings.section("serving")["top_n_window_days"]
    counts = {}
    with RunContext(settings, "gold") as ctx:
        usage = spark.read.parquet(settings.zone("silver", "usage_events"))
        tickets = spark.read.parquet(settings.zone("silver", "support_tickets"))
        billing = spark.read.parquet(settings.zone("silver", "billing_monthly"))
        for t in ("usage_events", "support_tickets", "billing_monthly"):
            ctx.add_input(settings.zone("silver", t))

        daily = org_daily_usage_by_service(usage).cache()
        rev = revenue_by_org_month(billing, daily).cache()
        anomalies = score_daily_costs(daily.select("org_id", "usage_date", "service", "org_name",
                                                   "daily_cost_usd", "usage_month"),
                                      mad_threshold=an["mad_threshold"], zscore_threshold=an["zscore_threshold"],
                                      percentile=an["percentile"], min_history_days=an["min_history_days"],
                                      trailing_days=an["trailing_days"],
                                      method=an["method"])
        s_usage, s_tickets, s_billing = (settings.zone("silver", t) for t in
                                         ("usage_events", "support_tickets", "billing_monthly"))
        g_daily = settings.zone("gold", "org_daily_usage_by_service")
        g_rev = settings.zone("gold", "revenue_by_org_month")
        # name -> (dataframe, partition columns, lineage sources)
        marts = {
            "org_daily_usage_by_service": (daily, ["usage_month"], [s_usage]),
            "revenue_by_org_month": (rev, None, [s_billing, g_daily]),
            "revenue_by_month": (revenue_by_month(rev), None, [g_rev]),
            "cost_anomaly_mart": (anomalies, ["usage_month"], [g_daily]),
            "top_services_by_org_14d": (top_services_by_org(daily, window_days), ["as_of_month"], [g_daily]),
            "tickets_by_org_date": (tickets_by_org_date(tickets), None, [s_tickets]),
            "tickets_by_severity_date": (tickets_by_severity_date(tickets), None, [s_tickets]),
            "genai_tokens_by_org_date": (genai_tokens_by_org_date(usage), None, [s_usage]),
        }
        for name, (df, parts, sources) in marts.items():
            path = settings.zone("gold", name)
            replace_dataset(df, path, parts)
            n = spark.read.parquet(path).count()
            counts[name] = n
            ctx.add_output(f"gold.{name}", path, rows=n, sources=sources)
        flagged = spark.read.parquet(settings.zone("gold", "cost_anomaly_mart")).filter("is_anomaly").count()
        ctx.metric("anomalies_flagged", flagged)
        ctx.metric("mart_rows", counts)
        log_event(log, "gold marts built", anomalies_flagged=flagged, **counts)
    return counts
