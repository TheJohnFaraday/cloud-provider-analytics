"""Gold -> Cassandra/AstraDB upserts, with row counts before and after (idempotency evidence)."""
from __future__ import annotations

import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ..config import Settings
from ..logging_utils import get_logger, log_event
from ..metadata import RunContext
from ..serving import cassandra

log = get_logger("serving_load")

# table -> (gold mart, columns, optional transformation)
TABLES = {
    "org_daily_usage_by_service": ("org_daily_usage_by_service",
                                   ["org_id", "usage_date", "service", "org_name", "plan_tier", "events",
                                    "daily_cost_usd", "requests", "cpu_hours", "storage_gb_hours", "genai_tokens",
                                    "carbon_kg", "late_recovered_events"], None),
    "top_services_by_org_14d": ("top_services_by_org_14d",
                                ["org_id", "as_of_date", "rank", "service", "cost_window_usd", "days_with_usage",
                                 "window_days"], None),
    "tickets_by_severity_date": ("tickets_by_severity_date",
                                 ["severity", "date", "tickets", "open_tickets", "sla_breached", "sla_breach_rate",
                                  "avg_csat", "csat_responses", "avg_resolution_days"], None),
    "tickets_by_org_date": ("tickets_by_org_date",
                            ["org_id", "severity", "date", "tickets", "open_tickets", "sla_breached",
                             "sla_breach_rate", "avg_csat", "csat_responses", "avg_resolution_days"], None),
    "revenue_by_org_month": ("revenue_by_org_month",
                             ["org_id", "month", "currency", "fx_rate_to_usd", "fx_source", "subtotal_local",
                              "subtotal_usd", "credits_usd", "taxes_usd", "revenue_usd", "usage_cost_usd",
                              "invoices", "taxes_imputed"], None),
    "revenue_by_month": ("revenue_by_month",
                         ["scope", "month", "subtotal_usd", "credits_usd", "taxes_usd", "revenue_usd", "orgs",
                          "invoices"], lambda df: df.withColumn("scope", F.lit("all"))),
    "genai_tokens_by_org_date": ("genai_tokens_by_org_date",
                                 ["org_id", "date", "genai_tokens", "genai_requests", "genai_cost_usd",
                                  "cost_per_1k_tokens_usd", "carbon_kg", "tokens_measured"], None),
    "cost_anomaly_mart": ("cost_anomaly_mart",
                          ["org_id", "usage_date", "service", "daily_cost_usd", "expected_cost_usd", "cost_delta_usd",
                           "anomaly_score", "robust_z", "zscore", "is_anomaly", "anomaly_method"], None),
    "cost_anomalies_by_month": ("cost_anomaly_mart",
                                ["usage_month", "usage_date", "org_id", "service", "daily_cost_usd",
                                 "expected_cost_usd", "anomaly_score"], lambda df: df.filter("is_anomaly")),
}


def table_counts(settings: Settings, tables) -> dict:
    cluster, session = cassandra.connect()
    try:
        return {t: cassandra.count_rows(session, settings.keyspace, t) for t in tables}
    finally:
        cluster.shutdown()


def run(spark: SparkSession, settings: Settings) -> dict:
    concurrency = settings.section("serving")["write_concurrency"]
    with RunContext(settings, "serving_load") as ctx:
        cassandra.create_schema(settings)
        before = table_counts(settings, TABLES)
        sent = {}
        for table, (mart, cols, transform) in TABLES.items():
            path = settings.zone("gold", mart)
            ctx.add_input(path)
            df = spark.read.parquet(path)
            if transform:
                df = transform(df)
            sent[table] = cassandra.upsert_dataframe(df, settings.keyspace, table, cols, concurrency)
            log_event(log, "table loaded", table=table, rows_sent=sent[table])
        after = table_counts(settings, TABLES)
        report = {t: {"gold_rows_sent": sent[t], "cassandra_rows_before": before[t],
                      "cassandra_rows_after": after[t]} for t in TABLES}
        ctx.metric("tables", report)
        ctx.add_output("cassandra." + settings.keyspace, f"cassandra://{settings.keyspace}",
                       rows=sum(after.values()))
        out = settings.path("evidence") / "serving"
        out.mkdir(parents=True, exist_ok=True)
        (out / "load_report.json").write_text(json.dumps(report, indent=2))
        mismatched = {t: r for t, r in report.items() if r["gold_rows_sent"] != r["cassandra_rows_after"]}
        if mismatched:
            raise RuntimeError(f"Cassandra row counts do not match Gold: {mismatched}")
    return report
