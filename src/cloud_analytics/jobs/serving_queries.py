"""Runs the five mandatory queries (plus variants) against Cassandra/AstraDB and
stores CQL, parameters, latency and results under evidence/queries/.

It also writes cql/queries.cql with the same statements and literal parameters,
so the results can be reproduced from cqlsh (`make cqlsh-queries`).
"""
from __future__ import annotations

import json
import time
from datetime import date, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ..config import REPO_ROOT, Settings
from ..logging_utils import get_logger, log_event
from ..metadata import RunContext
from ..serving import cassandra

log = get_logger("serving_queries")


def pick_parameters(spark: SparkSession, settings: Settings) -> dict:
    """Demo parameters: configured values or, if null, derived from Gold
    (last usage date; highest-cost org that has measured GenAI tokens)."""
    q = settings.section("queries")
    daily = spark.read.parquet(settings.zone("gold", "org_daily_usage_by_service"))
    as_of = q.get("as_of_date") or daily.agg(F.max("usage_date")).collect()[0][0]
    as_of = date.fromisoformat(str(as_of))
    org = q.get("org_id")
    if not org:
        genai = (spark.read.parquet(settings.zone("gold", "genai_tokens_by_org_date"))
                 .filter("genai_tokens > 0").select("org_id").distinct())
        org = (daily.join(genai, "org_id").groupBy("org_id").agg(F.sum("daily_cost_usd").alias("c"))
               .orderBy(F.desc("c"), "org_id").first()["org_id"])
    tickets_from = as_of - timedelta(days=int(q["tickets_window_days"]) - 1)
    # Q3b is a per-org drill-down: most orgs have no critical ticket in a 30-day
    # window, so it uses the org with the most critical tickets there.
    ticket_org = (spark.read.parquet(settings.zone("gold", "tickets_by_org_date"))
                  .filter((F.col("severity") == "critical") & F.col("date").between(tickets_from, as_of))
                  .groupBy("org_id").agg(F.sum("tickets").alias("t"))
                  .orderBy(F.desc("t"), "org_id").first())
    return {"org_id": org, "as_of": as_of, "top_n": int(q["top_n"]), "tickets_from": tickets_from,
            "ticket_org_id": q.get("ticket_org_id") or (ticket_org["org_id"] if ticket_org else org),
            "month": as_of.strftime("%Y-%m")}


def build_queries(ks: str, p: dict) -> list[dict]:
    week_from = p["as_of"] - timedelta(days=6)
    two_weeks_from = p["as_of"] - timedelta(days=13)
    return [
        {"id": "Q1", "name": "daily_cost_requests_by_org_service",
         "question": "Costos y requests diarios por organización y servicio en un rango de fechas",
         "cql": f"SELECT usage_date, service, daily_cost_usd, requests, cpu_hours, storage_gb_hours, events "
                f"FROM {ks}.org_daily_usage_by_service WHERE org_id = %s AND usage_date >= %s AND usage_date <= %s",
         "params": [p["org_id"], week_from, p["as_of"]]},
        {"id": "Q2", "name": "top_services_by_cost_14d",
         "question": f"Top-{p['top_n']} servicios por costo acumulado en los últimos 14 días para una organización",
         "cql": f"SELECT rank, service, cost_window_usd, days_with_usage FROM {ks}.top_services_by_org_14d "
                f"WHERE org_id = %s AND as_of_date = %s LIMIT {p['top_n']}",
         "params": [p["org_id"], p["as_of"]]},
        {"id": "Q3", "name": "critical_tickets_sla_breach_30d",
         "question": "Evolución de tickets críticos y tasa de SLA breach por día (últimos 30 días)",
         "cql": f"SELECT date, tickets, open_tickets, sla_breached, sla_breach_rate, avg_csat "
                f"FROM {ks}.tickets_by_severity_date WHERE severity = %s AND date >= %s AND date <= %s",
         "params": ["critical", p["tickets_from"], p["as_of"]]},
        {"id": "Q3b", "name": "critical_tickets_sla_breach_30d_by_org",
         "question": "Variante por organización de Q3 (misma métrica, grano org_id/date/severity)",
         "cql": f"SELECT date, tickets, sla_breached, sla_breach_rate, avg_csat FROM {ks}.tickets_by_org_date "
                f"WHERE org_id = %s AND severity = %s AND date >= %s AND date <= %s",
         "params": [p["ticket_org_id"], "critical", p["tickets_from"], p["as_of"]]},
        {"id": "Q4", "name": "monthly_revenue_usd_by_org",
         "question": "Revenue mensual con créditos e impuestos aplicados, normalizado a USD (por organización)",
         "cql": f"SELECT month, currency, fx_rate_to_usd, subtotal_usd, credits_usd, taxes_usd, revenue_usd, "
                f"usage_cost_usd FROM {ks}.revenue_by_org_month WHERE org_id = %s",
         "params": [p["org_id"]]},
        {"id": "Q4b", "name": "monthly_revenue_usd_platform",
         "question": "Revenue mensual de la plataforma, normalizado a USD",
         "cql": f"SELECT month, subtotal_usd, credits_usd, taxes_usd, revenue_usd, orgs, invoices "
                f"FROM {ks}.revenue_by_month WHERE scope = %s",
         "params": ["all"]},
        {"id": "Q5", "name": "genai_tokens_cost_by_day",
         "question": "Tokens GenAI y costo estimado por día (cuando existan)",
         "cql": f"SELECT date, genai_tokens, genai_requests, genai_cost_usd, cost_per_1k_tokens_usd, tokens_measured "
                f"FROM {ks}.genai_tokens_by_org_date WHERE org_id = %s AND date >= %s AND date <= %s",
         "params": [p["org_id"], two_weeks_from, p["as_of"]]},
        {"id": "X1", "name": "cost_anomalies_current_month",
         "question": "Extra FinOps: anomalías de costo detectadas en el mes",
         "cql": f"SELECT usage_date, org_id, service, daily_cost_usd, expected_cost_usd, anomaly_score "
                f"FROM {ks}.cost_anomalies_by_month WHERE usage_month = %s",
         "params": [p["month"]]},
        {"id": "X2", "name": "speed_layer_hourly_usage",
         "question": "Extra speed layer: uso horario near real-time (streaming foreachBatch)",
         "cql": f"SELECT window_start, service, events, cost_usd, requests FROM {ks}.org_service_usage_hourly "
                f"WHERE org_id = %s AND usage_date = %s LIMIT 12",
         "params": [p["org_id"], p["as_of"]]},
    ]


def _fmt(v):
    if isinstance(v, float):
        return f"{v:,.4f}"
    return "null" if v is None else str(v)


def _table(columns: list[str], rows: list) -> str:
    cells = [[_fmt(getattr(r, c)) for c in columns] for r in rows]
    widths = [max([len(c)] + [len(row[i]) for row in cells]) for i, c in enumerate(columns)]
    line = " | ".join(c.ljust(w) for c, w in zip(columns, widths))
    sep = "-+-".join("-" * w for w in widths)
    body = "\n".join(" | ".join(v.ljust(w) for v, w in zip(row, widths)) for row in cells)
    return f"{line}\n{sep}\n{body}\n({len(rows)} rows)"


def _literal(v) -> str:
    return f"'{v}'" if isinstance(v, (str, date)) else str(v)


def run(spark: SparkSession, settings: Settings) -> dict:
    with RunContext(settings, "serving_queries") as ctx:
        p = pick_parameters(spark, settings)
        queries = build_queries(settings.keyspace, p)
        out_dir = settings.path("evidence") / "queries"
        out_dir.mkdir(parents=True, exist_ok=True)
        cluster, session = cassandra.connect()
        summary = []
        try:
            for q in queries:
                t0 = time.perf_counter()
                result = session.execute(q["cql"], q["params"], timeout=60)
                rows = list(result)
                ms = round((time.perf_counter() - t0) * 1000, 1)
                cols = result.column_names or []
                text = (f"-- {q['id']}: {q['question']}\n-- backend: {cassandra.connection_params()['backend']}"
                        f"\n-- latency_ms: {ms}\n{q['cql'] % tuple(_literal(v) for v in q['params'])};\n\n"
                        f"{_table(cols, rows)}\n")
                (out_dir / f"{q['id']}_{q['name']}.txt").write_text(text)
                summary.append({"id": q["id"], "name": q["name"], "rows": len(rows), "latency_ms": ms})
                log_event(log, "query executed", id=q["id"], rows=len(rows), latency_ms=ms)
            checks = consistency_checks(session, settings.keyspace, p)
        finally:
            cluster.shutdown()

        params = {k: str(v) for k, v in p.items()}
        (out_dir / "summary.json").write_text(json.dumps({"parameters": params, "queries": summary,
                                                           "consistency_checks": checks}, indent=2))
        _write_cqlsh_script(queries)
        ctx.metric("queries", summary)
        ctx.metric("consistency_checks", checks)
        failed = [q["id"] for q in summary if q["rows"] == 0 and q["id"].startswith("Q")]
        if failed:
            raise RuntimeError(f"Mandatory queries returned no rows: {failed}")
        if not all(c["ok"] for c in checks):
            raise RuntimeError(f"Serving consistency checks failed: {checks}")
    return {"parameters": params, "queries": summary, "checks": checks}


def consistency_checks(session, ks: str, p: dict) -> list[dict]:
    """Cross-checks between query-first tables: Q2's precomputed ranking must equal
    the 14-day aggregation of Q1's base table."""
    rows = session.execute(
        f"SELECT service, daily_cost_usd FROM {ks}.org_daily_usage_by_service "
        f"WHERE org_id = %s AND usage_date >= %s AND usage_date <= %s",
        [p["org_id"], p["as_of"] - timedelta(days=13), p["as_of"]])
    totals: dict[str, float] = {}
    for r in rows:
        totals[r.service] = totals.get(r.service, 0.0) + (r.daily_cost_usd or 0.0)
    expected = sorted(totals.items(), key=lambda kv: (-kv[1], kv[0]))
    top = list(session.execute(
        f"SELECT rank, service, cost_window_usd FROM {ks}.top_services_by_org_14d WHERE org_id = %s AND as_of_date = %s",
        [p["org_id"], p["as_of"]]))
    same_order = [r.service for r in top] == [s for s, _ in expected]
    max_diff = max((abs(r.cost_window_usd - totals[r.service]) for r in top), default=0.0)
    return [{"check": "Q2 ranking == 14-day aggregation of Q1 table", "ok": same_order and max_diff < 0.01,
             "services": len(top), "max_abs_diff_usd": round(max_diff, 6)}]


def _write_cqlsh_script(queries: list[dict]) -> None:
    lines = ["-- Generated by `python -m cloud_analytics.cli queries`: same statements and parameters",
             "-- as evidence/queries/*.txt. Run with: make cqlsh-queries", "PAGING OFF;", ""]
    for q in queries:
        lines.append(f"-- {q['id']}: {q['question']}")
        lines.append(q["cql"] % tuple(_literal(v) for v in q["params"]) + ";")
        lines.append("")
    (REPO_ROOT / "cql" / "queries.cql").write_text("\n".join(lines))
