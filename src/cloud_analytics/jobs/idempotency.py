"""Idempotency evidence: counts before and after re-running the whole pipeline
(without regenerating Landing), plus natural-key uniqueness checks."""
from __future__ import annotations

import json
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ..config import Settings
from ..logging_utils import get_logger, log_event
from ..metadata import path_stats
from ..spark import build_spark
from .serving_load import TABLES, table_counts

log = get_logger("idempotency")

# dataset -> natural/primary key that must stay unique
KEYS = {
    "silver/usage_events": ["event_id"],
    "silver/dim_users": ["user_id"],
    "silver/support_tickets": ["ticket_id"],
    "silver/billing_monthly": ["invoice_id"],
    "gold/org_daily_usage_by_service": ["org_id", "usage_date", "service"],
    "gold/revenue_by_org_month": ["org_id", "month"],
    "gold/tickets_by_org_date": ["org_id", "date", "severity"],
    "gold/genai_tokens_by_org_date": ["org_id", "date"],
    "gold/cost_anomaly_mart": ["org_id", "usage_date", "service"],
}


def snapshot(spark: SparkSession, settings: Settings) -> dict:
    lake = settings.path("lake")
    counts = {}
    for zone in ("bronze", "silver", "gold"):
        for tdir in sorted(p for p in (lake / zone).iterdir() if p.is_dir()):
            if path_stats(tdir)["files"]:
                counts[f"{zone}/{tdir.name}"] = spark.read.parquet(str(tdir)).count()
    dup = {}
    for ds, key in KEYS.items():
        df = spark.read.parquet(str(lake / ds))
        dup[ds] = df.count() - df.select(*key).distinct().count()
    return {"lake_rows": counts, "duplicate_keys": dup, "cassandra_rows": table_counts(settings, TABLES)}


def run(settings: Settings, rerun) -> dict:
    spark = build_spark(settings)
    before = snapshot(spark, settings)
    log_event(log, "snapshot before re-run taken")
    results = rerun(spark)
    after = snapshot(spark, settings)
    rerun_stream_rows = results["bronze-stream"]["bronze_usage_events"]["input_rows"]

    def diff(section):
        return {k: {"before": before[section].get(k), "after": after[section].get(k)}
                for k in sorted(set(before[section]) | set(after[section]))}

    lake_diff, cass_diff = diff("lake_rows"), diff("cassandra_rows")
    bronze_snapshot_keys = [k for k in lake_diff if k.startswith("bronze/") and k != "bronze/usage_events"
                            and k != "bronze/usage_events_backfill"]
    verdict = {
        # Bronze masters keep one snapshot per ingest_date; on the same day the partition is replaced.
        "lake_counts_equal": all(v["before"] == v["after"] for v in lake_diff.values()),
        "cassandra_counts_equal": all(v["before"] == v["after"] for v in cass_diff.values()),
        "no_duplicate_keys_after": all(v == 0 for v in after["duplicate_keys"].values()),
        "stream_rerun_input_rows": rerun_stream_rows,
        "bronze_snapshot_tables": len(bronze_snapshot_keys),
    }
    verdict["idempotent"] = (verdict["lake_counts_equal"] and verdict["cassandra_counts_equal"]
                             and verdict["no_duplicate_keys_after"] and rerun_stream_rows == 0)
    result = {"checked_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "verdict": verdict,
              "lake_rows": lake_diff, "cassandra_rows": cass_diff, "duplicate_keys_after": after["duplicate_keys"]}
    ev = settings.path("evidence")
    (ev / "idempotency.json").write_text(json.dumps(result, indent=2))
    lines = ["# Evidencia de idempotencia", "",
             f"Ejecutado: {result['checked_at']}. Re-ejecución completa del pipeline (sin regenerar Landing) "
             "sobre el estado existente: Bronze batch (mismo `ingest_date`), streaming con checkpoint, "
             "reconciliación, Silver, Gold, analítica y carga a Cassandra.", "",
             f"**Veredicto: {'IDEMPOTENTE' if verdict['idempotent'] else 'NO IDEMPOTENTE'}**", "",
             f"- Filas de entrada procesadas por el stream en la re-ejecución: {rerun_stream_rows} "
             "(el checkpoint ya registra todos los archivos)",
             f"- Claves duplicadas después: {sum(after['duplicate_keys'].values())}", "",
             "## Data Lake (filas)", "", "| Dataset | Antes | Después | Igual |", "|---|---:|---:|:-:|"]
    lines += [f"| `{k}` | {v['before']:,} | {v['after']:,} | {'✅' if v['before'] == v['after'] else '❌'} |"
              for k, v in lake_diff.items()]
    lines += ["", "## Cassandra (filas por tabla)", "", "| Tabla | Antes | Después | Igual |", "|---|---:|---:|:-:|"]
    lines += [f"| `{k}` | {v['before']:,} | {v['after']:,} | {'✅' if v['before'] == v['after'] else '❌'} |"
              for k, v in cass_diff.items()]
    lines += ["", "## Unicidad de claves naturales (después)", "", "| Dataset | Clave | Duplicados |", "|---|---|---:|"]
    lines += [f"| `{ds}` | {', '.join(KEYS[ds])} | {n} |" for ds, n in after["duplicate_keys"].items()]
    (ev / "idempotency.md").write_text("\n".join(lines) + "\n")
    log_event(log, "idempotency checked", **verdict)
    if not verdict["idempotent"]:
        raise RuntimeError(f"Pipeline is not idempotent: {verdict}")
    return result
