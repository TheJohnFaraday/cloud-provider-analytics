"""Landing profiling (exploration evidence) and event-time disorder measurement.

Disorder is measured in the order Structured Streaming reads the fragments
(file name order == modification order of the extracted zip): for each event,
lateness = max(event_ts of all previous files) - event_ts. Its distribution sizes
the watermark (ADR-008).
"""
from __future__ import annotations

import json

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from ..config import Settings
from ..logging_utils import get_logger, log_event
from ..metadata import RunContext
from ..schemas import BATCH_SOURCES, USAGE_EVENT_SCHEMA, USAGE_EVENT_TYPES
from ..transforms.cleaning import clean_str, safe_timestamp, typed_cast

log = get_logger("profile")


def _column_profile(df, cols):
    exprs = []
    for c in cols:
        exprs += [F.sum(clean_str(c).isNull().cast("int")).alias(f"{c}__nulls"),
                  F.countDistinct(clean_str(c)).alias(f"{c}__distinct")]
    row = df.agg(*exprs).collect()[0].asDict()
    return {c: {"nulls": row[f"{c}__nulls"], "distinct": row[f"{c}__distinct"]} for c in cols}


def run(spark: SparkSession, settings: Settings) -> dict:
    landing = settings.path("landing")
    result: dict = {"sources": {}}
    with RunContext(settings, "profile") as ctx:
        for name, spec in BATCH_SOURCES.items():
            path = str(landing / spec["file"])
            ctx.add_input(path)
            df = spark.read.option("header", True).schema(spec["schema"]).csv(path).cache()
            typed = typed_cast(df, spec["types"])
            cols = [f.name for f in spec["schema"].fields]
            result["sources"][name] = {
                "rows": df.count(),
                "columns": _column_profile(df, cols),
                "rows_with_cast_errors": typed.filter(F.size("_cast_errors") > 0).count(),
                "top_values": {c: [(r[0], r[1]) for r in df.groupBy(clean_str(c)).count()
                                   .orderBy(F.desc("count")).limit(8).collect()]
                               for c in cols if c in spec.get("categorical", [])},
            }

        src = str(landing / "usage_events_stream")
        ctx.add_input(src)
        raw = (spark.read.schema(USAGE_EVENT_SCHEMA).json(src)
               .withColumn("source_file", F.col("_metadata.file_name")))
        ev = typed_cast(raw, USAGE_EVENT_TYPES, passthrough=["source_file"]) \
            .withColumn("event_ts", safe_timestamp("timestamp")).cache()
        per_file = ev.groupBy("source_file").agg(F.min("event_ts").alias("min_ts"), F.max("event_ts").alias("max_ts"),
                                                F.count("*").alias("rows"))
        w = Window.orderBy("source_file").rowsBetween(Window.unboundedPreceding, -1)
        per_file = per_file.withColumn("prev_max_ts", F.max("max_ts").over(w))
        lateness = (ev.join(per_file.select("source_file", "prev_max_ts"), "source_file")
                    .withColumn("lateness_h", F.greatest(
                        (F.unix_timestamp("prev_max_ts") - F.unix_timestamp("event_ts")) / 3600, F.lit(0.0))))
        q = lateness.approxQuantile("lateness_h", [0.5, 0.9, 0.99, 1.0], 0.001)
        late_counts = lateness.agg(*[F.sum((F.col("lateness_h") > h).cast("int")).alias(f"gt_{h}h")
                                     for h in (1, 24, 24 * 7, 24 * 30)]).collect()[0].asDict()
        first_file = per_file.orderBy("source_file").first()
        result["usage_events"] = {
            "rows": ev.count(),
            "files": per_file.count(),
            "distinct_event_ids": ev.select("event_id").distinct().count(),
            "event_ts_range": [str(x) for x in ev.agg(F.min("event_ts"), F.max("event_ts")).collect()[0]],
            "first_file_event_ts_range": [str(first_file["min_ts"]), str(first_file["max_ts"])],
            "schema_version": {str(r[0]): r[1] for r in ev.groupBy("schema_version").count().collect()},
            "first_v2_ts": str(ev.filter("schema_version = 2").agg(F.min("event_ts")).collect()[0][0]),
            "value_null": ev.filter(F.col("value").isNull()).count(),
            "value_as_text": spark.read.text(src).filter(F.col("value").rlike(r'"value":\s*"')).count(),
            "unit_null_with_value": ev.filter(F.col("value").isNotNull() & clean_str("unit").isNull()).count(),
            "cost_below_minus_0_01": ev.filter(F.col("cost_usd_increment") < -0.01).count(),
            "cost_quantiles": ev.approxQuantile("cost_usd_increment", [0.01, 0.5, 0.99, 1.0], 0.001),
            "lateness_hours_quantiles": {"p50": q[0], "p90": q[1], "p99": q[2], "max": q[3]},
            "events_later_than": late_counts,
            "by_service": {r[0]: r[1] for r in ev.groupBy(clean_str("service")).count().collect()},
            "by_region": {r[0]: r[1] for r in ev.groupBy(clean_str("region")).count().collect()},
            "by_unit": {str(r[0]): r[1] for r in ev.groupBy(clean_str("unit")).count().collect()},
        }
        out = settings.path("evidence") / "profiling"
        out.mkdir(parents=True, exist_ok=True)
        (out / "landing_profile.json").write_text(json.dumps(result, indent=2, default=str))
        _write_markdown(result, out)
        ctx.metric("usage_events", result["usage_events"])
        log_event(log, "landing profiled", events=result["usage_events"]["rows"],
                  lateness=result["usage_events"]["lateness_hours_quantiles"])
    return result


def _write_markdown(r: dict, out) -> None:
    u = r["usage_events"]
    lines = ["# Perfil de Landing (dataset oficial)", "",
             "Generado por `python -m cloud_analytics.cli profile`. Nulos cuentan también tokens nulos ('', N/A).", "",
             "## Fuentes batch", "", "| Fuente | Filas | Filas con error de cast | Columnas con nulos |", "|---|---:|---:|---|"]
    for name, s in r["sources"].items():
        nulls = ", ".join(f"{c} ({v['nulls']})" for c, v in s["columns"].items() if v["nulls"])
        lines.append(f"| {name} | {s['rows']:,} | {s['rows_with_cast_errors']} | {nulls or '-'} |")
    lines += ["", "## Eventos de uso (`usage_events_stream/*.jsonl`)", "",
              f"- {u['rows']:,} eventos en {u['files']} fragmentos; {u['distinct_event_ids']:,} `event_id` distintos",
              f"- Rango temporal: {u['event_ts_range'][0]} → {u['event_ts_range'][1]}",
              f"- **El primer fragmento ya cubre {u['first_file_event_ts_range'][0]} → "
              f"{u['first_file_event_ts_range'][1]}**: los fragmentos no siguen el orden del tiempo de evento",
              f"- Retraso respecto del máximo visto en fragmentos previos (horas): p50={u['lateness_hours_quantiles']['p50']:.1f}, "
              f"p90={u['lateness_hours_quantiles']['p90']:.1f}, p99={u['lateness_hours_quantiles']['p99']:.1f}, "
              f"máx={u['lateness_hours_quantiles']['max']:.1f}",
              f"- Eventos con retraso > 1 h / 24 h / 7 d / 30 d: {u['events_later_than']}",
              f"- schema_version: {u['schema_version']}; primer evento v2: {u['first_v2_ts']}",
              f"- `value` nulo: {u['value_null']:,}; `value` como texto: {u['value_as_text']:,}; "
              f"`unit` nulo con `value`: {u['unit_null_with_value']:,}",
              f"- `cost_usd_increment` < -0.01: {u['cost_below_minus_0_01']}; cuantiles p1/p50/p99/máx: "
              f"{[round(x, 4) for x in u['cost_quantiles']]}",
              f"- Servicios: {u['by_service']}", f"- Regiones: {u['by_region']}", f"- Unidades: {u['by_unit']}", ""]
    (out / "landing_profile.md").write_text("\n".join(lines))
