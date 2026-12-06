"""Batch ingestion Landing (CSV) -> Bronze Parquet.

Same grain as the source, explicit types, exact-duplicate removal and technical
columns ingest_ts, source_file, ingest_date, run_id. Partitioned by ingest_date
(one snapshot per load day, ADR-006): re-running on the same day replaces that
snapshot only.
"""
from __future__ import annotations

from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ..config import Settings
from ..io import write_parquet
from ..logging_utils import get_logger, log_event
from ..metadata import RunContext
from ..schemas import BATCH_SOURCES
from ..transforms.cleaning import typed_cast

log = get_logger("bronze_batch")


def ingest_source(spark: SparkSession, settings: Settings, name: str, ingest_date: date, ctx: RunContext) -> dict:
    spec = BATCH_SOURCES[name]
    src = str(settings.path("landing") / spec["file"])
    ctx.add_input(src)
    raw = (spark.read
           .option("header", True)
           .option("mode", "PERMISSIVE")
           .option("multiLine", False)
           .option("escape", '"')
           .schema(spec["schema"])
           .csv(src)
           .withColumn("source_file", F.col("_metadata.file_name")))
    raw_rows = raw.count()
    business_cols = [f.name for f in spec["schema"].fields]
    deduped = raw.dropDuplicates(business_cols)
    typed = (typed_cast(deduped, spec["types"], passthrough=["source_file"])
             .withColumn("ingest_ts", F.current_timestamp())
             .withColumn("ingest_date", F.lit(ingest_date.isoformat()).cast("date"))
             .withColumn("run_id", F.lit(ctx.run_id)))
    out = settings.zone("bronze", name)
    write_parquet(typed, out, ["ingest_date"])
    written = spark.read.parquet(out).filter(F.col("ingest_date") == F.lit(ingest_date.isoformat())).count()
    cast_errors = typed.filter(F.size("_cast_errors") > 0).count()
    stats = {"source": name, "raw_rows": raw_rows, "exact_duplicates_removed": raw_rows - written,
             "rows_written": written, "rows_with_cast_errors": cast_errors}
    ctx.add_output(f"bronze.{name}", out, rows=written, sources=[src])
    log_event(log, "bronze source ingested", **stats)
    return stats


def run(spark: SparkSession, settings: Settings, ingest_date: date | None = None) -> list[dict]:
    ingest_date = ingest_date or date.today()
    results = []
    with RunContext(settings, "bronze_batch") as ctx:
        for name in BATCH_SOURCES:
            results.append(ingest_source(spark, settings, name, ingest_date, ctx))
        ctx.metric("sources", results)
    return results
