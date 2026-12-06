"""Lambda batch layer for events: recover what the speed path dropped (ADR-009).

Reads every Landing JSONL file in batch, keeps valid keys, and writes to
bronze/usage_events_backfill the events whose event_id is not in the streaming
Bronze (late beyond the watermark). The output is fully recomputed on each run
(Landing minus streaming Bronze), so it is idempotent. It is a separate dataset
because the streaming sink only exposes files listed in its own _spark_metadata log.
"""
from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ..config import Settings
from ..io import replace_dataset
from ..logging_utils import get_logger, log_event
from ..metadata import RunContext
from ..schemas import USAGE_EVENT_SCHEMA
from .bronze_stream import parse_events

log = get_logger("bronze_reconcile")


def run(spark: SparkSession, settings: Settings) -> dict:
    with RunContext(settings, "bronze_reconcile") as ctx:
        src = str(settings.path("landing") / "usage_events_stream")
        stream_bronze = settings.zone("bronze", "usage_events")
        ctx.add_input(src)
        ctx.add_input(stream_bronze)

        raw = spark.read.schema(USAGE_EVENT_SCHEMA).json(src).withColumn("source_file", F.col("_metadata.file_name"))
        events = parse_events(raw).filter(F.col("event_id").isNotNull() & F.col("event_ts").isNotNull())
        landing_ids = events.select("event_id").distinct()
        streamed = spark.read.parquet(stream_bronze).select("event_id").distinct()

        missing = (events.join(streamed, "event_id", "left_anti")
                   .dropDuplicates(["event_id"])
                   .withColumn("recovered_by", F.lit("batch_reconcile"))
                   .cache())
        recovered = missing.count()
        out = settings.zone("bronze", "usage_events_backfill")
        replace_dataset(missing, out, ["event_date"])

        stats = {"landing_distinct_event_ids": landing_ids.count(), "streamed_distinct_event_ids": streamed.count(),
                 "recovered_late_events": recovered}
        for k, v in stats.items():
            ctx.metric(k, v)
        ctx.add_output("bronze.usage_events_backfill", out, rows=recovered)
        log_event(log, "late events reconciled", **stats)
    return stats
